//! Per-Invocation v2 request materialization (`docs/v0.3.md` §4): the
//! consume path builds the immutable `taisan.worker.request/2` body
//! from durable Work/spec/evidence, retains every required input body
//! in the CAS catalogue, lays out `request.json`/`input/`/`out/`
//! before launch, and refuses — typed, before any process exists —
//! when a required body is absent, stale, corrupt, oversized, or
//! inconsistent with the approved spec.

use std::collections::BTreeSet;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use workloop_core::arm::{ArmRequest, ArmSource, arm_review, service_review_arms};
use workloop_core::command::{
    AdoptBinding, CommandBody, CommandDecision, CommandEffect, CommandRequest, FindingChoice,
    FindingDecision, RejectionCode,
};
use workloop_core::domain::*;
use workloop_core::executor::{
    EXECUTOR_PROTOCOL_V1, ExecutorBinding, ExecutorBindingFields, ExecutorCollection,
    ExecutorCollectionRecord, ExecutorCollectionState, ExecutorLimits, MAX_VERIFY_ATTEMPTS,
    VerificationRunRecord, collection_digest,
};
use workloop_core::executor::{
    ExecutorCommandV1, ExecutorIdentity, ExecutorOperation, OperationKind,
};
use workloop_core::identity::*;
use workloop_core::mergeability::{ConflictEpisode, conflict_payload};
use workloop_core::observation::{
    ArtifactFact, AssessmentItem, AssessmentVerdict, BranchState, CapabilityEntry, CapabilityState,
    CheckConclusion, Completeness, HostActionStatus, IssueState, NormalizedEffectFact, Observation,
    ObservationFact, ProcessStateFact, RefRelation, WorkerReportEvidence,
};
use workloop_core::placement::{BoundEndpoint, PlacementBinding, PlacementTarget};
use workloop_core::ports::{
    CapabilityGrant, CapabilityObservation, CapabilityRead, CapabilityStatus, CapabilitySupport,
    IdentityRead, ObservedIdentity, ProbePort, ProcessControlPort,
};
use workloop_core::store::{
    BodyCatalog, Effect, HostAction, HostActionIntent, RecoveryIntent, RecoveryIntentState, Store,
    StoreError, TxView,
};
use workloop_core::work::{
    HostTemplate, VerificationRecordOutcome, WorkloopConfig, admit_queued, admit_queued_role,
    classify_failure, consume_due_recovery_intents, dispatch_scan, handle_command,
    handle_observation, material_progress_basis, record_verification_result, sweep,
};
use workloop_core::worker_v2::*;
use workloop_exec::bodies::{BodyStore, CAS_CATEGORY};
use workloop_exec::handoff::{HandoffLayout, artifact_ref};
use workloop_exec::request_v2::{
    BuildError, InvariantSetConfig, V2BudgetBounds, V2Dispatch, build_request_body,
    invocation_io_root,
};
use workloop_exec::supervisor::{PosixProcessControl, StopRecord, Supervisor};
use workloop_exec::workspace::RepositorySource;
use workloop_store::sqlite::SqliteStore;

const NOW: i64 = 1_700_000_000;

fn tmp_root(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "workloop-v2dispatch-{}-{}-{}",
        tag,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.canonicalize().unwrap()
}

/// Contract launches are fixture-profile evidence: the reference
/// profile's bwrap boundary is proven by the containment suite, not
/// by these dispatch tests.
fn fixture_sup<P: workloop_core::ports::ProcessControlPort>(
    port: P,
    root: PathBuf,
    argv: Vec<String>,
    cfg: WorkloopConfig,
) -> Supervisor<P> {
    Supervisor::new(port, root, argv, cfg).with_isolation_profile(
        workloop_core::worker::isolation_profile(
            workloop_core::worker::FIXTURE_ISOLATION_PROFILE_ID,
        )
        .unwrap(),
    )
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
            HostCapability::IssueRead,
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
        budget: ExecutionBudget::default(),
        policy: WorkPolicy::default(),
    }
}

fn actor() -> Actor {
    Actor {
        kind: ActorKind::Human,
        external_id: "op".into(),
    }
}

fn fixture_bin() -> String {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/debug/workloop-fixture-worker")
        .to_string_lossy()
        .into_owned()
}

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

/// A source repository with two commits: `base` (the spec-bound start)
/// and `newer` (HEAD — the Coding request's base object).
fn git_source(root: &Path) -> (PathBuf, String, String) {
    let dir = root.join("source");
    std::fs::create_dir_all(&dir).unwrap();
    git(&dir, &["init", "-b", "main"]);
    git(&dir, &["config", "user.email", "t@t"]);
    git(&dir, &["config", "user.name", "t"]);
    std::fs::write(dir.join("seed.txt"), "base").unwrap();
    git(&dir, &["add", "."]);
    git(&dir, &["commit", "-m", "base"]);
    let base = git(&dir, &["rev-parse", "HEAD"]);
    std::fs::write(dir.join("seed.txt"), "newer").unwrap();
    git(&dir, &["add", "."]);
    git(&dir, &["commit", "-m", "newer"]);
    let newer = git(&dir, &["rev-parse", "HEAD"]);
    (dir, base, newer)
}

fn commit_file(dir: &Path, name: &str, content: &str, message: &str) -> String {
    std::fs::write(dir.join(name), content).unwrap();
    git(dir, &["add", "."]);
    git(dir, &["commit", "-m", message]);
    git(dir, &["rev-parse", "HEAD"])
}

/// Resolve a ref to its commit id, `None` when it does not resolve.
fn git_ref(dir: &Path, reference: &str) -> Option<String> {
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["rev-parse", "--verify", "--quiet", reference])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let sha = String::from_utf8_lossy(&out.stdout).trim().to_string();
    (!sha.is_empty()).then_some(sha)
}

fn has_commit(dir: &Path, object: &str) -> bool {
    std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["cat-file", "-t", object])
        .output()
        .map(|out| out.status.success() && String::from_utf8_lossy(&out.stdout).trim() == "commit")
        .unwrap_or(false)
}

/// An origin repository with one `main` commit and a mirror clone whose
/// `origin` remote points at it.
fn origin_and_mirror(root: &Path) -> (PathBuf, PathBuf, String) {
    let origin = root.join("origin");
    std::fs::create_dir_all(&origin).unwrap();
    git(&origin, &["init", "-b", "main"]);
    git(&origin, &["config", "user.email", "t@t"]);
    git(&origin, &["config", "user.name", "t"]);
    let base = commit_file(&origin, "INVARIANTS.md", "canonical invariants\n", "base");
    let mirror = root.join("mirror");
    git(
        root,
        &[
            "clone",
            "--no-hardlinks",
            origin.to_str().unwrap(),
            mirror.to_str().unwrap(),
        ],
    );
    (origin, mirror, base)
}

/// Like `origin_and_mirror`, with one more commit on the origin target
/// after the clone so an unblocked target-ref refresh moves the mirror's
/// remote-tracking ref and `HEAD` to `newer`.
fn advanced_origin_and_mirror(root: &Path) -> (PathBuf, PathBuf, String, String) {
    let (origin, mirror, base) = origin_and_mirror(root);
    let newer = commit_file(&origin, "next.txt", "next\n", "next");
    (origin, mirror, base, newer)
}

fn issue(number: u64) -> IssueRef {
    IssueRef {
        repository: repo(),
        issue: IssueId::trusted(format!("issue-{number}")),
        display_number: Some(number),
    }
}

fn source_snapshot(number: u64, revision: &str, digest: &str) -> SourceSnapshot {
    SourceSnapshot {
        issue: issue(number),
        source_revision: revision.into(),
        content_digest: digest.into(),
    }
}

/// Submit a Work and drive its source gate to `Matches` with one
/// authoritative Issue read per declared source, then admit the first
/// Execution — the same durable shape a production pass produces.
fn admit(
    store: &SqliteStore,
    key: &str,
    sources: Vec<SourceSnapshot>,
) -> (WorkId, ExecutionId, String) {
    admit_ex(store, key, sources, vec![], vec![])
}

/// `admit` with caller-declared `verification_argv` — the spec payload
/// the handoff's independent checks read.
fn admit_ex(
    store: &SqliteStore,
    key: &str,
    sources: Vec<SourceSnapshot>,
    verification_argv: Vec<Vec<String>>,
    verification_writable_paths: Vec<String>,
) -> (WorkId, ExecutionId, String) {
    admit_ex_cfg(
        store,
        key,
        sources,
        verification_argv,
        verification_writable_paths,
        &config(),
    )
}

/// `admit_ex` under a caller-shaped config — lane policy and host
/// bindings are spec inputs a test must be able to vary.
fn admit_ex_cfg(
    store: &SqliteStore,
    key: &str,
    sources: Vec<SourceSnapshot>,
    verification_argv: Vec<Vec<String>>,
    verification_writable_paths: Vec<String>,
    cfg: &WorkloopConfig,
) -> (WorkId, ExecutionId, String) {
    let cfg = cfg.clone();
    let d = handle_command(
        store,
        &cfg,
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: key.into(),
            body: CommandBody::Submit {
                intent: format!("intent-{key}"),
                sources,
                constraints: vec![],
                verification_argv,
                verification_writable_paths,
            },
        },
        NOW,
    )
    .unwrap();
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
    // One matching authoritative read per spec source settles the
    // source gate; an unsourced Work is `NotApplicable` already.
    let spec_sources: Vec<SourceSnapshot> = store
        .transact(|tx| tx.spec(&work_id, Some(1)))
        .unwrap()
        .map(|s| s.payload.sources)
        .unwrap_or_default();
    for source in &spec_sources {
        handle_observation(
            store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(work_id.clone()),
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
    }
    let admitted = store
        .transact(|tx| admit_queued(tx, &cfg, &eid, NOW))
        .unwrap();
    assert!(admitted.is_some(), "execution admitted");
    let request_id = format!("{}:inv:0", eid.0);
    (work_id, eid, request_id)
}

/// Build the snapshot envelope a source refresh would retain for one
/// spec-bound read — the content digest is the real
/// `issue_content_digest(title, body)` the spec's `SourceSnapshot`
/// records — retain it in the CAS catalogue at its deterministic
/// lookup path (the same write `retain_issue_snapshots` performs in
/// phase 1), and return both the spec source and the snapshot body.
fn retained_issue_source(
    store: &SqliteStore,
    state_root: &Path,
    number: u64,
    revision: &str,
    title: &str,
    body: &str,
) -> (SourceSnapshot, IssueSnapshotBody) {
    let digest = issue_content_digest(title, body);
    let source = source_snapshot(number, revision, &digest);
    let snapshot = IssueSnapshotBody::new(
        WireIssue {
            host: source.issue.repository.host.as_str().to_string(),
            repository: source.issue.repository.repository.as_str().to_string(),
            issue: source.issue.issue.as_str().to_string(),
        },
        source.source_revision.clone(),
        title,
        body,
        digest,
    );
    let bodies = BodyStore::new(state_root.to_path_buf());
    bodies
        .retain_at(
            store,
            CAS_CATEGORY,
            &snapshot.retained_path(),
            &snapshot.canonical_bytes(),
            NOW,
            None,
        )
        .unwrap();
    (source, snapshot)
}

fn dispatch_profile(state_root: &Path, src: &Path) -> V2Dispatch {
    V2Dispatch {
        workspace_root: state_root.parent().map(|root| root.join("ws")),
        bodies: BodyStore::new(state_root.to_path_buf()),
        sources: vec![RepositorySource {
            repository: repo(),
            path: src.to_path_buf(),
        }],
        invariant_set: Some(InvariantSetConfig {
            id: "invariants-1".into(),
            revision: 1,
            items: vec!["no-todo".into(), "tests-pass".into()],
        }),
        budget: V2BudgetBounds {
            max_turns: 8,
            max_report_bytes: 1 << 20,
            max_log_bytes: 1 << 25,
            max_verification_commands: 4,
            max_continuation_refs: 4,
        },
        capabilities: vec!["artifact_json".into(), "process_control".into()],
        verification_egress_hosts: vec![],
    }
}

fn layout(root: &Path) -> HandoffLayout {
    let bare = root.join("handoff.git");
    git(root, &["init", "--bare", bare.to_str().unwrap()]);
    HandoffLayout {
        repository: bare,
        workspace_root: root.join("ws"),
        out_root: root.join("out"),
        state_root: None,
        verification: None,
        verification_placement: workloop_core::placement::PlacementTarget::Local,
        remote_verification_executor: None,
        remote_verify: None,
    }
}

/// A v2 supervisor whose worker argv selects the fixture's v2 wire:
/// `describe` prints the `taisan.worker.declaration/1` envelope and
/// `run --request/--out` executes the transport. `extra` appends
/// fixture flags (e.g. an empty vec keeps the defaults).
fn supervisor_v2(
    root: &Path,
    state_root: &Path,
    src: &Path,
    mode: &str,
    wire_v2: bool,
) -> Supervisor<PosixProcessControl> {
    let handoff = layout(root);
    std::fs::create_dir_all(&handoff.workspace_root).unwrap();
    let mut argv = vec![fixture_bin(), mode.to_string()];
    if wire_v2 {
        argv.push("--wire".into());
        argv.push("v2".into());
    }
    fixture_sup(
        PosixProcessControl,
        handoff.workspace_root.clone(),
        argv,
        config(),
    )
    .with_handoff(handoff)
    .with_v2_dispatch(dispatch_profile(state_root, src))
}

fn execution(store: &SqliteStore, id: &ExecutionId) -> Execution {
    store.transact(|tx| tx.execution(id)).unwrap().unwrap()
}

fn pending_ids(store: &SqliteStore) -> Vec<String> {
    store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .map(|r| r.request_id)
        .collect()
}

fn request_body(store: &SqliteStore, request_id: &str) -> WorkerRequestBody {
    store
        .transact(|tx| tx.worker_request_body(request_id))
        .unwrap()
        .unwrap_or_else(|| panic!("no durable v2 body for {request_id}"))
}

fn invocation_for(store: &SqliteStore, request_id: &str) -> Option<Invocation> {
    store
        .transact(|tx| tx.invocation_for_request(request_id))
        .unwrap()
}

fn invocation_state(store: &SqliteStore, request_id: &str) -> Option<InvocationState> {
    invocation_for(store, request_id).map(|i| i.state)
}

fn execution_invocation(
    store: &SqliteStore,
    execution_id: &ExecutionId,
    id: &InvocationId,
) -> Invocation {
    store
        .transact(|tx| tx.invocations_for_execution(execution_id))
        .unwrap()
        .into_iter()
        .find(|i| i.id == *id)
        .expect("invocation recorded")
}

fn dispatch_refusals(store: &SqliteStore, work_id: &WorkId) -> Vec<(String, String)> {
    store
        .transact(|tx| tx.observations_for_work(work_id))
        .unwrap()
        .iter()
        .filter_map(|o| match &o.fact {
            ObservationFact::DispatchRefused { code, detail, .. } => {
                Some((code.clone(), detail.clone()))
            }
            _ => None,
        })
        .collect()
}

fn launch_refusals(store: &SqliteStore, work_id: &WorkId) -> Vec<String> {
    store
        .transact(|tx| tx.observations_for_work(work_id))
        .unwrap()
        .iter()
        .filter_map(|o| match &o.fact {
            ObservationFact::LaunchRefused { reason, .. } => Some(reason.clone()),
            _ => None,
        })
        .collect()
}

fn insert_request(
    store: &SqliteStore,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    request_id: &str,
    role: InvocationRole,
    payload: serde_json::Value,
) {
    insert_request_placed(
        store,
        work_id,
        execution_id,
        request_id,
        role,
        payload,
        None,
    );
}

/// `insert_request` with an explicit placement binding — the shape a
/// remote-stamped pending row carries.
fn insert_request_placed(
    store: &SqliteStore,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    request_id: &str,
    role: InvocationRole,
    payload: serde_json::Value,
    placement: Option<PlacementBinding>,
) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    placement,
                    request_id: request_id.into(),
                    work_id: work_id.clone(),
                    execution_id: execution_id.clone(),
                    role: role.clone(),
                    spec_revision: 1,
                    payload,
                    adapter_binding: None,
                },
            })?;
            // Keep the durable attempt counter ahead of the synthetic
            // request exactly as `admit_queued_role` would — the next
            // real admission must never collide with this id.
            let exec = tx.execution(execution_id)?.expect("execution exists");
            let mut next = exec.clone();
            next.invocations_used += 1;
            if role == InvocationRole::Review {
                next.review_rounds_used += 1;
            }
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: exec.state.clone(),
            })?;
            Ok(())
        })
        .unwrap();
}

/// Record the first Execution's Coding request as already consumed by
/// a finished writer and acknowledge its artifact handoff — the
/// durable predecessor every follow-on role binds. Returns the
/// handoff's `artifact_id` (`<invocation>/<kind>`), the shape
/// `latest_acknowledged_handoff` derives.
fn done_writer_with_handoff(
    store: &SqliteStore,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    request_id: &str,
    base: &str,
    produced: &str,
) -> String {
    done_writer_named_with_handoff(
        store,
        work_id,
        execution_id,
        "inv-prev",
        request_id,
        base,
        produced,
    )
}

/// `done_writer_with_handoff` under an explicit Invocation id — a
/// lane whose writer re-produces keeps one artifact per producing
/// Invocation, so a second writer needs its own id.
#[allow(clippy::too_many_arguments)]
fn done_writer_named_with_handoff(
    store: &SqliteStore,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    invocation_id: &str,
    request_id: &str,
    base: &str,
    produced: &str,
) -> String {
    done_writer_named_role_with_handoff(
        store,
        work_id,
        execution_id,
        invocation_id,
        request_id,
        base,
        produced,
        InvocationRole::Coding,
    )
}

#[allow(clippy::too_many_arguments)]
fn done_writer_named_role_with_handoff(
    store: &SqliteStore,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    invocation_id: &str,
    request_id: &str,
    base: &str,
    produced: &str,
    role: InvocationRole,
) -> String {
    let invocation_id = invocation_id.to_string();
    let artifact_id = format!("{invocation_id}/artifact.json");
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(invocation_id.clone()),
                    request_id: request_id.into(),
                    execution_id: execution_id.clone(),
                    role,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![RequiredArtifact {
                        kind: "artifact.json".into(),
                        path: "artifact.json".into(),
                        expected_digest: None,
                    }],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.into(),
            })?;
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: artifact_id.clone(),
                    invocation_id: InvocationId(invocation_id.clone()),
                    request_id: request_id.into(),
                    work_id: work_id.clone(),
                    execution_id: execution_id.clone(),
                    base: base.into(),
                    produced: Some(produced.into()),
                    manifest_digest: Some("ab".repeat(32)),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: seq,
                },
                expected_seq: 0,
            })?;
            // The `Present` fact a finished writer's collection always
            // leaves behind for each required artifact — `maybe_publish`
            // reads it to complete the produce evidence set.
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(execution_id.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId(invocation_id.clone()),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Present {
                            digest: "ab".repeat(32),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            })?;
            Ok(())
        })
        .unwrap();
    artifact_id
}

/// The v1 file-only counterpart of `done_writer_with_handoff`: the
/// finished writer leaves only its Invocation row and `Present`
/// fact — that pipeline never staged an `artifact_handoffs` row nor
/// a `worker_request_body`, so nothing downstream may wait on either
/// (#602 Stage D, R1).
fn done_writer_fileonly(
    store: &SqliteStore,
    _work_id: &WorkId,
    execution_id: &ExecutionId,
    request_id: &str,
    _base: &str,
    _produced: &str,
) -> String {
    let invocation_id = "inv-prev".to_string();
    let artifact_id = format!("{invocation_id}/artifact.json");
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(invocation_id.clone()),
                    request_id: request_id.into(),
                    execution_id: execution_id.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![RequiredArtifact {
                        kind: "artifact.json".into(),
                        path: "artifact.json".into(),
                        expected_digest: None,
                    }],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.into(),
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(execution_id.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId(invocation_id.clone()),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Present {
                            digest: "ab".repeat(32),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            })?;
            Ok(())
        })
        .unwrap();
    artifact_id
}

/// Make `produced` fetchable as the artifact's exact commit: the
/// handoff repository learns the source objects and the artifact ref
/// pins `produced`, the same shape `drive_handoffs` leaves behind.
fn publish_predecessor(layout: &HandoffLayout, src: &Path, artifact_id: &str, produced: &str) {
    git(
        &layout.repository,
        &[
            "fetch",
            src.to_str().unwrap(),
            "+refs/heads/*:refs/taisan/imported/*",
        ],
    );
    git(
        &layout.repository,
        &["update-ref", &artifact_ref(artifact_id), produced],
    );
}

/// Record one failed verification result against the acknowledged
/// artifact — the pre-publication evidence a Fix binds.
fn failed_verification(store: &SqliteStore, artifact_id: &str, produced: &str) {
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id: "vr-1".into(),
                    artifact_id: artifact_id.into(),
                    requirement: "verification_argv[0]".into(),
                    argv: vec!["true".into()],
                    produced: produced.into(),
                    environment_digest: "env-1".into(),
                    result: VerificationOutcome::Fail,
                    output: "checks failed".into(),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();
}

/// Record passing, failing, and inconclusive verification results
/// against the acknowledged artifact — the machine evidence an
/// InvariantCheck binds regardless of outcome. The record order is
/// deliberately not the ids' lexical order, and one output overflows
/// the evidence tail bound, so the test can observe both.
fn recorded_verification(store: &SqliteStore, artifact_id: &str, produced: &str) {
    recorded_verification_tagged(store, artifact_id, produced, "vr");
}

/// `recorded_verification` with an explicit row-id prefix — a second
/// produced artifact in the same store needs distinct `id`s: the row
/// key is `(artifact_id, requirement)` but `id` is primary.
fn recorded_verification_tagged(store: &SqliteStore, artifact_id: &str, produced: &str, tag: &str) {
    store
        .transact(|tx| {
            for (id, requirement, argv, outcome, output) in [
                (
                    format!("{tag}-b"),
                    "verification_argv[0]",
                    vec!["cargo".to_string(), "test".to_string()],
                    VerificationOutcome::Pass,
                    "test result: ok. 4 passed".to_string(),
                ),
                (
                    format!("{tag}-a"),
                    "verification_argv[1]",
                    vec!["cargo".to_string(), "clippy".to_string()],
                    VerificationOutcome::Fail,
                    "error: lint `needless_borrow` failed".to_string(),
                ),
                (
                    format!("{tag}-0"),
                    "verification_argv[2]",
                    vec!["cargo".to_string(), "doc".to_string()],
                    VerificationOutcome::Inconclusive,
                    format!("{}RUN-TIMEOUT-MARKER", "padding ".repeat(10_000)),
                ),
            ] {
                let seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertVerificationResult {
                    result: VerificationResult {
                        id,
                        artifact_id: artifact_id.into(),
                        requirement: requirement.into(),
                        argv,
                        produced: produced.into(),
                        environment_digest: "env-1".into(),
                        result: outcome,
                        output,
                        recorded_seq: seq,
                    },
                })?;
            }
            Ok(())
        })
        .unwrap();
}

/// Seal a review round on the Work's current diff target and record
/// the exact-set judgment a review-origin Fix binds. `occurrences`
/// are `(source_key, content_digest)` pairs — `None` mirrors a review
/// source that recorded no content identity; `fix_indices` selects
/// which occurrences the judgment marks for repair.
fn judged_round(
    store: &SqliteStore,
    work_id: &WorkId,
    target: &workloop_core::identity::DiffTarget,
    occurrences: &[(&str, Option<&str>)],
    fix_indices: &[usize],
) {
    store
        .transact(|tx| {
            let round_seq = tx.alloc_seq()?;
            let judgment_seq = tx.alloc_seq()?;
            let round = ReviewRound {
                id: "round-1".into(),
                work_id: work_id.clone(),
                target: target.clone(),
                source: "reviewer".into(),
                source_revision: None,
                completeness: "complete".into(),
                set_digest: "set-1".into(),
                generation: 0,
                seq: round_seq,
            };
            let occurrences: Vec<FindingOccurrence> = occurrences
                .iter()
                .enumerate()
                .map(|(i, (key, digest))| FindingOccurrence {
                    id: format!("occ-{}", i + 1),
                    round_id: round.id.clone(),
                    source_key: (*key).to_string(),
                    content_digest: digest.map(|d| d.to_string()),
                    severity: None,
                    position: None,
                    thread_id: None,
                    summary: Some(format!("summary for {key}")),
                    disposition: None,
                })
                .collect();
            let judgment = RoundJudgment {
                id: "jdg-1".into(),
                work_id: work_id.clone(),
                round_id: round.id.clone(),
                set_digest: round.set_digest.clone(),
                decisions: fix_indices
                    .iter()
                    .map(|i| FindingDecision {
                        occurrence_id: format!("occ-{}", i + 1),
                        choice: FindingChoice::Fix,
                        rationale: None,
                    })
                    .collect(),
                actor_id: "reviewer".into(),
                seq: judgment_seq,
            };
            tx.apply(&Effect::InsertReviewRound { round, occurrences })?;
            tx.apply(&Effect::InsertRoundJudgment { judgment })?;
            Ok(())
        })
        .unwrap();
}

/// Open the Work's change request and record the head evidence that
/// makes it the current accepted diff target: an applied
/// `open_change_request` intent, its matching receipt, and the latest
/// `ChangeHead` observation.
fn open_change_target(
    store: &SqliteStore,
    work_id: &WorkId,
    change: &ChangeRequestRef,
    head: &CommitRevision,
    target_branch: &str,
) {
    let cfg = config();
    let action_id = store
        .transact(|tx| {
            let action_id = tx.alloc_id("act")?;
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: action_id.clone(),
                    work_id: work_id.clone(),
                    host: cfg.host.repository.host.clone(),
                    repository: cfg.host.repository.clone(),
                    role: ActorRole::Publication,
                    actor: cfg.host.actors[0].actor.clone(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: "work/w".into(),
                        target_branch: target_branch.into(),
                        title: "t".into(),
                        body: String::new(),
                    },
                    payload_digest: "digest".into(),
                    status: HostActionStatus::Applied,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq,
                },
            })?;
            Ok(action_id)
        })
        .unwrap();
    let obs = |fact| Observation {
        delivery: None,
        subject_work_id: Some(work_id.clone()),
        subject_execution_id: None,
        fact,
        observed_unix_seconds: NOW,
    };
    handle_observation(
        store,
        &cfg,
        &obs(ObservationFact::HostActionResult {
            action_id,
            authenticated_actor: None,
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ChangeOpened {
                change: change.clone(),
                head: head.clone(),
                source_branch: "work/w".into(),
                target_branch: target_branch.into(),
            }],
        }),
        NOW,
    )
    .unwrap();
    handle_observation(
        store,
        &cfg,
        &obs(ObservationFact::ChangeHead {
            change: change.clone(),
            head: head.clone(),
        }),
        NOW,
    )
    .unwrap();
    // The target-branch state a poller records before any review can
    // dispatch: an absent revision is ignorance, never a bound target.
    handle_observation(
        store,
        &cfg,
        &obs(ObservationFact::BranchState {
            repository: cfg.host.repository.clone(),
            branch: target_branch.into(),
            state: BranchState::At {
                revision: fixture_target_revision(),
            },
        }),
        NOW,
    )
    .unwrap();
}

/// The fixture's observed target-branch revision. Dispatch refuses
/// while the branch state is unobserved — an opened change is only a
/// dispatchable target once the poller has pinned where `main` sits.
fn fixture_target_revision() -> CommitRevision {
    CommitRevision::new(repo(), "0".repeat(40)).unwrap()
}

fn wait_for(mut cond: impl FnMut() -> bool, what: &str) {
    for _ in 0..200 {
        if cond() {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("timed out waiting for {what}");
}

fn mode(n: u64) -> String {
    format!("issue-{n}")
}

/// #672: the approved spec's declared writable paths ride the
/// durable request — `required_capabilities.verification_writable_paths`
/// carries the declaration so the worker/verify negotiation can never
/// silently degrade it, and a spec recorded before the member existed
/// serializes the same body bytes it always did.
#[test]
fn a_declared_writable_path_set_rides_the_minted_request() {
    let root = tmp_root("coding-wp");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (_w, _e, rid) = admit_ex(
        &store,
        "v2-coding-wp",
        vec![],
        vec![vec!["npm".into(), "test".into()]],
        vec!["dist".into()],
    );
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    sup.consume_requests(&store, NOW).unwrap();

    let body = request_body(&store, &rid);
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    assert_eq!(
        wire.required_capabilities.verification_writable_paths,
        ["dist"],
        "the spec's declaration rides required_capabilities verbatim"
    );
    // The durable body carries the member only when declared — a spec
    // without it serializes the member-free body it always did.
    let raw: serde_json::Value = serde_json::from_slice(&body.canonical_body).unwrap();
    assert_eq!(
        raw["required_capabilities"]["verification_writable_paths"],
        serde_json::json!(["dist"])
    );
    // The undeclared shape emits no member — a `RequiredCapabilities`
    // with an empty set serializes to the pre-#672 member set so a
    // retained request's digest is over the same bytes it was minted
    // under.
    let plain = RequiredCapabilities {
        role: InvocationRole::Coding,
        protocol_versions: vec![WORKER_REQUEST_V2_FORMAT.into()],
        capabilities: vec![],
        resume: "unsupported".into(),
        verification_egress_hosts: vec![],
        verification_writable_paths: vec![],
    };
    let raw = serde_json::to_value(&plain).unwrap();
    assert!(
        raw.get("verification_writable_paths").is_none(),
        "an empty declaration emits no member: {raw}"
    );
    // And a pre-#672 body — one minted without the member — parses
    // into the empty declaration.
    let mut legacy = raw.clone();
    legacy
        .as_object_mut()
        .unwrap()
        .remove("verification_writable_paths");
    let parsed: RequiredCapabilities = serde_json::from_value(legacy).unwrap();
    assert!(parsed.verification_writable_paths.is_empty());
}

#[test]
fn coding_dispatch_materializes_the_request_and_per_invocation_io() {
    let root = tmp_root("coding");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-coding", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);

    sup.consume_requests(&store, NOW).unwrap();

    // The durable body is the launch record: it verifies, parses, and
    // binds this exact request/work/execution/spec.
    let body = request_body(&store, &rid);
    assert!(body.verifies(), "stored body verifies");
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    assert_eq!(wire.request_id, rid);
    assert_eq!(wire.role, InvocationRole::Coding);
    assert_eq!(wire.work_id, w.0);
    assert_eq!(wire.execution_id, e.0);
    assert_eq!(wire.spec.revision, 1);
    assert!(matches!(wire.task, TaskBody::Coding { .. }));
    assert!(!wire.workspace.read_only);
    assert!(
        !wire
            .required_capabilities
            .capabilities
            .iter()
            .any(|capability| capability == "workspace_read_only"),
        "the writer grant never requires the read-only capability"
    );

    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    let io_root = invocation_io_root(&root.join("ws"));
    let io_dir = io_root.join(&invocation.id.0);
    // request.json is the exact durable bytes, read-only; input/ holds
    // the resolved goal body read-only; out/ is the writable dir.
    let request_file = io_dir.join("request.json");
    assert_eq!(
        std::fs::read(&request_file).unwrap(),
        body.canonical_body,
        "request.json is the stored canonical body verbatim"
    );
    assert_eq!(
        std::fs::metadata(&request_file)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o444
    );
    let goal = io_dir.join("input").join("goal.md");
    assert!(goal.is_file(), "goal body materialized: {goal:?}");
    assert_eq!(
        std::fs::metadata(&goal).unwrap().permissions().mode() & 0o777,
        0o444,
        "input bodies are read-only to the worker"
    );
    assert!(io_dir.join("out").is_dir(), "out dir exists before spawn");

    // The fixture speaks the real v2 transport: it echoes the request
    // binding into a classified report and writes runtime.log into the
    // per-Invocation out dir.
    let report_path = io_dir.join("out").join("report.json");
    wait_for(|| report_path.is_file(), "worker report.json");
    let report = std::fs::read(&report_path).unwrap();
    let classified = classify_report(
        &report,
        &ReportBinding {
            request_id: &rid,
            invocation_id: &invocation.id.0,
            request_digest: &wire.request_digest,
            role: InvocationRole::Coding,
            invariant_set: None,
        },
        1 << 20,
    );
    assert_eq!(
        classified.classification,
        ReportClassification::Success,
        "the fixture report verifies against the durable request"
    );
    assert!(io_dir.join("out").join("runtime.log").is_file());

    // Drive full passes until the exited worker is collected: the
    // Invocation resolves and the per-Invocation tree is reclaimed by
    // the pass-end sweep — nothing of the request survives outside
    // the durable record and the delivered artifact.
    for _ in 0..100 {
        sup.run_once(&store, NOW).unwrap();
        if invocation_state(&store, &rid) == Some(InvocationState::Done) {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        invocation_state(&store, &rid),
        Some(InvocationState::Done),
        "the clean-exit worker resolves Done"
    );
    // Done is only reachable through the recorded process identity:
    // the launch committed `process_identity`/`descendants` with the
    // spawn, and every exit observation inspected that identity — a
    // v2 launch that lost its identity record could never resolve.
    let resolved = invocation_for(&store, &rid).expect("resolved invocation");
    assert!(
        resolved.process_identity.is_some(),
        "the v2 launch recorded its process identity"
    );
    assert!(
        !io_dir.exists(),
        "the resolved invocation's io tree is reclaimed"
    );
}

#[test]
fn grouped_issues_keep_the_spec_order_and_materialize_in_order() {
    let root = tmp_root("issues");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    // Spec order is the submit order — deliberately not sorted by
    // issue number.
    let (s9, snap9) =
        retained_issue_source(&store, &state_root, 9, "rev-9", "title nine", "body nine");
    let (s3, snap3) =
        retained_issue_source(&store, &state_root, 3, "rev-3", "title three", "body three");
    let (_w, _e, rid) = admit(&store, "v2-issues", vec![s9, s3]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);

    sup.consume_requests(&store, NOW).unwrap();

    let wire = WorkerRequestV2::parse(&request_body(&store, &rid).canonical_body).unwrap();
    let TaskBody::Coding { issues, .. } = &wire.task else {
        panic!("expected coding task: {:?}", wire.task)
    };
    assert_eq!(issues.len(), 2);
    assert_eq!(issues[0].order, 0);
    assert_eq!(issues[0].issue.issue, mode(9));
    assert_eq!(issues[0].source_revision, "rev-9");
    assert_eq!(issues[1].order, 1);
    assert_eq!(issues[1].issue.issue, mode(3));
    assert_eq!(issues[1].source_revision, "rev-3");
    // Each body ref binds the retained snapshot's own wire digest.
    assert_eq!(issues[0].body.digest, snap9.wire_digest());
    assert_eq!(issues[1].body.digest, snap3.wire_digest());

    let invocation = invocation_for(&store, &rid).unwrap();
    let input = invocation_io_root(&root.join("ws"))
        .join(&invocation.id.0)
        .join("input");
    assert_eq!(
        std::fs::read(input.join("issue-0.json")).unwrap(),
        snap9.canonical_bytes()
    );
    assert_eq!(
        std::fs::read(input.join("issue-1.json")).unwrap(),
        snap3.canonical_bytes()
    );
}

/// #703: `source_revision` churn on an unchanged issue re-baselines the
/// dispatch binding: the request resolves the freshest same-digest read
/// — the snapshot the refresh keeps retained — and the wire carries the
/// effective revision, not the approval-time token that went stale.
#[test]
fn a_moved_revision_resolves_the_freshest_matching_snapshot() {
    let root = tmp_root("moved-rev");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (s9, _snap1) =
        retained_issue_source(&store, &state_root, 9, "rev-1", "title nine", "body nine");
    let (w, _e, rid) = admit(&store, "v2-moved", vec![s9]);

    // The remote's token moved while the content recomputes to the spec
    // digest: the refresh retained the read under the fresh pair and
    // ingested the drift observation.
    let (_s2, snap2) =
        retained_issue_source(&store, &state_root, 9, "rev-2", "title nine", "body nine");
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Issue {
                issue: issue(9),
                source_revision: "rev-2".into(),
                content_digest: snap2.content_digest.clone(),
                state: IssueState::Open,
            },
            observed_unix_seconds: NOW + 1,
        },
        NOW + 1,
    )
    .unwrap();

    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    sup.consume_requests(&store, NOW).unwrap();

    let wire = WorkerRequestV2::parse(&request_body(&store, &rid).canonical_body).unwrap();
    let TaskBody::Coding { issues, .. } = &wire.task else {
        panic!("expected coding task: {:?}", wire.task)
    };
    assert_eq!(issues.len(), 1);
    assert_eq!(
        issues[0].source_revision, "rev-2",
        "the binding tracks the freshest same-digest read"
    );
    assert_eq!(issues[0].body.digest, snap2.wire_digest());
    let invocation = invocation_for(&store, &rid).unwrap();
    let input = invocation_io_root(&root.join("ws"))
        .join(&invocation.id.0)
        .join("input");
    assert_eq!(
        std::fs::read(input.join("issue-0.json")).unwrap(),
        snap2.canonical_bytes(),
        "the materialized input is the fresh-pair snapshot"
    );
}

#[test]
fn a_missing_issue_snapshot_refuses_dispatch_before_any_process() {
    let root = tmp_root("missing");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    // The spec binds the source but phase 1 never retained its body.
    let (w, e, rid) = admit(
        &store,
        "v2-missing",
        vec![source_snapshot(7, "rev-7", "digest-7")],
    );
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "one typed refusal: {refusals:?}");
    assert_eq!(refusals[0].0, "request.snapshot_missing");
    assert!(
        refusals[0].1.contains("issue-7"),
        "the refusal names the missing issue: {}",
        refusals[0].1
    );
    // No Invocation was ever recorded and no worker ran.
    assert!(invocation_for(&store, &rid).is_none());
    assert!(!pending_ids(&store).contains(&rid));
    let exec = execution(&store, &e);
    assert_eq!(exec.state, ExecutionState::Paused);
    assert!(
        exec.pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("dispatch refused request.snapshot_missing")),
        "pause reason carries the typed code: {:?}",
        exec.pause_reason
    );
    // The request is terminal for its id — a second pass does not
    // rebuild or relaunch it.
    sup.consume_requests(&store, NOW + 1).unwrap();
    assert_eq!(dispatch_refusals(&store, &w).len(), 1);
    assert!(invocation_for(&store, &rid).is_none());
}

#[test]
fn a_snapshot_disagreeing_with_the_spec_is_stale_never_dispatched() {
    let root = tmp_root("stale");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let source = source_snapshot(5, "rev-5", "digest-5");
    // Retain a snapshot whose recorded content digest does not
    // recompute from its title/body — the spec-bound identity resolves
    // the path, but the body fails the freshness check.
    let lying = IssueSnapshotBody::new(
        WireIssue {
            host: "fixture".into(),
            repository: "repo".into(),
            issue: "issue-5".into(),
        },
        "rev-5",
        "title",
        "body",
        "digest-5",
    );
    BodyStore::new(state_root.to_path_buf())
        .retain_at(
            &store,
            CAS_CATEGORY,
            &lying.retained_path(),
            &lying.canonical_bytes(),
            NOW,
            None,
        )
        .unwrap();
    let (w, _e, rid) = admit(&store, "v2-stale", vec![source]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, "request.snapshot_stale");
    assert!(invocation_for(&store, &rid).is_none());
    assert!(!pending_ids(&store).contains(&rid));
}

#[test]
fn a_corrupt_snapshot_file_is_body_corrupt_never_partial_input() {
    let root = tmp_root("corrupt");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (source, snapshot) = retained_issue_source(&store, &state_root, 6, "rev-6", "t", "b");
    // Tamper with the retained bytes behind the catalogue's back: the
    // row still says `present`, the file no longer recomputes.
    let file = state_root.join(snapshot.retained_path());
    std::fs::write(&file, b"tampered").unwrap();
    let (w, _e, rid) = admit(&store, "v2-corrupt", vec![source]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, "request.body_corrupt");
    assert!(invocation_for(&store, &rid).is_none());
    assert!(!pending_ids(&store).contains(&rid));
}

#[test]
fn an_oversized_snapshot_body_refuses_dispatch() {
    let root = tmp_root("oversize");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    // One input body past the 8 MiB per-body bound.
    let huge = "x".repeat(8 * 1024 * 1024 + 1);
    let (source, _snap) = retained_issue_source(&store, &state_root, 8, "rev-8", "big", &huge);
    let (w, _e, rid) = admit(&store, "v2-oversize", vec![source]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, "request.body_oversize");
    assert!(invocation_for(&store, &rid).is_none());
    assert!(!pending_ids(&store).contains(&rid));
}

/// Spec input the closed-envelope validation refuses — here a
/// `verification_argv` count past `max_verification_commands` — is a
/// typed `request.invalid` dispatch refusal recorded against the
/// request, never a build fault that leaves the request pending and
/// wedges every later consume pass.
#[test]
fn a_request_failing_envelope_validation_is_a_typed_refusal_never_a_wedge() {
    let root = tmp_root("invalid");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    // The profile bounds verification commands at 4 — five argv
    // entries make the built body fail `WorkerRequestV2` validation.
    let argv: Vec<Vec<String>> = (0..5).map(|i| vec!["true".into(), i.to_string()]).collect();
    let (w, _e, rid) = admit_ex(&store, "v2-invalid", vec![], argv, vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, "request.invalid");
    assert!(invocation_for(&store, &rid).is_none());
    assert!(!pending_ids(&store).contains(&rid));
}

#[test]
fn fix_dispatch_binds_the_acknowledged_predecessor_and_failed_evidence() {
    let root = tmp_root("fix");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-fix", vec![]);
    // The producing writer finished and its artifact was acknowledged;
    // one failed verification result is the fix's durable evidence.
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let lo = layout(&root);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    failed_verification(&store, &artifact_id, &produced);
    publish_predecessor(&lo, &src, &artifact_id, &produced);
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::Fix,
        serde_json::json!({}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let wire = WorkerRequestV2::parse(&request_body(&store, &rid1).canonical_body).unwrap();
    assert_eq!(wire.role, InvocationRole::Fix);
    let TaskBody::Fix {
        predecessor,
        origin,
        ..
    } = &wire.task
    else {
        panic!("expected fix task: {:?}", wire.task)
    };
    assert_eq!(predecessor.artifact_id, artifact_id);
    assert_eq!(predecessor.produced, produced);
    let FixOrigin::Prepublication { failed_evidence } = origin.as_ref() else {
        panic!("expected prepublication origin: {origin:?}")
    };
    assert_eq!(failed_evidence.len(), 1);
    assert_eq!(failed_evidence[0].kind, "verification");
    assert_eq!(wire.base.object, base, "the fix pins the recorded base");

    let invocation = invocation_for(&store, &rid1).expect("fix invocation");
    let input = invocation_io_root(&root.join("ws"))
        .join(&invocation.id.0)
        .join("input");
    assert!(
        input.join("evidence-0.json").is_file(),
        "the failed-evidence body is materialized read-only"
    );
    assert_eq!(
        std::fs::metadata(input.join("evidence-0.json"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o444
    );

    for _ in 0..100 {
        sup.run_once(&store, NOW).unwrap();
        if invocation_state(&store, &rid1) == Some(InvocationState::Done) {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        invocation_state(&store, &rid1),
        Some(InvocationState::Done),
        "the fix worker resolves Done"
    );
}

#[test]
fn conflict_repair_dispatch_binds_the_reported_pair() {
    let root = tmp_root("conflict-origin");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-conflict-origin", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let lo = layout(&root);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&lo, &src, &artifact_id, &produced);
    let target_revision = "1".repeat(40);
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::Fix,
        serde_json::json!({
            "kind": "conflict_repair",
            "schema_version": 1,
            "episode_id": "ep-conflict",
            "repository": repo(),
            "change_request": "change-1",
            "source_revision": CommitRevision::new(repo(), produced.clone()).unwrap(),
            "target_revision": CommitRevision::new(repo(), target_revision.clone()).unwrap(),
            "head": CommitRevision::new(repo(), produced.clone()).unwrap(),
            "base": CommitRevision::new(repo(), target_revision.clone()).unwrap(),
            "conflicting_paths": ["src/a.rs"],
        }),
    );

    // A conflict origin needs neither a review judgment nor failed
    // evidence: the exact pair is the durable repair basis.
    sup.consume_requests(&store, NOW).unwrap();

    let wire = WorkerRequestV2::parse(&request_body(&store, &rid1).canonical_body).unwrap();
    let TaskBody::Fix { origin, .. } = &wire.task else {
        panic!("expected fix task: {:?}", wire.task)
    };
    let FixOrigin::Conflict {
        change,
        source_revision,
        target_revision: target,
        paths,
    } = origin.as_ref()
    else {
        panic!("expected conflict origin: {origin:?}")
    };
    assert_eq!(change, "change-1");
    assert_eq!(source_revision, &produced);
    assert_eq!(target, &"1".repeat(40));
    assert_eq!(paths, &["src/a.rs"]);
    assert!(
        invocation_for(&store, &rid1).is_some(),
        "the conflict repair dispatches instead of refusing evidence_missing"
    );
}

/// #848: a conflict-repair launch whose source mirror lacks the bound
/// target refreshes from the mirror's origin once and launches without
/// operator fetch + resume.
#[test]
fn a_conflict_repair_launches_after_refreshing_a_stale_source_mirror() {
    let root = tmp_root("v2-conflict-target-refresh");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let origin = root.join("origin");
    git(
        &root,
        &[
            "clone",
            "--no-hardlinks",
            src.to_str().unwrap(),
            origin.to_str().unwrap(),
        ],
    );
    git(&origin, &["config", "user.email", "t@t"]);
    git(&origin, &["config", "user.name", "t"]);
    std::fs::write(origin.join("target.txt"), "target").unwrap();
    git(&origin, &["add", "."]);
    git(&origin, &["commit", "-m", "post-merge target"]);
    let target = git(&origin, &["rev-parse", "HEAD"]);
    git(&src, &["remote", "add", "origin", origin.to_str().unwrap()]);
    let present = std::process::Command::new("git")
        .arg("-C")
        .arg(&src)
        .args(["cat-file", "-t", &target])
        .output()
        .map(|out| out.status.success())
        .unwrap_or(false);
    assert!(!present, "fixture: target must be absent from the mirror");

    let (w, e, rid0) = admit(&store, "v2-conflict-target-refresh", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let lo = layout(&root);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&lo, &src, &artifact_id, &produced);
    let rid1 = format!("{}:inv:1", e.0);
    insert_conflict_request(&store, &w, &e, &rid1, &produced, &target);

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = launch_refusals(&store, &w);
    assert!(refusals.is_empty(), "launch is not refused: {refusals:?}");
    let invocation = invocation_for(&store, &rid1).expect("invocation recorded");
    assert_ne!(
        invocation.state,
        InvocationState::Abandoned,
        "the refreshed launch proceeds past preparation"
    );
    let ws = sup.workspace_of(&w);
    assert_eq!(
        git(&ws, &["cat-file", "-t", &target]),
        "commit",
        "the launched workspace carries the refreshed conflict target"
    );
}

/// #848 / #867: when the stale mirror's refresh cannot bring the
/// bound conflict target in, the fail-closed path is preserved — the
/// launch is refused with the bounded refresh-stage diagnostic, no
/// workspace is created, and the LaunchRefused fact still parks the
/// Execution in the operator `paused_judgment` repair pause.
#[test]
fn a_conflict_repair_with_an_unrefreshable_target_pauses_with_the_existing_refusal() {
    let root = tmp_root("v2-conflict-target-missing");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-conflict-target-missing", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let lo = layout(&root);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&lo, &src, &artifact_id, &produced);
    // A configured origin whose path does not exist: the bounded
    // refresh attempts and fails, leaving the refusal unchanged.
    let missing_origin = root.join("no-such-origin");
    git(
        &src,
        &["remote", "add", "origin", missing_origin.to_str().unwrap()],
    );
    let target_revision = "1".repeat(40);
    let rid1 = format!("{}:inv:1", e.0);
    insert_conflict_request(&store, &w, &e, &rid1, &produced, &target_revision);

    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid1).expect("invocation recorded");
    assert_eq!(invocation.state, InvocationState::Abandoned);
    let refusals = launch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        refusals[0].starts_with(
            "workspace preparation refused: missing base: conflict target is not present in the source; \
             refresh failed at fetch_refs: exit "
        ),
        "the refusal names the refresh stage and git exit: {}",
        refusals[0]
    );
    assert!(
        refusals[0].contains("does not appear to be a git repository"),
        "the refusal carries a bounded git error excerpt: {}",
        refusals[0]
    );
    assert!(
        !sup.workspace_of(&w).exists(),
        "a refused preparation creates no workspace"
    );

    let launch_fact = store
        .transact(|tx| tx.observations_for_work(&w))
        .unwrap()
        .into_iter()
        .find(|o| matches!(o.fact, ObservationFact::LaunchRefused { .. }))
        .expect("LaunchRefused observation recorded");
    handle_observation(&store, &config(), &launch_fact, NOW).unwrap();
    let paused = execution(&store, &e);
    assert_eq!(paused.state, ExecutionState::Paused);
    assert_eq!(
        paused.pause_reason.as_deref(),
        Some("repair: launch refused before spawn")
    );
}

/// #867/#869: a Coding base absent from the stale mirror but present on
/// its configured origin is refreshed at request build by
/// `resolve_coding_base` (the target-ref refresh must verify and freeze
/// the SHA) and the launch prepares end to end against the local origin
/// fixture. The workspace::prepare missing-object refresh path itself is
/// covered by the direct/conflict-repair preparation regressions.
#[test]
fn issue_867_missing_coding_base_is_refreshed_from_origin_end_to_end() {
    let root = tmp_root("v2-coding-base-refresh");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (origin, base) = local_origin_with_base(&root);
    let src = root.join("mirror");
    git(
        &root,
        &[
            "clone",
            "--no-hardlinks",
            origin.to_str().unwrap(),
            src.to_str().unwrap(),
        ],
    );
    // Keep the mirror's target ref but remove its object store:
    // request-build base resolution must refresh the commit from origin
    // before freezing the body.
    let objects = src.join(".git").join("objects");
    std::fs::remove_dir_all(&objects).unwrap();
    std::fs::create_dir_all(&objects).unwrap();
    assert!(!has_object(&src, &base), "fixture: base absent from mirror");

    let (_w, _e, _rid) = admit(&store, "v2-coding-base-refresh", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    sup.consume_requests(&store, NOW).unwrap();

    let refusals = launch_refusals(&store, &_w);
    assert!(refusals.is_empty(), "refresh succeeds: {refusals:?}");
    let ws = sup.workspace_of(&_w);
    assert_eq!(
        git(&ws, &["rev-parse", "HEAD"]),
        base,
        "the prepared workspace pins the refreshed base"
    );
    assert!(has_object(&src, &base), "the mirror refreshed the base");
}

/// An already-expired Coding request refuses at the deadline check
/// before any target-ref fetch or mirror `HEAD` mutation: even with an
/// origin that would advance the target, the mirror stays untouched and
/// the deterministic `request.invalid` deadline refusal is recorded.
#[test]
fn a_deadline_elapsed_coding_dispatch_refuses_before_refresh_or_head_mutation() {
    let root = tmp_root("deadline-before-refresh");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (_origin, mirror, base, newer) = advanced_origin_and_mirror(&root);
    let (_w, e, rid) = admit(&store, "v2-deadline-before-refresh", vec![]);
    store
        .transact(|tx| {
            let mut exec = tx.execution(&e)?.expect("execution");
            exec.started_unix_seconds = Some(NOW);
            exec.budget.runtime_limit_seconds = 1;
            tx.apply(&Effect::UpdateExecution {
                execution: exec,
                expected_state: ExecutionState::Ready,
            })?;
            Ok(())
        })
        .unwrap();
    let request = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.request_id == rid)
        .expect("request pending");

    let err = build_request_body(
        &store,
        &dispatch_profile(&state_root, &mirror),
        &request,
        "inv-deadline-before-refresh",
        NOW + 2,
    )
    .expect_err("expired request must refuse at the deadline check");
    assert!(
        matches!(&err, BuildError::Refusal(DispatchRefusal::RequestInvalid { detail })
            if detail == "request deadline has already elapsed"),
        "{err:?}"
    );
    assert_eq!(
        git(&mirror, &["rev-parse", "HEAD"]),
        base,
        "the expired request must not mutate the mirror HEAD"
    );
    assert_eq!(
        git_ref(&mirror, "refs/remotes/origin/main").as_deref(),
        Some(base.as_str()),
        "the expired request must not fetch the advanced target"
    );
    assert_eq!(
        git_ref(&_origin, "refs/heads/main").as_deref(),
        Some(newer.as_str()),
        "fixture origin target advanced"
    );
}

/// A request whose closed envelope fails validation refuses as
/// `request.invalid` before base resolution, so it never fetches the
/// target ref or mutates the mirror `HEAD` first.
#[test]
fn an_invalid_coding_request_refuses_before_refresh_or_head_mutation() {
    let root = tmp_root("invalid-before-refresh");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (_origin, mirror, base, _newer) = advanced_origin_and_mirror(&root);
    let argv: Vec<Vec<String>> = (0..5).map(|i| vec!["true".into(), i.to_string()]).collect();
    let (_w, _e, rid) = admit_ex(&store, "v2-invalid-before-refresh", vec![], argv, vec![]);
    let request = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.request_id == rid)
        .expect("request pending");

    let err = build_request_body(
        &store,
        &dispatch_profile(&state_root, &mirror),
        &request,
        "inv-invalid-before-refresh",
        NOW,
    )
    .expect_err("invalid request must refuse at envelope validation");
    assert!(
        matches!(&err, BuildError::Refusal(DispatchRefusal::RequestInvalid { detail })
            if detail.starts_with("built request failed validation")),
        "{err:?}"
    );
    assert_eq!(
        git(&mirror, &["rev-parse", "HEAD"]),
        base,
        "the invalid request must not mutate the mirror HEAD"
    );
    assert_eq!(
        git_ref(&mirror, "refs/remotes/origin/main").as_deref(),
        Some(base.as_str()),
        "the invalid request must not fetch the advanced target"
    );
    // Envelope invalidity also wins over source availability, proving the
    // preflight runs before the source probe/resolution (and before any
    // adopted-artifact mint/source manifest read).
    let mut missing_source_dispatch = dispatch_profile(&state_root, &mirror);
    missing_source_dispatch.sources[0].path = root.join("no-such-source");
    let err = build_request_body(
        &store,
        &missing_source_dispatch,
        &request,
        "inv-invalid-before-source-probe",
        NOW,
    )
    .expect_err("invalid request must refuse before source availability");
    assert!(
        matches!(&err, BuildError::Refusal(DispatchRefusal::RequestInvalid { detail })
            if detail.starts_with("built request failed validation")),
        "{err:?}"
    );
}

/// A configured-but-unusable origin (an empty URL or a fetch-only
/// remote with no URL) fails closed `request.base_unavailable` instead
/// of reading as "no origin" and resolving the stale local remote ref.
#[test]
fn a_configured_unusable_origin_refuses_instead_of_resolving_the_stale_local_ref() {
    let root = tmp_root("unusable-origin");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (_origin, mirror, base, _newer) = advanced_origin_and_mirror(&root);
    let (_w, _e, rid) = admit(&store, "v2-unusable-origin", vec![]);
    let request = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.request_id == rid)
        .expect("request pending");
    let dispatch = dispatch_profile(&state_root, &mirror);

    git(&mirror, &["config", "remote.origin.url", ""]);
    let err = build_request_body(
        &store,
        &dispatch,
        &request,
        "inv-unusable-origin-empty",
        NOW,
    )
    .expect_err("empty configured origin URL must refuse");
    assert!(
        matches!(&err, BuildError::Refusal(DispatchRefusal::BaseUnavailable { detail })
            if detail == "source origin probe failed"),
        "{err:?}"
    );
    assert_eq!(
        git(&mirror, &["rev-parse", "HEAD"]),
        base,
        "refused unusable origin must not resolve/mutate the mirror HEAD"
    );

    git(&mirror, &["config", "--unset", "remote.origin.url"]);
    let err = build_request_body(
        &store,
        &dispatch,
        &request,
        "inv-unusable-origin-no-url",
        NOW,
    )
    .expect_err("fetch-only configured origin must refuse");
    assert!(
        matches!(&err, BuildError::Refusal(DispatchRefusal::BaseUnavailable { detail })
            if detail == "source origin probe failed"),
        "{err:?}"
    );
    assert_eq!(
        git(&mirror, &["rev-parse", "HEAD"]),
        base,
        "refused unusable origin must not resolve/mutate the mirror HEAD"
    );
}

/// #867 + #869: a Coding target-ref refresh failure is a durable
/// bounded `request.base_unavailable` dispatch refusal naming the
/// refresh stage and a redacted git error excerpt, without creating an
/// Invocation/workspace or echoing the mirror's secret-shaped origin
/// path.
#[test]
fn issue_867_coding_target_refresh_failure_is_a_durable_dispatch_refusal() {
    let root = tmp_root("v2-refresh-diag");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (origin, base) = local_origin_with_base(&root);
    let src = root.join("mirror");
    git(
        &root,
        &[
            "clone",
            "--no-hardlinks",
            origin.to_str().unwrap(),
            src.to_str().unwrap(),
        ],
    );
    let objects = src.join(".git").join("objects");
    std::fs::remove_dir_all(&objects).unwrap();
    std::fs::create_dir_all(&objects).unwrap();
    let secret_origin = "file:///nonexistent/secret-token-origin";
    git(&src, &["remote", "set-url", "origin", secret_origin]);

    let (w, _e, rid) = admit(&store, "v2-refresh-diag", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, "request.base_unavailable", "{refusals:?}");
    assert!(
        refusals[0]
            .1
            .starts_with("source target ref refresh failed: fetch_refs: exit "),
        "durable refusal names the stage and git exit: {}",
        refusals[0].1
    );
    assert!(
        refusals[0]
            .1
            .contains("does not appear to be a git repository"),
        "durable refusal carries the bounded redacted git excerpt: {}",
        refusals[0].1
    );
    assert!(
        !refusals[0].1.contains("secret-token-origin"),
        "the durable refusal never echoes the origin URL/path: {}",
        refusals[0].1
    );
    assert!(
        refusals[0].1.len() < 700,
        "the durable refusal stays bounded: {} bytes",
        refusals[0].1.len()
    );
    assert!(invocation_for(&store, &rid).is_none(), "no invocation runs");
    assert!(
        !sup.workspace_of(&w).exists(),
        "a refused Coding dispatch creates no workspace"
    );
    assert!(
        !has_object(&src, &base),
        "a failed refresh leaves the mirror without the base"
    );
}

/// #867: workspace-preparation refusal keeps invocations_used charged
/// intentionally (request ids derive from it and must never repeat)
/// while the refused attempt's role re-arms for a resumed dispatch.
#[test]
fn issue_867_workspace_preparation_refusal_keeps_the_attempt_charged_intentionally() {
    let root = tmp_root("v2-refresh-charge");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-refresh-charge", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let lo = layout(&root);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&lo, &src, &artifact_id, &produced);
    git(
        &src,
        &[
            "remote",
            "add",
            "origin",
            root.join("no-such-origin").to_str().unwrap(),
        ],
    );
    let target_revision = "1".repeat(40);
    let rid1 = format!("{}:inv:1", e.0);
    insert_conflict_request(&store, &w, &e, &rid1, &produced, &target_revision);
    let before = execution(&store, &e);
    let charged_before = before.invocations_used;
    sup.consume_requests(&store, NOW).unwrap();

    let fact = store
        .transact(|tx| tx.observations_for_work(&w))
        .unwrap()
        .into_iter()
        .find(|o| matches!(o.fact, ObservationFact::LaunchRefused { .. }))
        .expect("LaunchRefused durable observation");
    handle_observation(&store, &config(), &fact, NOW).unwrap();
    let after = execution(&store, &e);
    assert_eq!(after.state, ExecutionState::Paused);
    assert_eq!(
        after.invocations_used, charged_before,
        "the charged request attempt stays counted (intentional #867)"
    );
    assert_eq!(
        after.next_role,
        Some(InvocationRole::Fix),
        "the refused attempt's role re-arms for resume"
    );
}

fn local_origin_with_base(root: &Path) -> (PathBuf, String) {
    let origin = root.join("origin");
    std::fs::create_dir_all(&origin).unwrap();
    git(&origin, &["init", "-b", "main"]);
    git(&origin, &["config", "user.email", "t@t"]);
    git(&origin, &["config", "user.name", "t"]);
    std::fs::write(origin.join("base.txt"), "base").unwrap();
    git(&origin, &["add", "."]);
    git(&origin, &["commit", "-m", "origin base"]);
    let base = git(&origin, &["rev-parse", "HEAD"]);
    (origin, base)
}

fn has_object(dir: &Path, object: &str) -> bool {
    std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["cat-file", "-e", object])
        .output()
        .map(|out| out.status.success())
        .unwrap_or(false)
}

fn insert_conflict_request(
    store: &SqliteStore,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    request_id: &str,
    head: &str,
    base: &str,
) {
    insert_request(
        store,
        work_id,
        execution_id,
        request_id,
        InvocationRole::Fix,
        serde_json::json!({
            "kind": "conflict_repair",
            "schema_version": 1,
            "episode_id": "ep-conflict",
            "repository": repo(),
            "change_request": "change-1",
            "source_revision": CommitRevision::new(repo(), head.to_string()).unwrap(),
            "target_revision": CommitRevision::new(repo(), base.to_string()).unwrap(),
            "head": CommitRevision::new(repo(), head.to_string()).unwrap(),
            "base": CommitRevision::new(repo(), base.to_string()).unwrap(),
            "conflicting_paths": ["src/a.rs"],
        }),
    );
}

#[test]
fn a_conflict_source_head_the_workspace_does_not_contain_is_head_stale() {
    let root = tmp_root("conflict-moved-head");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-conflict-moved-head", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    // A source head that is not the produced commit the workspace pins
    // names code the mounted workspace does not contain.
    let moved = "a".repeat(40);
    let target_revision = "1".repeat(40);
    let rid1 = format!("{}:inv:1", e.0);
    insert_conflict_request(&store, &w, &e, &rid1, &moved, &target_revision);

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, "request.head_stale", "{refusals:?}");
    assert!(invocation_for(&store, &rid1).is_none());
    assert!(!pending_ids(&store).contains(&rid1));
}

#[test]
fn a_conflict_pair_without_exact_commit_ids_is_head_stale() {
    let root = tmp_root("conflict-nonhex");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-conflict-nonhex", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    // The source head matches the workspace, but the target revision is
    // not an exact commit id: the pair cannot bind a repair.
    let rid1 = format!("{}:inv:1", e.0);
    insert_conflict_request(&store, &w, &e, &rid1, &produced, "not-a-commit");

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, "request.head_stale", "{refusals:?}");
    assert!(invocation_for(&store, &rid1).is_none());
    assert!(!pending_ids(&store).contains(&rid1));
}

/// #869: a Coding dispatch resolves the base from the target ref
/// (`refs/remotes/origin/<target>`) after a bounded refresh — never
/// the mirror's mutable detached `HEAD`. The resolved SHA is frozen
/// into the request body and the workspace, and the mirror HEAD is
/// advanced to it.
#[test]
fn a_coding_dispatch_resolves_the_target_ref_not_a_stale_detached_mirror_head() {
    let root = tmp_root("coding-target-detached");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (origin, mirror, stale) = origin_and_mirror(&root);
    git(&mirror, &["checkout", "--detach", &stale]);
    assert_eq!(git(&mirror, &["rev-parse", "HEAD"]), stale);
    let target = commit_file(&origin, "fresh.txt", "fresh target", "fresh target");
    assert_ne!(stale, target);

    let (w, _e, rid) = admit(&store, "v2-coding-target-detached", vec![]);
    let sup = supervisor_v2(&root, &state_root, &mirror, "clean-exit", true);
    sup.consume_requests(&store, NOW).unwrap();

    let wire = WorkerRequestV2::parse(&request_body(&store, &rid).canonical_body).unwrap();
    assert_eq!(
        wire.base.object, target,
        "the base is the refreshed target commit, not the stale detached HEAD"
    );
    assert_eq!(
        git(&mirror, &["rev-parse", "HEAD"]),
        target,
        "the mirror HEAD advances to the resolved target"
    );
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert_ne!(
        invocation.state,
        InvocationState::Abandoned,
        "the launch is not refused: {:?}",
        launch_refusals(&store, &w)
    );
    let ws = sup.workspace_of(&w);
    assert_eq!(git(&ws, &["rev-parse", "HEAD"]), target);
    assert_eq!(git(&ws, &["rev-parse", "refs/heads/taisan-base"]), target);
    assert!(
        ws.join("fresh.txt").is_file(),
        "the fresh target tree is checked out"
    );
    assert!(ws.join("INVARIANTS.md").is_file());
}

/// #869: a mirror with no cached remote-tracking refs resolves the
/// target after the refresh creates `refs/remotes/origin/<target>`.
#[test]
fn a_coding_dispatch_resolves_a_freshly_fetched_remote_ref() {
    let root = tmp_root("coding-target-fresh-ref");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let origin = root.join("origin");
    std::fs::create_dir_all(&origin).unwrap();
    git(&origin, &["init", "-b", "main"]);
    git(&origin, &["config", "user.email", "t@t"]);
    git(&origin, &["config", "user.name", "t"]);
    let _base = commit_file(&origin, "INVARIANTS.md", "canonical invariants\n", "base");
    let target = commit_file(&origin, "fresh.txt", "fresh target", "fresh target");

    let mirror = root.join("mirror");
    std::fs::create_dir_all(&mirror).unwrap();
    git(&mirror, &["init", "-b", "local"]);
    git(&mirror, &["config", "user.email", "t@t"]);
    git(&mirror, &["config", "user.name", "t"]);
    let stale = commit_file(&mirror, "stale.txt", "stale local", "stale local");
    git(
        &mirror,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    assert_eq!(
        git_ref(&mirror, "refs/remotes/origin/main"),
        None,
        "fixture: the mirror has never fetched a remote ref"
    );
    assert!(!has_commit(&mirror, &target));

    let (w, _e, rid) = admit(&store, "v2-coding-target-fresh", vec![]);
    let sup = supervisor_v2(&root, &state_root, &mirror, "clean-exit", true);
    sup.consume_requests(&store, NOW).unwrap();

    let wire = WorkerRequestV2::parse(&request_body(&store, &rid).canonical_body).unwrap();
    assert_eq!(
        wire.base.object, target,
        "the freshly fetched target is the base"
    );
    assert_eq!(
        git_ref(&mirror, "refs/remotes/origin/main"),
        Some(target.clone()),
        "the refresh created the remote-tracking ref"
    );
    assert_eq!(git(&mirror, &["rev-parse", "HEAD"]), target);
    assert_ne!(stale, target);
    let ws = sup.workspace_of(&w);
    assert_eq!(git(&ws, &["rev-parse", "refs/heads/taisan-base"]), target);
    assert!(ws.join("fresh.txt").is_file());
}

/// #869: a failed target refresh refuses with a bounded diagnostic
/// instead of silently falling back to the stale mirror HEAD or its
/// cached remote ref.
#[test]
fn a_coding_dispatch_with_a_failing_refresh_refuses_instead_of_using_the_stale_head() {
    let root = tmp_root("coding-target-fetch-fail");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (_origin, mirror, stale) = origin_and_mirror(&root);
    git(&mirror, &["checkout", "--detach", &stale]);
    let missing_origin = "file:///nonexistent/secret-token-origin";
    git(&mirror, &["remote", "set-url", "origin", missing_origin]);

    let (w, e, rid) = admit(&store, "v2-coding-target-fetch-fail", vec![]);
    let sup = supervisor_v2(&root, &state_root, &mirror, "clean-exit", true);
    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, "request.base_unavailable", "{refusals:?}");
    assert!(
        refusals[0].1.contains("source target ref refresh failed"),
        "the refusal names the failed refresh: {}",
        refusals[0].1
    );
    assert!(
        refusals[0].1.len() < 700,
        "the diagnostic stays bounded: {}",
        refusals[0].1
    );
    assert!(
        !refusals[0].1.contains("secret-token-origin"),
        "the refusal never echoes the mirror's remote URL: {}",
        refusals[0].1
    );
    assert!(invocation_for(&store, &rid).is_none(), "no invocation runs");
    assert!(
        store
            .transact(|tx| tx.worker_request_body(&rid))
            .unwrap()
            .is_none(),
        "no request body freezes the stale head"
    );
    assert!(
        !sup.workspace_of(&w).exists(),
        "a refused dispatch creates no workspace"
    );
    assert_eq!(
        git(&mirror, &["rev-parse", "HEAD"]),
        stale,
        "the mirror stays at the unadvanced stale head"
    );
    assert_eq!(
        git_ref(&mirror, "refs/remotes/origin/main"),
        Some(stale),
        "the cached old ref is not silently selected"
    );
    assert_eq!(execution(&store, &e).state, ExecutionState::Paused);
}

/// #869: target movement pins each new Work at the SHA resolved during
/// its own refresh while an existing Work's frozen base and workspace
/// stay untouched.
#[test]
fn a_target_move_resolves_a_new_work_without_rewriting_an_existing_works() {
    let root = tmp_root("coding-target-move");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(2).unwrap();
    let (origin, mirror, old_base) = origin_and_mirror(&root);

    let (w1, _e1, rid1) = admit(&store, "v2-coding-target-move-1", vec![]);
    let sup = supervisor_v2(&root, &state_root, &mirror, "clean-exit", true);
    sup.consume_requests(&store, NOW).unwrap();
    let first_body = request_body(&store, &rid1);
    let first = WorkerRequestV2::parse(&first_body.canonical_body).unwrap();
    assert_eq!(first.base.object, old_base);
    let ws1 = sup.workspace_of(&w1);
    assert_eq!(
        git(&ws1, &["rev-parse", "refs/heads/taisan-base"]),
        old_base
    );

    let moved = commit_file(&origin, "moved.txt", "moved target", "moved target");
    assert_ne!(old_base, moved);
    let (w2, _e2, rid2) = admit(&store, "v2-coding-target-move-2", vec![]);
    sup.consume_requests(&store, NOW + 1).unwrap();

    let second = WorkerRequestV2::parse(&request_body(&store, &rid2).canonical_body).unwrap();
    assert_eq!(
        second.base.object, moved,
        "the new Work pins the moved target SHA"
    );
    let ws2 = sup.workspace_of(&w2);
    assert_eq!(git(&ws2, &["rev-parse", "refs/heads/taisan-base"]), moved);
    assert!(ws2.join("moved.txt").is_file());
    assert_eq!(git(&mirror, &["rev-parse", "HEAD"]), moved);

    let replayed_first = request_body(&store, &rid1);
    assert_eq!(
        replayed_first.canonical_body, first_body.canonical_body,
        "the existing Work's recorded base is not rewritten by the target move"
    );
    assert_eq!(
        WorkerRequestV2::parse(&replayed_first.canonical_body)
            .unwrap()
            .base
            .object,
        old_base
    );
    assert_eq!(
        git(&ws1, &["rev-parse", "refs/heads/taisan-base"]),
        old_base
    );
    assert_eq!(git(&ws1, &["rev-parse", "HEAD"]), old_base);
    assert!(
        !ws1.join("moved.txt").exists(),
        "the existing workspace keeps its fixed old-base tree"
    );
}

/// #869: a restart replays the recorded immutable base without
/// re-resolving it, and a Work dispatched after the restart refreshes
/// and pins the moved target.
#[test]
fn a_restart_preserves_the_recorded_base_and_resolves_the_next_work_fresh() {
    let root = tmp_root("coding-target-restart");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let db = root.join("store.db");
    let (origin, mirror, stale) = origin_and_mirror(&root);

    let (rid1, first_body, first_ws) = {
        let store = SqliteStore::open(&db, 2).unwrap();
        let (w, _e, rid) = admit(&store, "v2-coding-target-restart-1", vec![]);
        let sup = supervisor_v2(&root, &state_root, &mirror, "clean-exit", true);
        sup.consume_requests(&store, NOW).unwrap();
        let body = request_body(&store, &rid);
        let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
        assert_eq!(wire.base.object, stale);
        let ws = sup.workspace_of(&w);
        assert_eq!(git(&ws, &["rev-parse", "refs/heads/taisan-base"]), stale);
        let _ = w;
        (rid, body, ws)
    };

    let moved = commit_file(&origin, "after-restart.txt", "moved", "moved while stopped");
    let store = SqliteStore::open(&db, 2).unwrap();
    let sup = supervisor_v2(&root, &state_root, &mirror, "clean-exit", true);

    let replayed = request_body(&store, &rid1);
    assert_eq!(
        replayed.canonical_body, first_body.canonical_body,
        "restart replays the recorded immutable body"
    );
    assert_eq!(
        git(&first_ws, &["rev-parse", "refs/heads/taisan-base"]),
        stale
    );
    assert_eq!(
        git(&mirror, &["rev-parse", "HEAD"]),
        stale,
        "restart alone does not re-resolve an already recorded base"
    );

    let (w2, _e2, rid2) = admit(&store, "v2-coding-target-restart-2", vec![]);
    sup.consume_requests(&store, NOW + 1).unwrap();
    let second = WorkerRequestV2::parse(&request_body(&store, &rid2).canonical_body).unwrap();
    assert_eq!(
        second.base.object, moved,
        "the post-restart Work resolves the moved target"
    );
    let ws2 = sup.workspace_of(&w2);
    assert_eq!(git(&ws2, &["rev-parse", "refs/heads/taisan-base"]), moved);
    assert!(ws2.join("after-restart.txt").is_file());
    assert_eq!(git(&mirror, &["rev-parse", "HEAD"]), moved);
    assert_eq!(
        git(&first_ws, &["rev-parse", "refs/heads/taisan-base"]),
        stale
    );
    assert_eq!(
        git(&first_ws, &["rev-parse", "HEAD"]),
        stale,
        "the existing Work's fixed base survives the target move and restart"
    );
    assert_eq!(
        request_body(&store, &rid1).canonical_body,
        first_body.canonical_body
    );
}

/// #869 shadow finding: retrying or re-admitting an existing Work's
/// Coding request after the target moved must reuse the base frozen at
/// the Work's first Coding dispatch — never re-resolve the moved target
/// and contradict the live `ws-<work>` receipt, which would wedge the
/// retry in `WorkspaceConflict`.
#[test]
fn a_retried_coding_request_reuses_the_existing_works_frozen_base() {
    let root = tmp_root("coding-existing-work-retry-base");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (origin, mirror, old_base) = origin_and_mirror(&root);
    let (w, e, rid1) = admit(&store, "v2-coding-existing-work-retry", vec![]);
    let sup = supervisor_v2(&root, &state_root, &mirror, "exit-no-artifact", true);
    sup.consume_requests(&store, NOW).unwrap();
    let first = WorkerRequestV2::parse(&request_body(&store, &rid1).canonical_body).unwrap();
    assert_eq!(first.base.object, old_base);
    drive_to_done(&sup, &store, &rid1);
    for _ in 0..40 {
        sup.run_once(&store, NOW).unwrap();
        sweep(&store, &config(), NOW).unwrap();
        if execution(&store, &e).state == ExecutionState::Failed {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        execution(&store, &e).state,
        ExecutionState::Failed,
        "bounded artifact recovery fails the first Coding Execution"
    );

    let moved = commit_file(&origin, "moved.txt", "moved target", "moved target");
    assert_ne!(old_base, moved);

    let version = store.transact(|tx| tx.work(&w)).unwrap().unwrap().version;
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "v2-coding-existing-work-retry-1".into(),
            body: CommandBody::Retry {
                work_id: w.clone(),
                expected_work_version: version,
                expected_execution_id: e.clone(),
            },
        },
        NOW,
    )
    .unwrap();
    let e2 = match d {
        CommandDecision::Accepted {
            effect: CommandEffect::ExecutionCreated { execution_id },
            ..
        } => execution_id,
        other => panic!("retry rejected: {other:?}"),
    };
    assert!(
        store
            .transact(|tx| admit_queued(tx, &config(), &e2, NOW))
            .unwrap()
            .is_some(),
        "the retry successor admits"
    );
    let rid2 = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.execution_id == e2)
        .expect("the retry minted a Coding request")
        .request_id;
    sup.consume_requests(&store, NOW + 1).unwrap();

    let second = WorkerRequestV2::parse(&request_body(&store, &rid2).canonical_body).unwrap();
    assert_eq!(
        second.base.object, old_base,
        "the retry reuses the existing Work's frozen base instead of pinning the moved target"
    );
    assert_eq!(second.base.object, first.base.object);
    assert!(
        launch_refusals(&store, &w).is_empty(),
        "the retry is not refused by the existing workspace pin: {:?}",
        launch_refusals(&store, &w)
    );
    let invocation = invocation_for(&store, &rid2).expect("the retry invocation recorded");
    assert_ne!(
        invocation.state,
        InvocationState::Abandoned,
        "workspace preparation accepts the reused pin: {:?}",
        launch_refusals(&store, &w)
    );
    let ws = sup.workspace_of(&w);
    assert_eq!(git(&ws, &["rev-parse", "refs/heads/taisan-base"]), old_base);
    assert_eq!(
        git(&mirror, &["rev-parse", "HEAD"]),
        old_base,
        "the reused-base retry does not advance the mirror to the moved target"
    );
    assert_eq!(
        git_ref(&mirror, "refs/remotes/origin/main"),
        Some(old_base),
        "the reused-base retry does not re-resolve the moved target ref"
    );
}

/// Record a prior Coding Invocation together with its durable v2 body.
fn record_prior_coding_body(
    store: &SqliteStore,
    execution_id: &ExecutionId,
    request_id: &str,
    invocation_id: &str,
    body: WorkerRequestBody,
) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertWorkerRequestBody { body })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(invocation_id.into()),
                    request_id: request_id.into(),
                    execution_id: execution_id.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            Ok(())
        })
        .unwrap();
}

/// A Work's prior Coding bodies are read newest-first by explicit
/// execution ordinal and committed request order — never by storage
/// iteration accident — and a newer bodyless Coding Invocation over an
/// older v2 body faults instead of silently reusing or re-resolving.
#[test]
fn a_prior_coding_base_prefers_the_newest_body_and_faults_on_bodyless_shadowing() {
    let root = tmp_root("prior-coding-body-order");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, older_base, newer_base) = git_source(&root);
    let (w, e, _rid0) = admit(&store, "v2-prior-coding-order", vec![]);
    let dispatch = dispatch_profile(&state_root, &src);

    insert_request(
        &store,
        &w,
        &e,
        "req-old",
        InvocationRole::Coding,
        serde_json::json!({}),
    );
    let req_old = store
        .transact(|tx| tx.request("req-old"))
        .unwrap()
        .expect("req-old recorded");
    let body_old = build_request_body(&store, &dispatch, &req_old, "inv-old", NOW).unwrap();
    let wire_old = WorkerRequestV2::parse(&body_old.canonical_body).unwrap();
    assert_eq!(wire_old.base.object, newer_base);
    record_prior_coding_body(&store, &e, "req-old", "inv-old", body_old.clone());

    insert_request(
        &store,
        &w,
        &e,
        "req-new",
        InvocationRole::Coding,
        serde_json::json!({}),
    );
    // A divergent legacy-shaped body with a different base, recorded
    // after req-old: the newest body must win.
    let mut wire_new = WorkerRequestV2::parse(&body_old.canonical_body).unwrap();
    wire_new.request_id = "req-new".into();
    wire_new.invocation_id = "inv-new".into();
    wire_new.base.object = older_base.clone();
    wire_new.request_digest = wire_new.digest();
    let body_new = WorkerRequestBody {
        request_id: "req-new".into(),
        format_version: WORKER_REQUEST_V2_FORMAT.into(),
        canonical_body: wire_new.to_canonical_bytes(),
        body_digest: wire_new.digest(),
    };
    assert!(body_new.verifies());
    record_prior_coding_body(&store, &e, "req-new", "inv-new", body_new);

    insert_request(
        &store,
        &w,
        &e,
        "req-current",
        InvocationRole::Coding,
        serde_json::json!({}),
    );
    let req_current = store
        .transact(|tx| tx.request("req-current"))
        .unwrap()
        .expect("req-current recorded");
    let body_current =
        build_request_body(&store, &dispatch, &req_current, "inv-current", NOW).unwrap();
    let wire_current = WorkerRequestV2::parse(&body_current.canonical_body).unwrap();
    assert_eq!(
        wire_current.base.object, older_base,
        "the newest prior Coding body wins, not the oldest recorded or a fresh target resolution"
    );

    // A newer invoked Coding request with no body shadows the older v2
    // body: fail closed rather than resurrect the stale pin or re-resolve.
    insert_request(
        &store,
        &w,
        &e,
        "req-bodyless",
        InvocationRole::Coding,
        serde_json::json!({}),
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-bodyless".into()),
                    request_id: "req-bodyless".into(),
                    execution_id: e.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })
        })
        .unwrap();
    insert_request(
        &store,
        &w,
        &e,
        "req-after",
        InvocationRole::Coding,
        serde_json::json!({}),
    );
    let req_after = store
        .transact(|tx| tx.request("req-after"))
        .unwrap()
        .expect("req-after recorded");
    let err = build_request_body(&store, &dispatch, &req_after, "inv-after", NOW)
        .expect_err("a bodyless Coding invocation shadowing an older v2 body faults");
    assert!(
        matches!(&err, BuildError::Fault(detail) if detail.contains("has no durable request body")),
        "{err:?}"
    );
}

/// A Work whose only prior Coding invocation is a bodyless legacy v1
/// row must reuse the live `ws-<work>` prepare receipt's base on its
/// first v2 Coding retry, never resolve a moved target fresh and hit a
/// `same_pin` WorkspaceConflict against the existing workspace.
#[test]
fn a_bodyless_legacy_coding_row_reuses_the_live_workspace_receipt_base() {
    let root = tmp_root("legacy-bodyless-receipt-base");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (origin, mirror, old_base) = origin_and_mirror(&root);
    let (w, e, rid0) = admit(&store, "v2-legacy-bodyless", vec![]);
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-legacy".into()),
                    request_id: rid0.clone(),
                    execution_id: e.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: rid0.clone(),
            })
        })
        .unwrap();
    let workspace_root = root.join("ws");
    let control = workspace_root.join(".prepare");
    std::fs::create_dir_all(&control).unwrap();
    let receipt = control.join(format!(
        "{}.receipt.json",
        workloop_exec::isolation::sanitize_key(&w.0)
    ));
    std::fs::write(
        &receipt,
        serde_json::json!({
            "version": 1,
            "request_digest": "ab".repeat(32),
            "work_id": w.0,
            "repository": {"host": "fixture", "repository": "repo"},
            "branch": format!("work/{}", w.0),
            "base": old_base,
            "head": old_base,
        })
        .to_string(),
    )
    .unwrap();
    let moved = commit_file(&origin, "moved.txt", "moved target", "moved target");
    assert_ne!(old_base, moved);

    insert_request(
        &store,
        &w,
        &e,
        "req-v2-retry",
        InvocationRole::Coding,
        serde_json::json!({}),
    );
    let req = store
        .transact(|tx| tx.request("req-v2-retry"))
        .unwrap()
        .expect("retry request recorded");
    let dispatch = dispatch_profile(&state_root, &mirror);
    let body = build_request_body(&store, &dispatch, &req, "inv-v2-retry", NOW).unwrap();
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    assert_eq!(
        wire.base.object, old_base,
        "the live workspace receipt base is reused, not the moved target"
    );
}

/// A bodyless legacy Coding history with no live receipt or acknowledged
/// handoff base must fail closed instead of resolving a moved target
/// fresh and pinning a base that may contradict the previous workspace.
#[test]
fn a_bodyless_legacy_coding_row_without_recorded_base_fails_closed() {
    let root = tmp_root("legacy-bodyless-no-base");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (origin, mirror, old_base) = origin_and_mirror(&root);
    let (w, e, rid0) = admit(&store, "v2-legacy-bodyless-no-base", vec![]);
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-legacy".into()),
                    request_id: rid0.clone(),
                    execution_id: e.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: rid0.clone(),
            })
        })
        .unwrap();
    let moved = commit_file(&origin, "moved.txt", "moved target", "moved target");
    assert_ne!(old_base, moved);

    insert_request(
        &store,
        &w,
        &e,
        "req-v2-retry-no-base",
        InvocationRole::Coding,
        serde_json::json!({}),
    );
    let req = store
        .transact(|tx| tx.request("req-v2-retry-no-base"))
        .unwrap()
        .expect("retry request recorded");
    let workspace = root.join("ws").join(format!("ws-{}", w.0));
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(workspace.join("legacy.txt"), "legacy").unwrap();
    let dispatch = dispatch_profile(&state_root, &mirror);
    let err = build_request_body(&store, &dispatch, &req, "inv-v2-retry-no-base", NOW)
        .expect_err("bodyless legacy history without a recorded base must fail closed");
    assert!(
        matches!(&err, BuildError::Refusal(DispatchRefusal::BaseUnavailable { detail })
            if detail.contains("legacy coding history has no recorded workspace base")),
        "{err:?}"
    );

    // An unreadable workspace root (metadata probe failure) also fails
    // closed as request.base_unavailable instead of resolving fresh.
    let bad_root = root.join("bad-workspace-root");
    std::fs::write(&bad_root, "not a directory").unwrap();
    let mut bad_dispatch = dispatch.clone();
    bad_dispatch.workspace_root = Some(bad_root);
    let err = build_request_body(&store, &bad_dispatch, &req, "inv-v2-retry-bad-probe", NOW)
        .expect_err("unreadable workspace state must fail closed");
    assert!(
        matches!(&err, BuildError::Refusal(DispatchRefusal::BaseUnavailable { detail })
            if detail.contains("legacy coding history workspace state is unreadable")),
        "{err:?}"
    );

    // An expired request checks its deadline before the unreadable legacy
    // receipt probe, so it returns the deterministic deadline refusal
    // instead of `request.base_unavailable`.
    store
        .transact(|tx| {
            let mut exec = tx.execution(&e)?.expect("execution");
            exec.started_unix_seconds = Some(NOW);
            exec.budget.runtime_limit_seconds = 1;
            tx.apply(&Effect::UpdateExecution {
                execution: exec,
                expected_state: ExecutionState::Ready,
            })?;
            Ok(())
        })
        .unwrap();
    let err = build_request_body(
        &store,
        &bad_dispatch,
        &req,
        "inv-v2-retry-bad-probe-expired",
        NOW + 2,
    )
    .expect_err("expired request must refuse before reading the workspace receipt");
    assert!(
        matches!(&err, BuildError::Refusal(DispatchRefusal::RequestInvalid { detail })
            if detail == "request deadline has already elapsed"),
        "{err:?}"
    );
}

/// The prior Coding base is chosen by explicit execution ordinal, not
/// storage arrival order: a newer Execution's body wins over an older
/// Execution's differing base.
#[test]
fn a_prior_coding_base_prefers_the_newer_execution_ordinal() {
    let root = tmp_root("prior-coding-ordinal");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, older_base, newer_base) = git_source(&root);
    let (w, e, _rid0) = admit(&store, "v2-prior-coding-ordinal", vec![]);
    let dispatch = dispatch_profile(&state_root, &src);

    insert_request(
        &store,
        &w,
        &e,
        "req-e1",
        InvocationRole::Coding,
        serde_json::json!({}),
    );
    let req_e1 = store
        .transact(|tx| tx.request("req-e1"))
        .unwrap()
        .expect("req-e1 recorded");
    let body_e1 = build_request_body(&store, &dispatch, &req_e1, "inv-e1", NOW).unwrap();
    let wire_e1 = WorkerRequestV2::parse(&body_e1.canonical_body).unwrap();
    assert_eq!(wire_e1.base.object, newer_base);
    // Re-encode the older Execution's body with the other base.
    let mut older_wire = WorkerRequestV2::parse(&body_e1.canonical_body).unwrap();
    older_wire.base.object = older_base.clone();
    older_wire.request_digest = older_wire.digest();
    let older_body = WorkerRequestBody {
        request_id: "req-e1".into(),
        format_version: WORKER_REQUEST_V2_FORMAT.into(),
        canonical_body: older_wire.to_canonical_bytes(),
        body_digest: older_wire.digest(),
    };
    assert!(older_body.verifies());
    record_prior_coding_body(&store, &e, "req-e1", "inv-e1", older_body);

    let mut e2 = execution(&store, &e);
    e2.id = ExecutionId("exec-ordinal-2".into());
    e2.ordinal += 1;
    e2.state = ExecutionState::Succeeded;
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertExecution {
                execution: e2.clone(),
            })
        })
        .unwrap();
    insert_request(
        &store,
        &w,
        &e2.id,
        "req-e2",
        InvocationRole::Coding,
        serde_json::json!({}),
    );
    // The newer Execution carries a different base; ordinal order must win.
    let mut new_wire = WorkerRequestV2::parse(&body_e1.canonical_body).unwrap();
    new_wire.request_id = "req-e2".into();
    new_wire.invocation_id = "inv-e2".into();
    new_wire.base.object = newer_base.clone();
    new_wire.request_digest = new_wire.digest();
    let newer_body = WorkerRequestBody {
        request_id: "req-e2".into(),
        format_version: WORKER_REQUEST_V2_FORMAT.into(),
        canonical_body: new_wire.to_canonical_bytes(),
        body_digest: new_wire.digest(),
    };
    assert!(newer_body.verifies());
    record_prior_coding_body(&store, &e2.id, "req-e2", "inv-e2", newer_body);

    insert_request(
        &store,
        &w,
        &e2.id,
        "req-e2-current",
        InvocationRole::Coding,
        serde_json::json!({}),
    );
    let current = store
        .transact(|tx| tx.request("req-e2-current"))
        .unwrap()
        .expect("req-e2-current recorded");
    let body = build_request_body(&store, &dispatch, &current, "inv-e2-current", NOW).unwrap();
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    assert_eq!(
        wire.base.object, newer_base,
        "the higher execution ordinal's body wins over the older execution's base"
    );
}

/// #869: two concurrent Coding base resolutions on one mirror are
/// serialized by the mirror refresh lock, and a target movement that
/// lands while they run cannot produce a partial or non-target base:
/// every resolution pins a complete target commit and a later
/// resolution observes the moved target.
#[test]
fn concurrent_coding_base_resolution_pins_complete_target_commits() {
    let root = tmp_root("coding-target-concurrent");
    let (origin, mirror, _base) = origin_and_mirror(&root);
    let before = commit_file(&origin, "before.txt", "before", "before");

    let barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
    let mut handles = Vec::new();
    for _ in 0..3 {
        let barrier = std::sync::Arc::clone(&barrier);
        let mirror = mirror.clone();
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            workloop_exec::workspace::resolve_coding_base(&mirror, None)
        }));
    }
    barrier.wait();
    let after = commit_file(&origin, "after.txt", "after", "after");
    assert_ne!(before, after);

    for handle in handles {
        let resolved = handle
            .join()
            .unwrap()
            .expect("concurrent resolution succeeds");
        assert!(
            resolved == before || resolved == after,
            "resolved base is one complete target commit, got {resolved}"
        );
        assert!(
            has_commit(&mirror, &resolved),
            "the resolved commit is present in the mirror"
        );
    }

    let fresh = workloop_exec::workspace::resolve_coding_base(&mirror, None).unwrap();
    assert_eq!(fresh, after, "a later resolution observes the moved target");
    assert_eq!(git(&mirror, &["rev-parse", "HEAD"]), after);
}

/// #869 shadow finding: advancing an attached mirror HEAD to the
/// resolved target must not detach it and lose the checked-out branch
/// hint. With no origin/HEAD and multiple remote branches, repeated
/// resolutions must keep following the attached target branch rather
/// than switching to the `main` preference.
#[test]
fn an_attached_mirror_keeps_its_target_branch_across_repeated_resolutions() {
    let root = tmp_root("coding-target-attached-branch");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(2).unwrap();
    let origin = root.join("origin");
    std::fs::create_dir_all(&origin).unwrap();
    git(&origin, &["init", "-b", "main"]);
    git(&origin, &["config", "user.email", "t@t"]);
    git(&origin, &["config", "user.name", "t"]);
    commit_file(&origin, "INVARIANTS.md", "canonical invariants\n", "base");
    git(&origin, &["checkout", "-b", "release"]);
    let _release_old = commit_file(&origin, "release.txt", "old", "release old");
    git(&origin, &["checkout", "main"]);
    let main_tip = commit_file(&origin, "main.txt", "main", "main tip");

    let mirror = root.join("mirror");
    git(
        &root,
        &[
            "clone",
            "--no-hardlinks",
            origin.to_str().unwrap(),
            mirror.to_str().unwrap(),
        ],
    );
    git(&mirror, &["symbolic-ref", "-d", "refs/remotes/origin/HEAD"]);
    assert_eq!(git_ref(&mirror, "refs/remotes/origin/HEAD"), None);
    git(&mirror, &["checkout", "-b", "release", "origin/release"]);

    git(&origin, &["checkout", "release"]);
    let target1 = commit_file(&origin, "release.txt", "one", "release one");
    assert_ne!(target1, main_tip);

    let (_w1, _e1, rid1) = admit(&store, "v2-coding-attached-release-1", vec![]);
    let sup = supervisor_v2(&root, &state_root, &mirror, "clean-exit", true);
    sup.consume_requests(&store, NOW).unwrap();
    let first = WorkerRequestV2::parse(&request_body(&store, &rid1).canonical_body).unwrap();
    assert_eq!(
        first.base.object, target1,
        "the first resolution follows the attached release branch, not main"
    );
    assert_eq!(git(&mirror, &["rev-parse", "HEAD"]), target1);
    assert_eq!(
        git(&mirror, &["symbolic-ref", "--short", "HEAD"]),
        "release",
        "HEAD stays attached so the branch hint survives"
    );

    let target2 = commit_file(&origin, "release.txt", "two", "release two");
    assert_ne!(target2, target1);
    let (_w2, _e2, rid2) = admit(&store, "v2-coding-attached-release-2", vec![]);
    sup.consume_requests(&store, NOW + 1).unwrap();
    let second = WorkerRequestV2::parse(&request_body(&store, &rid2).canonical_body).unwrap();
    assert_eq!(
        second.base.object, target2,
        "the second resolution still follows release instead of switching to main"
    );
    assert_eq!(git(&mirror, &["rev-parse", "HEAD"]), target2);
    assert_eq!(
        git(&mirror, &["symbolic-ref", "--short", "HEAD"]),
        "release"
    );
}

/// #869 shadow finding: with no origin/HEAD and a detached mirror HEAD,
/// candidate resolution prefers `main`, and once `main` is gone the
/// remaining multiple branches are ambiguous and fail closed rather
/// than guessing.
#[test]
fn a_detached_mirror_without_origin_head_prefers_main_and_fails_closed_when_ambiguous() {
    let root = tmp_root("coding-target-detached-candidates");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(2).unwrap();
    let origin = root.join("origin");
    std::fs::create_dir_all(&origin).unwrap();
    git(&origin, &["init", "-b", "main"]);
    git(&origin, &["config", "user.email", "t@t"]);
    git(&origin, &["config", "user.name", "t"]);
    let main_tip = commit_file(&origin, "INVARIANTS.md", "canonical\n", "base");
    git(&origin, &["checkout", "-b", "release"]);
    commit_file(&origin, "release.txt", "release", "release");
    git(&origin, &["checkout", "main"]);
    git(&origin, &["checkout", "-b", "other"]);
    commit_file(&origin, "other.txt", "other", "other");
    git(&origin, &["checkout", "main"]);

    let mirror = root.join("mirror");
    git(
        &root,
        &[
            "clone",
            "--no-hardlinks",
            origin.to_str().unwrap(),
            mirror.to_str().unwrap(),
        ],
    );
    git(&mirror, &["symbolic-ref", "-d", "refs/remotes/origin/HEAD"]);
    assert_eq!(git_ref(&mirror, "refs/remotes/origin/HEAD"), None);
    git(&mirror, &["checkout", "--detach", &main_tip]);

    let (_w1, _e1, rid1) = admit(&store, "v2-coding-detached-candidates-1", vec![]);
    let sup = supervisor_v2(&root, &state_root, &mirror, "clean-exit", true);
    sup.consume_requests(&store, NOW).unwrap();
    let first = WorkerRequestV2::parse(&request_body(&store, &rid1).canonical_body).unwrap();
    assert_eq!(
        first.base.object, main_tip,
        "a detached mirror without origin/HEAD prefers main"
    );

    git(&origin, &["checkout", "release"]);
    git(&origin, &["branch", "-D", "main"]);
    let (_w2, _e2, rid2) = admit(&store, "v2-coding-detached-candidates-2", vec![]);
    sup.consume_requests(&store, NOW + 1).unwrap();
    let refusals = dispatch_refusals(&store, &_w2);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, "request.base_unavailable", "{refusals:?}");
    assert!(
        refusals[0]
            .1
            .contains("source target branch is not resolvable"),
        "ambiguous remaining branches fail closed: {}",
        refusals[0].1
    );
    assert!(
        invocation_for(&store, &rid2).is_none(),
        "no invocation runs"
    );
}

/// #869 shadow finding: a target branch deleted from origin is refused
/// instead of silently pinning the last cached remote-tracking commit;
/// the refresh's `--prune` drops the stale cached ref.
#[test]
fn a_deleted_target_branch_refuses_instead_of_pinning_the_cached_remote_ref() {
    let root = tmp_root("coding-target-deleted-branch");
    let origin = root.join("origin");
    std::fs::create_dir_all(&origin).unwrap();
    git(&origin, &["init", "-b", "main"]);
    git(&origin, &["config", "user.email", "t@t"]);
    git(&origin, &["config", "user.name", "t"]);
    let old = commit_file(&origin, "seed.txt", "base", "base");
    let mirror = root.join("mirror");
    git(
        &root,
        &[
            "clone",
            "--no-hardlinks",
            origin.to_str().unwrap(),
            mirror.to_str().unwrap(),
        ],
    );
    assert_eq!(
        git_ref(&mirror, "refs/remotes/origin/main"),
        Some(old.clone())
    );
    git(&origin, &["checkout", "-b", "release"]);
    git(&origin, &["branch", "-D", "main"]);

    let err = workloop_exec::workspace::resolve_coding_base(&mirror, Some("main"))
        .expect_err("a deleted target branch must refuse");
    assert!(
        err.to_string()
            .contains("source target ref does not resolve to a commit"),
        "the refusal names the unresolved target ref: {err}"
    );
    assert_eq!(
        git_ref(&mirror, "refs/remotes/origin/main"),
        None,
        "the refresh prunes the deleted branch's cached remote ref"
    );
    assert_eq!(
        git(&mirror, &["rev-parse", "HEAD"]),
        old,
        "the deleted target does not advance the mirror to a cached commit"
    );
}

/// #869 shadow finding: a recorded target-branch hint must never be
/// silently discarded. A git-valid branch name with `+` is honored (not
/// replaced by `origin/HEAD`'s branch), and an unusable hint refuses
/// instead of falling back to another branch.
#[test]
fn a_target_branch_hint_is_never_silently_discarded() {
    let root = tmp_root("coding-target-branch-hint");
    let origin = root.join("origin");
    std::fs::create_dir_all(&origin).unwrap();
    git(&origin, &["init", "-b", "main"]);
    git(&origin, &["config", "user.email", "t@t"]);
    git(&origin, &["config", "user.name", "t"]);
    let main_sha = commit_file(&origin, "main.txt", "main", "main");
    git(&origin, &["checkout", "-b", "release+1"]);
    let release_sha = commit_file(&origin, "release.txt", "release", "release");
    git(&origin, &["checkout", "-b", "fix@2"]);
    let at_sha = commit_file(&origin, "at.txt", "at", "at");
    git(&origin, &["checkout", "-b", "dash-src"]);
    let dash_sha = commit_file(&origin, "dash.txt", "dash", "dash");
    git(&origin, &["checkout", "main"]);
    git(&origin, &["update-ref", "refs/heads/-topic", &dash_sha]);
    git(&origin, &["branch", "-D", "dash-src"]);
    git(&origin, &["update-ref", "refs/heads/refs/alias", &at_sha]);
    let mirror = root.join("mirror");
    git(
        &root,
        &[
            "clone",
            "--no-hardlinks",
            origin.to_str().unwrap(),
            mirror.to_str().unwrap(),
        ],
    );

    let resolved = workloop_exec::workspace::resolve_coding_base(&mirror, Some("release+1"))
        .expect("a git-valid recorded branch hint resolves");
    assert_eq!(
        resolved, release_sha,
        "the recorded target branch is honored, not origin/HEAD's main"
    );
    assert_ne!(resolved, main_sha);

    let at_resolved = workloop_exec::workspace::resolve_coding_base(&mirror, Some("fix@2"))
        .expect("a git-valid branch hint containing @ resolves");
    assert_eq!(at_resolved, at_sha, "the @ branch hint is honored");

    let dash_resolved = workloop_exec::workspace::resolve_coding_base(&mirror, Some("-topic"))
        .expect("a dash-leading branch hint resolves");
    assert_eq!(dash_resolved, dash_sha, "the dash-leading hint is honored");

    let ref_like_hint = workloop_exec::workspace::resolve_coding_base(&mirror, Some("refs/alias"))
        .expect("a refs/…-looking branch hint resolves");
    assert_eq!(ref_like_hint, at_sha, "the refs/…-looking hint is honored");

    git(
        &mirror,
        &[
            "symbolic-ref",
            "refs/remotes/origin/HEAD",
            "refs/remotes/origin/release+1",
        ],
    );
    let from_origin_head = workloop_exec::workspace::resolve_coding_base(&mirror, None)
        .expect("a git-valid origin/HEAD branch resolves");
    assert_eq!(
        from_origin_head, release_sha,
        "a git-valid origin/HEAD branch is not filtered out into the main fallback"
    );

    // A branch whose name looks like a full ref is still a valid branch
    // component under refs/heads/; origin/HEAD must not silently fall
    // back to main for it.
    git(
        &mirror,
        &[
            "symbolic-ref",
            "refs/remotes/origin/HEAD",
            "refs/remotes/origin/refs/alias",
        ],
    );
    let from_ref_like_branch = workloop_exec::workspace::resolve_coding_base(&mirror, None)
        .expect("a refs/…-looking branch under origin/HEAD resolves");
    assert_eq!(
        from_ref_like_branch, at_sha,
        "a refs/…-looking origin/HEAD branch is honored, not replaced by main"
    );

    // Candidate resolution (no origin/HEAD, detached HEAD) must also
    // accept git-valid '+' and dash-leading / refs-looking sole branches.
    for (index, branch) in ["topic+x", "-solo", "refs/cand"].iter().enumerate() {
        let candidate_origin = root.join(format!("candidate-origin-{index}"));
        std::fs::create_dir_all(&candidate_origin).unwrap();
        git(&candidate_origin, &["init", "-b", branch]);
        git(&candidate_origin, &["config", "user.email", "t@t"]);
        git(&candidate_origin, &["config", "user.name", "t"]);
        let candidate_sha = commit_file(&candidate_origin, "c.txt", "candidate", "candidate");
        let candidate_mirror = root.join(format!("candidate-mirror-{index}"));
        git(
            &root,
            &[
                "clone",
                "--no-hardlinks",
                candidate_origin.to_str().unwrap(),
                candidate_mirror.to_str().unwrap(),
            ],
        );
        git(
            &candidate_mirror,
            &["symbolic-ref", "-d", "refs/remotes/origin/HEAD"],
        );
        git(&candidate_mirror, &["checkout", "--detach", "HEAD"]);
        let candidate_resolved =
            workloop_exec::workspace::resolve_coding_base(&candidate_mirror, None)
                .expect("a sole git-valid candidate branch resolves");
        assert_eq!(
            candidate_resolved, candidate_sha,
            "candidate resolution honors the {branch} branch name"
        );
    }

    let head_before_refusal = git(&mirror, &["rev-parse", "HEAD"]);
    let err = workloop_exec::workspace::resolve_coding_base(&mirror, Some("bad branch"))
        .expect_err("an unusable hint refuses");
    assert!(
        err.to_string()
            .contains("source target branch is not resolvable"),
        "the refusal names the unresolvable target branch: {err}"
    );
    assert_eq!(
        git(&mirror, &["rev-parse", "HEAD"]),
        head_before_refusal,
        "a refused hint does not advance HEAD or fall back to another branch"
    );
}

#[test]
fn a_fix_without_durable_evidence_refuses_dispatch() {
    let root = tmp_root("fix-noev");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-fixnoev", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    // No failed verification and no judged round: the fix has no
    // durable basis to repair against.
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::Fix,
        serde_json::json!({}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, "request.evidence_missing");
    assert!(invocation_for(&store, &rid1).is_none());
    assert!(!pending_ids(&store).contains(&rid1));
}

/// The accepted diff target every review-bound role shares: the
/// opened change plus its latest head, exactly as `current_target`
/// reconstructs it from the recorded observations.
fn current_diff_target(
    change: &ChangeRequestRef,
    head: &CommitRevision,
) -> workloop_core::identity::DiffTarget {
    workloop_core::identity::DiffTarget {
        change: change.clone(),
        head: head.clone(),
        base: None,
        target_revision: Some(fixture_target_revision()),
    }
}

#[test]
fn a_review_origin_fix_binds_the_judged_findings() {
    let root = tmp_root("fix-review");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-fixreview", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    };
    let head = CommitRevision::new(repo(), produced.clone()).unwrap();
    open_change_target(&store, &w, &change, &head, "main");
    let digest = "ab".repeat(32);
    judged_round(
        &store,
        &w,
        &current_diff_target(&change, &head),
        &[("find-1", Some(digest.as_str())), ("find-2", None)],
        &[0],
    );
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::Fix,
        serde_json::json!({}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let wire = WorkerRequestV2::parse(&request_body(&store, &rid1).canonical_body).unwrap();
    let TaskBody::Fix { origin, .. } = &wire.task else {
        panic!("expected fix task: {:?}", wire.task)
    };
    let FixOrigin::Review {
        target,
        round,
        judgment,
        findings,
    } = origin.as_ref()
    else {
        panic!("expected review origin: {origin:?}")
    };
    assert_eq!(round, "round-1");
    assert_eq!(judgment, "jdg-1");
    assert_eq!(target.change, "cr-1");
    assert_eq!(target.head, produced);
    assert_eq!(findings.len(), 1, "only the Fix-judged occurrence binds");
    assert_eq!(findings[0].occurrence, "occ-1");
    assert_eq!(findings[0].source, "find-1");
    assert_eq!(findings[0].digest, digest);
    assert_eq!(findings[0].order, 0);
    assert_eq!(
        findings[0].summary.as_deref(),
        Some("summary for find-1"),
        "the sealed claim's finding text reaches the Fix worker"
    );
}

#[test]
fn a_fix_whose_selected_finding_lacks_a_content_digest_refuses_dispatch() {
    let root = tmp_root("fix-nodigest");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-fixnodigest", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    };
    let head = CommitRevision::new(repo(), produced.clone()).unwrap();
    open_change_target(&store, &w, &change, &head, "main");
    // The review source recorded the finding without a content
    // digest: there is no immutable content identity for the request
    // to bind, so dispatch refuses rather than fabricate one.
    judged_round(
        &store,
        &w,
        &current_diff_target(&change, &head),
        &[("find-1", None)],
        &[0],
    );
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::Fix,
        serde_json::json!({}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, "request.finding_missing");
    assert!(invocation_for(&store, &rid1).is_none());
    assert!(!pending_ids(&store).contains(&rid1));
}

#[test]
fn invariant_check_binds_the_approved_set_read_only() {
    let root = tmp_root("ic");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-ic", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    // The check runs against a snapshot of the producing workspace —
    // the durable predecessor implies one exists.
    std::fs::create_dir_all(sup.workspace_of(&w)).unwrap();
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let wire = WorkerRequestV2::parse(&request_body(&store, &rid1).canonical_body).unwrap();
    assert_eq!(wire.role, InvocationRole::InvariantCheck);
    assert!(wire.workspace.read_only, "the check grant is read-only");
    assert!(
        wire.required_capabilities
            .capabilities
            .iter()
            .any(|capability| capability == "workspace_read_only"),
        "the check requires the read-only capability so an adapter that lacks it fails negotiation"
    );
    let TaskBody::InvariantCheck {
        artifact,
        invariant_set,
        verification_evidence,
    } = &wire.task
    else {
        panic!("expected invariant_check task: {:?}", wire.task)
    };
    assert_eq!(artifact.artifact_id, artifact_id);
    assert_eq!(invariant_set.id, "invariants-1");
    assert_eq!(invariant_set.revision, 1);
    assert!(
        verification_evidence.is_empty(),
        "no recorded results means no evidence member"
    );

    let invocation = invocation_for(&store, &rid1).expect("check invocation");
    let input = invocation_io_root(&root.join("ws"))
        .join(&invocation.id.0)
        .join("input");
    assert!(input.join("invariant-set.json").is_file());
    for _ in 0..100 {
        sup.run_once(&store, NOW).unwrap();
        if invocation_state(&store, &rid1) == Some(InvocationState::Done) {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        invocation_state(&store, &rid1),
        Some(InvocationState::Done),
        "the check worker resolves Done"
    );
}

/// The check judges from machine evidence: every recorded
/// verification result on the assessed artifact — pass and fail —
/// rides the wire bound by digest and materializes into the
/// invocation input. A `tests-pass` verdict never needs the
/// read-only worker to run the commands itself.
#[test]
fn invariant_check_binds_recorded_verification_evidence() {
    let root = tmp_root("ic-ev");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-icev", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    recorded_verification(&store, &artifact_id, &produced);
    // The check runs against a snapshot of the producing workspace —
    // the durable predecessor implies one exists.
    std::fs::create_dir_all(sup.workspace_of(&w)).unwrap();
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let wire = WorkerRequestV2::parse(&request_body(&store, &rid1).canonical_body).unwrap();
    assert!(wire.workspace.read_only, "the check grant is read-only");
    let TaskBody::InvariantCheck {
        verification_evidence,
        ..
    } = &wire.task
    else {
        panic!("expected invariant_check task: {:?}", wire.task)
    };
    assert_eq!(
        verification_evidence.len(),
        3,
        "every recorded result binds, whatever its outcome"
    );
    // recorded_seq order, not the ids' lexical order.
    assert_eq!(verification_evidence[0].evidence_id, "vr-b");
    assert_eq!(verification_evidence[1].evidence_id, "vr-a");
    assert_eq!(verification_evidence[2].evidence_id, "vr-0");
    assert!(
        verification_evidence
            .iter()
            .all(|e| e.kind == "verification")
    );

    // Each ref's digest verifies a retained body, and the
    // materialized input carries the run's argv, outcome, and
    // bounded output.
    let invocation = invocation_for(&store, &rid1).expect("check invocation");
    let input = invocation_io_root(&root.join("ws"))
        .join(&invocation.id.0)
        .join("input");
    let mut outcomes = Vec::new();
    for (index, ev) in verification_evidence.iter().enumerate() {
        let body = VerificationEvidenceBody::parse(
            &std::fs::read(input.join(format!("verification-{index}.json")))
                .expect("verification evidence materialized"),
        )
        .expect("verification evidence body parses");
        assert_eq!(body.wire_digest(), ev.digest);
        assert_eq!(body.evidence_id, ev.evidence_id);
        assert_eq!(body.produced, produced);
        assert_eq!(body.artifact_id, artifact_id);
        if body.result == "inconclusive" {
            // An over-bound recorded output degrades to its tail —
            // the marker at the end survives, the padding does not.
            assert!(body.output.len() <= 64 * 1024);
            assert!(body.output.ends_with("RUN-TIMEOUT-MARKER"));
        }
        outcomes.push(body.result);
    }
    assert_eq!(
        outcomes,
        vec![
            "pass".to_string(),
            "fail".to_string(),
            "inconclusive".to_string()
        ]
    );
}

/// A retained evidence body whose bytes no longer recompute — or
/// that is gone entirely between build and launch — refuses the
/// launch before any process exists: the request's evidence refs are
/// never served from bytes the catalogue cannot vouch for.
#[test]
fn a_tampered_verification_evidence_body_is_refused_before_launch() {
    let root = tmp_root("ic-ev-tamper");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-icet", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    recorded_verification(&store, &artifact_id, &produced);
    std::fs::create_dir_all(sup.workspace_of(&w)).unwrap();
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let body = request_body(&store, &rid1);
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    let TaskBody::InvariantCheck {
        verification_evidence,
        ..
    } = &wire.task
    else {
        panic!("expected invariant_check task: {:?}", wire.task)
    };
    let file = state_root.join(format!(
        "bodies/verification-evidence/{}",
        verification_evidence[0].digest
    ));
    let dispatch = dispatch_profile(&state_root, &src);
    let retry_id = format!("{rid1}:retry");

    // Corrupted bytes: the catalogue still says `present`, the file
    // no longer recomputes — a body_corrupt refusal.
    std::fs::write(&file, b"tampered").unwrap();
    let err = workloop_exec::request_v2::materialize_invocation_io(
        &store,
        &dispatch,
        &invocation_io_root(&root.join("ws")),
        &retry_id,
        &body,
    )
    .expect_err("a tampered evidence body refuses the launch");
    assert!(
        matches!(
            err,
            workloop_exec::request_v2::MaterializeError::Refusal(
                DispatchRefusal::BodyCorrupt { .. }
            )
        ),
        "expected body_corrupt refusal, got {err:?}"
    );

    // Reclaimed bytes: the catalogue row outlives the file — an
    // evidence_missing refusal.
    std::fs::remove_file(&file).unwrap();
    let err = workloop_exec::request_v2::materialize_invocation_io(
        &store,
        &dispatch,
        &invocation_io_root(&root.join("ws")),
        &retry_id,
        &body,
    )
    .expect_err("a reclaimed evidence body refuses the launch");
    assert!(
        matches!(
            err,
            workloop_exec::request_v2::MaterializeError::Refusal(
                DispatchRefusal::EvidenceMissing { .. }
            )
        ),
        "expected evidence_missing refusal, got {err:?}"
    );
}

/// The recorded Assessment binds `artifact.produced`: the check's
/// snapshot must be that commit's tree even when the producing
/// workspace holds uncommitted follow-on edits.
#[test]
fn an_invariant_check_snapshots_the_produced_commit_not_the_live_tree() {
    let root = tmp_root("ic-prod");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-icp", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);

    // The producing checkout carries `produced` plus uncommitted
    // edits a follow-on writer left behind.
    let ws = sup.workspace_of(&w);
    git(
        &root,
        &["clone", src.to_str().unwrap(), ws.to_str().unwrap()],
    );
    git(&ws, &["checkout", &produced]);
    std::fs::write(ws.join("seed.txt"), "dirty").unwrap();
    std::fs::write(ws.join("uncommitted.txt"), "x").unwrap();

    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid1).expect("check invocation");
    let snap = workloop_exec::isolation::scratch_root(&root.join("ws")).join(format!(
        "check-{}",
        workloop_exec::isolation::sanitize_key(&invocation.id.0)
    ));
    assert_eq!(
        std::fs::read_to_string(snap.join("seed.txt")).unwrap(),
        "newer",
        "the snapshot is the produced commit's tree, not the dirty state"
    );
    assert!(
        !snap.join("uncommitted.txt").exists(),
        "uncommitted files never enter the checked tree"
    );
    assert_eq!(git(&snap, &["rev-parse", "HEAD"]), produced);
}

/// A worker-planted executable git hook inside the producing
/// workspace must never run under the supervisor's own git work: the
/// snapshot is cloned into a fresh `.git`, so `post-checkout` —
/// which a copy would carry executable — never executes.
#[test]
fn an_invariant_check_snapshot_never_runs_a_planted_workspace_hook() {
    let root = tmp_root("ic-hook");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-ichook", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);

    let ws = sup.workspace_of(&w);
    git(
        &root,
        &["clone", src.to_str().unwrap(), ws.to_str().unwrap()],
    );
    git(&ws, &["checkout", &produced]);
    // The planted hook: executable, inside the worker-writable
    // `.git`, and side-effecting outside the scratch tree — exactly
    // what a copied `.git` would run during the produced checkout.
    let marker = root.join("hook-ran");
    let hook = ws.join(".git").join("hooks").join("post-checkout");
    std::fs::write(&hook, format!("#!/bin/sh\ntouch {}\n", marker.display())).unwrap();
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();

    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    sup.consume_requests(&store, NOW).unwrap();

    assert!(
        !marker.exists(),
        "the planted workspace hook never executed under the supervisor"
    );
    let invocation = invocation_for(&store, &rid1).expect("check invocation");
    let snap = workloop_exec::isolation::scratch_root(&root.join("ws")).join(format!(
        "check-{}",
        workloop_exec::isolation::sanitize_key(&invocation.id.0)
    ));
    assert_eq!(git(&snap, &["rev-parse", "HEAD"]), produced);
}

/// A symlinked `.git` inside the worker-writable workspace can never
/// retarget the supervisor's clone: the snapshot lstat-proves the
/// entry is a real directory and refuses the launch rather than
/// following the link or copying it into the check tree.
#[test]
fn an_invariant_check_snapshot_refuses_a_symlinked_git_dir() {
    let root = tmp_root("ic-gitlink");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-iclink", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);

    let ws = sup.workspace_of(&w);
    git(
        &root,
        &["clone", src.to_str().unwrap(), ws.to_str().unwrap()],
    );
    git(&ws, &["checkout", &produced]);
    // The worker has write access to its own workspace: swap `.git`
    // for a symlink whose target a `Path::is_dir()` check would
    // follow. The target need not even be a repository — the lstat
    // guard refuses before any git work.
    let decoy = root.join("decoy-repo");
    std::fs::create_dir_all(&decoy).unwrap();
    std::fs::remove_dir_all(ws.join(".git")).unwrap();
    std::os::unix::fs::symlink(&decoy, ws.join(".git")).unwrap();

    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid1).expect("check invocation");
    assert_eq!(invocation.state, InvocationState::Abandoned);
    assert!(invocation.process_identity.is_none(), "no process started");
    assert_eq!(
        launch_refusals(&store, &w).len(),
        1,
        "the symlinked .git refused the launch"
    );
}

/// A v2 check pins its evidence to the produced commit even when the
/// producing workspace has lost its repository: the durable handoff
/// repository — the artifact's own object store, not a
/// worker-writable surface — supplies the commit, so the snapshot is
/// still the produced tree and never the uncommitted live state.
#[test]
fn an_invariant_check_without_a_workspace_git_uses_the_handoff_repo() {
    let root = tmp_root("ic-nogit");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-icnogit", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);

    // The worker has write access to its own workspace — a damaged
    // or stripped tree can lose `.git` entirely and carry
    // uncommitted state a copy would wrongly snapshot.
    let ws = sup.workspace_of(&w);
    git(
        &root,
        &["clone", src.to_str().unwrap(), ws.to_str().unwrap()],
    );
    git(&ws, &["checkout", &produced]);
    std::fs::write(ws.join("seed.txt"), "dirty").unwrap();
    std::fs::remove_dir_all(ws.join(".git")).unwrap();

    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid1).expect("check invocation");
    let snap = workloop_exec::isolation::scratch_root(&root.join("ws")).join(format!(
        "check-{}",
        workloop_exec::isolation::sanitize_key(&invocation.id.0)
    ));
    assert_eq!(
        std::fs::read_to_string(snap.join("seed.txt")).unwrap(),
        "newer",
        "the snapshot is the produced commit's tree, not the dirty live state"
    );
    assert_eq!(git(&snap, &["rev-parse", "HEAD"]), produced);
}

/// The same durable fallback covers a workspace repository that
/// exists but no longer carries the produced commit — a successor
/// request re-prepared the workspace at a new base. The launch must
/// still snapshot the produced tree from the handoff repository
/// rather than refusing.
#[test]
fn an_invariant_check_snapshot_falls_back_when_the_workspace_lost_the_commit() {
    let root = tmp_root("ic-lostcommit");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-iclost", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);

    // A real `.git`, but its object store never carried `produced`:
    // the successor request re-prepared the workspace at a different
    // base, exactly the gap between "repository present" and
    // "repository carries the pinned commit".
    let ws = sup.workspace_of(&w);
    let other = root.join("other-src");
    std::fs::create_dir_all(&other).unwrap();
    git(&other, &["init", "--quiet"]);
    std::fs::write(other.join("other.txt"), "unrelated").unwrap();
    git(&other, &["add", "other.txt"]);
    git(
        &other,
        &[
            "-c",
            "user.email=t@t",
            "-c",
            "user.name=t",
            "commit",
            "--quiet",
            "-m",
            "other",
        ],
    );
    git(
        &root,
        &["clone", other.to_str().unwrap(), ws.to_str().unwrap()],
    );

    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid1).expect("check invocation");
    let snap = workloop_exec::isolation::scratch_root(&root.join("ws")).join(format!(
        "check-{}",
        workloop_exec::isolation::sanitize_key(&invocation.id.0)
    ));
    assert_eq!(git(&snap, &["rev-parse", "HEAD"]), produced);
}

#[test]
fn an_invariant_check_without_an_approved_set_refuses_dispatch() {
    let root = tmp_root("ic-noset");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-icnoset", vec![]);
    let mut sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    // No approved invariant set configured for this deployment.
    sup.v2.as_mut().unwrap().invariant_set = None;
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, "request.invariant_set_missing");
    assert!(invocation_for(&store, &rid1).is_none());
    assert!(!pending_ids(&store).contains(&rid1));
}

#[test]
fn review_dispatch_binds_the_current_target_and_review_source() {
    let root = tmp_root("review");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-review", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    // The accepted diff target: opened change + latest head.
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    };
    let head = CommitRevision::new(repo(), produced.clone()).unwrap();
    open_change_target(&store, &w, &change, &head, "main");
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let wire = WorkerRequestV2::parse(&request_body(&store, &rid1).canonical_body).unwrap();
    assert_eq!(wire.role, InvocationRole::Review);
    assert!(wire.workspace.read_only, "the review grant is read-only");
    assert!(
        wire.required_capabilities
            .capabilities
            .iter()
            .any(|capability| capability == "workspace_read_only"),
        "the review requires the read-only capability so an adapter that lacks it fails negotiation"
    );
    let TaskBody::CodeReview {
        target,
        review_source,
    } = &wire.task
    else {
        panic!("expected code_review task: {:?}", wire.task)
    };
    assert_eq!(target.change, "cr-1");
    assert_eq!(target.base, base);
    assert_eq!(target.head, produced);
    assert_eq!(review_source.source, "supervisor");
    assert!(review_source.bytes > 0);

    let invocation = invocation_for(&store, &rid1).expect("review invocation");
    let input = invocation_io_root(&root.join("ws"))
        .join(&invocation.id.0)
        .join("input");
    assert!(input.join("review-source.json").is_file());
    for _ in 0..100 {
        sup.run_once(&store, NOW).unwrap();
        if invocation_state(&store, &rid1) == Some(InvocationState::Done) {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        invocation_state(&store, &rid1),
        Some(InvocationState::Done),
        "the review worker resolves Done"
    );
}

#[test]
fn a_review_without_a_current_target_is_head_stale_never_dispatched() {
    let root = tmp_root("review-stale");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-reviewstale", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    // No opened change, no head: there is no accepted diff target.
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, "request.head_stale");
    assert!(invocation_for(&store, &rid1).is_none());
    assert!(!pending_ids(&store).contains(&rid1));
}

#[test]
fn a_review_whose_target_head_moved_past_the_produced_commit_is_head_stale() {
    let root = tmp_root("review-moved");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-reviewmoved", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    // The accepted target head is the base commit — the produced
    // commit the workspace pins no longer matches the current head.
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    };
    let head = CommitRevision::new(repo(), base.clone()).unwrap();
    open_change_target(&store, &w, &change, &head, "main");
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, "request.head_stale");
    assert!(invocation_for(&store, &rid1).is_none());
    assert!(!pending_ids(&store).contains(&rid1));
}

/// A scripted capability answer for the reviewer preflight (#321):
/// the probe reports exactly the statuses the test seats and retains
/// every `CapabilityRead` it was asked so the test can prove which
/// binding the read pinned.
struct SeatedProbe {
    statuses: Vec<CapabilityStatus>,
    reads: std::sync::Arc<std::sync::Mutex<Vec<CapabilityRead>>>,
}

impl ProbePort for SeatedProbe {
    fn read_actor_identity(&mut self, _read: &IdentityRead) -> Result<ObservedIdentity, String> {
        Err("the reviewer preflight performs no identity read".into())
    }

    fn read_capabilities(
        &mut self,
        read: &CapabilityRead,
    ) -> Result<CapabilityObservation, String> {
        self.reads.lock().unwrap().push(read.clone());
        Ok(CapabilityObservation {
            statuses: self.statuses.clone(),
        })
    }
}

/// The required reviewer capabilities the #321 gate asks about,
/// each with the grant the test seats for it.
fn probe_reporting(
    report: &[(&str, CapabilityGrant)],
) -> (
    SeatedProbe,
    std::sync::Arc<std::sync::Mutex<Vec<CapabilityRead>>>,
) {
    let reads = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    (
        SeatedProbe {
            statuses: report
                .iter()
                .map(|(name, grant)| CapabilityStatus {
                    capability: name.to_string(),
                    support: CapabilitySupport::Supported,
                    grant: *grant,
                })
                .collect(),
            reads: reads.clone(),
        },
        reads,
    )
}

fn reviewer_binding() -> RoleBinding {
    RoleBinding {
        role: ActorRole::Review,
        actor: HostActorRef {
            host: host(),
            actor: HostActorId::trusted("review-agent"),
        },
        credential_ref: CredentialRef::trusted("env:TAISAN_TEST_REVIEW_CRED"),
    }
}

/// A dedicated reviewer identity bound under the `discussion` role —
/// the review lane's other publish-side identity (#321): the
/// preflight must prove it exactly as it proves the `review` one.
fn discussion_binding() -> RoleBinding {
    RoleBinding {
        role: ActorRole::Discussion,
        actor: HostActorRef {
            host: host(),
            actor: HostActorId::trusted("discussion-agent"),
        },
        credential_ref: CredentialRef::trusted("env:TAISAN_TEST_DISCUSSION_CRED"),
    }
}

/// The endpoint descriptor a remote placement binding stamps.
fn bound_endpoint() -> BoundEndpoint {
    BoundEndpoint {
        installation_id: "inst-fixture".into(),
        endpoint_id: "edge-1".into(),
        kind: "ssh".into(),
        host: "edge-1.internal".into(),
        port: 2222,
        expected_identity_digest: "ab".repeat(32),
        endpoint_credential_ref: "env:TAISAN_ENDPOINT_KEY".into(),
        coordinator_credential_ref: "env:TAISAN_COORDINATOR_KEY".into(),
        allowed_protocols: vec![EXECUTOR_PROTOCOL_V1.into()],
        limits: ExecutorLimits::default(),
    }
}

/// A Work carrying the dedicated reviewer identity the #321 preflight
/// must prove, admitted with its Coding request already consumed so
/// the consume pass reaches the Review request under test.
fn review_pending(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId, String) {
    review_pending_with_actors(store, key, vec![reviewer_binding()])
}

/// `review_pending` with the caller choosing which dedicated
/// identities the Work binds — a `discussion`-bound reviewer alone,
/// or both review-lane roles on separate credential slots.
fn review_pending_with_actors(
    store: &SqliteStore,
    key: &str,
    actors: Vec<RoleBinding>,
) -> (WorkId, ExecutionId, String) {
    let mut cfg = config();
    cfg.host.actors.extend(actors);
    let (w, e, rid0) = admit_ex_cfg(store, key, vec![], vec![], vec![], &cfg);
    store
        .transact(|tx| tx.apply(&Effect::MarkRequestConsumed { request_id: rid0 }))
        .unwrap();
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        store,
        &w,
        &e,
        &rid1,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );
    (w, e, rid1)
}

/// The #321 launch gate: a Review request never starts its Invocation
/// while the dedicated reviewer identity's permission set is
/// unproven — `reviewer_permission_unavailable` names the first
/// unconfirmed permission, the refusal pauses for an operator
/// decision, and the charged review round is refunded.
#[test]
fn a_review_launch_refuses_when_no_probe_can_prove_the_permission_set() {
    let root = tmp_root("review-noprobe");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, ..) = git_source(&root);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let (w, e, rid1) = review_pending(&store, "v2-revnoprobe");

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(
        refusals[0],
        (
            "reviewer_permission_unavailable".to_string(),
            "repository_read".to_string()
        ),
        "an unwired probe cannot prove any permission — the refusal names the first required capability"
    );
    assert!(invocation_for(&store, &rid1).is_none());
    assert!(!pending_ids(&store).contains(&rid1));
    let exec = execution(&store, &e);
    assert_eq!(exec.state, ExecutionState::Paused);
    assert_eq!(
        exec.pause_reason.as_deref(),
        Some("repair: dispatch refused reviewer_permission_unavailable: repository_read")
    );
    assert!(
        exec.repair_prerequisites
            .iter()
            .any(|p| matches!(p, RepairPrerequisite::OperatorDecision)),
        "the refusal parks on an operator decision, not an automatic retry"
    );
    assert_eq!(
        exec.review_rounds_used, 0,
        "the refused attempt refunds the charged review round"
    );
}

/// The Execution-state gate precedes the reviewer probe (#768): a
/// pending Review request on a non-`Ready` Execution can never
/// launch, so the preflight spends no live credential resolution or
/// capability read on it, records no refusal, and the consume path
/// retires the request exactly like every other role's.
#[test]
fn a_review_request_on_a_non_ready_execution_spends_no_probe() {
    let root = tmp_root("review-notready");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, ..) = git_source(&root);
    let (probe, reads) = probe_reporting(&[("repository_read", CapabilityGrant::Denied)]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true)
        .with_reviewer_probe(Box::new(probe));
    let (w, e, rid1) = review_pending(&store, "v2-revnotready");
    store
        .transact(|tx| {
            let mut exec = tx.execution(&e)?.expect("execution exists");
            let from = exec.state.clone();
            exec.state = ExecutionState::Paused;
            exec.paused_since_unix_seconds = Some(NOW);
            tx.apply(&Effect::UpdateExecution {
                execution: exec,
                expected_state: from,
            })
        })
        .unwrap();

    sup.consume_requests(&store, NOW).unwrap();

    assert!(
        reads.lock().unwrap().is_empty(),
        "a non-launchable Execution spends no capability read"
    );
    assert!(
        dispatch_refusals(&store, &w).is_empty(),
        "a non-`Ready` Execution earns no refusal record — `DispatchRefused` ingest only acts on `Ready`"
    );
    assert!(invocation_for(&store, &rid1).is_none());
    assert!(!pending_ids(&store).contains(&rid1));
}

/// A probe answering with a denied grant is the same refusal, naming
/// the missing permission — the launch never reaches the publish
/// path that would surface it downstream (#321).
#[test]
fn a_review_launch_refuses_naming_the_denied_reviewer_permission() {
    let root = tmp_root("review-denied");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, ..) = git_source(&root);
    let (probe, reads) = probe_reporting(&[
        ("repository_read", CapabilityGrant::Allowed),
        ("branch_read", CapabilityGrant::Allowed),
        ("review_feedback", CapabilityGrant::Allowed),
        ("thread_reply", CapabilityGrant::Allowed),
        ("thread_resolve", CapabilityGrant::Denied),
    ]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true)
        .with_reviewer_probe(Box::new(probe));
    let (w, e, rid1) = review_pending(&store, "v2-revdenied");

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(
        refusals[0],
        (
            "reviewer_permission_unavailable".to_string(),
            "thread_resolve".to_string()
        )
    );
    assert!(invocation_for(&store, &rid1).is_none());
    // The probe read pinned the Work's frozen reviewer binding — the
    // same actor and credential slot the publish path resolves.
    let read = reads.lock().unwrap();
    assert_eq!(read.len(), 1, "exactly one capability read");
    assert_eq!(read[0].role, "review");
    assert_eq!(read[0].actor, "review-agent");
    assert_eq!(
        read[0].credential_ref.as_deref(),
        Some("env:TAISAN_TEST_REVIEW_CRED")
    );
    let exec = execution(&store, &e);
    assert_eq!(exec.state, ExecutionState::Paused);
    assert_eq!(exec.review_rounds_used, 0);
}

/// The passing case: every required capability proven supported and
/// granted lets the launch through the #321 gate — the Review
/// request materializes its request body and records its Invocation.
#[test]
fn a_permission_complete_reviewer_launches_the_review() {
    let root = tmp_root("review-allowed");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (probe, ..) = probe_reporting(&[
        ("repository_read", CapabilityGrant::Allowed),
        ("branch_read", CapabilityGrant::Allowed),
        ("review_feedback", CapabilityGrant::Allowed),
        ("thread_reply", CapabilityGrant::Allowed),
        ("thread_resolve", CapabilityGrant::Allowed),
    ]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true)
        .with_reviewer_probe(Box::new(probe));
    let mut cfg = config();
    cfg.host.actors.push(reviewer_binding());
    let (w, e, rid0) = admit_ex_cfg(&store, "v2-revallowed", vec![], vec![], vec![], &cfg);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    };
    let head = CommitRevision::new(repo(), produced.clone()).unwrap();
    open_change_target(&store, &w, &change, &head, "main");
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    assert!(
        dispatch_refusals(&store, &w)
            .iter()
            .all(|(code, _)| code != "reviewer_permission_unavailable"),
        "a proven reviewer permission set never refuses"
    );
    let wire = WorkerRequestV2::parse(&request_body(&store, &rid1).canonical_body).unwrap();
    assert_eq!(wire.role, InvocationRole::Review);
    assert!(
        invocation_for(&store, &rid1).is_some(),
        "the Invocation exists — the launch passed the preflight"
    );
}

/// The deployment's configured review floor composes with the lane's
/// structural set (#321): a `capabilities_required.review` entry the
/// structural six do not name reaches the probe's question set, and an
/// unconfirmed grant on it refuses the launch naming that capability —
/// a configured floor is never silently dropped.
#[test]
fn a_configured_review_floor_reaches_the_launch_gate() {
    let root = tmp_root("review-floor");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, ..) = git_source(&root);
    let (probe, reads) = probe_reporting(&[
        ("repository_read", CapabilityGrant::Allowed),
        ("branch_read", CapabilityGrant::Allowed),
        ("review_feedback", CapabilityGrant::Allowed),
        ("thread_reply", CapabilityGrant::Allowed),
        ("thread_resolve", CapabilityGrant::Allowed),
        ("mark_ready", CapabilityGrant::Denied),
    ]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true)
        .with_reviewer_probe(Box::new(probe))
        .with_review_capability_floor([HostCapability::MarkReady].into_iter().collect());
    let (w, _e, rid1) = review_pending(&store, "v2-revfloor");

    sup.consume_requests(&store, NOW).unwrap();

    let read = reads.lock().unwrap();
    assert_eq!(read.len(), 1, "exactly one capability read");
    assert!(
        read[0].capabilities.iter().any(|c| c == "mark_ready"),
        "the configured floor's capability reaches the question set: {:?}",
        read[0].capabilities
    );
    drop(read);
    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(
        refusals,
        vec![(
            "reviewer_permission_unavailable".to_string(),
            "mark_ready".to_string()
        )],
        "an unconfirmed configured-floor grant refuses the launch"
    );
    assert!(invocation_for(&store, &rid1).is_none());
}

/// A reviewer identity bound under `discussion` is the same dedicated
/// identity the publish path resolves (#321): the preflight questions
/// its own actor and credential slot — never the `review` binding's —
/// and an unconfirmed grant refuses the launch closed.
#[test]
fn a_review_launch_probes_a_discussion_bound_reviewer_identity() {
    let root = tmp_root("review-discussion-denied");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, ..) = git_source(&root);
    let (probe, reads) = probe_reporting(&[
        ("repository_read", CapabilityGrant::Allowed),
        ("branch_read", CapabilityGrant::Allowed),
        ("review_feedback", CapabilityGrant::Allowed),
        ("thread_reply", CapabilityGrant::Allowed),
        ("thread_resolve", CapabilityGrant::Denied),
    ]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true)
        .with_reviewer_probe(Box::new(probe));
    let (w, _e, rid1) =
        review_pending_with_actors(&store, "v2-revdiscd", vec![discussion_binding()]);

    sup.consume_requests(&store, NOW).unwrap();

    let read = reads.lock().unwrap();
    assert_eq!(read.len(), 1, "exactly one capability read");
    assert_eq!(read[0].role, "discussion");
    assert_eq!(read[0].actor, "discussion-agent");
    assert_eq!(
        read[0].credential_ref.as_deref(),
        Some("env:TAISAN_TEST_DISCUSSION_CRED"),
        "the read pins the discussion binding's own credential slot"
    );
    drop(read);
    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(
        refusals,
        vec![(
            "reviewer_permission_unavailable".to_string(),
            "thread_resolve".to_string()
        )],
        "a discussion-bound reviewer's denied grant refuses the launch"
    );
    assert!(invocation_for(&store, &rid1).is_none());
}

/// A Work binding both review-lane roles proves each dedicated
/// identity against its own binding — two reads, each pinned to its
/// role's actor and credential slot — and only then launches (#321).
#[test]
fn a_review_launch_probes_every_bound_reviewer_identity() {
    let root = tmp_root("review-both-roles");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, ..) = git_source(&root);
    let (probe, reads) = probe_reporting(&[
        ("repository_read", CapabilityGrant::Allowed),
        ("branch_read", CapabilityGrant::Allowed),
        ("review_feedback", CapabilityGrant::Allowed),
        ("thread_reply", CapabilityGrant::Allowed),
        ("thread_resolve", CapabilityGrant::Allowed),
    ]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true)
        .with_reviewer_probe(Box::new(probe));
    let (w, _e, _rid1) = review_pending_with_actors(
        &store,
        "v2-revboth",
        vec![reviewer_binding(), discussion_binding()],
    );

    sup.consume_requests(&store, NOW).unwrap();

    let read = reads.lock().unwrap();
    assert_eq!(
        read.len(),
        2,
        "each bound reviewer identity is proven independently"
    );
    assert_eq!(read[0].role, "review");
    assert_eq!(read[0].actor, "review-agent");
    assert_eq!(
        read[0].credential_ref.as_deref(),
        Some("env:TAISAN_TEST_REVIEW_CRED")
    );
    assert_eq!(read[1].role, "discussion");
    assert_eq!(read[1].actor, "discussion-agent");
    assert_eq!(
        read[1].credential_ref.as_deref(),
        Some("env:TAISAN_TEST_DISCUSSION_CRED")
    );
    drop(read);
    assert!(
        dispatch_refusals(&store, &w)
            .iter()
            .all(|(code, _)| code != "reviewer_permission_unavailable"),
        "every bound identity proven — the gate passes"
    );
}

/// The configured `capabilities_required.discussion` floor composes
/// with the structural set for a discussion-bound binding (#321): the
/// configured capability reaches that binding's question set and an
/// unconfirmed grant refuses the launch.
#[test]
fn a_configured_discussion_floor_reaches_the_launch_gate() {
    let root = tmp_root("review-disc-floor");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, ..) = git_source(&root);
    let (probe, reads) = probe_reporting(&[
        ("repository_read", CapabilityGrant::Allowed),
        ("branch_read", CapabilityGrant::Allowed),
        ("review_feedback", CapabilityGrant::Allowed),
        ("thread_reply", CapabilityGrant::Allowed),
        ("thread_resolve", CapabilityGrant::Allowed),
        ("mark_ready", CapabilityGrant::Denied),
    ]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true)
        .with_reviewer_probe(Box::new(probe))
        .with_discussion_capability_floor([HostCapability::MarkReady].into_iter().collect());
    let (w, _e, rid1) =
        review_pending_with_actors(&store, "v2-revdiscfloor", vec![discussion_binding()]);

    sup.consume_requests(&store, NOW).unwrap();

    let read = reads.lock().unwrap();
    assert_eq!(read.len(), 1, "exactly one capability read");
    assert_eq!(read[0].role, "discussion");
    assert!(
        read[0].capabilities.iter().any(|c| c == "mark_ready"),
        "the configured discussion floor reaches the question set: {:?}",
        read[0].capabilities
    );
    drop(read);
    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(
        refusals,
        vec![(
            "reviewer_permission_unavailable".to_string(),
            "mark_ready".to_string()
        )],
        "an unconfirmed configured-floor grant refuses the launch"
    );
    assert!(invocation_for(&store, &rid1).is_none());
}

/// The remote dispatch path runs the same #321 gate before it records
/// anything: the credential that publishes review effects resolves
/// coordinator-side no matter where the worker runs, so a remote-
/// placed Review request with an unproven grant set refuses
/// `reviewer_permission_unavailable` — no operation, no binding, no
/// Invocation.
#[test]
fn a_remote_review_launch_refuses_naming_the_denied_reviewer_permission() {
    let root = tmp_root("review-remote-denied");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, ..) = git_source(&root);
    let (probe, ..) = probe_reporting(&[
        ("repository_read", CapabilityGrant::Allowed),
        ("branch_read", CapabilityGrant::Allowed),
        ("review_feedback", CapabilityGrant::Allowed),
        ("thread_reply", CapabilityGrant::Allowed),
        ("thread_resolve", CapabilityGrant::Denied),
    ]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true)
        .with_reviewer_probe(Box::new(probe));
    let mut cfg = config();
    cfg.host.actors.push(reviewer_binding());
    let (w, e, rid0) = admit_ex_cfg(&store, "v2-revremoted", vec![], vec![], vec![], &cfg);
    store
        .transact(|tx| tx.apply(&Effect::MarkRequestConsumed { request_id: rid0 }))
        .unwrap();
    let rid1 = format!("{}:inv:1", e.0);
    insert_request_placed(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
        Some(PlacementBinding {
            executor: "edge-1".into(),
            target: PlacementTarget::Remote,
            endpoint: Some(bound_endpoint()),
            schema_version: 1,
            config_digest: "0".repeat(64),
        }),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(
        refusals[0],
        (
            "reviewer_permission_unavailable".to_string(),
            "thread_resolve".to_string()
        )
    );
    // The refusal committed before the remote dispatch recorded
    // anything: no operation, no binding, no Invocation.
    store
        .transact(|tx| {
            assert!(tx.executor_binding(&rid1)?.is_none());
            assert!(tx.executor_operations_for_request(&rid1)?.is_empty());
            Ok(())
        })
        .unwrap();
    assert!(invocation_for(&store, &rid1).is_none());
    assert!(!pending_ids(&store).contains(&rid1));
    let exec = execution(&store, &e);
    assert_eq!(exec.state, ExecutionState::Paused);
    assert_eq!(exec.review_rounds_used, 0);
}

/// The dispatch port a resumed request reaches: it records each call
/// so the test can prove the pass drove all the way to the driver,
/// then answers `IncarnationDrift` — the park a request whose recorded
/// binding's incarnation is dead takes while reconcile decides (#756).
struct DriftDispatch {
    calls: std::sync::atomic::AtomicUsize,
}

impl workloop_exec::remote_dispatch::RemoteDispatch for DriftDispatch {
    fn dispatch(
        &self,
        _store: &dyn workloop_exec::remote_dispatch::RemoteStore,
        _request: &InvocationRequest,
        _invocation_id: &InvocationId,
        _body: &WorkerRequestBody,
        _launch: &workloop_exec::remote_dispatch::RemoteLaunch<'_>,
    ) -> Result<
        workloop_exec::remote_dispatch::RemoteDispatchOutcome,
        workloop_exec::remote_dispatch::RemoteDispatchError,
    > {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(
            workloop_exec::remote_dispatch::RemoteDispatchError::IncarnationDrift {
                detail: "the recorded incarnation is dead".into(),
            },
        )
    }

    fn session(
        &self,
        _endpoint: &workloop_core::placement::BoundEndpoint,
        _now_unix_ms: i64,
    ) -> Result<
        Box<dyn workloop_exec::remote_reconcile::RemoteTransport>,
        workloop_exec::remote_dispatch::RemoteDispatchError,
    > {
        Err(
            workloop_exec::remote_dispatch::RemoteDispatchError::Unavailable {
                detail: "no session in this test".into(),
            },
        )
    }
}

/// Regression (#768 review): the durable rows a crashed dispatch
/// leaves — an executor binding and its recorded-but-unanswered
/// `start` — mean the launch boundary is already crossed. Resuming
/// that remote Review request must skip the reviewer permission
/// preflight: the gate proved on the dispatch that recorded the
/// start, the endpoint's writer is possibly-live, and a probe
/// failure must never consume the request or pause its Execution
/// while reconcile still owns the binding. The pass drives straight
/// to the resume — no capability read, no refusal, the request
/// stays pending for the reconcile drive.
#[test]
fn a_remote_review_request_past_its_recorded_start_spends_no_probe() {
    let root = tmp_root("review-remote-resume");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, _produced) = git_source(&root);
    // The probe would deny every permission the gate asks about — if
    // the resume ran the preflight again the request would refuse
    // `reviewer_permission_unavailable` and pause the Execution.
    let (probe, reads) = probe_reporting(&[
        ("repository_read", CapabilityGrant::Denied),
        ("branch_read", CapabilityGrant::Denied),
        ("review_feedback", CapabilityGrant::Denied),
        ("thread_reply", CapabilityGrant::Denied),
        ("thread_resolve", CapabilityGrant::Denied),
    ]);
    let port = std::sync::Arc::new(DriftDispatch {
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true)
        .with_reviewer_probe(Box::new(probe))
        .with_remote_dispatch(port.clone());
    let mut cfg = config();
    cfg.host.actors.push(reviewer_binding());
    let (w, e, rid0) = admit_ex_cfg(&store, "v2-revresume", vec![], vec![], vec![], &cfg);
    store
        .transact(|tx| tx.apply(&Effect::MarkRequestConsumed { request_id: rid0 }))
        .unwrap();
    let rid1 = format!("{}:inv:1", e.0);
    insert_request_placed(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
        Some(PlacementBinding {
            executor: "edge-1".into(),
            target: PlacementTarget::Remote,
            endpoint: Some(bound_endpoint()),
            schema_version: 1,
            config_digest: "0".repeat(64),
        }),
    );
    // The rows the crashed first dispatch committed, in order: the
    // immutable request body (durable before any remote operation
    // exists), the endpoint binding, and its recorded-but-unanswered
    // `start` — the commit-before-send split leaves a possibly-live
    // writer no Invocation row can attest.
    let repository = WireRepository {
        host: "fixture".into(),
        repository: "repo".into(),
    };
    let mut wire = WorkerRequestV2 {
        format_version: WORKER_REQUEST_V2_FORMAT.into(),
        request_id: rid1.clone(),
        invocation_id: "inv-recorded".into(),
        request_digest: String::new(),
        store_id: store.transact(|tx| tx.store_id()).unwrap().0,
        work_id: w.0.clone(),
        execution_id: e.0.clone(),
        role: InvocationRole::Review,
        repository: repository.clone(),
        base: RequestBase {
            repository,
            object: base.clone(),
        },
        spec: SpecRef {
            revision: 1,
            digest: store
                .transact(|tx| tx.spec(&w, Some(1)))
                .unwrap()
                .unwrap()
                .digest,
        },
        workspace: WorkspaceGrant {
            workspace_id: format!("ws-{}", w.0),
            mount: "/workspace".into(),
            read_only: true,
        },
        budget: RequestBudget {
            deadline_unix_seconds: NOW + 3600,
            max_runtime_seconds: 1800,
            max_turns: 200,
            max_report_bytes: 1 << 20,
            max_log_bytes: 1 << 25,
            max_verification_commands: 8,
            max_continuation_refs: 4,
        },
        required_capabilities: RequiredCapabilities {
            role: InvocationRole::Review,
            protocol_versions: vec![WORKER_REQUEST_V2_FORMAT.into()],
            capabilities: vec![],
            resume: "unsupported".into(),
            verification_egress_hosts: vec![],
            verification_writable_paths: vec![],
        },
        continuation: vec![],
        task: TaskBody::CodeReview {
            target: workloop_core::worker_v2::DiffTarget {
                change: "cr-1".into(),
                base: base.clone(),
                head: "f".repeat(40),
                diff_digest: "d".repeat(64),
                target_revision: None,
            },
            review_source: ReviewSourceRef {
                source: "ghcr".into(),
                bytes: 4,
                digest: "0".repeat(64),
                source_revision: "rev-1".into(),
            },
        },
    };
    wire.request_digest = wire.digest();
    let body_digest = wire.digest();
    let fields = ExecutorBindingFields {
        installation_id: "inst-fixture".into(),
        endpoint_id: "edge-1".into(),
        endpoint_identity_digest: "e".repeat(64),
        bound_incarnation_id: "inc-1".into(),
        protocol_version: EXECUTOR_PROTOCOL_V1.into(),
        capabilities_digest: "c".repeat(64),
        launch_config_digest: "d".repeat(64),
        request_id: rid1.clone(),
        invocation_id: "inv-recorded".into(),
        request_digest: body_digest.clone(),
        deadline_unix_ms: (NOW + 3600) * 1000,
        limits: ExecutorLimits::default(),
    };
    let start = ExecutorCommandV1::new(
        ExecutorIdentity {
            installation_id: fields.installation_id.clone(),
            endpoint_id: fields.endpoint_id.clone(),
            endpoint_identity_digest: fields.endpoint_identity_digest.clone(),
            bound_incarnation_id: fields.bound_incarnation_id.clone(),
            request_id: rid1.clone(),
            invocation_id: fields.invocation_id.clone(),
            request_digest: fields.request_digest.clone(),
        },
        format!("{rid1}:start:1"),
        OperationKind::Start,
        serde_json::json!({}),
    )
    .unwrap();
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertWorkerRequestBody {
                body: WorkerRequestBody {
                    request_id: rid1.clone(),
                    format_version: WORKER_REQUEST_V2_FORMAT.into(),
                    canonical_body: wire.to_canonical_bytes(),
                    body_digest,
                },
            })?;
            tx.apply(&Effect::InsertExecutorBinding {
                binding: ExecutorBinding::new(fields).unwrap(),
            })?;
            tx.apply(&Effect::RecordExecutorCommand {
                operation: ExecutorOperation::new(&start).unwrap(),
            })?;
            Ok(())
        })
        .unwrap();

    sup.consume_requests(&store, NOW).unwrap();

    assert!(
        reads.lock().unwrap().is_empty(),
        "the resume spends no capability read — the preflight already proved on the recorded dispatch"
    );
    let refusals = dispatch_refusals(&store, &w);
    assert!(
        refusals.is_empty(),
        "no refusal — a possibly-live writer is reconcile's, never this gate's: {refusals:?}"
    );
    assert_eq!(
        port.calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the resume drove to the dispatch port, which parked it for reconcile"
    );
    assert!(invocation_for(&store, &rid1).is_none());
    assert!(
        pending_ids(&store).contains(&rid1),
        "the request stays pending — the drift park re-arms it for the reconcile drive"
    );
    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Ready,
        "the Execution is never paused on a recorded-start resume"
    );
}

// The adopted (review-only) Work has no acknowledged handoff — its
// workspace pins at the accepted target's head instead of the handoff
// base a lane Work produced (review-arming.md D2).
#[test]
fn an_adopted_review_pins_the_target_head_as_its_workspace_base() {
    let root = tmp_root("review-adopted");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let base = "1".repeat(40);
    let head = "2".repeat(40);
    let tip = "3".repeat(40);
    let req = ArmRequest {
        change: ChangeRequestRef {
            repository: repo(),
            change_request: ChangeRequestId::trusted("cr-9"),
            display_number: Some(9),
        },
        event_head: CommitRevision::new(repo(), head.clone()).unwrap(),
        source: ArmSource::Webhook,
        author: None,
        delivery: None,
        emitted_at_unix_seconds: Some(NOW),
        source_branch: Some("contributor/feature".into()),
        target_branch: Some("main".into()),
        base: Some(CommitRevision::new(repo(), base.clone()).unwrap()),
        target_revision: Some(CommitRevision::new(repo(), tip.clone()).unwrap()),
    };
    arm_review(&store, &config(), &req, NOW).unwrap();
    service_review_arms(&store, &config(), NOW + 300, &mut || NOW + 300, None, None).unwrap();
    let request = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.role == InvocationRole::Review)
        .expect("the adopted arm must mint a Review request");

    let body = build_request_body(
        &store,
        &dispatch_profile(&state_root, &root.join("src")),
        &request,
        "inv-adopted-1",
        NOW,
    )
    .unwrap();

    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    assert_eq!(
        wire.base.object, head,
        "the adopted workspace pins at the accepted target's head"
    );
    let TaskBody::CodeReview { target, .. } = &wire.task else {
        panic!("expected code_review task: {:?}", wire.task)
    };
    assert_eq!(
        target.base, base,
        "the diff base is the binding's host-read base"
    );
    assert_eq!(target.head, head);
    assert_eq!(target.target_revision.as_deref(), Some(tip.as_str()));
}

/// #704: a `resume --note` rides the next Coding request as a marked
/// trailing `constraints` entry — in `task.constraints` and inside the
/// retained goal body — while every spec-fixed input stays untouched.
#[test]
fn a_resume_note_lands_as_a_marked_trailing_constraint() {
    let root = tmp_root("resume-note");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid, _req0) = admit(&store, "v2-note", vec![]);

    // Pause the admitted Execution, then resume carrying the bounded
    // operator instruction.
    store
        .transact(|tx| {
            let mut e = tx.execution(&eid)?.expect("execution exists");
            let from = e.state.clone();
            e.state = ExecutionState::Paused;
            e.paused_since_unix_seconds = Some(NOW);
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: from,
            })
        })
        .unwrap();
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "v2-note-resume".into(),
            body: CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: Some("fix only the TS2554 errors".into()),
                work_id,
                expected_work_version: 1,
                execution_id: eid.clone(),
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");

    // The next mint consumes the note: the request row carries it, the
    // Execution row is cleared in the same commit.
    let admitted = store
        .transact(|tx| admit_queued(tx, &config(), &eid, NOW + 1))
        .unwrap()
        .expect("the resumed execution re-admits");
    assert_eq!(admitted.resume_note, None, "the mint consumed the note");
    let request = store
        .transact(|tx| tx.request(&format!("{}:inv:1", eid.0)))
        .unwrap()
        .expect("the second mint recorded a request row");
    assert_eq!(
        request.resume_note.as_deref(),
        Some("fix only the TS2554 errors")
    );

    let body = build_request_body(
        &store,
        &dispatch_profile(&state_root, &src),
        &request,
        "inv-note-1",
        NOW + 1,
    )
    .unwrap();
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    let TaskBody::Coding {
        goal,
        constraints,
        verification_argv,
        issues,
    } = &wire.task
    else {
        panic!("expected coding task: {:?}", wire.task)
    };
    assert_eq!(
        constraints.last().map(String::as_str),
        Some("operator-resume-note: fix only the TS2554 errors"),
        "the note is the trailing, visibly marked constraints entry"
    );
    assert!(issues.is_empty() && verification_argv.is_empty());
    // The goal body renders the same constraint list — the note is
    // visible in the worker's Markdown goal too.
    let resolved = BodyStore::new(state_root.to_path_buf())
        .resolve_at(store.body_catalog(), CAS_CATEGORY, &goal.body_ref)
        .unwrap()
        .expect("goal body resolves");
    let goal_text = String::from_utf8(resolved.bytes).unwrap();
    assert!(
        goal_text.contains("operator-resume-note: fix only the TS2554 errors"),
        "the retained goal renders the marked note: {goal_text}"
    );
}

#[test]
fn a_restart_replays_the_recorded_invocation_and_stored_body() {
    let root = tmp_root("restart");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-restart", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "hang", true);

    sup.consume_requests(&store, NOW).unwrap();
    wait_for(
        || execution(&store, &e).state == ExecutionState::Running,
        "execution running",
    );
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    let body_before = request_body(&store, &rid);
    let io_dir = invocation_io_root(&root.join("ws")).join(&invocation.id.0);
    assert!(io_dir.join("request.json").is_file());
    assert!(io_dir.join("out").is_dir());

    // The restart: a fresh supervisor over the same store and
    // workspace root must reconcile the recorded Invocation — never
    // rebuild the body, never spawn a second worker.
    drop(sup);
    let restarted = supervisor_v2(&root, &state_root, &src, "hang", true);
    restarted.run_once(&store, NOW + 1).unwrap();
    restarted.run_once(&store, NOW + 2).unwrap();

    let invocations: Vec<Invocation> = store
        .transact(|tx| tx.invocations_for_execution(&e))
        .unwrap();
    assert_eq!(invocations.len(), 1, "exactly one Invocation ever");
    assert_eq!(invocations[0].id, invocation.id);
    let body_after = request_body(&store, &rid);
    assert_eq!(
        body_after.canonical_body, body_before.canonical_body,
        "the persisted bytes are replayed verbatim"
    );
    assert_eq!(
        std::fs::read_dir(invocation_io_root(&root.join("ws")))
            .unwrap()
            .count(),
        1,
        "one per-Invocation tree"
    );

    // Stop the fixture so the test does not leak a writer.
    let version = store.transact(|tx| tx.work(&w)).unwrap().unwrap().version;
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "v2-restart-cancel".into(),
            body: CommandBody::Cancel {
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    for _ in 0..60 {
        restarted.drive_stops(&store, NOW).unwrap();
        if !execution_invocation(&store, &e, &invocation.id)
            .state
            .is_unresolved_writer()
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        !execution_invocation(&store, &e, &invocation.id)
            .state
            .is_unresolved_writer(),
        "the writer is stopped"
    );
}

#[test]
fn a_declaration_that_cannot_negotiate_abandons_before_any_worker() {
    let root = tmp_root("negotiation");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, _e, rid) = admit(&store, "v2-neg", vec![]);
    // No `--wire v2`: `describe` prints the legacy declaration, which
    // is not a `taisan.worker.declaration/1` envelope — the probe
    // answer cannot negotiate the request.
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", false);

    sup.consume_requests(&store, NOW).unwrap();

    // The body and Invocation are still the durable record — the
    // request was consumed — but the attempt is abandoned and the
    // launch refused; no worker process ever existed.
    let body = request_body(&store, &rid);
    assert!(body.verifies());
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert_eq!(invocation.state, InvocationState::Abandoned);
    let refusals = launch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        refusals[0].contains("declaration"),
        "the refusal names the declaration: {}",
        refusals[0]
    );
    assert!(
        !pending_ids(&store).contains(&rid),
        "the consumed request is terminal for its binding"
    );
    // The per-Invocation tree a refused launch may have partially
    // written is reclaimed.
    assert!(
        !invocation_io_root(&root.join("ws"))
            .join(&invocation.id.0)
            .exists(),
        "refused launch releases the invocation io tree"
    );
}

#[test]
fn the_invocation_io_sweep_reclaims_orphans_and_keeps_live_trees() {
    let root = tmp_root("sweep");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, _rid) = admit(&store, "v2-sweep", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "hang", true);
    sup.consume_requests(&store, NOW).unwrap();
    wait_for(
        || execution(&store, &e).state == ExecutionState::Running,
        "execution running",
    );
    let live = invocation_for(&store, &_rid).unwrap();

    let io_root = invocation_io_root(&root.join("ws"));
    // An orphan no unresolved Invocation names — the crash-between-
    // materialization-and-commit leftover.
    let orphan = io_root.join("inv-orphan");
    std::fs::create_dir_all(orphan.join("input")).unwrap();
    std::fs::write(orphan.join("request.json"), b"{}").unwrap();
    // A resolved Invocation's tree is equally reclaimable.
    let resolved = io_root.join("inv-resolved");
    std::fs::create_dir_all(&resolved).unwrap();
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-resolved".into()),
                    request_id: format!("{}:inv:9", e.0),
                    execution_id: e.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })
        })
        .unwrap();
    let keep = io_root.join(&live.id.0);
    assert!(keep.is_dir());

    sup.sweep_invocation_io(&store).unwrap();

    assert!(!orphan.exists(), "the orphan tree is reclaimed");
    assert!(
        !resolved.exists(),
        "a resolved invocation's tree is reclaimed"
    );
    assert!(keep.is_dir(), "the live invocation keeps its tree");

    // Stop the fixture so the test does not leak a writer.
    let version = store.transact(|tx| tx.work(&w)).unwrap().unwrap().version;
    handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "v2-sweep-cancel".into(),
            body: CommandBody::Cancel {
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    for _ in 0..60 {
        sup.drive_stops(&store, NOW).unwrap();
        if !execution_invocation(&store, &e, &live.id)
            .state
            .is_unresolved_writer()
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn record_terminal_only_v2_invocation(
    store: &SqliteStore,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    request_id: &str,
    base: &str,
) -> (Invocation, InvocationRequest) {
    let request = store
        .transact(|tx| tx.request(request_id))
        .unwrap()
        .expect("request recorded");
    let repository = WireRepository {
        host: "fixture".into(),
        repository: "repo".into(),
    };
    let invocation_id = format!("inv-{request_id}");
    let mut wire = WorkerRequestV2 {
        format_version: WORKER_REQUEST_V2_FORMAT.into(),
        request_id: request_id.into(),
        invocation_id: invocation_id.clone(),
        request_digest: String::new(),
        store_id: store.transact(|tx| tx.store_id()).unwrap().0,
        work_id: work_id.0.clone(),
        execution_id: execution_id.0.clone(),
        role: InvocationRole::Coding,
        repository: repository.clone(),
        base: RequestBase {
            repository,
            object: base.into(),
        },
        spec: SpecRef {
            revision: 1,
            digest: store
                .transact(|tx| tx.spec(work_id, Some(1)))
                .unwrap()
                .unwrap()
                .digest,
        },
        workspace: WorkspaceGrant {
            workspace_id: format!("ws-{}", work_id.0),
            mount: "/workspace".into(),
            read_only: false,
        },
        budget: RequestBudget {
            deadline_unix_seconds: NOW + 3600,
            max_runtime_seconds: 1800,
            max_turns: 200,
            max_report_bytes: 1 << 20,
            max_log_bytes: 1 << 25,
            max_verification_commands: 8,
            max_continuation_refs: 4,
        },
        required_capabilities: RequiredCapabilities {
            role: InvocationRole::Coding,
            protocol_versions: vec![WORKER_REQUEST_V2_FORMAT.into()],
            capabilities: vec![],
            resume: "unsupported".into(),
            verification_egress_hosts: vec![],
            verification_writable_paths: vec![],
        },
        continuation: vec![],
        task: TaskBody::Coding {
            goal: GoalRef {
                body_ref: "goal-1".into(),
                media_type: "text/markdown".into(),
                bytes: 4,
                digest: "0".repeat(64),
            },
            issues: vec![],
            constraints: vec![],
            verification_argv: vec![],
        },
    };
    wire.request_digest = wire.digest();
    let identity = ProcessIdentity {
        pid: 4242,
        started_at: "durable-start".into(),
        pgid: None,
    };
    let invocation = Invocation {
        id: InvocationId(invocation_id),
        request_id: request_id.into(),
        execution_id: execution_id.clone(),
        role: InvocationRole::Coding,
        state: InvocationState::Running,
        process_identity: Some(identity),
        required_artifacts: vec![],
        evidence_refs: vec![],
        descendants: vec![],
    };
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertWorkerRequestBody {
                body: WorkerRequestBody {
                    request_id: request_id.into(),
                    format_version: WORKER_REQUEST_V2_FORMAT.into(),
                    canonical_body: wire.to_canonical_bytes(),
                    body_digest: wire.digest(),
                },
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: invocation.clone(),
            })?;
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.into(),
            })?;
            Ok(())
        })
        .unwrap();
    (invocation, request)
}

/// A crash between persisting the running identity and reporting
/// `Running`, followed by a proven exit, must still ingest the bounded
/// report: the Invocation row's durable identity is the launch
/// acceptance the lost observation would have recorded. A scoped
/// `--work` pass must also leave the still-pending out tree alone so a
/// later pass can collect it.
#[test]
fn a_lost_running_report_is_collected_and_survives_a_scoped_io_sweep() {
    let root = tmp_root("report-lost-running");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (_src, base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-lost-running", vec![]);
    let (invocation, _request) = record_terminal_only_v2_invocation(&store, &w, &e, &rid, &base);
    let io_dir = invocation_io_root(&root.join("ws"))
        .join(workloop_exec::isolation::sanitize_key(&invocation.id.0));
    std::fs::create_dir_all(io_dir.join("out")).unwrap();
    std::fs::write(io_dir.join("out").join("report.json"), b"{}").unwrap();

    // Only the terminal fact for the durable identity is recorded; the
    // `Running` observation was lost with the crashed pass.
    record_process_observation(
        &store,
        &w,
        &e,
        &invocation,
        ProcessStateFact::Exited,
        Some(0),
    );
    assert!(
        report_facts(&store, &e).is_empty(),
        "the terminal fact alone does not collect during the observation transaction"
    );

    let sup = fixture_sup(
        PosixProcessControl,
        root.join("ws"),
        vec![fixture_bin(), "clean-exit".into()],
        config(),
    )
    .with_body_store(BodyStore::new(state_root.clone()));

    // A pass scoped to another Work defers this pending report, but its
    // io sweep must not reclaim the out tree before that collection.
    let other = WorkId("w-unrelated".into());
    sup.run_once_scoped(&store, NOW, Some(&other), &mut || NOW, Some(NOW + 10))
        .unwrap();
    assert!(
        io_dir.join("out").join("report.json").is_file(),
        "a pending report's out tree survives a scoped sweep"
    );

    // The next unscoped pass collects the report from the durable
    // terminal fact despite the lost `Running` observation. Consume any
    // follow-on role request first so this pass only exercises the
    // deferred report collection.
    for request in store.transact(|tx| tx.pending_requests()).unwrap() {
        store
            .transact(|tx| {
                tx.apply(&Effect::MarkRequestConsumed {
                    request_id: request.request_id,
                })
            })
            .unwrap();
    }
    sup.run_once(&store, NOW).unwrap();
    let facts = report_facts(&store, &e);
    let fact = the_report_fact(&facts);
    assert!(
        matches!(fact, ObservationFact::WorkerReport { .. }),
        "the report is ingested from the terminal-plus-durable-identity gate"
    );
}

#[test]
fn a_collector_fault_after_the_terminal_fact_still_reaps_the_child() {
    let root = tmp_root("report-reap");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (_w, _e, rid) = admit(&store, "v2-report-reap", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    sup.consume_requests(&store, NOW).unwrap();
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    let identity = invocation
        .process_identity
        .clone()
        .expect("the running identity is recorded");
    let io_dir = invocation_io_root(&root.join("ws"))
        .join(workloop_exec::isolation::sanitize_key(&invocation.id.0));
    wait_for(
        || io_dir.join("out").join("report.json").is_file(),
        "report.json on disk",
    );
    let port = PosixProcessControl;
    wait_for(
        || {
            matches!(
                port.inspect(&identity),
                workloop_core::ports::ProcessEvidence::Stopped { .. }
            )
        },
        "worker exit before report collection",
    );

    // Make report retention fail after the request bodies were
    // materialized: the CAS bodies root is replaced by a regular file,
    // so retaining the report body faults. The terminal observation is
    // committed before collection, so the Invocation resolves `Done`
    // and no later pass re-enters finish.
    let bodies = state_root.join("bodies");
    std::fs::remove_dir_all(&bodies).unwrap();
    std::fs::write(&bodies, b"not a directory").unwrap();
    assert!(
        sup.poll_invocations(&store, NOW).is_err(),
        "the collector fault surfaces to the pass"
    );
    assert!(
        !std::path::Path::new(&format!("/proc/{}", identity.pid)).exists(),
        "the proven-stopped child is reaped even though collection failed"
    );
}

#[test]
fn a_leftover_io_tree_from_a_crashed_attempt_is_rebuilt_never_trusted() {
    let root = tmp_root("crash-io");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (_w, _e, rid) = admit(&store, "v2-crashio", vec![]);
    // The crash-between-materialization-and-launch leftover: an orphan
    // tree under the deterministic per-Invocation name carrying bytes
    // no durable record vouches for. The first allocation in a fresh
    // store is `inv-1`.
    let orphan = invocation_io_root(&root.join("ws")).join("inv-1");
    std::fs::create_dir_all(orphan.join("input")).unwrap();
    std::fs::create_dir_all(orphan.join("out")).unwrap();
    std::fs::write(orphan.join("request.json"), b"{\"forged\":true}").unwrap();
    std::fs::write(orphan.join("input").join("goal.md"), b"forged").unwrap();
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);

    sup.consume_requests(&store, NOW).unwrap();

    // Materialization rebuilt the tree from durable state: the request
    // file is the stored canonical body verbatim, never the leftover.
    let body = request_body(&store, &rid);
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert_eq!(invocation.id.0, "inv-1");
    let io_dir = invocation_io_root(&root.join("ws")).join("inv-1");
    assert_eq!(
        std::fs::read(io_dir.join("request.json")).unwrap(),
        body.canonical_body,
        "the rebuilt request.json is the durable body, not the leftover"
    );
    // The rebuilt goal.md is the catalogue-resolved body the wire ref
    // names — never the leftover bytes.
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    let TaskBody::Coding { goal, .. } = &wire.task else {
        panic!("expected coding task")
    };
    let resolved = BodyStore::new(state_root.to_path_buf())
        .resolve_at(store.body_catalog(), CAS_CATEGORY, &goal.body_ref)
        .unwrap()
        .expect("goal body resolves");
    assert_eq!(
        std::fs::read(io_dir.join("input").join("goal.md")).unwrap(),
        resolved.bytes,
        "the rebuilt goal.md is the catalogue body the wire ref names"
    );
}

#[test]
fn without_the_v2_profile_the_v1_path_leaves_no_request_body() {
    let root = tmp_root("v1compat");
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, _e, rid) = admit(&store, "v1-compat", vec![]);
    let handoff = layout(&root);
    std::fs::create_dir_all(&handoff.workspace_root).unwrap();
    let sup = fixture_sup(
        PosixProcessControl,
        handoff.workspace_root.clone(),
        vec![fixture_bin(), "clean-exit".into()],
        config(),
    )
    .with_handoff(handoff);
    let _ = src;

    sup.consume_requests(&store, NOW).unwrap();

    // The legacy path consumes through its own export record — no v2
    // body row is ever fabricated for it.
    assert!(
        store
            .transact(|tx| tx.worker_request_body(&rid))
            .unwrap()
            .is_none(),
        "the v1 path writes no v2 request body"
    );
    let _ = w;
}

/// A store wrapper that commits a `Paused` transition in the first
/// transaction after the consume commit's launch-authorization read —
/// the racing stop/cancel the spawn-boundary recheck exists to catch
/// (`docs/v0.3.md` §14.8). The flip lands after the post-consume
/// `Ready` read returns but before the read-role launch path reaches
/// `port.spawn`, so only the recheck immediately before spawn can
/// still observe it.
struct PauseAfterConsumeRead<'a> {
    inner: &'a SqliteStore,
    request_id: String,
    execution_id: ExecutionId,
    invocation_seen: std::cell::Cell<bool>,
    flipped: std::cell::Cell<bool>,
}

impl Store for PauseAfterConsumeRead<'_> {
    fn transact<R>(
        &self,
        f: impl FnOnce(&mut dyn TxView) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        let out = self.inner.transact(f)?;
        if self.flipped.get() {
            return Ok(out);
        }
        if self.invocation_seen.get() {
            // The consume commit already landed; the transact that
            // just returned is the post-consume authorization read.
            // Commit the racing pause now — every later read,
            // including the spawn-boundary recheck, sees it.
            self.flipped.set(true);
            self.inner.transact(|tx| {
                let exec = tx.execution(&self.execution_id)?.expect("execution");
                let mut next = exec.clone();
                next.state = ExecutionState::Paused;
                next.pause_reason = Some("racing stop".into());
                next.paused_since_unix_seconds = Some(NOW);
                tx.apply(&Effect::UpdateExecution {
                    execution: next,
                    expected_state: ExecutionState::Ready,
                })?;
                Ok(())
            })?;
        } else if self
            .inner
            .transact(|tx| tx.invocation_for_request(&self.request_id))?
            .is_some()
        {
            self.invocation_seen.set(true);
        }
        Ok(out)
    }

    fn body_catalog(&self) -> &dyn BodyCatalog {
        self.inner.body_catalog()
    }
}

/// A stop committed in the window between the post-consume
/// authorization read and the spawn itself — while the read-role
/// launch path is still preparing — must block the launch: the
/// recorded Invocation abandons and no worker process ever exists.
/// The InvariantCheck role is the sharp case: its launch path runs
/// no durable `workspace::prepare` gates, so the spawn-boundary
/// recheck is the only authorization read left before `port.spawn`.
#[test]
fn a_stop_racing_launch_preparation_abandons_before_spawn() {
    let root = tmp_root("racing-stop");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-race", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    std::fs::create_dir_all(sup.workspace_of(&w)).unwrap();
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );

    let racing = PauseAfterConsumeRead {
        inner: &store,
        request_id: rid1.clone(),
        execution_id: e.clone(),
        invocation_seen: std::cell::Cell::new(false),
        flipped: std::cell::Cell::new(false),
    };
    sup.consume_requests(&racing, NOW).unwrap();

    assert!(
        racing.flipped.get(),
        "the racing pause committed inside the launch window"
    );
    let invocation = invocation_for(&store, &rid1).expect("check invocation");
    assert_eq!(
        invocation.state,
        InvocationState::Abandoned,
        "the spawn-boundary recheck abandoned the prepared invocation"
    );
    assert!(invocation.process_identity.is_none(), "no process started");
    assert_eq!(
        execution(&store, &e).state,
        ExecutionState::Paused,
        "the racing stop stands — the launch never revived it"
    );
    assert!(
        !pending_ids(&store).contains(&rid1),
        "the consumed request is terminal for its binding"
    );
}

/// A request deadline that elapses while the launch is being
/// prepared — after the pass-start read `build_request_body`
/// validated against — must still block the spawn: the
/// spawn-boundary recheck reads the clock again, abandons the
/// recorded Invocation, and no worker process ever exists.
#[test]
fn a_deadline_elapsed_during_launch_preparation_abandons_before_spawn() {
    let root = tmp_root("race-deadline");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-dline", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    std::fs::create_dir_all(sup.workspace_of(&w)).unwrap();
    // The deadline lands inside the launch window: valid against the
    // pass timestamp `build_request_body` checks, elapsed by the time
    // the spawn boundary re-reads the clock.
    store
        .transact(|tx| {
            let mut exec = tx.execution(&e)?.expect("execution");
            exec.budget.runtime_limit_seconds = 60;
            exec.started_unix_seconds = Some(NOW);
            tx.apply(&Effect::UpdateExecution {
                execution: exec,
                expected_state: ExecutionState::Ready,
            })?;
            Ok(())
        })
        .unwrap();
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );

    let mut clock = || NOW + 120;
    sup.consume_requests_scoped(&store, NOW, None, &mut clock, None)
        .unwrap();

    let invocation = invocation_for(&store, &rid1).expect("check invocation");
    assert_eq!(
        invocation.state,
        InvocationState::Abandoned,
        "the spawn-boundary deadline recheck abandoned the prepared invocation"
    );
    assert!(invocation.process_identity.is_none(), "no process started");
    // The consumed request is terminal for its binding — a silent
    // abandon would park the Execution `Ready` with no observation to
    // drive it on, so the boundary reports the refusal.
    assert_eq!(
        launch_refusals(&store, &w),
        vec!["request deadline elapsed during launch preparation".to_string()],
        "the spawn-boundary abandon reports its refusal"
    );
}

/// #710: the request deadline derives from the Execution's
/// active-runtime bound — `started + runtime_limit` shifted by the
/// durably recorded `paused_seconds_total` — not the raw wall instant.
/// A pause that spanned the old deadline is excluded, so a resumed
/// Execution whose active budget remains still dispatches, and the
/// wire budget reports the pause-shifted instant and remainder; the
/// executor binding re-derives its deadline from this same wire value.
#[test]
fn a_resumed_request_deadline_excludes_recorded_pause_time() {
    let root = tmp_root("pause-deadline");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _produced) = git_source(&root);
    let (_w, e, rid0) = admit(&store, "v2-pause", vec![]);
    // Started 2h ago under a 1h limit but paused 90 min durably: the
    // old `started + limit` wall instant is spent, the active bound
    // still holds 30 min.
    store
        .transact(|tx| {
            let mut exec = tx.execution(&e)?.expect("execution");
            exec.budget.runtime_limit_seconds = 3600;
            exec.started_unix_seconds = Some(NOW - 7200);
            exec.paused_seconds_total = 5400;
            tx.apply(&Effect::UpdateExecution {
                execution: exec,
                expected_state: ExecutionState::Ready,
            })?;
            Ok(())
        })
        .unwrap();
    let request = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.request_id == rid0)
        .expect("request pending");

    let body = build_request_body(
        &store,
        &dispatch_profile(&state_root, &src),
        &request,
        "inv-pause-1",
        NOW,
    )
    .unwrap();
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    assert_eq!(
        wire.budget.deadline_unix_seconds,
        NOW + 1800,
        "the wire deadline shifts by the recorded pause span"
    );
    assert_eq!(
        wire.budget.max_runtime_seconds, 1800,
        "the remaining budget is what the active-time deadline implies"
    );
}

/// The review leg launches inside its own per-Invocation snapshot —
/// a refused or abandoned review launch releases only that scratch,
/// never `ws-<work>`, the artifact and recovery source
/// `run_recovery_scoped` and `drive_handoffs` still read. The racing
/// stop lands the same abandonment the refuse paths take; the
/// checkout outlives it.
#[test]
fn an_abandoned_review_launch_never_releases_the_shared_checkout() {
    let root = tmp_root("review-ws-kept");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-review-race", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    };
    let head = CommitRevision::new(repo(), produced.clone()).unwrap();
    open_change_target(&store, &w, &change, &head, "main");
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );
    // The checkout the review would have run in — a surviving marker
    // proves the abandonment released nothing.
    let ws = sup.workspace_of(&w);
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::write(ws.join("artifact.json"), b"{}").unwrap();

    // The pause lands after the post-consume `Ready` read: the
    // review's workspace resolves, then the spawn-boundary
    // authorization read sees the stopped Execution.
    let racing = PauseAfterConsumeRead {
        inner: &store,
        request_id: rid1.clone(),
        execution_id: e.clone(),
        invocation_seen: std::cell::Cell::new(false),
        flipped: std::cell::Cell::new(false),
    };
    sup.consume_requests(&racing, NOW).unwrap();

    assert!(
        racing.flipped.get(),
        "the racing pause committed inside the launch window"
    );
    let invocation = invocation_for(&store, &rid1).expect("review invocation");
    assert_eq!(invocation.state, InvocationState::Abandoned);
    assert!(invocation.process_identity.is_none(), "no process started");
    assert!(
        ws.join("artifact.json").is_file(),
        "the abandoned review launch never releases the shared checkout"
    );
}

/// #764: a review on an adopted (review-only) Work launches inside a
/// populated checkout — the per-Invocation snapshot checked out at
/// the bound target head and carrying the bound target base — never
/// the shared `ws-<work>` checkout nothing ever prepares. The assertion
/// runs the review worker's own diff shape inside the launch's
/// workspace — `git diff --name-status -z <base> <head>`, the exact
/// call the production failure could not run on the empty mount —
/// and the shared `ws-<work>` stays writer-owned: review activity
/// neither populates nor touches it, so a later writer's prepare
/// meets the absent state it already handles.
#[test]
fn a_review_on_an_adopted_work_launches_in_a_populated_checkout() {
    let root = tmp_root("review-adopted-ws");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, head) = git_source(&root);
    let w = adopt_bound_work(&store, "cr-adopt-reviewws", 21, &head, &base);
    // Dispatch refuses while the target branch is unobserved — an
    // adopted binding's revision is only the fallback until a poller
    // pins where `main` sits.
    observe_branch_state(
        &store,
        &w,
        &CommitRevision::new(repo(), head.clone()).unwrap(),
    );
    let sup = supervisor_v2_argv(&root, &state_root, &src, v2_argv("clean-exit", &[]));
    let e = store
        .transact(|tx| tx.executions_for_work(&w))
        .unwrap()
        .into_iter()
        .next()
        .map(|e| e.id)
        .expect("adopt minted the Execution");
    // Adopt leaves the Execution `Queued`; the dispatch gate only
    // launches for `Ready`.
    store
        .transact(|tx| {
            let exec = tx.execution(&e)?.expect("execution exists");
            let mut next = exec.clone();
            next.state = ExecutionState::Ready;
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: exec.state.clone(),
            })
        })
        .unwrap();
    let rid = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid).unwrap_or_else(|| {
        panic!(
            "review invocation: dispatch={:?} launch={:?} pending={:?} exec={:?}",
            dispatch_refusals(&store, &w),
            launch_refusals(&store, &w),
            pending_ids(&store),
            execution(&store, &e).state
        )
    });
    assert_eq!(
        invocation.state,
        InvocationState::Running,
        "the review launch was not refused: {:?}",
        launch_refusals(&store, &w)
    );
    // The shared checkout stays writer-owned — the review never
    // populated it, so a later writer's prepare meets the absent
    // state it already handles, never an unreceipted tree.
    assert!(
        !sup.workspace_of(&w).exists(),
        "the review never populates the shared ws-<work>"
    );
    // The launch's workspace is the per-Invocation snapshot — a real
    // clone pinned at the bound head that resolves the bound base.
    let snapshot = workloop_exec::isolation::scratch_root(&root.join("ws")).join(format!(
        "check-{}",
        workloop_exec::isolation::sanitize_key(&invocation.id.0)
    ));
    assert!(
        snapshot.join(".git").is_dir(),
        "the snapshot is a real repository"
    );
    assert_eq!(git(&snapshot, &["rev-parse", "HEAD"]), head);
    let diff = git(
        &snapshot,
        &[
            "-c",
            "safe.directory=*",
            "diff",
            "--name-status",
            "-z",
            &base,
            &head,
        ],
    );
    assert!(
        diff.contains("seed.txt"),
        "the bound diff resolves inside the launch's checkout: {diff:?}"
    );

    // A second review Invocation — the review a settled lane re-arms
    // or a retry Execution's own request — rebuilds its own snapshot
    // the same way; the finished Invocation's is reclaimed with it.
    drive_to_done(&sup, &store, &rid);
    assert!(
        !snapshot.exists(),
        "the snapshot is reclaimed with the Invocation"
    );
    let rid2 = format!("{}:inv:2", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid2,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );
    // Dispatch admits only a Ready execution — a retry round puts the
    // lane back before its next review request is consumed.
    let exec = execution(&store, &e);
    let mut next = exec.clone();
    next.state = ExecutionState::Ready;
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: exec.state.clone(),
            })
        })
        .unwrap();
    sup.consume_requests(&store, NOW).unwrap();
    let invocation2 = invocation_for(&store, &rid2).expect("second review invocation");
    assert_eq!(
        invocation2.state,
        InvocationState::Running,
        "the second review launch was not refused: {:?}",
        launch_refusals(&store, &w)
    );
    let snapshot2 = workloop_exec::isolation::scratch_root(&root.join("ws")).join(format!(
        "check-{}",
        workloop_exec::isolation::sanitize_key(&invocation2.id.0)
    ));
    assert_eq!(git(&snapshot2, &["rev-parse", "HEAD"]), head);
    git(
        &snapshot2,
        &[
            "-c",
            "safe.directory=*",
            "diff",
            "--name-status",
            "-z",
            &base,
            &head,
        ],
    );
    assert!(
        !sup.workspace_of(&w).exists(),
        "the retried review still never populates ws-<work>"
    );
}

/// Shadow verdict 08d01d93 FIND-018 / INV-012: the adopted-artifact
/// provenance mint records its `recorded_seq` from the global durable
/// event sequence, the same sequence domain handoff rows use for the
/// verification FIFO queue — never the isolated `adopted_artifact` id
/// counter (whose small values would overtake older handoff waiters
/// and corrupt `queue_age_events`).
#[test]
fn adopted_artifact_mint_records_global_enqueue_sequence() {
    let root = tmp_root("adopted-mint-seq");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, head) = git_source(&root);
    let w = adopt_bound_work(&store, "cr-adopt-mint-seq", 41, &head, &base);
    observe_branch_state(
        &store,
        &w,
        &CommitRevision::new(repo(), head.clone()).unwrap(),
    );
    let sup = supervisor_v2_argv(&root, &state_root, &src, v2_argv("clean-exit", &[]));
    let e = store
        .transact(|tx| tx.executions_for_work(&w))
        .unwrap()
        .into_iter()
        .next()
        .map(|e| e.id)
        .expect("adopt minted the Execution");
    store
        .transact(|tx| {
            let exec = tx.execution(&e)?.expect("execution exists");
            let mut next = exec.clone();
            next.state = ExecutionState::Ready;
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: exec.state.clone(),
            })
        })
        .unwrap();
    let rid = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );

    let before = store.transact(|tx| tx.alloc_seq()).unwrap();
    sup.consume_requests(&store, NOW).unwrap();
    let after = store.transact(|tx| tx.alloc_seq()).unwrap();

    let artifact_id = format!("adopted/{}/{}", w.0, head);
    let artifact = store
        .transact(|tx| tx.adopted_artifact(&artifact_id))
        .unwrap()
        .expect("dispatch minted the adopted provenance row");
    assert!(
        artifact.recorded_seq > before && artifact.recorded_seq < after,
        "the adopted row's queue sequence {} must sit in the global event sequence \
         domain ({}, {}), not the isolated id counter: {artifact:?}",
        artifact.recorded_seq,
        before,
        after
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// #764: the bound fork point need not be reachable from the adopted
/// head — a rebased change's `base` is a sibling commit the head's
/// history never names. The snapshot still carries it: the bound
/// head is fetched from the durable repository the sweep exported
/// its closure into, then `base` is backfilled by raw-sha fetch from
/// the configured source mirror — the trusted store `build_staging`
/// already fetches raw objects from under the same upload-pack
/// allowance.
#[test]
fn a_review_snapshot_imports_a_fork_point_unreachable_from_the_head() {
    let root = tmp_root("review-rebased");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    // A source where the bound base never appears in the adopted
    // head's history: `main` holds the recorded fork point, the
    // `rebased` branch carries a root commit of its own.
    let src = root.join("source");
    std::fs::create_dir_all(&src).unwrap();
    git(&src, &["init", "-b", "main"]);
    git(&src, &["config", "user.email", "t@t"]);
    git(&src, &["config", "user.name", "t"]);
    git(&src, &["config", "uploadpack.allowAnySHA1InWant", "true"]);
    std::fs::write(src.join("seed.txt"), "base").unwrap();
    git(&src, &["add", "."]);
    git(&src, &["commit", "-m", "base"]);
    let base = git(&src, &["rev-parse", "HEAD"]);
    git(&src, &["checkout", "--orphan", "rebased"]);
    git(&src, &["rm", "-rf", "."]);
    std::fs::write(src.join("seed.txt"), "rebased").unwrap();
    git(&src, &["add", "."]);
    git(&src, &["commit", "-m", "rebased head"]);
    let head = git(&src, &["rev-parse", "HEAD"]);
    let w = adopt_bound_work(&store, "cr-rebased-review", 23, &head, &base);
    observe_branch_state(
        &store,
        &w,
        &CommitRevision::new(repo(), base.clone()).unwrap(),
    );
    // The handoff repository holds only the swept head's closure —
    // the fork point stays mirror-only, so the snapshot's clone
    // carries the head but not the base.
    let bare = layout(&root).repository;
    git(
        &bare,
        &[
            "fetch",
            src.to_str().unwrap(),
            "+refs/heads/rebased:refs/heads/rebased",
        ],
    );
    assert_eq!(git(&bare, &["cat-file", "-t", &head]), "commit");
    let sup = supervisor_v2_argv(&root, &state_root, &src, v2_argv("clean-exit", &[]));
    let e = store
        .transact(|tx| tx.executions_for_work(&w))
        .unwrap()
        .into_iter()
        .next()
        .map(|e| e.id)
        .expect("adopt minted the Execution");
    store
        .transact(|tx| {
            let exec = tx.execution(&e)?.expect("execution exists");
            let mut next = exec.clone();
            next.state = ExecutionState::Ready;
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: exec.state.clone(),
            })
        })
        .unwrap();
    let rid = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid).expect("review invocation");
    assert_eq!(
        invocation.state,
        InvocationState::Running,
        "the review launch was not refused: {:?}",
        launch_refusals(&store, &w)
    );
    let snapshot = workloop_exec::isolation::scratch_root(&root.join("ws")).join(format!(
        "check-{}",
        workloop_exec::isolation::sanitize_key(&invocation.id.0)
    ));
    assert_eq!(git(&snapshot, &["rev-parse", "HEAD"]), head);
    assert_eq!(
        git(&snapshot, &["cat-file", "-t", &base]),
        "commit",
        "the unreachable fork point was imported"
    );
    let diff = git(
        &snapshot,
        &[
            "-c",
            "safe.directory=*",
            "diff",
            "--name-status",
            "-z",
            &base,
            &head,
        ],
    );
    assert!(
        diff.contains("seed.txt"),
        "the bound diff resolves inside the launch's checkout: {diff:?}"
    );
}

/// A bound `base` naming a non-commit object — head's own tree —
/// never launches the review: the bound fork point is proven
/// `cat-file -t == commit` exactly as the remote workspace builder
/// requires, and a hex sha that resolves to a tree is a malformed
/// binding, refused through the same launch path.
#[test]
fn a_review_with_a_non_commit_bound_base_is_refused() {
    let root = tmp_root("review-tree-base");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, head) = git_source(&root);
    // The tree bound as `base` is a real object inside head's own
    // closure — every store that carries head carries it, so only a
    // type check (never an existence probe) refuses it.
    let tree = git(&src, &["rev-parse", &format!("{head}^{{tree}}")]);
    let w = adopt_bound_work(&store, "cr-tree-base", 29, &head, &tree);
    observe_branch_state(
        &store,
        &w,
        &CommitRevision::new(repo(), head.clone()).unwrap(),
    );
    let sup = supervisor_v2_argv(&root, &state_root, &src, v2_argv("clean-exit", &[]));
    let e = store
        .transact(|tx| tx.executions_for_work(&w))
        .unwrap()
        .into_iter()
        .next()
        .map(|e| e.id)
        .expect("adopt minted the Execution");
    store
        .transact(|tx| {
            let exec = tx.execution(&e)?.expect("execution exists");
            let mut next = exec.clone();
            next.state = ExecutionState::Ready;
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: exec.state.clone(),
            })
        })
        .unwrap();
    let rid = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = launch_refusals(&store, &w);
    assert!(
        refusals.iter().any(|r| r.contains("bound base")),
        "a non-commit bound base refuses the launch: {refusals:?}"
    );
    let invocation = invocation_for(&store, &rid).expect("review invocation recorded");
    assert_eq!(invocation.state, InvocationState::Abandoned);
    assert!(invocation.process_identity.is_none(), "no process started");
}

/// The snapshot imports only the bound objects — a clone would copy
/// every advertised ref into the worker-visible `.git`, and for the
/// installation-wide handoff repository every Work's export with
/// them (worker-requirements R25). Fetching the bound head by sha
/// leaves foreign commits and every source ref behind.
#[test]
fn a_review_snapshot_exposes_only_the_bound_objects() {
    let root = tmp_root("review-bound-objects");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, head) = git_source(&root);
    let w = adopt_bound_work(&store, "cr-bound-objects", 31, &head, &base);
    observe_branch_state(
        &store,
        &w,
        &CommitRevision::new(repo(), head.clone()).unwrap(),
    );
    // The handoff repository — installation-wide — carries the bound
    // head under one export ref and a foreign Work's artifact commit
    // under another; a clone would import both into the review
    // worker's checkout.
    git(&src, &["checkout", "-b", "foreign"]);
    std::fs::write(src.join("foreign.txt"), "other work").unwrap();
    git(&src, &["add", "."]);
    git(&src, &["commit", "-m", "foreign artifact"]);
    let foreign = git(&src, &["rev-parse", "HEAD"]);
    git(&src, &["checkout", "main"]);
    let bare = layout(&root).repository;
    git(
        &bare,
        &[
            "fetch",
            src.to_str().unwrap(),
            "+refs/heads/main:refs/taisan/artifacts/w-a/head",
        ],
    );
    git(
        &bare,
        &[
            "fetch",
            src.to_str().unwrap(),
            "+refs/heads/foreign:refs/taisan/artifacts/w-b/head",
        ],
    );
    let sup = supervisor_v2_argv(&root, &state_root, &src, v2_argv("clean-exit", &[]));
    let e = store
        .transact(|tx| tx.executions_for_work(&w))
        .unwrap()
        .into_iter()
        .next()
        .map(|e| e.id)
        .expect("adopt minted the Execution");
    store
        .transact(|tx| {
            let exec = tx.execution(&e)?.expect("execution exists");
            let mut next = exec.clone();
            next.state = ExecutionState::Ready;
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: exec.state.clone(),
            })
        })
        .unwrap();
    let rid = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid).expect("review invocation");
    assert_eq!(
        invocation.state,
        InvocationState::Running,
        "the review launch was not refused: {:?}",
        launch_refusals(&store, &w)
    );
    let snapshot = workloop_exec::isolation::scratch_root(&root.join("ws")).join(format!(
        "check-{}",
        workloop_exec::isolation::sanitize_key(&invocation.id.0)
    ));
    assert_eq!(git(&snapshot, &["rev-parse", "HEAD"]), head);
    assert!(
        git(&snapshot, &["for-each-ref"]).is_empty(),
        "no source ref lands in the worker-visible .git"
    );
    let foreign_probe = std::process::Command::new("git")
        .arg("-C")
        .arg(&snapshot)
        .args(["cat-file", "-e", &foreign])
        .output()
        .unwrap();
    assert!(
        !foreign_probe.status.success(),
        "another Work's artifact commit never entered the snapshot"
    );
}

/// The producing workspace is worker-writable and never a fetch
/// source (the fetch-direction contract): a `.git` the worker
/// planted there — even a symlink a stat would follow — cannot
/// steer a supervisor fetch through it. The bound head resolves
/// from the installation-owned handoff repository.
#[test]
fn a_review_never_reads_the_producing_workspace() {
    let root = tmp_root("review-no-ws-source");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-review-nows", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    };
    let head = CommitRevision::new(repo(), produced.clone()).unwrap();
    open_change_target(&store, &w, &change, &head, "main");
    // The worker owns its workspace: swap `.git` for a symlink. Any
    // read of the workspace as a git source — probe, clone, or
    // fetch — would trip on it; the snapshot must never look.
    let ws = sup.workspace_of(&w);
    std::fs::create_dir_all(&ws).unwrap();
    let decoy = root.join("decoy-repo");
    std::fs::create_dir_all(&decoy).unwrap();
    std::os::unix::fs::symlink(&decoy, ws.join(".git")).unwrap();
    let rid = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid).expect("review invocation");
    assert_eq!(
        invocation.state,
        InvocationState::Running,
        "the review launch was not refused: {:?}",
        launch_refusals(&store, &w)
    );
    let snapshot = workloop_exec::isolation::scratch_root(&root.join("ws")).join(format!(
        "check-{}",
        workloop_exec::isolation::sanitize_key(&invocation.id.0)
    ));
    assert_eq!(git(&snapshot, &["rev-parse", "HEAD"]), produced);
}

/// A bound head only the producing workspace carries refuses: the
/// untrusted `ws-<work>` is never a fetch source, so a commit that
/// exists nowhere else — not exported to the handoff repository,
/// not in the operator mirror — cannot launch a review.
#[test]
fn a_review_whose_head_lives_only_in_the_untrusted_workspace_is_refused() {
    let root = tmp_root("review-ws-only-head");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, _unused) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-review-wsonly", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    // The bound head is reachable only inside the worker-writable
    // checkout: the writer's commit lives in `ws-<work>/.git` and no
    // sweep has exported it — the handoff repository and the
    // configured mirror never saw it.
    let ws = sup.workspace_of(&w);
    git(
        &root,
        &["clone", src.to_str().unwrap(), ws.to_str().unwrap()],
    );
    git(&ws, &["config", "user.email", "t@t"]);
    git(&ws, &["config", "user.name", "t"]);
    std::fs::write(ws.join("unpublished.txt"), "ws only").unwrap();
    git(&ws, &["add", "."]);
    git(&ws, &["commit", "-m", "workspace-only commit"]);
    let head = git(&ws, &["rev-parse", "HEAD"]);
    done_writer_with_handoff(&store, &w, &e, &rid0, &base, &head);
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    };
    open_change_target(
        &store,
        &w,
        &change,
        &CommitRevision::new(repo(), head.clone()).unwrap(),
        "main",
    );
    let rid = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid).expect("review invocation recorded");
    let refusals = launch_refusals(&store, &w);
    assert!(
        refusals.iter().any(|r| r.contains("bound head")),
        "a head only the untrusted workspace carries refuses: {refusals:?} invocation: {:?}",
        invocation.state
    );
    assert_eq!(invocation.state, InvocationState::Abandoned);
    assert!(invocation.process_identity.is_none(), "no process started");
}

/// A bound fork point the mirror lost still launches: a lane Work's
/// `base` the sweep already imported into the handoff repository is a
/// trusted custody object — the snapshot backfills it from that
/// store, not only the operator mirror.
#[test]
fn a_review_snapshot_backfills_a_fork_point_from_the_handoff_repo() {
    let root = tmp_root("review-handoff-base");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    // The mirror carries only an orphan produced commit — the bound
    // fork point is not part of its closure and not in the mirror.
    let src = root.join("source");
    std::fs::create_dir_all(&src).unwrap();
    git(&src, &["init", "-b", "feat"]);
    git(&src, &["config", "user.email", "t@t"]);
    git(&src, &["config", "user.name", "t"]);
    git(&src, &["config", "uploadpack.allowAnySHA1InWant", "true"]);
    std::fs::write(src.join("seed.txt"), "produced").unwrap();
    git(&src, &["add", "."]);
    git(&src, &["commit", "-m", "produced"]);
    let produced = git(&src, &["rev-parse", "HEAD"]);
    let fork = root.join("fork-store");
    std::fs::create_dir_all(&fork).unwrap();
    git(&fork, &["init", "-b", "main"]);
    git(&fork, &["config", "user.email", "t@t"]);
    git(&fork, &["config", "user.name", "t"]);
    git(&fork, &["config", "uploadpack.allowAnySHA1InWant", "true"]);
    std::fs::write(fork.join("seed.txt"), "base").unwrap();
    git(&fork, &["add", "."]);
    git(&fork, &["commit", "-m", "fork point"]);
    let base = git(&fork, &["rev-parse", "HEAD"]);
    let (w, e, rid0) = admit(&store, "v2-review-hbase", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    // Custody: the handoff repository carries the produced commit and
    // the imported fork point — mirror-side base coverage is gone.
    let bare = layout(&root).repository;
    git(
        &bare,
        &[
            "fetch",
            src.to_str().unwrap(),
            "+refs/heads/*:refs/taisan/imported/*",
        ],
    );
    git(
        &bare,
        &["fetch", fork.to_str().unwrap(), &format!("+{base}")],
    );
    assert_eq!(git(&bare, &["cat-file", "-t", &base]), "commit");
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    };
    let head = CommitRevision::new(repo(), produced.clone()).unwrap();
    open_change_target(&store, &w, &change, &head, "main");
    let rid = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid).expect("review invocation");
    assert_eq!(
        invocation.state,
        InvocationState::Running,
        "the review launch was not refused: {:?}",
        launch_refusals(&store, &w)
    );
    let snapshot = workloop_exec::isolation::scratch_root(&root.join("ws")).join(format!(
        "check-{}",
        workloop_exec::isolation::sanitize_key(&invocation.id.0)
    ));
    assert_eq!(git(&snapshot, &["rev-parse", "HEAD"]), produced);
    assert_eq!(
        git(&snapshot, &["cat-file", "-t", &base]),
        "commit",
        "the fork point the mirror no longer carries backfilled from custody"
    );
}

/// A request deadline that elapses while the launch is still being
/// prepared — declaration, materialization, workspace — is caught at
/// the spawn boundary: the recorded Invocation abandons and no
/// worker process starts, and the prepared writer workspace goes
/// with it. The tick deadline is unset so the pass's only clock read
/// is the spawn-boundary recheck itself; `now` built the request
/// body while the deadline still held.
#[test]
fn a_deadline_elapsed_during_preparation_releases_the_writer_workspace() {
    let root = tmp_root("racing-deadline");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (_w, _e, rid) = admit(&store, "v2-deadline", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);

    let mut clock = || i64::MAX;
    sup.consume_requests_scoped(&store, NOW, None, &mut clock, None)
        .unwrap();

    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert_eq!(invocation.state, InvocationState::Abandoned);
    assert!(invocation.process_identity.is_none(), "no process started");
    assert!(
        !pending_ids(&store).contains(&rid),
        "the consumed request is terminal for its binding"
    );
    assert!(
        !sup.workspace_of(&_w).exists(),
        "the prepared writer workspace is released — its receipt is bound \
         to the abandoned request and would wedge a Coding retry"
    );
    let receipt = sup
        .workspace_of(&_w)
        .parent()
        .expect("the workspace has a control-area parent")
        .join(".prepare")
        .join(format!(
            "{}.receipt.json",
            workloop_exec::isolation::sanitize_key(&_w.0)
        ));
    assert!(
        !receipt.exists(),
        "the receipt goes with the workspace — a surviving receipt still \
         refuses the retry on 'receipt belongs to another request'"
    );
}

/// The preserved-tree archive travels with the managed workspace: a
/// launch that abandons at the spawn-boundary gate releases `ws-<work>`
/// and reclaims `.archive/ws-<work>` with it — displaced evidence
/// accumulates only while the workspace it documents is alive.
#[test]
fn an_abandoned_writer_launch_reclaims_the_workspace_archive() {
    let root = tmp_root("archive-release");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (_w, _e, rid) = admit(&store, "v2-arch-rel", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);

    // Evidence a previous retry displaced, held under the same
    // `.archive/ws-<work>` the archive path writes.
    let archive = sup
        .workspace_of(&_w)
        .parent()
        .expect("the workspace has a control-area parent")
        .join(".archive")
        .join(format!("ws-{}", _w.0));
    std::fs::create_dir_all(archive.join("preserved-00000000000000000001-000000-abcdef0123456789"))
        .unwrap();

    let mut clock = || i64::MAX;
    sup.consume_requests_scoped(&store, NOW, None, &mut clock, None)
        .unwrap();

    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert_eq!(invocation.state, InvocationState::Abandoned);
    assert!(
        !sup.workspace_of(&_w).exists(),
        "the prepared writer workspace is released"
    );
    assert!(
        !archive.exists(),
        "the archive goes with the managed workspace it documents"
    );
}

/// A v2 supervisor over a caller-chosen worker argv — the
/// declaration-drift and transport-failure cases need argv shapes
/// `supervisor_v2`'s fixed `--wire v2` tail does not produce.
fn supervisor_v2_argv(
    root: &Path,
    state_root: &Path,
    src: &Path,
    argv: Vec<String>,
) -> Supervisor<PosixProcessControl> {
    let handoff = layout(root);
    std::fs::create_dir_all(&handoff.workspace_root).unwrap();
    fixture_sup(
        PosixProcessControl,
        handoff.workspace_root.clone(),
        argv,
        config(),
    )
    .with_handoff(handoff)
    .with_v2_dispatch(dispatch_profile(state_root, src))
}

/// A `taisan.worker.declaration/1` envelope with caller-chosen
/// roles/capabilities — the `--decl-file` surface lets a real fixture
/// process declare exactly the drifted surface a test needs.
fn v2_decl(roles: &[&str], capabilities: &[&str]) -> String {
    serde_json::json!({
        "format_version": "taisan.worker.declaration/1",
        "adapter": "workloop-fixture-worker",
        "adapter_version": "1.0.0",
        "runtime": {"product": "fixture-runtime", "version": "fixture-1.0.0"},
        "protocol_versions": [
            "taisan.worker.request/2",
            "taisan.worker.report/2",
        ],
        "roles": roles,
        "capabilities": capabilities,
        "resume": "unsupported",
        "checkpoints": "workspace_commits",
        "runtime_artifact_store": null,
        "local_retries": "runtime_internal",
    })
    .to_string()
}

/// A worker whose `describe` never answers — here a real `/bin/false`
/// child exiting non-zero — is `adapter.declaration_unavailable`: an
/// explicit configuration repair recorded before any launch, never a
/// degraded start.
#[test]
fn an_unanswered_declaration_is_a_configuration_repair() {
    let root = tmp_root("decl-silent");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, _e, rid) = admit(&store, "v2-silent", vec![]);
    let sup = supervisor_v2_argv(&root, &state_root, &src, vec!["/bin/false".into()]);

    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert_eq!(invocation.state, InvocationState::Abandoned);
    assert!(invocation.process_identity.is_none());
    let refusals = launch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        refusals[0].contains("declaration_unavailable"),
        "the refusal names the unanswered declaration: {}",
        refusals[0]
    );
    // #580: the refusal carries the probe's proven failure detail —
    // `exit 1` where /bin/false exists, a refused spawn where it does
    // not — plus the spent bounded-attempt count: diagnosable without
    // repro.
    assert!(
        refusals[0].contains("exit 1") || refusals[0].contains("spawn refused"),
        "the refusal carries the probe's failure detail: {}",
        refusals[0]
    );
    assert!(
        refusals[0].contains("3 describe attempts exhausted"),
        "the refusal names the bounded attempts spent: {}",
        refusals[0]
    );
    assert!(!pending_ids(&store).contains(&rid));
}

/// #580: when every bounded describe attempt fails, the refusal
/// records the probe's own stderr — bounded, single-line — so a
/// systemd-context failure is diagnosable from the record alone.
#[test]
fn a_describe_probe_refusal_carries_the_probes_stderr() {
    let root = tmp_root("decl-stderr");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, _e, rid) = admit(&store, "v2-stderr", vec![]);
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        vec![
            "/bin/sh".into(),
            "-c".into(),
            "echo no such worker: binary missing >&2; exit 3".into(),
        ],
    );

    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert_eq!(invocation.state, InvocationState::Abandoned);
    let refusals = launch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        refusals[0].contains("exit 3"),
        "the refusal names the probe's exit status: {}",
        refusals[0]
    );
    assert!(
        refusals[0].contains("no such worker: binary missing"),
        "the refusal carries the probe's stderr detail: {}",
        refusals[0]
    );
    assert!(!pending_ids(&store).contains(&rid));
}

/// #580: a describe probe that flakes once is retried inside the
/// bounded budget — the flag file proves the first attempt failed,
/// and the launch still proceeds on the retry's declaration.
#[test]
fn a_flaky_describe_probe_is_retried_and_the_launch_proceeds() {
    let root = tmp_root("decl-flake");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, _e, rid) = admit(&store, "v2-flake", vec![]);
    // A worker whose first `describe` exits non-zero — every later
    // call delegates to the real fixture. The flag file records that
    // the failing attempt actually ran.
    let flag = root.join("flaked");
    let wrapper = root.join("flaky-worker.sh");
    std::fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\nfor a in \"$@\"; do [ \"$a\" = describe ] && is_describe=1; done\n\
             if [ -n \"${{is_describe:-}}\" ] && [ ! -f \"{flag}\" ]; then\n\
             \ttouch \"{flag}\"\n\techo transient describe flake >&2\n\texit 1\n\
             fi\nexec \"{bin}\" \"$@\"\n",
            flag = flag.display(),
            bin = fixture_bin(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(
        &wrapper,
        <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o755),
    )
    .unwrap();
    let argv = vec![
        wrapper.to_string_lossy().into_owned(),
        "clean-exit".into(),
        "--wire".into(),
        "v2".into(),
    ];
    let sup = supervisor_v2_argv(&root, &state_root, &src, argv);

    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);

    assert!(
        flag.exists(),
        "the first describe attempt failed as scripted"
    );
    assert!(
        launch_refusals(&store, &w).is_empty(),
        "a single flake never refuses the launch"
    );
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert!(
        invocation.process_identity.is_some(),
        "the retry declared and the worker launched: {invocation:?}"
    );
}

/// A declaration that answers but does not offer the request's role
/// is `adapter.role_mismatch` — the launch is refused before any
/// worker process exists.
#[test]
fn a_declaration_lacking_the_request_role_refuses_launch() {
    let root = tmp_root("decl-role");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, _e, rid) = admit(&store, "v2-role", vec![]);
    let decl = root.join("decl.json");
    std::fs::write(
        &decl,
        v2_decl(
            &["review"],
            &["workspace_write", "artifact_json", "process_control"],
        ),
    )
    .unwrap();
    let argv = vec![
        fixture_bin(),
        "clean-exit".into(),
        "--decl-file".into(),
        decl.to_string_lossy().into_owned(),
    ];
    let sup = supervisor_v2_argv(&root, &state_root, &src, argv);

    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert_eq!(invocation.state, InvocationState::Abandoned);
    assert!(invocation.process_identity.is_none());
    let refusals = launch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        refusals[0].contains("role_mismatch"),
        "the refusal names the role mismatch: {}",
        refusals[0]
    );
    assert!(!pending_ids(&store).contains(&rid));
}

/// A declaration missing a required capability is
/// `capability.missing` — the exact §5.2 negotiation, never a
/// best-effort launch.
#[test]
fn a_declaration_missing_a_required_capability_refuses_launch() {
    let root = tmp_root("decl-cap");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, _e, rid) = admit(&store, "v2-cap", vec![]);
    let decl = root.join("decl.json");
    std::fs::write(
        &decl,
        v2_decl(
            &["coding", "fix", "invariant_check", "review"],
            &["workspace_write", "process_control"],
        ),
    )
    .unwrap();
    let argv = vec![
        fixture_bin(),
        "clean-exit".into(),
        "--decl-file".into(),
        decl.to_string_lossy().into_owned(),
    ];
    let sup = supervisor_v2_argv(&root, &state_root, &src, argv);

    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert_eq!(invocation.state, InvocationState::Abandoned);
    assert!(invocation.process_identity.is_none());
    let refusals = launch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        refusals[0].contains("capability.missing"),
        "the refusal names the missing capability: {}",
        refusals[0]
    );
    assert!(!pending_ids(&store).contains(&rid));
}

/// A request whose recorded binding no longer matches the freshly
/// declared runtime is a configuration repair — the binding is
/// immutable, the drift is named, and no worker starts under it.
#[test]
fn a_bound_request_whose_runtime_drifts_is_a_configuration_repair() {
    let root = tmp_root("decl-drift");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, _e, rid) = admit(&store, "v2-drift", vec![]);
    let argv = vec![
        fixture_bin(),
        "clean-exit".into(),
        "--wire".into(),
        "v2".into(),
    ];
    // The binding the request recorded when it bound: the real
    // declaration's capability surface, but a runtime version the
    // worker no longer reports — the upgrade happened after binding.
    let (_declared, surface) = workloop_exec::adapter::observe_worker_declaration_v2(
        &PosixProcessControl,
        &argv,
        &root,
        &workloop_core::ports::WorkerEnv::default(),
    )
    .expect("the fixture declares its v2 surface");
    let mut binding = surface.binding(&argv);
    binding.runtime_version = "fixture-9.9.9".into();
    store
        .transact(|tx| {
            tx.apply(&Effect::BindRequestAdapter {
                request_id: rid.clone(),
                binding: binding.clone(),
            })
        })
        .unwrap();
    let sup = supervisor_v2_argv(&root, &state_root, &src, argv);

    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert_eq!(invocation.state, InvocationState::Abandoned);
    assert!(invocation.process_identity.is_none());
    let refusals = launch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        refusals[0].contains("runtime.version_mismatch"),
        "the refusal names the runtime drift: {}",
        refusals[0]
    );
    // The refused request keeps its recorded binding — a later
    // configuration can never retarget it.
    let request = store
        .transact(|tx| tx.request(&rid))
        .unwrap()
        .expect("request row");
    assert_eq!(
        request.adapter_binding.map(|b| b.runtime_version),
        Some("fixture-9.9.9".to_string())
    );
    assert!(!pending_ids(&store).contains(&rid));
}

/// A `taisan.worker.declaration/1` envelope for the scripted port —
/// the same surface the fixture prints under `--wire v2`.
fn scripted_v2_declaration() -> String {
    v2_decl(
        &["coding", "fix", "invariant_check", "review"],
        &["workspace_write", "artifact_json", "process_control"],
    )
}

/// A spawn whose outcome is lost — `SpawnError::Unknown` — leaves the
/// recorded Invocation `Prepared` with no process identity: unknown,
/// never retried. A later pass reconciles the recorded Invocation and
/// re-binds the orphaned writer its launch signature still names; it
/// cannot start a second writer for the consumed request.
#[test]
fn an_unknown_spawn_outcome_stays_unknown_and_never_starts_a_second_writer() {
    use workloop_core::ports::ProbeOutcome;
    use workloop_exec::scripted::{ScriptedProcessControl, SpawnPlan};

    let root = tmp_root("spawn-unknown");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-unknown", vec![]);
    let _ = w;
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: scripted_v2_declaration().into_bytes(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let handoff = layout(&root);
    std::fs::create_dir_all(&handoff.workspace_root).unwrap();
    let sup = fixture_sup(
        port.clone(),
        handoff.workspace_root.clone(),
        vec!["scripted-worker".into()],
        config(),
    )
    .with_handoff(handoff)
    .with_v2_dispatch(dispatch_profile(&state_root, &src));

    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert_eq!(
        invocation.state,
        InvocationState::Prepared,
        "an unknown spawn outcome is never guessed"
    );
    assert!(invocation.process_identity.is_none());
    assert_eq!(
        port.spawn_calls(),
        1,
        "the unknown outcome consumed exactly one start attempt"
    );

    // Reconciliation finds the orphaned writer by the v2 transport
    // signature and re-binds it through the same durable commit a
    // normal launch uses — the unknown writer is recovered, never
    // replaced.
    sup.consume_requests(&store, NOW + 1).unwrap();
    sup.run_once(&store, NOW + 2).unwrap();
    assert_eq!(
        port.spawn_calls(),
        1,
        "no second writer ever starts for the consumed request"
    );
    let invocations: Vec<Invocation> = store
        .transact(|tx| tx.invocations_for_execution(&e))
        .unwrap();
    assert_eq!(invocations.len(), 1, "exactly one Invocation ever");
    assert_eq!(
        invocations[0].state,
        InvocationState::Running,
        "the orphaned writer is re-bound, not left unidentified"
    );
    assert!(invocations[0].process_identity.is_some());
    assert!(!pending_ids(&store).contains(&rid));
}

/// A lost v2 launch is re-bound by the command line the spawn
/// actually exec'd — `argv run --request <path> --out <path>`, never
/// the bare adapter argv. Searching only the bare argv leaves the
/// orphaned writer unmatchable: never re-bound, and eventually
/// declared absent on directory occupancy alone while still running.
#[test]
fn a_lost_v2_launch_is_rebound_by_its_transport_signature() {
    use workloop_core::ports::ProbeOutcome;
    use workloop_exec::scripted::{ScriptedProcessControl, SpawnPlan};

    let root = tmp_root("v2-orphan-rebind");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (_w, _e, rid) = admit(&store, "v2-orphan", vec![]);
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: scripted_v2_declaration().into_bytes(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let handoff = layout(&root);
    std::fs::create_dir_all(&handoff.workspace_root).unwrap();
    let sup = fixture_sup(
        port.clone(),
        handoff.workspace_root.clone(),
        vec!["scripted-worker".into()],
        config(),
    )
    .with_handoff(handoff)
    .with_v2_dispatch(dispatch_profile(&state_root, &src));

    sup.consume_requests(&store, NOW).unwrap();
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert_eq!(invocation.state, InvocationState::Prepared);
    assert!(invocation.process_identity.is_none());

    // The orphaned writer is still live carrying the v2 transport
    // command line — reconciliation re-binds it through the same
    // durable commit a normal launch uses.
    sup.poll_invocations(&store, NOW + 1).unwrap();
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert_eq!(
        invocation.state,
        InvocationState::Running,
        "the orphan is re-bound, never replaced"
    );
    assert!(invocation.process_identity.is_some());
    assert_eq!(
        port.spawn_calls(),
        1,
        "re-binding never starts a second writer"
    );
}

/// A lost v2 launch never re-binds a process running the bare
/// adapter argv: the spawn exec'd only the transport-shaped line, so
/// the bare argv is not a signature — a foreign process carrying just
/// those words inside the launch directory stays an unexplained
/// occupant, never adopted, inspected, or signaled as this launch's
/// writer.
#[test]
fn a_lost_v2_launch_never_binds_a_bare_argv_lookalike() {
    use workloop_core::ports::ProbeOutcome;
    use workloop_exec::scripted::{ScriptedProcessControl, SpawnPlan};

    let root = tmp_root("v2-orphan-lookalike");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (_w, _e, rid) = admit(&store, "v2-lookalike", vec![]);
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: scripted_v2_declaration().into_bytes(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let handoff = layout(&root);
    std::fs::create_dir_all(&handoff.workspace_root).unwrap();
    let sup = fixture_sup(
        port.clone(),
        handoff.workspace_root.clone(),
        vec!["scripted-worker".into()],
        config(),
    )
    .with_handoff(handoff)
    .with_v2_dispatch(dispatch_profile(&state_root, &src));

    sup.consume_requests(&store, NOW).unwrap();
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert_eq!(invocation.state, InvocationState::Prepared);
    // The real writer is gone; a foreign process running just the
    // bare adapter argv inside the launch directory is the only live
    // lookalike.
    port.exit_all(0);
    let lost = port.spawned()[0].pid;
    port.adopt_child_with(lost, "scripted-worker");

    sup.poll_invocations(&store, NOW + 1).unwrap();
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert!(
        invocation.process_identity.is_none(),
        "a bare-argv lookalike is never this launch's writer"
    );
    assert_ne!(
        invocation.state,
        InvocationState::Running,
        "the lookalike was never re-bound"
    );
}

// === Worker report evidence collection (`taisan.worker.report/2`,
// docs/v0.3.md §6) ==============================================

/// The `WorkerReport`/`WorkerReportConflict` facts recorded against
/// one Execution, in observation order.
fn report_facts(store: &SqliteStore, execution_id: &ExecutionId) -> Vec<ObservationFact> {
    store
        .transact(|tx| tx.observations_for_execution(execution_id))
        .unwrap()
        .into_iter()
        .map(|o| o.fact)
        .filter(|f| {
            matches!(
                f,
                ObservationFact::WorkerReport { .. } | ObservationFact::WorkerReportConflict { .. }
            )
        })
        .collect()
}

/// Record one process observation against an Invocation's recorded
/// identity for a direct `report_v2::collect` call.
fn record_process_observation(
    store: &SqliteStore,
    work: &WorkId,
    execution: &ExecutionId,
    invocation: &Invocation,
    state: ProcessStateFact,
    exit_code: Option<i32>,
) {
    let identity = invocation
        .process_identity
        .as_ref()
        .map(|i| format!("{}@{}", i.pid, i.started_at))
        .expect("the writer identity is recorded");
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work.clone()),
            subject_execution_id: Some(execution.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: invocation.id.clone(),
                process_identity: identity,
                state,
                exit_code,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// Record the two required process observations for a direct
/// `report_v2::collect` call: the launch-acceptance `Running` fact and
/// the terminal `Exited` fact for the same recorded identity.
fn record_required_process_observations(
    store: &SqliteStore,
    work: &WorkId,
    execution: &ExecutionId,
    invocation: &Invocation,
) {
    record_process_observation(
        store,
        work,
        execution,
        invocation,
        ProcessStateFact::Running,
        None,
    );
    record_process_observation(
        store,
        work,
        execution,
        invocation,
        ProcessStateFact::Exited,
        Some(0),
    );
}

/// Drive passes until the Invocation resolves `Done` — the same loop
/// the materialization test uses.
fn drive_to_done(sup: &Supervisor<PosixProcessControl>, store: &SqliteStore, rid: &str) {
    for _ in 0..100 {
        sup.run_once(store, NOW).unwrap();
        if invocation_state(store, rid) == Some(InvocationState::Done) {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("invocation {rid} did not resolve Done");
}

/// Fixture argv for the v2 transport plus report-shaping flags:
/// `[fixture, <mode>, --wire v2, <extra>...]`.
fn v2_argv(mode: &str, extra: &[&str]) -> Vec<String> {
    let mut argv = vec![
        fixture_bin(),
        mode.to_string(),
        "--wire".into(),
        "v2".into(),
    ];
    for flag in extra {
        argv.push((*flag).to_string());
    }
    argv
}

/// Run one v2 dispatch whose fixture worker shapes its report via
/// `--report-mode`, drive it to `Done`, and return the recorded
/// report facts plus the handles a caller needs to resolve evidence.
fn run_report_mode(
    tag: &str,
    mode: &str,
    extra: &[&str],
) -> (
    SqliteStore,
    PathBuf,
    WorkId,
    ExecutionId,
    String,
    Vec<ObservationFact>,
) {
    let root = tmp_root(tag);
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, &format!("v2-report-{tag}"), vec![]);
    let sup = supervisor_v2_argv(&root, &state_root, &src, v2_argv(mode, extra));
    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);
    let facts = report_facts(&store, &e);
    (store, state_root, w, e, rid, facts)
}

/// The single accepted `WorkerReport` fact, panicking on anything
/// else — every class test asserts exactly one report observation.
fn the_report_fact(facts: &[ObservationFact]) -> &ObservationFact {
    assert_eq!(facts.len(), 1, "exactly one report fact: {facts:?}");
    match &facts[0] {
        ObservationFact::WorkerReport { .. } => &facts[0],
        other => panic!("expected WorkerReport, got {other:?}"),
    }
}

#[test]
fn a_finished_v2_invocation_records_classified_report_evidence() {
    let (store, state_root, _w, e, rid, facts) = run_report_mode("ok", "clean-exit", &[]);
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport {
        invocation_id,
        request_id,
        classification,
        report,
        log,
        ..
    } = fact
    else {
        unreachable!()
    };
    assert_eq!(request_id, &rid);
    assert_eq!(*classification, ReportClassification::Success);
    assert!(invocation_id.0.starts_with("inv-"));

    // The retained report bytes resolve through the CAS and parse as
    // the exact envelope the worker wrote — echoing this request.
    let report = report.as_ref().expect("report bytes retained");
    assert!(!report.truncated);
    assert!(report.bytes > 0);
    let bodies = BodyStore::new(state_root.to_path_buf());
    let resolved = bodies
        .resolve(store.body_catalog(), &report.body_id)
        .unwrap()
        .expect("retained report body resolves");
    let reparsed: WorkerReportV2 = serde_json::from_slice(&resolved.bytes).unwrap();
    assert_eq!(reparsed.status, WorkerReportStatus::Success);
    assert_eq!(reparsed.request_id, rid);
    assert_eq!(reparsed.invocation_id, invocation_id.0);

    // The measured runtime.log retention is recorded alongside.
    let log = log.as_ref().expect("runtime.log retained");
    assert!(!log.truncated);
    assert!(log.bytes > 0);

    // Report evidence carries no lifecycle authority: it is neither
    // material progress nor a failure class — exit-zero and worker
    // claims cannot move the Execution by themselves.
    assert_eq!(material_progress_basis(fact), None);
    assert_eq!(classify_failure(fact), None);
    let _ = e;
}

#[test]
fn a_negative_report_is_recorded_distinct_from_success() {
    let (_store, _state_root, _w, _e, _rid, facts) =
        run_report_mode("neg", "clean-exit", &["--report-mode", "negative"]);
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport {
        classification,
        report,
        ..
    } = fact
    else {
        unreachable!()
    };
    assert_eq!(*classification, ReportClassification::Negative);
    assert!(report.is_some(), "the negative envelope is retained");
}

#[test]
fn an_unavailable_report_is_recorded_distinct_from_negative() {
    let (_store, _state_root, _w, _e, _rid, facts) =
        run_report_mode("unavail", "clean-exit", &["--report-mode", "unavailable"]);
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport { classification, .. } = fact else {
        unreachable!()
    };
    assert_eq!(*classification, ReportClassification::Unavailable);
}

#[test]
fn a_provider_refusal_is_a_typed_failure_not_a_retry() {
    let (_store, _state_root, _w, _e, _rid, facts) =
        run_report_mode("refused", "clean-exit", &["--report-mode", "refused"]);
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport { classification, .. } = fact else {
        unreachable!()
    };
    assert_eq!(
        *classification,
        ReportClassification::Failure {
            code: "provider_refused".into()
        }
    );
}

#[test]
fn a_missing_report_is_absent_never_empty_success() {
    let (_store, _state_root, _w, _e, _rid, facts) =
        run_report_mode("skip", "clean-exit", &["--report-mode", "skip"]);
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport {
        classification,
        report,
        log,
        ..
    } = fact
    else {
        unreachable!()
    };
    assert_eq!(*classification, ReportClassification::Absent);
    assert!(report.is_none(), "absent carries no report body");
    assert!(log.is_some(), "the runtime.log evidence is still kept");
}

#[test]
fn a_malformed_report_is_invalid_with_its_raw_bytes_retained() {
    let (store, state_root, _w, _e, _rid, facts) =
        run_report_mode("malformed", "clean-exit", &["--report-mode", "malformed"]);
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport {
        classification,
        report,
        ..
    } = fact
    else {
        unreachable!()
    };
    let ReportClassification::Invalid { reasons } = classification else {
        panic!("expected invalid, got {classification:?}")
    };
    assert!(
        reasons.iter().any(|r| r.starts_with("report.malformed")),
        "malformed reason recorded: {reasons:?}"
    );
    let report = report.as_ref().expect("invalid raw bytes retained");
    let bodies = BodyStore::new(state_root.to_path_buf());
    let resolved = bodies
        .resolve(store.body_catalog(), &report.body_id)
        .unwrap()
        .expect("retained invalid body resolves");
    assert_eq!(resolved.bytes, b"{not json");
}

#[test]
fn a_report_for_another_invocation_is_invalid_and_never_adopted() {
    let (_store, _state_root, _w, _e, _rid, facts) = run_report_mode(
        "wrongid",
        "clean-exit",
        &["--report-mode", "wrong_identity"],
    );
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport { classification, .. } = fact else {
        unreachable!()
    };
    let ReportClassification::Invalid { reasons } = classification else {
        panic!("expected invalid, got {classification:?}")
    };
    assert!(
        reasons.iter().any(|r| r == "report.wrong_invocation"),
        "wrong_invocation reason recorded: {reasons:?}"
    );
    assert!(
        !reasons.iter().any(|r| r == "report.wrong_request"),
        "the request binding itself matched: {reasons:?}"
    );
}

#[test]
fn an_oversize_report_is_invalid_before_parsing() {
    let (store, state_root, _w, _e, _rid, facts) =
        run_report_mode("oversize", "clean-exit", &["--report-mode", "oversize"]);
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport {
        classification,
        report,
        ..
    } = fact
    else {
        unreachable!()
    };
    let ReportClassification::Invalid { reasons } = classification else {
        panic!("expected invalid, got {classification:?}")
    };
    assert!(
        reasons.iter().any(|r| r == "report.oversize"),
        "oversize reason recorded: {reasons:?}"
    );
    // Only the bounded prefix is retained, marked truncated — never
    // the unbounded tail.
    let report = report.as_ref().expect("bounded prefix retained");
    assert!(report.truncated);
    assert_eq!(report.bytes, 1 << 20, "the dispatch max_report_bytes");
    let bodies = BodyStore::new(state_root.to_path_buf());
    let resolved = bodies
        .resolve(store.body_catalog(), &report.body_id)
        .unwrap()
        .expect("prefix body resolves");
    assert_eq!(resolved.bytes.len() as u64, 1 << 20);
}

/// The declared fan-out ceiling is enforced at ingestion, not only
/// later by the gate binder: a valid envelope carrying more member
/// claims than the contract bound is `invalid(report.oversize)` and
/// retains no parsed claim.
#[test]
fn an_oversize_verdict_member_set_is_invalid_at_ingestion() {
    let flood = serde_json::Value::Array(
        (0..=MAX_REPORT_MEMBERS)
            .map(|i| serde_json::json!({"key": format!("f-{i}"), "summary": "s"}))
            .collect(),
    )
    .to_string();
    let (_store, _state_root, _w, _e, _rid, facts) = run_report_mode(
        "member-overflow",
        "clean-exit",
        &["--report-mode", "findings", "--findings", &flood],
    );
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport {
        classification,
        report,
        ..
    } = fact
    else {
        unreachable!()
    };
    assert_eq!(
        *classification,
        ReportClassification::Invalid {
            reasons: vec!["report.oversize".into()]
        }
    );
    assert!(
        report.as_ref().is_some_and(|r| !r.truncated),
        "the whole under-byte-bound report is retained as invalid evidence"
    );
}

#[test]
fn a_symlinked_report_is_unsafe_never_followed() {
    let (_store, _state_root, _w, _e, _rid, facts) =
        run_report_mode("symlink", "clean-exit", &["--report-mode", "symlink"]);
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport {
        classification,
        report,
        log,
        ..
    } = fact
    else {
        unreachable!()
    };
    let ReportClassification::Invalid { reasons } = classification else {
        panic!("expected invalid, got {classification:?}")
    };
    assert!(
        reasons.iter().any(|r| r == "report.unsafe_path"),
        "unsafe_path reason recorded: {reasons:?}"
    );
    assert!(report.is_none(), "a symlink is never read as evidence");
    assert!(log.is_some(), "the regular runtime.log is still kept");
}

#[test]
fn an_unreadable_report_is_invalid_and_the_invocation_still_finishes() {
    let (_store, _state_root, _w, _e, _rid, facts) =
        run_report_mode("unreadable", "clean-exit", &["--report-mode", "unreadable"]);
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport {
        classification,
        report,
        log,
        ..
    } = fact
    else {
        unreachable!()
    };
    let ReportClassification::Invalid { reasons } = classification else {
        panic!("expected invalid, got {classification:?}")
    };
    assert!(
        reasons.iter().any(|r| r == "report.unreadable"),
        "unreadable reason recorded: {reasons:?}"
    );
    assert!(
        report.is_none(),
        "no bytes retained from an unreadable file"
    );
    assert!(log.is_some(), "the regular runtime.log is still kept");
}

#[test]
fn an_overbound_log_is_retained_truncated_and_marked() {
    let root = tmp_root("logcap");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (_w, e, rid) = admit(&store, "v2-logcap", vec![]);
    let mut dispatch = dispatch_profile(&state_root, &src);
    dispatch.budget.max_log_bytes = 256;
    let handoff = layout(&root);
    std::fs::create_dir_all(&handoff.workspace_root).unwrap();
    let sup = fixture_sup(
        PosixProcessControl,
        handoff.workspace_root.clone(),
        v2_argv("clean-exit", &["--log-bytes", "4096"]),
        config(),
    )
    .with_handoff(handoff)
    .with_v2_dispatch(dispatch);
    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);

    let facts = report_facts(&store, &e);
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport { log, .. } = fact else {
        unreachable!()
    };
    let log = log.as_ref().expect("log retained");
    assert!(log.truncated, "the over-bound log is marked truncated");
    assert_eq!(log.bytes, 256, "only the bounded prefix is kept");
}

#[test]
fn a_report_is_not_ingested_before_the_process_tree_proves_stopped() {
    let root = tmp_root("report-gate");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-report-gate", vec![]);
    // `hang` writes report.json/runtime.log and then loops forever —
    // the out dir is complete on disk while the writer still lives.
    let sup = supervisor_v2(&root, &state_root, &src, "hang", true);
    sup.consume_requests(&store, NOW).unwrap();
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    let io_dir = invocation_io_root(&root.join("ws"))
        .join(workloop_exec::isolation::sanitize_key(&invocation.id.0));
    wait_for(
        || io_dir.join("out").join("report.json").is_file(),
        "report.json on disk",
    );

    // Poll passes observe the live writer but must not ingest the
    // report — collection begins only after the tree proves stopped.
    for _ in 0..5 {
        sup.poll_invocations(&store, NOW).unwrap();
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        report_facts(&store, &e).is_empty(),
        "no report evidence while the writer lives"
    );

    // Cancel drives the stop path; the proven exit collects the
    // already-written report exactly once.
    let version = store.transact(|tx| tx.work(&w)).unwrap().unwrap().version;
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "v2-report-gate-cancel".into(),
            body: CommandBody::Cancel {
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    for _ in 0..60 {
        sup.drive_stops(&store, NOW).unwrap();
        if !execution_invocation(&store, &e, &invocation.id)
            .state
            .is_unresolved_writer()
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let facts = report_facts(&store, &e);
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport { classification, .. } = fact else {
        unreachable!()
    };
    assert_eq!(
        *classification,
        ReportClassification::Success,
        "the completed report is collected at the proven stop"
    );
}

#[test]
fn duplicate_collection_is_idempotent_and_changed_bytes_are_a_retained_conflict() {
    let root = tmp_root("report-conflict");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-report-conflict", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    sup.consume_requests(&store, NOW).unwrap();
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    let request = store
        .transact(|tx| tx.request(&rid))
        .unwrap()
        .expect("request recorded");
    let io_dir = invocation_io_root(&root.join("ws"))
        .join(workloop_exec::isolation::sanitize_key(&invocation.id.0));
    let report_path = io_dir.join("out").join("report.json");
    wait_for(|| report_path.is_file(), "report.json on disk");
    record_required_process_observations(&store, &w, &e, &invocation);
    let bodies = BodyStore::new(state_root.to_path_buf());
    let ws_root = root.join("ws");
    let collect = |store: &SqliteStore| {
        workloop_exec::report_v2::collect(
            store,
            Some(&bodies),
            &ws_root,
            &invocation,
            &request,
            NOW,
        )
    };

    // First collection yields the accepted WorkerReport fact; deliver
    // it through the same observation path the supervisor uses.
    let first = collect(&store)
        .unwrap()
        .expect("first collection produces the report fact");
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(e.clone()),
            fact: first,
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    // Identical bytes re-collect to nothing — idempotent replay.
    assert!(
        collect(&store).unwrap().is_none(),
        "identical evidence is never re-recorded"
    );

    // Different bytes under the same identity — here the same
    // semantic report with a trailing byte — are a retained conflict;
    // the accepted evidence is never overwritten.
    let mut changed = std::fs::read(&report_path).unwrap();
    changed.push(b' ');
    std::fs::write(&report_path, &changed).unwrap();
    let conflict = collect(&store)
        .unwrap()
        .expect("changed bytes produce a conflict fact");
    let ObservationFact::WorkerReportConflict {
        accepted_report,
        observed_report,
        ..
    } = &conflict
    else {
        panic!("expected WorkerReportConflict, got {conflict:?}")
    };
    assert!(accepted_report.is_some(), "accepted evidence named");
    assert!(observed_report.is_some(), "conflicting evidence named");
    assert_ne!(
        accepted_report, observed_report,
        "the conflict names two different byte identities"
    );
    // The conflicting bytes themselves are retained in the CAS.
    let observed = observed_report.as_ref().unwrap();
    let resolved = bodies
        .resolve(store.body_catalog(), &observed.body_id)
        .unwrap()
        .expect("conflicting body resolves");
    assert_eq!(resolved.bytes, changed);

    // Deliver the conflict through the observation path — it is
    // retained as evidence, never a replacement for the accepted
    // report.
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(e.clone()),
            fact: conflict.clone(),
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let facts = report_facts(&store, &e);
    let reports = facts
        .iter()
        .filter(|f| matches!(f, ObservationFact::WorkerReport { .. }))
        .count();
    assert_eq!(reports, 1, "one accepted report fact survives");
    assert!(
        facts
            .iter()
            .any(|f| matches!(f, ObservationFact::WorkerReportConflict { .. })),
        "the conflict is retained as evidence"
    );

    // Let the pass finish the Invocation; the automatic collection at
    // the proven stop sees the same conflict and dedupes against it.
    drive_to_done(&sup, &store, &rid);
}

/// Collection is deferred — not failed — until both required process
/// observations are recorded in order: the launch-acceptance `Running`
/// fact and then the terminal `Exited` fact for the same identity.
#[test]
fn report_collection_is_deferred_until_required_process_observations_exist() {
    let root = tmp_root("report-gate-observations");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-report-gate-observations", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    sup.consume_requests(&store, NOW).unwrap();
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    let request = store
        .transact(|tx| tx.request(&rid))
        .unwrap()
        .expect("request recorded");
    let io_dir = invocation_io_root(&root.join("ws"))
        .join(workloop_exec::isolation::sanitize_key(&invocation.id.0));
    wait_for(
        || io_dir.join("out").join("report.json").is_file(),
        "report.json on disk",
    );
    let bodies = BodyStore::new(state_root.to_path_buf());
    let ws_root = root.join("ws");
    let collect = |store: &SqliteStore| {
        workloop_exec::report_v2::collect(
            store,
            Some(&bodies),
            &ws_root,
            &invocation,
            &request,
            NOW,
        )
    };

    // No observations yet: the report file exists but is not ingested.
    assert!(
        collect(&store).unwrap().is_none(),
        "collection is deferred before launch acceptance"
    );

    // Launch acceptance alone is not enough — a live writer's bytes
    // must not be read as final evidence.
    record_process_observation(&store, &w, &e, &invocation, ProcessStateFact::Running, None);
    assert!(
        collect(&store).unwrap().is_none(),
        "collection is deferred until the terminal observation"
    );

    // The terminal fact for the same identity makes the gate ready.
    record_process_observation(
        &store,
        &w,
        &e,
        &invocation,
        ProcessStateFact::Exited,
        Some(0),
    );
    let fact = collect(&store)
        .unwrap()
        .expect("both required observations make collection ready");
    let ObservationFact::WorkerReport {
        classification,
        report,
        ..
    } = &fact
    else {
        panic!("expected WorkerReport, got {fact:?}")
    };
    assert_eq!(*classification, ReportClassification::Success);
    assert!(report.is_some(), "the validated report is retained");
}

/// A pass that crashed after committing the terminal observation but
/// before ingesting the report leaves a durable candidate the next pass
/// collects — the terminal fact is the deferral point, never a lost
/// report.
#[test]
fn a_crash_between_terminal_observation_and_collection_is_retried() {
    let root = tmp_root("report-retry");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-report-retry", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    sup.consume_requests(&store, NOW).unwrap();
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    let io_dir = invocation_io_root(&root.join("ws"))
        .join(workloop_exec::isolation::sanitize_key(&invocation.id.0));
    wait_for(
        || io_dir.join("out").join("report.json").is_file(),
        "report.json on disk",
    );
    std::thread::sleep(Duration::from_millis(100));

    // Simulate the crash window: both required process observations
    // are recorded, but the report fact was never delivered.
    record_required_process_observations(&store, &w, &e, &invocation);
    assert!(report_facts(&store, &e).is_empty());
    let pending = store
        .transact(|tx| tx.pending_report_invocations())
        .unwrap();
    assert!(
        pending.iter().any(|i| i.id == invocation.id),
        "the terminal-without-report invocation is a retry candidate"
    );

    sup.run_once(&store, NOW).unwrap();
    let facts = report_facts(&store, &e);
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport { classification, .. } = fact else {
        unreachable!()
    };
    assert_eq!(*classification, ReportClassification::Success);
}

/// An `absent` first report followed by an unreadable report path is
/// not an idempotent replay: both observations carry no report
/// evidence, but the classification changed, and the fact record must
/// retain the conflict rather than silently dropping the second read.
#[test]
fn an_absent_then_unreadable_report_is_a_conflict_not_a_replay() {
    let root = tmp_root("report-class-conflict");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-report-class-conflict", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    sup.consume_requests(&store, NOW).unwrap();
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    let request = store
        .transact(|tx| tx.request(&rid))
        .unwrap()
        .expect("request recorded");
    let io_dir = invocation_io_root(&root.join("ws"))
        .join(workloop_exec::isolation::sanitize_key(&invocation.id.0));
    let out_dir = io_dir.join("out");
    let report_path = out_dir.join("report.json");
    wait_for(|| report_path.is_file(), "report.json on disk");
    record_required_process_observations(&store, &w, &e, &invocation);
    let bodies = BodyStore::new(state_root.join("bodies"));
    let ws_root = root.join("ws");
    let collect = |store: &SqliteStore| {
        workloop_exec::report_v2::collect(
            store,
            Some(&bodies),
            &ws_root,
            &invocation,
            &request,
            NOW,
        )
    };

    // Remove the report before the first collection: the accepted
    // fact is `absent` with no retained evidence.
    std::fs::remove_file(&report_path).unwrap();
    let first = collect(&store)
        .unwrap()
        .expect("first collection produces the absent report fact");
    let ObservationFact::WorkerReport {
        classification,
        report,
        ..
    } = &first
    else {
        panic!("expected WorkerReport, got {first:?}")
    };
    assert_eq!(
        *classification,
        ReportClassification::Absent,
        "a missing report file classifies absent"
    );
    assert!(report.is_none(), "absent carries no report evidence");
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(e.clone()),
            fact: first,
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    // Replace the out directory with a link: the second read is
    // `report.unsafe_path` — also evidence-free, but a different
    // class. Equal evidence under a different class is a conflict.
    std::fs::remove_dir_all(&out_dir).unwrap();
    let elsewhere = root.join("elsewhere-out");
    std::fs::create_dir_all(&elsewhere).unwrap();
    std::os::unix::fs::symlink(&elsewhere, &out_dir).unwrap();
    let conflict = collect(&store)
        .unwrap()
        .expect("a class change with equal evidence is a conflict fact");
    let ObservationFact::WorkerReportConflict {
        accepted_report,
        observed_report,
        ..
    } = &conflict
    else {
        panic!("expected WorkerReportConflict, got {conflict:?}")
    };
    assert!(accepted_report.is_none(), "the accepted class was absent");
    assert!(
        observed_report.is_none(),
        "an unsafe path retains no report evidence"
    );
}

// === Produced-commit handoff and independent verification
// (docs/v0.3.md §6.3) ==============================================

/// The managed workspace directory for one Work — where the worker's
/// commits live before handoff exports them.
fn managed_workspace(root: &Path, work_id: &WorkId) -> PathBuf {
    root.join("ws").join(format!("ws-{}", work_id.0))
}

/// The durable handoff row for `<invocation>/artifact.json`.
fn handoff_row(store: &SqliteStore, invocation_id: &InvocationId) -> ArtifactHandoff {
    store
        .transact(|tx| tx.artifact_handoff(&format!("{}/artifact.json", invocation_id.0)))
        .unwrap()
        .expect("handoff row recorded")
}

/// The `ClaimedHeadCheck` facts recorded against one Execution.
fn claim_facts(store: &SqliteStore, execution_id: &ExecutionId) -> Vec<ObservationFact> {
    store
        .transact(|tx| tx.observations_for_execution(execution_id))
        .unwrap()
        .into_iter()
        .map(|o| o.fact)
        .filter(|f| matches!(f, ObservationFact::ClaimedHeadCheck { .. }))
        .collect()
}

/// Drive only the poll phase until the Invocation resolves `Done` —
/// no handoff pass runs, so a test can mutate the workspace in the
/// gap between stop-proof and export exactly like a crashed or
/// adversarial interleaving would.
fn poll_to_done(sup: &Supervisor<PosixProcessControl>, store: &SqliteStore, rid: &str) {
    for _ in 0..100 {
        sup.poll_invocations(store, NOW).unwrap();
        if invocation_state(store, rid) == Some(InvocationState::Done) {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("invocation {rid} did not resolve Done");
}

/// A v2 Coding dispatch whose fixture commits its artifact on the
/// managed branch hands the produced commit through the durable
/// export → quarantine-import → acknowledge path: the acknowledged
/// ref resolves exactly that commit, the recorded base is the
/// request's pinned fork point (never a workspace ref), and the
/// manifest binds the exact `base..produced` object set.
#[test]
fn a_v2_coding_invocation_hands_off_the_produced_commit() {
    let root = tmp_root("handoff-ok");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, newer) = git_source(&root);
    let (w, _e, rid) = admit(&store, "v2-handoff-ok", vec![]);
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        v2_argv("clean-exit", &["--git-commit"]),
    );
    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);
    sup.drive_handoffs_scoped(&store, None, &mut || NOW, None)
        .unwrap();

    let inv = invocation_for(&store, &rid).expect("invocation recorded");
    let row = handoff_row(&store, &inv.id);
    assert_eq!(row.state, HandoffState::Acknowledged, "{row:?}");
    let produced = row.produced.clone().expect("produced recorded");
    assert!(row.manifest_digest.is_some(), "manifest bound");

    // The produced commit is exactly the managed branch's head — the
    // commit the worker made — and it descends from the pinned base.
    let ws = managed_workspace(&root, &w);
    let head = git(&ws, &["rev-parse", &format!("work/{}", w.0)]);
    assert_eq!(produced, head);
    assert_eq!(row.base, newer, "the base is the request's pin");
    git(&ws, &["merge-base", "--is-ancestor", &newer, &produced]);

    // Promote once: the acknowledged ref in the installation handoff
    // repository resolves the produced commit, the exact change
    // objects are present, and the row is terminal — a repeated
    // drive is a no-op.
    let lay = layout(&root);
    assert_eq!(
        git(
            &lay.repository,
            &["rev-parse", "--verify", &artifact_ref(&row.artifact_id)]
        ),
        produced
    );
    let changes = git(
        &lay.repository,
        &["rev-list", "--objects", &format!("{newer}..{produced}")],
    );
    assert!(
        changes.lines().any(|l| l.starts_with(&produced)),
        "the produced commit is in the promoted object set: {changes}"
    );
    assert!(workloop_exec::handoff::reclaimable(&lay, &row));
    sup.drive_handoffs_scoped(&store, None, &mut || NOW, None)
        .unwrap();
    let again = handoff_row(&store, &inv.id);
    assert_eq!(again.produced, Some(produced));
    assert_eq!(again.state, HandoffState::Acknowledged);
}

/// A `claimed_head` naming the commit the handoff promoted is
/// recorded as an agreeing verdict — evidence that survives beside
/// the artifact, changing nothing about it.
#[test]
fn a_claimed_head_matching_the_produced_commit_records_agreement() {
    let root = tmp_root("claim-agree");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (_w, e, rid) = admit(&store, "v2-claim-agree", vec![]);
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        v2_argv("clean-exit", &["--git-commit", "--claim-head", "HEAD"]),
    );
    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);
    sup.drive_handoffs_scoped(&store, None, &mut || NOW, None)
        .unwrap();

    let facts = claim_facts(&store, &e);
    assert_eq!(facts.len(), 1, "one verdict fact: {facts:?}");
    let ObservationFact::ClaimedHeadCheck {
        claimed,
        produced,
        agrees,
        ..
    } = &facts[0]
    else {
        unreachable!()
    };
    assert!(agrees, "the claim named the promoted commit");
    assert_eq!(claimed, produced);
    // The verdict carries no authority either way: material progress
    // and failure classification stay empty for it.
    assert_eq!(material_progress_basis(&facts[0]), None);
    assert_eq!(classify_failure(&facts[0]), None);
}

/// A `claimed_head` naming a different commit — here the produced
/// commit's own parent — is retained as a disagreeing verdict and
/// never adopted: the handoff still promotes the real produced
/// commit and the ref resolves it, not the claim.
#[test]
fn a_claimed_head_disagreeing_with_produced_is_retained_never_adopted() {
    let root = tmp_root("claim-differ");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-claim-differ", vec![]);
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        v2_argv("clean-exit", &["--git-commit", "--claim-head", "HEAD^"]),
    );
    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);
    sup.drive_handoffs_scoped(&store, None, &mut || NOW, None)
        .unwrap();

    let inv = invocation_for(&store, &rid).expect("invocation recorded");
    let row = handoff_row(&store, &inv.id);
    assert_eq!(row.state, HandoffState::Acknowledged, "{row:?}");
    let produced = row.produced.clone().unwrap();

    let facts = claim_facts(&store, &e);
    assert_eq!(facts.len(), 1, "one verdict fact: {facts:?}");
    let ObservationFact::ClaimedHeadCheck {
        claimed,
        produced: checked,
        agrees,
        artifact_id,
        ..
    } = &facts[0]
    else {
        unreachable!()
    };
    assert!(
        !agrees,
        "the claim named the parent, not the produced commit"
    );
    assert_eq!(claimed, &newer, "HEAD^ resolved to the base commit");
    assert_eq!(checked, &produced);
    assert_eq!(artifact_id, &row.artifact_id);

    // The disagreement moved nothing: the acknowledged ref still
    // resolves the real produced commit.
    let lay = layout(&root);
    assert_eq!(
        git(
            &lay.repository,
            &["rev-parse", "--verify", &artifact_ref(&row.artifact_id)]
        ),
        produced
    );
    let _ = w;
}

/// A report carrying no `claimed_head` records no verdict — but the
/// acknowledgement itself is still observed as `HandoffAcknowledged`,
/// so the waiting Execution's publish chain is re-driven instead of
/// sitting until the stage budget expires.
#[test]
fn a_report_without_claimed_head_still_records_the_acknowledgement() {
    let root = tmp_root("claim-none");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (_w, e, rid) = admit(&store, "v2-claim-none", vec![]);
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        v2_argv("clean-exit", &["--git-commit"]),
    );
    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);
    sup.drive_handoffs(&store).unwrap();

    let inv = invocation_for(&store, &rid).expect("invocation recorded");
    let row = handoff_row(&store, &inv.id);
    assert_eq!(row.state, HandoffState::Acknowledged, "{row:?}");

    let facts = claim_facts(&store, &e);
    assert_eq!(facts.len(), 0, "no claim means no verdict: {facts:?}");
    let acks: Vec<_> = store
        .transact(|tx| tx.observations_for_execution(&e))
        .unwrap()
        .into_iter()
        .map(|o| o.fact)
        .filter(|f| matches!(f, ObservationFact::HandoffAcknowledged { .. }))
        .collect();
    assert_eq!(acks.len(), 1, "one acknowledgement fact: {acks:?}");
    let ObservationFact::HandoffAcknowledged {
        artifact_id,
        produced,
    } = &acks[0]
    else {
        unreachable!()
    };
    assert_eq!(artifact_id, &row.artifact_id);
    assert_eq!(produced, &row.produced.clone().unwrap());
}

/// A produced commit on foreign root history — with a worker-planted
/// `aaa-decoy` branch that a *derived* base would prefer over
/// `taisan-base` — is `stale_base` invalid: the pinned request base
/// bounds ancestry, never a ref the Worker controls.
#[test]
fn a_produced_commit_not_descending_from_the_pinned_base_is_invalid() {
    let root = tmp_root("handoff-stale");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, newer) = git_source(&root);
    let (w, _e, rid) = admit(&store, "v2-handoff-stale", vec![]);
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        v2_argv("clean-exit", &["--git-commit"]),
    );
    sup.consume_requests(&store, NOW).unwrap();
    poll_to_done(&sup, &store, &rid);

    // After the proven stop but before any handoff pass, rewrite the
    // managed branch onto foreign root history and plant a decoy ref
    // sorting before `taisan-base` — exactly what `derive_base`
    // would have bounded against.
    let ws = managed_workspace(&root, &w);
    let tree = git(&ws, &["rev-parse", "HEAD^{tree}"]);
    let foreign_root = git(
        &ws,
        &[
            "-c",
            "user.email=t@t",
            "-c",
            "user.name=t",
            "commit-tree",
            &tree,
            "-m",
            "foreign root",
        ],
    );
    let foreign_work = git(
        &ws,
        &[
            "-c",
            "user.email=t@t",
            "-c",
            "user.name=t",
            "commit-tree",
            &tree,
            "-p",
            &foreign_root,
            "-m",
            "foreign work",
        ],
    );
    git(&ws, &["branch", "aaa-decoy", &foreign_root]);
    git(
        &ws,
        &[
            "update-ref",
            &format!("refs/heads/work/{}", w.0),
            &foreign_work,
        ],
    );

    sup.drive_handoffs_scoped(&store, None, &mut || NOW, None)
        .unwrap();
    let inv = invocation_for(&store, &rid).expect("invocation recorded");
    let row = handoff_row(&store, &inv.id);
    assert_eq!(row.state, HandoffState::Invalid, "{row:?}");
    assert_eq!(row.invalid_reason.as_deref(), Some("stale_base"));
    assert_eq!(row.base, newer, "the recorded base stayed the pin");
    assert!(row.produced.is_none(), "nothing was promoted");
}

/// A produced revision that cannot be resolved at export time — the
/// managed branch is gone by the time the handoff pass runs — is a
/// transport loss charged to the recovery bound, never a promoted
/// artifact: the row settles `recovery_exhausted` with no produced
/// commit and no ref ever written into the installation handoff
/// repository.
#[test]
fn an_unresolvable_produced_commit_fails_closed_never_promotes() {
    let root = tmp_root("handoff-missing");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, _e, rid) = admit(&store, "v2-handoff-missing", vec![]);
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        v2_argv("clean-exit", &["--git-commit"]),
    );
    sup.consume_requests(&store, NOW).unwrap();
    poll_to_done(&sup, &store, &rid);

    // The writer is proven stopped; before any handoff pass the
    // produced revision disappears — `rev-parse --verify` can no
    // longer resolve it.
    let ws = managed_workspace(&root, &w);
    git(
        &ws,
        &["update-ref", "-d", &format!("refs/heads/work/{}", w.0)],
    );

    let inv = invocation_for(&store, &rid).expect("invocation recorded");
    for _ in 0..8 {
        sup.drive_handoffs_scoped(&store, None, &mut || NOW, None)
            .unwrap();
        if handoff_row(&store, &inv.id).state == HandoffState::Invalid {
            break;
        }
    }
    let row = handoff_row(&store, &inv.id);
    assert_eq!(row.state, HandoffState::Invalid, "{row:?}");
    assert_eq!(row.invalid_reason.as_deref(), Some("recovery_exhausted"));
    assert!(row.produced.is_none(), "nothing was promoted");

    // No artifact ref was ever written into the installation
    // repository.
    let lay = layout(&root);
    let refs = git(&lay.repository, &["for-each-ref", "refs/taisan/artifacts"]);
    assert!(refs.is_empty(), "no artifact ref: {refs}");
}

/// A handoff row interrupted at `export_started` — the durable state
/// a crash between row creation and bundle write leaves — resumes on
/// the next pass from its committed stage and identity: one row, one
/// produced commit, acknowledged once.
#[test]
fn an_interrupted_v2_handoff_resumes_from_its_durable_stage() {
    let root = tmp_root("handoff-resume");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-handoff-resume", vec![]);
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        v2_argv("clean-exit", &["--git-commit"]),
    );
    sup.consume_requests(&store, NOW).unwrap();
    poll_to_done(&sup, &store, &rid);

    // Crash residue: the row exists at its first durable stage with
    // the pinned base already recorded — no bundle, no produced.
    let inv = invocation_for(&store, &rid).expect("invocation recorded");
    let aid = format!("{}/artifact.json", inv.id.0);
    let mut residue = ArtifactHandoff {
        artifact_id: aid.clone(),
        invocation_id: inv.id.clone(),
        request_id: inv.request_id.clone(),
        work_id: w.clone(),
        execution_id: e.clone(),
        base: newer.clone(),
        produced: None,
        manifest_digest: None,
        state: HandoffState::ExportStarted,
        invalid_reason: None,
        attempt: 0,
        verification_placement: None,
        recorded_seq: 0,
    };
    store
        .transact(|tx| {
            residue.recorded_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: residue.clone(),
                expected_seq: 0,
            })
        })
        .unwrap();

    sup.drive_handoffs_scoped(&store, None, &mut || NOW, None)
        .unwrap();
    let row = handoff_row(&store, &inv.id);
    assert_eq!(row.state, HandoffState::Acknowledged, "{row:?}");
    let ws = managed_workspace(&root, &w);
    assert_eq!(
        row.produced.as_deref(),
        Some(git(&ws, &["rev-parse", &format!("work/{}", w.0)]).as_str())
    );
}

/// Mutating the managed branch after acknowledgement cannot move the
/// artifact: the ref still resolves the produced commit, the row is
/// unchanged, and the workspace stays reclaimable — post-run writes
/// are WIP evidence at most, never artifact motion.
#[test]
fn a_post_acknowledgement_workspace_mutation_cannot_move_the_artifact() {
    let root = tmp_root("handoff-postmut");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, _e, rid) = admit(&store, "v2-handoff-postmut", vec![]);
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        v2_argv("clean-exit", &["--git-commit"]),
    );
    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);
    sup.drive_handoffs_scoped(&store, None, &mut || NOW, None)
        .unwrap();

    let inv = invocation_for(&store, &rid).expect("invocation recorded");
    let row = handoff_row(&store, &inv.id);
    assert_eq!(row.state, HandoffState::Acknowledged, "{row:?}");
    let produced = row.produced.clone().unwrap();

    // A later commit lands on the managed branch — the artifact does
    // not follow it.
    let ws = managed_workspace(&root, &w);
    git(
        &ws,
        &[
            "-c",
            "user.email=t@t",
            "-c",
            "user.name=t",
            "commit",
            "--allow-empty",
            "-m",
            "post-ack mutation",
        ],
    );
    let moved = git(&ws, &["rev-parse", &format!("work/{}", w.0)]);
    assert_ne!(moved, produced, "the branch really moved");

    sup.drive_handoffs_scoped(&store, None, &mut || NOW, None)
        .unwrap();
    let again = handoff_row(&store, &inv.id);
    assert_eq!(again.state, HandoffState::Acknowledged);
    assert_eq!(again.produced.as_deref(), Some(produced.as_str()));
    let lay = layout(&root);
    assert_eq!(
        git(
            &lay.repository,
            &["rev-parse", "--verify", &artifact_ref(&row.artifact_id)]
        ),
        produced
    );
    assert!(workloop_exec::handoff::reclaimable(&lay, &again));
}

/// Declared verification argv runs on a clean detached worktree of
/// the exact produced commit in the installation handoff repository:
/// exit-0 with empty output is a legitimate Pass, non-zero is Fail,
/// a >64KiB writer proves the v2 8 MiB output bound (the recorded v1
/// 64 KiB cap would have truncated it), and a command outliving its
/// bound is Inconclusive — never a pass.
#[test]
fn v2_verification_runs_on_the_produced_commit_with_bounded_output() {
    let root = tmp_root("verify-v2");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let argv: Vec<Vec<String>> = [
        vec![
            "sh".to_string(),
            "-c".to_string(),
            "git rev-parse HEAD".to_string(),
        ],
        vec!["sh".to_string(), "-c".to_string(), "true".to_string()],
        vec!["sh".to_string(), "-c".to_string(), "false".to_string()],
        vec![
            "sh".to_string(),
            "-c".to_string(),
            "head -c 200000 /dev/zero | tr '\\0' 'x'; echo tail-marker".to_string(),
        ],
    ]
    .to_vec();
    let (_w, _e, rid) = admit_ex(&store, "v2-verify", vec![], argv.clone(), vec![]);
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        v2_argv("clean-exit", &["--git-commit"]),
    );
    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);
    sup.drive_handoffs_scoped(&store, None, &mut || NOW, None)
        .unwrap();

    let inv = invocation_for(&store, &rid).expect("invocation recorded");
    let row = handoff_row(&store, &inv.id);
    assert_eq!(row.state, HandoffState::Acknowledged, "{row:?}");
    let produced = row.produced.clone().unwrap();
    let results = store
        .transact(|tx| tx.verification_results(&row.artifact_id))
        .unwrap();
    assert_eq!(
        results.len(),
        4,
        "every declared argv recorded: {results:?}"
    );
    let by_req: std::collections::HashMap<_, _> =
        results.iter().map(|r| (r.requirement.clone(), r)).collect();

    // The check ran inside a detached worktree at the exact produced
    // commit — `git rev-parse HEAD` there names it.
    let head_check = by_req["verification_argv[0]"];
    assert_eq!(head_check.result, VerificationOutcome::Pass);
    assert_eq!(head_check.produced, produced);
    assert_eq!(head_check.output.trim(), produced);
    assert_eq!(head_check.argv, argv[0]);

    // Empty legitimate output is a Pass, recorded verbatim.
    let empty = by_req["verification_argv[1]"];
    assert_eq!(empty.result, VerificationOutcome::Pass);
    assert!(empty.output.is_empty(), "empty output stays empty");

    // A failing check is Fail — evidence, not a retry.
    let failed = by_req["verification_argv[2]"];
    assert_eq!(failed.result, VerificationOutcome::Fail);

    // ~200 KiB of output exceeds the recorded v1 64 KiB cap: the v2
    // 8 MiB bound retained the whole tail.
    let loud = by_req["verification_argv[3]"];
    assert_eq!(loud.result, VerificationOutcome::Pass);
    assert!(
        loud.output.len() > 64 * 1024,
        "v2 bound retained past the v1 cap: {}",
        loud.output.len()
    );
    assert!(loud.output.len() <= 8 * 1024 * 1024);
    assert!(loud.output.contains("tail-marker"));

    // A command outliving its bound is Inconclusive — the injected
    // short timeout stands in for the profile's; timeout can never
    // pass.
    let lay = layout(&root);
    let scratch = root.join("verify-scratch");
    let timed_out = workloop_exec::handoff::verify_with_timeout(
        &store,
        &lay,
        &row.artifact_id,
        "verification_argv[9]",
        &["sh".into(), "-c".into(), "sleep 30".into()],
        &scratch,
        Duration::from_millis(300),
        64 * 1024,
        &[],
        &[],
        &Ok(None),
    )
    .unwrap();
    assert_eq!(timed_out.result, VerificationOutcome::Inconclusive);
    assert!(timed_out.output.contains("exceeded"));
}

/// #854 cross-component: a taisan-generated `worker.request/2` carries
/// the declared typed-contract argv verbatim through the durable
/// request and handoff verification, and the recorded rows bind the
/// distinct typed outcomes to the produced commit with the resolved
/// environment digest.
#[test]
fn a_taisan_generated_request_carries_the_typed_contract_to_the_recorded_result() {
    let root = tmp_root("typed-cross-component");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let declared = vec![
        vec![
            workloop_core::domain::VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN.to_string(),
            "sh".to_string(),
            "-c".to_string(),
            "exit 2".to_string(),
        ],
        vec![
            workloop_core::domain::VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN.to_string(),
            "sh".to_string(),
            "-c".to_string(),
            "exit 3".to_string(),
        ],
    ];
    let (_w, _e, rid) = admit_ex(&store, "v2-typed-exit", vec![], declared.clone(), vec![]);
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        v2_argv("clean-exit", &["--git-commit"]),
    );
    sup.consume_requests(&store, NOW).unwrap();
    let wire = WorkerRequestV2::parse(&request_body(&store, &rid).canonical_body).unwrap();
    assert_eq!(
        wire.verification_argv(),
        declared.as_slice(),
        "the generated taisan request carries the declared typed argv verbatim"
    );
    drive_to_done(&sup, &store, &rid);
    sup.drive_handoffs_scoped(&store, None, &mut || NOW, None)
        .unwrap();

    let inv = invocation_for(&store, &rid).expect("invocation recorded");
    let row = handoff_row(&store, &inv.id);
    assert_eq!(row.state, HandoffState::Acknowledged, "{row:?}");
    let produced = row.produced.clone().unwrap();
    let results = store
        .transact(|tx| tx.verification_results(&row.artifact_id))
        .unwrap();
    assert_eq!(results.len(), 2, "{results:?}");
    for (i, expected) in [
        VerificationOutcome::Insufficient,
        VerificationOutcome::InfrastructureError,
    ]
    .into_iter()
    .enumerate()
    {
        let r = results
            .iter()
            .find(|r| r.requirement == format!("verification_argv[{i}]"))
            .unwrap_or_else(|| panic!("slot {i} recorded"));
        assert_eq!(r.result, expected);
        assert_eq!(r.produced, produced);
        assert_eq!(r.argv, declared[i]);
        assert!(
            !workloop_core::domain::is_bound_marker(&r.environment_digest),
            "the run resolved an environment: {r:?}"
        );
    }
    let _ = std::fs::remove_dir_all(&root);
}

// -------------------------------------------------------------------
// Issue #264 — v2 assessment binding: IC/Review reports → gate facts
// -------------------------------------------------------------------

/// Shared rig for assessment-role tests: an admitted Work whose first
/// request is already consumed by a synthetic acknowledged handoff
/// (`base`→`produced`), the published artifact ref, and — when asked —
/// the accepted diff target (`open_change_target`) a bound fact needs.
struct AssessRig {
    store: SqliteStore,
    sup: Supervisor<PosixProcessControl>,
    work_id: WorkId,
    execution_id: ExecutionId,
    base: String,
    produced: String,
    artifact_id: String,
    change: ChangeRequestRef,
    head: CommitRevision,
    /// The fixture's bodies root — retained request bodies (failed
    /// evidence, goals) resolve through `BodyStore` over it.
    state_root: PathBuf,
}

fn assess_rig(tag: &str, argv: Vec<String>, with_target: bool) -> AssessRig {
    assess_rig_cfg(tag, argv, with_target, &config())
}

fn assess_rig_cfg(
    tag: &str,
    argv: Vec<String>,
    with_target: bool,
    cfg: &WorkloopConfig,
) -> AssessRig {
    assess_rig_full(
        tag,
        argv,
        with_target,
        cfg,
        vec!["no-todo".into(), "tests-pass".into()],
    )
}

/// `assess_rig_cfg` with an explicit invariant set — mechanical-proof
/// tests bind items the shared `dispatch_profile` does not declare.
fn assess_rig_full(
    tag: &str,
    argv: Vec<String>,
    with_target: bool,
    cfg: &WorkloopConfig,
    items: Vec<InvariantItem>,
) -> AssessRig {
    assess_rig_driven(
        tag,
        argv,
        with_target,
        cfg,
        items,
        None,
        done_writer_with_handoff,
    )
}

/// The same rig with an optional wired remote-verify drive — sweeps
/// exercising the collection leg through `drive_handoffs_scoped`
/// wire a scripted or never-answering dispatch port — and an explicit
/// producing-writer seed (`done_writer_with_handoff` for the v2
/// handoff shape, `done_writer_fileonly` for v1).
fn assess_rig_driven(
    tag: &str,
    argv: Vec<String>,
    with_target: bool,
    cfg: &WorkloopConfig,
    items: Vec<InvariantItem>,
    remote_verify: Option<workloop_exec::remote_verify::RemoteVerifyDrive>,
    seed_writer: fn(&SqliteStore, &WorkId, &ExecutionId, &str, &str, &str) -> String,
) -> AssessRig {
    let root = tmp_root(tag);
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    // The spec's declared `verification_argv` — the durable evidence
    // rows name `verification_argv[N]` slots of it, and a bound
    // requirement binds the slot's argv exactly (#602).
    let spec_argv = vec![
        vec!["cargo".to_string(), "test".to_string()],
        vec!["cargo".to_string(), "clippy".to_string()],
        vec!["cargo".to_string(), "doc".to_string()],
    ];
    let (w, e, rid0) = admit_ex_cfg(
        &store,
        &format!("v2-assess-{tag}"),
        vec![],
        spec_argv,
        vec![],
        cfg,
    );
    let mut handoff = layout(&root);
    handoff.remote_verify = remote_verify;
    std::fs::create_dir_all(&handoff.workspace_root).unwrap();
    let mut dispatch = dispatch_profile(&state_root, &src);
    dispatch
        .invariant_set
        .as_mut()
        .expect("invariant set")
        .items = items;
    let sup = fixture_sup(
        PosixProcessControl,
        handoff.workspace_root.clone(),
        argv,
        config(),
    )
    .with_handoff(handoff)
    .with_v2_dispatch(dispatch);
    let artifact_id = seed_writer(&store, &w, &e, &rid0, &base, &produced);
    publish_predecessor(&layout(&root), &src, &artifact_id, &produced);
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    };
    let head = CommitRevision::new(repo(), produced.clone()).unwrap();
    if with_target {
        open_change_target(&store, &w, &change, &head, "main");
    }
    AssessRig {
        store,
        sup,
        work_id: w,
        execution_id: e,
        base,
        produced,
        artifact_id,
        change,
        head,
        state_root,
    }
}

/// Dispatch one assessment-role request through the v2 transport and
/// drive its worker to `Done`. InvariantCheck snapshots the producing
/// workspace, so the durable predecessor's tree must exist first —
/// exactly what a real handoff leaves behind.
fn run_assessment_role(rig: &AssessRig, seq: u64, role: InvocationRole) -> String {
    if role == InvocationRole::InvariantCheck {
        std::fs::create_dir_all(rig.sup.workspace_of(&rig.work_id)).unwrap();
    }
    let rid = format!("{}:inv:{seq}", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        role,
        serde_json::json!({"required_artifacts": []}),
    );
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    drive_to_done(&rig.sup, &rig.store, &rid);
    rid
}

/// `(complete, [(item id, verdict)])` for every `Assessment` fact the
/// Work carries, in observation order.
fn assessment_facts(
    store: &SqliteStore,
    work_id: &WorkId,
) -> Vec<(bool, Vec<(String, AssessmentVerdict)>)> {
    store
        .transact(|tx| tx.observations_for_work(work_id))
        .unwrap()
        .into_iter()
        .filter_map(|o| match o.fact {
            ObservationFact::Assessment {
                complete, items, ..
            } => Some((
                complete,
                items
                    .into_iter()
                    .map(|i| (i.id, i.verdict))
                    .collect::<Vec<_>>(),
            )),
            _ => None,
        })
        .collect()
}

/// `(completeness, occurrence count)` for every `Review` fact.
fn review_facts(store: &SqliteStore, work_id: &WorkId) -> Vec<(Completeness, usize)> {
    store
        .transact(|tx| tx.observations_for_work(work_id))
        .unwrap()
        .into_iter()
        .filter_map(|o| match o.fact {
            ObservationFact::Review {
                completeness,
                occurrences,
                ..
            } => Some((completeness, occurrences.len())),
            _ => None,
        })
        .collect()
}

fn sealed_rounds(store: &SqliteStore, work_id: &WorkId) -> Vec<ReviewRound> {
    store.transact(|tx| tx.rounds_for_work(work_id)).unwrap()
}

/// The v2 argv for an InvariantCheck whose report claims `items` as
/// its `invariant_items` members.
fn ic_argv(items_json: &str) -> Vec<String> {
    v2_argv("clean-exit", &["--invariant-items", items_json])
}

/// Both approved set ids (`no-todo`, `tests-pass`) conforming.
const IC_CONFORMS: &str =
    r#"[{"id":"no-todo","verdict":"conforms"},{"id":"tests-pass","verdict":"conforms"}]"#;

#[test]
fn an_invariant_check_binds_assessment_only_once_its_artifact_is_the_current_head() {
    // No accepted target yet: the check ran pre-publication, so its
    // evidence cannot bind — and must not be lost either.
    let rig = assess_rig_cfg(
        "ic-bind",
        ic_argv(IC_CONFORMS),
        false,
        &stamped_cfg(&["no-todo".into(), "tests-pass".into()]),
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    assert!(
        assessment_facts(&rig.store, &rig.work_id).is_empty(),
        "no target, no binding"
    );

    // Publication makes the produced commit the accepted head; the
    // next pass binds the retained report to it — deferred, never
    // dropped, never duplicated.
    open_change_target(&rig.store, &rig.work_id, &rig.change, &rig.head, "main");
    rig.sup.run_once(&rig.store, NOW).unwrap();
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert_eq!(facts.len(), 1, "{facts:?}");
    let (complete, items) = &facts[0];
    assert!(*complete, "exact coverage is complete: {items:?}");
    assert_eq!(
        items.as_slice(),
        [
            ("no-todo".to_string(), AssessmentVerdict::Positive),
            ("tests-pass".to_string(), AssessmentVerdict::Positive),
        ],
        "items bind in the approved set's declared order"
    );
    // The fact binds the exact accepted target and the approved set's
    // wire digest.
    let bound = rig
        .store
        .transact(|tx| tx.observations_for_work(&rig.work_id))
        .unwrap()
        .into_iter()
        .find_map(|o| match o.fact {
            ObservationFact::Assessment {
                target, set_digest, ..
            } => Some((target, set_digest)),
            _ => None,
        })
        .unwrap();
    assert_eq!(bound.0.head.object, rig.produced);
    let set = InvariantSetBody::new(
        "invariants-1",
        1,
        vec!["no-todo".into(), "tests-pass".into()],
    );
    assert_eq!(bound.1, set.wire_digest());

    // Replays dedupe: another pass records no second assessment.
    rig.sup.run_once(&rig.store, NOW).unwrap();
    assert_eq!(assessment_facts(&rig.store, &rig.work_id).len(), 1);
}

/// #660 batch A: a judgment-status report whose members do not
/// exactly cover the approved set classifies `invalid` at ingestion —
/// it was `complete: false` evidence before the batch. The retained
/// report body remains the diagnostic record; nothing binds an
/// Assessment fact from claims that never verified.
#[test]
fn an_invariant_check_with_incomplete_coverage_is_invalid_and_binds_nothing() {
    // Missing member: `tests-pass` is never claimed.
    let rig = assess_rig(
        "ic-missing",
        ic_argv(r#"[{"id":"no-todo","verdict":"conforms"}]"#),
        true,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let reports = report_facts(&rig.store, &rig.execution_id);
    let ObservationFact::WorkerReport { classification, .. } = the_report_fact(&reports) else {
        unreachable!()
    };
    let ReportClassification::Invalid { reasons } = classification else {
        panic!("incomplete coverage is invalid, got {classification:?}")
    };
    assert!(
        reasons.iter().any(|r| r.starts_with("report.unverifiable")),
        "unverifiable reason recorded: {reasons:?}"
    );
    assert!(
        assessment_facts(&rig.store, &rig.work_id).is_empty(),
        "an unverifiable report binds no assessment fact"
    );
}

#[test]
fn an_invariant_check_with_unknown_or_duplicate_members_is_invalid() {
    for (tag, items) in [
        (
            "ic-unknown",
            r#"[{"id":"no-todo","verdict":"conforms"},{"id":"tests-pass","verdict":"conforms"},{"id":"bogus","verdict":"conforms"}]"#,
        ),
        (
            "ic-dup",
            r#"[{"id":"no-todo","verdict":"conforms"},{"id":"no-todo","verdict":"violates"}]"#,
        ),
        // A member outside the closed grammar is malformed evidence.
        (
            "ic-malformed",
            r#"[{"id":"no-todo","verdict":"maybe"},{"id":"tests-pass","verdict":"conforms"}]"#,
        ),
    ] {
        let rig = assess_rig(tag, ic_argv(items), true);
        run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
        let reports = report_facts(&rig.store, &rig.execution_id);
        let ObservationFact::WorkerReport { classification, .. } = the_report_fact(&reports) else {
            unreachable!()
        };
        assert!(
            matches!(classification, ReportClassification::Invalid { .. }),
            "{tag}: unverifiable coverage classifies invalid, got {classification:?}"
        );
        assert!(
            assessment_facts(&rig.store, &rig.work_id).is_empty(),
            "{tag}: an unverifiable report binds no assessment fact"
        );
    }
}

/// #660 batch A: `status: success` carrying a verified `violates`
/// member is demoted to the member-derived `negative` class at
/// ingestion — the report is the members' verdict, never the
/// status's. The verified items still bind as recorded evidence, but
/// a Negative classification is never a complete assessment.
#[test]
fn invariant_item_verdicts_map_to_assessment_verdicts() {
    let rig = assess_rig_cfg(
        "ic-verdicts",
        ic_argv(
            r#"[{"id":"no-todo","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]},{"id":"tests-pass","verdict":"inconclusive"}]"#,
        ),
        true,
        &stamped_cfg(&["no-todo".into(), "tests-pass".into()]),
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert_eq!(facts.len(), 1, "{facts:?}");
    assert!(
        !facts[0].0,
        "a verified violation under an over-claiming status is never complete"
    );
    assert_eq!(
        facts[0].1.as_slice(),
        [
            ("no-todo".to_string(), AssessmentVerdict::Negative),
            ("tests-pass".to_string(), AssessmentVerdict::Inconclusive),
        ]
    );
}

/// The set the mechanical-proof tests bind: `tests-pass` declares
/// `proof: mechanical(verification_argv[0])` — a bound `pass` on
/// `verification_argv[0]` proves it without a member claim (#602).
fn mechanical_set() -> Vec<InvariantItem> {
    mechanical_set_on("verification_argv[0]")
}

fn mechanical_set_on(requirement: &str) -> Vec<InvariantItem> {
    vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Bound(InvariantItemBody {
            id: "tests-pass".into(),
            proof: InvariantProof {
                mechanical: vec![requirement.into()],
            },
        }),
    ]
}

/// A bound `pass` on the declared requirement proves the item
/// directly: the report never claims `tests-pass`, the assessment is
/// complete, and the item lands positive with the bound evidence as
/// its supporting references.
#[test]
fn a_mechanically_proven_item_is_positive_without_a_member_claim() {
    let rig = assess_rig_full(
        "ic-mech",
        ic_argv(r#"[{"id":"no-todo","verdict":"conforms"}]"#),
        true,
        &stamped_cfg(&mechanical_set()),
        mechanical_set(),
    );
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert_eq!(facts.len(), 1, "{facts:?}");
    assert!(
        facts[0].0,
        "mechanical proof plus the unproven claim is exact coverage"
    );
    assert_eq!(
        facts[0].1.as_slice(),
        [
            ("no-todo".to_string(), AssessmentVerdict::Positive),
            ("tests-pass".to_string(), AssessmentVerdict::Positive),
        ],
        "the proven item is positive in declared order"
    );
    // The machine verdict's references are the bound evidence, never
    // worker-supplied text.
    let items = rig
        .store
        .transact(|tx| tx.observations_for_work(&rig.work_id))
        .unwrap()
        .into_iter()
        .find_map(|o| match o.fact {
            ObservationFact::Assessment { items, .. } => Some(items),
            _ => None,
        })
        .unwrap();
    let proven = items
        .iter()
        .find(|i| i.id == "tests-pass")
        .expect("proven item recorded");
    assert_eq!(proven.refs.len(), 1, "the proving record is the ref");
    assert_eq!(proven.refs[0].id, "vr-b");
}

/// A semantic claim's supporting `refs` resolve and retain verbatim
/// on the bound assessment item (#660 M13, #871): the mechanical
/// evidence path adds proven evidence refs and never relaxes or
/// displaces the references a semantic claim carries. The cited
/// artifact evidence resolves to the request's acknowledged handoff.
#[test]
fn a_semantic_claims_supporting_refs_bind_verbatim() {
    let valid = r#"{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}"#;
    let rig = assess_rig(
        "ic-refs",
        ic_argv(&format!(
            r#"[{{"id":"no-todo","verdict":"conforms","refs":[{valid}]}},{{"id":"tests-pass","verdict":"inconclusive"}}]"#
        )),
        true,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let items = rig
        .store
        .transact(|tx| tx.observations_for_work(&rig.work_id))
        .unwrap()
        .into_iter()
        .filter_map(|o| match o.fact {
            ObservationFact::Assessment { items, .. } => Some(items),
            _ => None,
        })
        .next()
        .expect("assessment bound");
    let item = items
        .iter()
        .find(|i| i.id == "no-todo")
        .expect("claim item");
    assert_eq!(
        item.refs
            .iter()
            .map(|r| (r.id.as_str(), r.digest.as_str()))
            .collect::<Vec<_>>(),
        [(
            "artifact:inv-prev/artifact.json",
            "abababababababababababababababababababababababababababababababab"
        )],
        "claim refs bind verbatim"
    );
    assert_eq!(item.verdict, AssessmentVerdict::Positive);
}

/// A declared binding with no bound `pass` — a `fail` record, or no
/// record at all — keeps the item unresolved: a model claim on a
/// proof-declared item has no authority (#602), so the item owes
/// machine evidence the assessment cannot record without it.
#[test]
fn an_unsatisfied_mechanical_binding_stays_unresolved() {
    for (tag, set, items_json, expect_fact) in [
        // `verification_argv[1]` recorded `fail` — no proof: the bind
        // records an incomplete assessment (the machine item has no
        // claim slot and is not proven).
        (
            "ic-mech-fail",
            mechanical_set_on("verification_argv[1]"),
            r#"[{"id":"no-todo","verdict":"conforms"}]"#,
            true,
        ),
        // Same unsatisfied binding with a model claim on the item —
        // the claim is rejected coverage: a bound item is
        // machine-judged only, satisfied or not. The envelope refuses
        // the claim set (`invalid`) and nothing binds.
        (
            "ic-mech-fail-claimed",
            mechanical_set_on("verification_argv[1]"),
            IC_CONFORMS,
            false,
        ),
        // A requirement no recorded result names never proves.
        (
            "ic-mech-absent",
            mechanical_set_on("verification_argv[9]"),
            r#"[{"id":"no-todo","verdict":"conforms"}]"#,
            true,
        ),
    ] {
        let cfg = stamped_cfg(&set);
        let rig = assess_rig_full(tag, ic_argv(items_json), true, &cfg, set);
        recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
        run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
        let facts = assessment_facts(&rig.store, &rig.work_id);
        // Every recorded fact — the lane's own mechanical assessment
        // included — is incomplete while the binding stays unresolved.
        assert!(
            facts.iter().all(|(complete, _)| !*complete),
            "{tag}: an unsatisfied binding never seals complete: {facts:?}"
        );
        // The semantic claim binds only when the envelope verified
        // it: a claim that names a bound item is rejected coverage —
        // `invalid` at ingestion — so no claim-derived item exists.
        let bound = facts
            .iter()
            .any(|(_, items)| items.iter().any(|(id, _)| id == "no-todo"));
        assert_eq!(
            bound, expect_fact,
            "{tag}: the claim evidence binds exactly when coverage verified: {facts:?}"
        );
        assert!(
            facts.iter().all(|(_, items)| {
                items.iter().all(|(id, verdict)| {
                    !(id == "tests-pass" && *verdict == AssessmentVerdict::Positive)
                })
            }),
            "{tag}: the machine item is never model-proven: {:?}",
            facts
        );
    }
}

/// #854: only a bound `Pass` satisfies `proof.mechanical` on the
/// binder side too; the new typed non-verdict outcomes never prove an
/// item, and never bind as a negative/violation either.
#[test]
fn only_a_pass_satisfies_mechanical_proof_and_new_classes_never_violate() {
    // Pass proves the bound item with the durable row as its ref.
    let set = mechanical_set();
    let rig = assess_rig_full(
        "ic-typed-pass",
        ic_argv(r#"[{"id":"no-todo","verdict":"conforms"}]"#),
        true,
        &stamped_cfg(&set),
        set.clone(),
    );
    seed_verification_row(
        &rig.store,
        "vr-pass",
        &rig.artifact_id,
        "verification_argv[0]",
        &["cargo", "test"],
        &rig.produced,
        "env-resolved",
        VerificationOutcome::Pass,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert!(
        facts.iter().any(|(complete, items)| *complete
            && items
                .iter()
                .any(|(id, v)| id == "tests-pass" && *v == AssessmentVerdict::Positive)),
        "a bound Pass proves the item: {facts:?}"
    );

    for outcome in [
        VerificationOutcome::Insufficient,
        VerificationOutcome::InfrastructureError,
    ] {
        let tag = format!("ic-typed-{}", format!("{outcome:?}").to_lowercase());
        let set = mechanical_set();
        let rig = assess_rig_full(
            &tag,
            ic_argv(r#"[{"id":"no-todo","verdict":"conforms"}]"#),
            true,
            &stamped_cfg(&set),
            set.clone(),
        );
        seed_verification_row(
            &rig.store,
            "vr-typed",
            &rig.artifact_id,
            "verification_argv[0]",
            &["cargo", "test"],
            &rig.produced,
            "env-resolved",
            outcome.clone(),
        );
        run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
        let facts = assessment_facts(&rig.store, &rig.work_id);
        assert!(
            facts.iter().all(|(_, items)| items
                .iter()
                .all(|(id, v)| { !(id == "tests-pass" && *v == AssessmentVerdict::Positive) })),
            "{outcome:?}: a non-pass outcome never proves the item: {facts:?}"
        );
        assert!(
            facts.iter().all(|(_, items)| items
                .iter()
                .all(|(id, v)| { !(id == "tests-pass" && *v == AssessmentVerdict::Negative) })),
            "{outcome:?}: a non-violation outcome never binds a negative: {facts:?}"
        );
    }
}

/// A member claim for a mechanically-proven item is rejected
/// coverage — machine evidence is never silently contradicted (#602).
/// The envelope refuses the claim set (`invalid`,
/// `report.unverifiable`): a `violates` claim on a machine-owned item
/// is never a `negative` classification, so no `invariant_violation`
/// can ride it, and claims that never verified bind no assessment
/// (#660/#661 unified contract). The lane takes the bounded recheck.
#[test]
fn a_member_claim_for_a_proven_item_is_rejected_coverage() {
    for (tag, items_json) in [
        (
            "ic-mech-extra",
            r#"[{"id":"no-todo","verdict":"conforms"},{"id":"tests-pass","verdict":"conforms"}]"#,
        ),
        (
            "ic-mech-contra",
            r#"[{"id":"no-todo","verdict":"conforms"},{"id":"tests-pass","verdict":"violates"}]"#,
        ),
    ] {
        let rig = assess_rig_full(
            tag,
            ic_argv(items_json),
            true,
            &stamped_cfg(&mechanical_set()),
            mechanical_set(),
        );
        recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
        run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
        let reports = report_facts(&rig.store, &rig.execution_id);
        let ObservationFact::WorkerReport { classification, .. } = the_report_fact(&reports) else {
            unreachable!()
        };
        let ReportClassification::Invalid { reasons } = classification else {
            panic!("{tag}: a claim on a machine-owned item is invalid, got {classification:?}")
        };
        assert!(
            reasons.iter().any(|r| r.starts_with("report.unverifiable")),
            "{tag}: rejected coverage is the recorded reason: {reasons:?}"
        );
        assert!(
            assessment_facts(&rig.store, &rig.work_id).is_empty(),
            "{tag}: rejected coverage binds no assessment"
        );
        // The lane's disposition: a bounded recheck — never an
        // `invariant_violation` minted off a machine-owned claim,
        // never a publish.
        for _ in 0..3 {
            rig.sup.run_once(&rig.store, NOW).unwrap();
        }
        let decisions = rig
            .store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap();
        assert!(
            !decisions
                .iter()
                .any(|d| d.classification == "invariant_violation"),
            "{tag}: no violation rides a machine-owned claim: {decisions:?}"
        );
        assert!(
            !work_intents(&rig)
                .iter()
                .any(|i| matches!(i.action, HostAction::PushRef { .. })),
            "{tag}: rejected coverage never publishes"
        );
    }
}

/// A multi-requirement proof resolves conjunctively (#602, T8/T10):
/// every named requirement needs its own bound `pass` — a sibling
/// `fail` is conclusive negative, an out-of-range requirement is
/// unsupported, a concluded inconclusive is unproven, and an absent
/// row is pending evidence the lane holds for; all-pass proves with
/// every bound record as its refs.
#[test]
fn multi_requirement_proof_resolves_conjunctively() {
    let multi = |reqs: &[&str]| -> Vec<InvariantItem> {
        vec![InvariantItem::Bound(InvariantItemBody {
            id: "tests-pass".into(),
            proof: InvariantProof {
                mechanical: reqs.iter().map(|r| r.to_string()).collect(),
            },
        })]
    };
    let drive = |rig: &AssessRig, cfg: &WorkloopConfig| {
        writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
        for _ in 0..15 {
            rig.sup.run_once(&rig.store, NOW).unwrap();
            sweep(&rig.store, cfg, NOW).unwrap();
        }
    };

    // pass + sibling fail → conjunctive negative: the violated pause
    // and the machine-minted Negative verdict, no checker. On a
    // produced artifact the pause authorizes its own bounded fix
    // requeue (#713) — the rig never consumes recovery intents, so the
    // recorded authorization is what persists here.
    {
        let set = multi(&["verification_argv[0]", "verification_argv[1]"]);
        let cfg = stamped_cfg(&set);
        let rig = assess_rig_full("ic-multi-fail", ic_argv("[]"), true, &cfg, set);
        recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
        drive(&rig, &cfg);
        let e = execution(&rig.store, &rig.execution_id);
        assert_eq!(
            e.state,
            ExecutionState::Paused,
            "the bound failure settles the lane to the repair hold: {e:?}"
        );
        assert_eq!(
            e.repair_prerequisites,
            vec![RepairPrerequisite::AutomaticRequeue],
            "the recorded pause authorized its bounded fix round: {e:?}"
        );
        assert_eq!(
            e.next_role,
            Some(InvocationRole::Fix),
            "the requeue's armed role is the bounded fix: {e:?}"
        );
        assert!(
            rig.store
                .transact(|tx| tx.recovery_decisions(&rig.work_id))
                .unwrap()
                .iter()
                .any(|d| d.classification == "invariant_violation")
        );
        let (complete, bound_to, verdicts) =
            newest_assessment(&rig.store, &rig.work_id).expect("the settle minted an Assessment");
        assert!(!complete);
        assert_eq!(bound_to, None);
        assert_eq!(
            verdicts.as_slice(),
            [("tests-pass".to_string(), AssessmentVerdict::Negative)]
        );
        assert_no_check_minted(&rig.store, &rig.execution_id);
    }

    // pass + out-of-range requirement → the item can never satisfy
    // proof: explicit unsupported pause, no checker, no verdict.
    {
        let set = multi(&["verification_argv[0]", "verification_argv[9]"]);
        let cfg = stamped_cfg(&set);
        let rig = assess_rig_full("ic-multi-absent", ic_argv("[]"), true, &cfg, set);
        recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
        drive(&rig, &cfg);
        let e = execution(&rig.store, &rig.execution_id);
        assert_eq!(
            e.state,
            ExecutionState::Paused,
            "an unsupported requirement pauses for repair: {e:?}"
        );
        assert!(
            rig.store
                .transact(|tx| tx.recovery_decisions(&rig.work_id))
                .unwrap()
                .iter()
                .any(|d| d.classification == "invariant_verification_unsupported")
        );
        assert_no_check_minted(&rig.store, &rig.execution_id);
    }

    // pass + concluded inconclusive → the means ran and could not
    // prove: honest unproven terminal, never a checker fallback.
    {
        let set = multi(&["verification_argv[0]", "verification_argv[2]"]);
        let cfg = stamped_cfg(&set);
        let rig = assess_rig_full("ic-multi-inc", ic_argv("[]"), true, &cfg, set);
        recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
        drive(&rig, &cfg);
        let e = execution(&rig.store, &rig.execution_id);
        assert_eq!(
            e.state,
            ExecutionState::Failed,
            "a concluded inconclusive settles unproven: {e:?}"
        );
        assert_eq!(e.terminal_code.as_deref(), Some("invariant_unproven"));
        assert_no_check_minted(&rig.store, &rig.execution_id);
    }

    // pass + absent row → pending evidence: the lane holds — no mint,
    // no pause, no terminal settle.
    {
        let set = multi(&["verification_argv[0]", "verification_argv[1]"]);
        let cfg = stamped_cfg(&set);
        let rig = assess_rig_full("ic-multi-pending", ic_argv("[]"), true, &cfg, set);
        pin_remote_verification(&rig.store, &rig.artifact_id);
        seed_verification_row(
            &rig.store,
            "vr-p0",
            &rig.artifact_id,
            "verification_argv[0]",
            &["cargo", "test"],
            &rig.produced,
            "env-1",
            VerificationOutcome::Pass,
        );
        drive(&rig, &cfg);
        let e = execution(&rig.store, &rig.execution_id);
        assert_eq!(
            e.state,
            ExecutionState::Waiting,
            "pending bound evidence holds the lane: {e:?}"
        );
        assert!(
            newest_assessment(&rig.store, &rig.work_id).is_none(),
            "a held lane mints no assessment"
        );
        assert_no_check_minted(&rig.store, &rig.execution_id);
    }

    // every requirement bound-pass → proven, refs = all records.
    {
        let set = multi(&["verification_argv[0]", "verification_argv[2]"]);
        let cfg = stamped_cfg(&set);
        let rig = assess_rig_full("ic-multi-all", ic_argv("[]"), true, &cfg, set);
        recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
        // Upsert argv[2] with a pass — the newest row for
        // (artifact, requirement) is the evidence of record.
        seed_verification_row(
            &rig.store,
            "vr-x2",
            &rig.artifact_id,
            "verification_argv[2]",
            &["cargo", "doc"],
            &rig.produced,
            "env-1",
            VerificationOutcome::Pass,
        );
        drive(&rig, &cfg);
        let (complete, bound_to, verdicts) =
            newest_assessment(&rig.store, &rig.work_id).expect("the settle minted an Assessment");
        assert!(complete, "all requirements proven");
        assert_eq!(bound_to, None);
        assert_eq!(
            verdicts.as_slice(),
            [("tests-pass".to_string(), AssessmentVerdict::Positive)]
        );
        let items = rig
            .store
            .transact(|tx| tx.observations_for_work(&rig.work_id))
            .unwrap()
            .into_iter()
            .find_map(|o| match o.fact {
                ObservationFact::Assessment { items, .. } => Some(items),
                _ => None,
            })
            .unwrap();
        let refs = &items.iter().find(|i| i.id == "tests-pass").unwrap().refs;
        assert_eq!(refs.len(), 2, "both bound records are the refs");
        assert_no_check_minted(&rig.store, &rig.execution_id);
    }
}

/// A `WorkloopConfig` whose approved invariant set admission stamps
/// into the spec snapshot (#602): id/revision/items plus the
/// canonical-body digest the request's `invariant_set` ref must equal.
fn stamped_cfg(items: &[InvariantItem]) -> WorkloopConfig {
    let mut cfg = config();
    cfg.invariant_set = Some(SpecInvariantSet {
        id: "invariants-1".into(),
        revision: 1,
        digest: InvariantSetBody::new("invariants-1", 1, items.to_vec()).wire_digest(),
        items: items.to_vec(),
    });
    cfg
}

/// A single bound item — the all-Mechanical set shape (#602).
fn bound_only_set(requirement: &str) -> Vec<InvariantItem> {
    vec![InvariantItem::Bound(InvariantItemBody {
        id: "tests-pass".into(),
        proof: InvariantProof {
            mechanical: vec![requirement.into()],
        },
    })]
}

/// A mixed set — one proof-bound item beside a semantic item the
/// checker must still judge (#602 Stage B).
fn mixed_set(requirement: &str) -> Vec<InvariantItem> {
    vec![
        InvariantItem::Bound(InvariantItemBody {
            id: "tests-pass".into(),
            proof: InvariantProof {
                mechanical: vec![requirement.into()],
            },
        }),
        InvariantItem::Id("no-todo".into()),
    ]
}

/// Pin the rig's acknowledged handoff to remote verification — the
/// durable placement row, not any config, is what routes the
/// lifecycle classifier to the run records (#602 Stage B). The test
/// layout carries no `remote_verify` session config, so the drive
/// never executes: remote-pinned requirements stay exactly as
/// pending as the seeded run records make them.
fn pin_remote_verification(store: &SqliteStore, artifact_id: &str) {
    store
        .transact(|tx| {
            let mut handoff = tx
                .artifact_handoff(artifact_id)?
                .expect("the rig handoff exists");
            handoff.verification_placement = Some(VerificationPlacement {
                target: PlacementTarget::Remote,
                executor: "executor-a".into(),
            });
            let expected_seq = handoff.recorded_seq;
            handoff.recorded_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff,
                expected_seq,
            })
        })
        .unwrap();
}

/// A durable remote-verify run row seeded at a phase — what the
/// lifecycle classifier reads, never marker existence (#602 Stage B,
/// D-1). `attempt` 0 mints `verify/<aid>`; later attempts carry
/// `verify/<aid>/<attempt>` exactly as the drive names them.
fn seed_verify_run(
    store: &SqliteStore,
    artifact_id: &str,
    attempt: usize,
    phase: &str,
    detail: Option<&str>,
) {
    let verification_id = if attempt == 0 {
        format!("verify/{artifact_id}")
    } else {
        format!("verify/{artifact_id}/{attempt}")
    };
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: VerificationRunRecord {
                    verification_id,
                    artifact_id: artifact_id.into(),
                    endpoint_id: "executor-a".into(),
                    bound_incarnation_id: "boot-1".into(),
                    endpoint_identity_digest: "e".repeat(64),
                    protocol_version: EXECUTOR_PROTOCOL_V1.into(),
                    capabilities_digest: "c".repeat(64),
                    launch_config_digest: "l".repeat(64),
                    request_digest: "r".repeat(64),
                    deadline_unix_seconds: NOW + 3600,
                    phase: phase.into(),
                    stop_intent: false,
                    collection_body: None,
                    collection_digest: None,
                    detail: detail.map(str::to_string),
                    updated_seq: seq,
                },
                expected_seq: 0,
            })
        })
        .unwrap();
}

/// A `VerificationResult` row seeded directly — fixtures record
/// evidence rows, not invocations of the guarded write helper.
#[allow(clippy::too_many_arguments)]
fn seed_verification_row(
    store: &SqliteStore,
    id: &str,
    artifact_id: &str,
    requirement: &str,
    argv: &[&str],
    produced: &str,
    env: &str,
    result: VerificationOutcome,
) {
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id: id.into(),
                    artifact_id: artifact_id.into(),
                    requirement: requirement.into(),
                    argv: argv.iter().map(|s| s.to_string()).collect(),
                    produced: produced.into(),
                    environment_digest: env.into(),
                    result,
                    output: "seeded".into(),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();
}

/// No `InvariantCheck` invocation or pending request ever existed for
/// the Execution — the D-1 hold assertion.
fn assert_no_check_minted(store: &SqliteStore, execution_id: &ExecutionId) {
    let invocations = store
        .transact(|tx| tx.invocations_for_execution(execution_id))
        .unwrap();
    assert!(
        invocations
            .iter()
            .all(|i| i.role != InvocationRole::InvariantCheck),
        "pending machine evidence must never mint a check: {invocations:?}"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .all(|r| r.role != InvocationRole::InvariantCheck),
        "no checker request ever mints"
    );
}

type NewestAssessment = (bool, Option<InvocationId>, Vec<(String, AssessmentVerdict)>);

/// `(complete, invocation binding, per-item verdicts)` for the Work's
/// newest `Assessment` fact — a Core-minted mechanical assessment
/// carries `invocation_id: None` by contract.
fn newest_assessment(store: &SqliteStore, work_id: &WorkId) -> Option<NewestAssessment> {
    store
        .transact(|tx| tx.observations_for_work(work_id))
        .unwrap()
        .into_iter()
        .rev()
        .find_map(|o| match o.fact {
            ObservationFact::Assessment {
                complete,
                items,
                invocation_id,
                ..
            } => Some((
                complete,
                invocation_id,
                items
                    .into_iter()
                    .map(|i| (i.id, i.verdict))
                    .collect::<Vec<_>>(),
            )),
            _ => None,
        })
}

/// The terminal process fact a finished writer leaves: the durable
/// `ready → waiting|reconciliation` transition that runs the lane
/// gate — the rig's pre-inserted `Done` writer never carried one.
fn writer_exited(store: &SqliteStore, work_id: &WorkId, execution_id: &ExecutionId) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: Some(execution_id.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("inv-prev".into()),
                process_identity: "4242@10".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// Admission stamps the approved set — items, revision, and the
/// canonical-body digest — into the spec snapshot; the gate resolves
/// the stamp, never live configuration (#602).
#[test]
fn admission_stamps_the_approved_invariant_set_into_the_spec() {
    let store = SqliteStore::in_memory(1).unwrap();
    let items = mechanical_set();
    let cfg = stamped_cfg(&items);
    let (w, _e, _rid) = admit_ex_cfg(&store, "v2-stamp", vec![], vec![], vec![], &cfg);
    let stamped = store
        .transact(|tx| Ok(tx.spec(&w, Some(1))?.map(|s| s.payload.invariant_set)))
        .unwrap()
        .expect("spec exists")
        .expect("the approved set is stamped");
    assert_eq!(stamped.id, "invariants-1");
    assert_eq!(stamped.revision, 1);
    assert_eq!(stamped.items, items);
    assert_eq!(
        stamped.digest,
        InvariantSetBody::new("invariants-1", 1, items).wire_digest(),
        "the stamp binds the canonical-body digest"
    );
}

/// An all-Mechanical set owes no `invariant_check` Invocation at all
/// (#602): every stamped item resolves `Positive` on the durable
/// verification rows, the Core-minted `Assessment` is the gate's
/// durable record — `invocation_id: None`, never a fabricated checker
/// pass — and the publish gate opens on the machine evidence alone.
#[test]
fn an_all_mechanical_set_settles_with_no_invariant_check_invocation() {
    let items = bound_only_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-mech-all", ic_argv("[]"), true, &cfg, items);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if newest_assessment(&rig.store, &rig.work_id).is_some() {
            break;
        }
    }
    let (complete, bound_to, verdicts) =
        newest_assessment(&rig.store, &rig.work_id).expect("the settle minted an Assessment");
    assert!(complete, "every stamped item resolved positive");
    assert_eq!(
        bound_to, None,
        "the fact binds no Invocation — machine evidence is the record"
    );
    assert_eq!(
        verdicts.as_slice(),
        [("tests-pass".to_string(), AssessmentVerdict::Positive)]
    );
    let invocations = rig
        .store
        .transact(|tx| tx.invocations_for_execution(&rig.execution_id))
        .unwrap();
    assert!(
        invocations
            .iter()
            .all(|i| i.role != InvocationRole::InvariantCheck),
        "no checker Invocation exists: {invocations:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .all(|r| r.role != InvocationRole::InvariantCheck),
        "no checker request ever mints"
    );
    // The lane's verdict satisfied the gate — the Execution keeps
    // `waiting` on publication's capability evidence, never paused
    // for a verdict the machine already settled.
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "the machine verdict satisfied the lane: {e:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap()
            .iter()
            .all(|d| d.classification != "invariant_violation"),
        "no violation was recorded for a proven set"
    );
}

/// A bound `Fail` is conclusive negative machine evidence (#602): the
/// lane records the violation — a `Negative` verdict item on the
/// Core-minted fact — and pauses, without an `invariant_check`
/// Invocation. On a produced artifact the pause authorizes its own
/// bounded continuation (#713): `automatic_requeue` — never an
/// operator hold — with `fix` armed as the recorded continuation and
/// the failed evidence named in the pause detail.
#[test]
fn a_mechanical_failure_records_the_violation_and_pauses_the_lane() {
    // `verification_argv[1]` is the fixture's `fail` row.
    let items = bound_only_set("verification_argv[1]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-mech-neg", ic_argv("[]"), true, &cfg, items);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the bound failure settles the lane to the repair hold: {e:?}"
    );
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "the produced artifact's pause authorized its own continuation: {e:?}"
    );
    assert_eq!(
        e.next_role,
        Some(InvocationRole::Fix),
        "the armed continuation is the bounded fix round: {e:?}"
    );
    assert!(
        e.pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("vr-a") && r.contains("automatic fix requeue")),
        "the pause detail names the failed evidence and its continuation: {e:?}"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions.iter().any(|d| {
            d.classification == "invariant_violation"
                && d.prerequisites == vec![RepairPrerequisite::AutomaticRequeue]
        }),
        "the decision ledger names the violation and its authorized requeue: {decisions:?}"
    );
    let (complete, bound_to, verdicts) =
        newest_assessment(&rig.store, &rig.work_id).expect("the settle minted an Assessment");
    assert!(!complete, "a conclusive negative is never complete");
    assert_eq!(bound_to, None);
    assert_eq!(
        verdicts.as_slice(),
        [("tests-pass".to_string(), AssessmentVerdict::Negative)],
        "the failing machine evidence is the verdict"
    );
    let invocations = rig
        .store
        .transact(|tx| tx.invocations_for_execution(&rig.execution_id))
        .unwrap();
    assert!(
        invocations
            .iter()
            .all(|i| i.role != InvocationRole::InvariantCheck),
        "the violation never owed a checker: {invocations:?}"
    );
}

/// #713 end to end: the `automatic_requeue` pause's scheduled intent
/// fires without any operator Command, the queued Execution admits a
/// `fix` Invocation whose `prepublication` origin binds the stored
/// `Fail` row — the verify output verbatim, materialized read-only in
/// the writer's staged input — and once the Work-wide fix account is
/// spent a further failure's requeue settles on `operator_decision`,
/// the same human gate every other repair class keeps.
#[test]
fn a_bound_verification_failure_auto_requeues_a_bounded_fix_round() {
    // `verification_argv[1]` is the fixture's `fail` row.
    let items = bound_only_set("verification_argv[1]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-autoreq", ic_argv("[]"), true, &cfg, items);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "the pause authorizes its own requeue: {e:?}"
    );

    // The scheduled requeue intent fires with no operator Command.
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "the authorized requeue fired: {scan:?}");
    assert!(scan.held.is_empty(), "no hold fired on the fire: {scan:?}");
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Queued, "{e:?}");
    assert!(
        e.pause_reason.is_none() && e.repair_prerequisites.is_empty(),
        "the requeue cleared the recorded hold: {e:?}"
    );

    // Dispatch admission mints the armed role: a Fix whose
    // prepublication origin binds the stored `Fail` row.
    let scan = rig
        .store
        .transact(|tx| dispatch_scan(tx, &cfg, &mut || NOW, None, None))
        .unwrap();
    assert_eq!(scan.admitted, vec![rig.execution_id.clone()]);
    let fix_rid = format!("{}:inv:1", rig.execution_id.0);

    // The fix invocation launches — consume builds the durable body —
    // and its staged input carries the verify output verbatim as the
    // retained evidence body.
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    let wire = WorkerRequestV2::parse(&request_body(&rig.store, &fix_rid).canonical_body).unwrap();
    assert_eq!(wire.role, InvocationRole::Fix);
    let TaskBody::Fix {
        predecessor,
        origin,
        ..
    } = &wire.task
    else {
        panic!("expected fix task: {:?}", wire.task)
    };
    assert_eq!(predecessor.artifact_id, rig.artifact_id);
    let FixOrigin::Prepublication { failed_evidence } = origin.as_ref() else {
        panic!("expected prepublication origin: {origin:?}")
    };
    assert_eq!(
        failed_evidence
            .iter()
            .map(|f| (f.evidence_id.as_str(), f.kind.as_str()))
            .collect::<Vec<_>>(),
        [
            ("vr-a", "verification"),
            (
                format!("invariant:{}:tests-pass", rig.produced).as_str(),
                "invariant"
            ),
        ],
        "the fix binds the stored `Fail` row and the judged violation item"
    );
    let invocation = invocation_for(&rig.store, &fix_rid).expect("fix invocation");
    let input = invocation_io_root(&rig.sup.workspace_root)
        .join(&invocation.id.0)
        .join("input");
    let evidence = std::fs::read_to_string(input.join("evidence-0.json"))
        .expect("the failed-evidence body materializes");
    assert!(
        evidence.contains("error: lint `needless_borrow` failed"),
        "the stored verify output is fed back verbatim: {evidence}"
    );
    drive_to_done(&rig.sup, &rig.store, &fix_rid);

    // The bound is the escalation: with the Work-wide fix account
    // already holding one charged fix, the next failure's automatic
    // requeue meets the spent bound and re-pauses on the operator
    // hold — never an unbounded loop.
    rig.store
        .transact(|tx| {
            let mut work = tx.work(&rig.work_id)?.unwrap();
            let expected = work.version;
            work.policy.max_fix_invocations = 1;
            tx.apply(&Effect::UpdateWork { work, expected })
        })
        .unwrap();
    for _ in 0..80 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
        rig.store
            .transact(|tx| dispatch_scan(tx, &cfg, &mut || NOW, None, None))
            .unwrap();
        let e = execution(&rig.store, &rig.execution_id);
        if e.state == ExecutionState::Paused
            && e.repair_prerequisites
                .contains(&RepairPrerequisite::OperatorDecision)
        {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the spent fix bound re-pauses for the operator: {e:?}\n{decisions:?}"
    );
    assert!(
        e.repair_prerequisites
            .contains(&RepairPrerequisite::OperatorDecision),
        "the bound escalation is the operator gate: {e:?}"
    );
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "fix_budget_exhausted"),
        "the recorded decision names the spent bound: {decisions:?}"
    );
}

/// Park an Execution back in the settle lane with no active repair
/// hold — the shape a preempted requeue leaves while a newer produced
/// artifact waits on verification (#915).
fn reopen_waiting_without_hold(store: &SqliteStore, execution_id: &ExecutionId) {
    store
        .transact(|tx| {
            let mut next = tx.execution(execution_id)?.expect("execution exists");
            let expected = next.state.clone();
            next.state = ExecutionState::Waiting;
            next.waiting_reason = Some(WaitingReason::Reconciliation);
            next.pause_reason = None;
            next.repair_prerequisites.clear();
            next.next_role = None;
            next.desired_action = None;
            next.paused_since_unix_seconds = None;
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: expected,
            })
        })
        .unwrap();
}

/// Insert a newer v2 produced Fix handoff, leaving its verification
/// pending — the shape the w-209/w-210 sequence reached before the
/// stale assessment preempted the lane (#915).
fn pending_v2_fix_produced(rig: &AssessRig, invocation_id: &str, produced: &str) -> String {
    let request_id = format!("req-{invocation_id}");
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &request_id,
        InvocationRole::Fix,
        serde_json::json!({"required_artifacts": []}),
    );
    let artifact_id = done_writer_named_role_with_handoff(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        invocation_id,
        &request_id,
        &rig.base,
        produced,
        InvocationRole::Fix,
    );
    save_v2_request_body(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &request_id,
        invocation_id,
        &rig.base,
    );
    artifact_id
}

/// Insert the newest producing Fix writer with its v2 request body and
/// `Present` artifact fact, but no acknowledged handoff row yet —
/// `lane_assessed_artifact` reads `PendingNewest` for that in-flight
/// production shape (#915).
fn pending_handoff_v2_fix(rig: &AssessRig, invocation_id: &str, produced: &str) {
    let request_id = format!("req-{invocation_id}");
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &request_id,
        InvocationRole::Fix,
        serde_json::json!({"required_artifacts": []}),
    );
    save_v2_request_body(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &request_id,
        invocation_id,
        produced,
    );
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(invocation_id.into()),
                    request_id: request_id.clone(),
                    execution_id: rig.execution_id.clone(),
                    role: InvocationRole::Fix,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![RequiredArtifact {
                        kind: "artifact.json".into(),
                        path: "artifact.json".into(),
                        expected_digest: None,
                    }],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::MarkRequestConsumed { request_id })?;
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId(invocation_id.into()),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Present {
                            digest: "cd".repeat(32),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            })?;
            Ok(())
        })
        .unwrap();
}

/// Newest producing Fix writer with one acknowledged artifact naming
/// `produced` and one still-importing artifact, so the writer reads
/// `PendingNewest` while `produced_revision` still resolves — the lane
/// gate runs with an in-flight production superseding the target.
fn pending_newest_with_produced_revision(rig: &AssessRig, invocation_id: &str, produced: &str) {
    let request_id = format!("req-{invocation_id}");
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &request_id,
        InvocationRole::Fix,
        serde_json::json!({"required_artifacts": []}),
    );
    save_v2_request_body(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &request_id,
        invocation_id,
        produced,
    );
    rig.store
        .transact(|tx| {
            let invocation = InvocationId(invocation_id.into());
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: invocation.clone(),
                    request_id: request_id.clone(),
                    execution_id: rig.execution_id.clone(),
                    role: InvocationRole::Fix,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![
                        RequiredArtifact {
                            kind: "artifact.json".into(),
                            path: "artifact.json".into(),
                            expected_digest: None,
                        },
                        RequiredArtifact {
                            kind: "manifest.json".into(),
                            path: "manifest.json".into(),
                            expected_digest: None,
                        },
                    ],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            })?;
            for kind in ["artifact.json", "manifest.json"] {
                tx.apply(&Effect::InsertObservation {
                    observation: Observation {
                        delivery: None,
                        subject_work_id: None,
                        subject_execution_id: Some(rig.execution_id.clone()),
                        fact: ObservationFact::Artifact {
                            invocation_id: invocation.clone(),
                            required_artifact: kind.into(),
                            state: ArtifactFact::Present {
                                digest: "cd".repeat(32),
                            },
                        },
                        observed_unix_seconds: NOW,
                    },
                })?;
            }
            for (kind, state, handoff_produced) in [
                (
                    "artifact.json",
                    HandoffState::Acknowledged,
                    Some(produced.to_string()),
                ),
                ("manifest.json", HandoffState::Imported, None),
            ] {
                let seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertHandoff {
                    handoff: ArtifactHandoff {
                        artifact_id: format!("{invocation_id}/{kind}"),
                        invocation_id: invocation.clone(),
                        request_id: request_id.clone(),
                        work_id: rig.work_id.clone(),
                        execution_id: rig.execution_id.clone(),
                        base: rig.base.clone(),
                        produced: handoff_produced,
                        manifest_digest: Some("cd".repeat(32)),
                        state,
                        invalid_reason: None,
                        attempt: 0,
                        verification_placement: None,
                        recorded_seq: seq,
                    },
                    expected_seq: 0,
                })?;
            }
            Ok(())
        })
        .unwrap();
}

fn invariant_violation_decisions(rig: &AssessRig) -> Vec<RecoveryDecision> {
    rig.store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap()
        .into_iter()
        .filter(|d| d.classification == "invariant_violation")
        .collect()
}

fn invariant_violation_requeue_intents(rig: &AssessRig) -> Vec<RecoveryIntent> {
    rig.store
        .transact(|tx| tx.recovery_intents())
        .unwrap()
        .into_iter()
        .filter(|i| {
            i.work_id == rig.work_id
                && i.kind == "requeue"
                && i.evidence_basis == "invariant_violation"
        })
        .collect()
}

fn mechanical_negative_rig(tag: &str, with_code_review: bool) -> (WorkloopConfig, AssessRig) {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    if !with_code_review {
        cfg.lanes = LanePolicy {
            invariant_check: true,
            code_review: false,
        };
    }
    let rig = assess_rig_full(tag, ic_argv("[]"), true, &cfg, items);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    (cfg, rig)
}

/// #915 / w-209-w-210: after the mechanical negative assessment
/// authorized its #713 automatic requeue, a preempted requeue and a
/// newer produced Fix artifact awaiting verification must hold the
/// lane on that verification — never re-pause the operator on the old
/// head's mechanical assessment with "invariant assessment recorded a
/// violation", and never append a duplicate invariant_violation
/// decision.
#[test]
fn a_mechanical_negative_waits_for_newer_produced_verification_instead_of_pausing_the_operator() {
    let (cfg, rig) = mechanical_negative_rig("ic-915-stale-mech", false);
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "the mechanical negative authorized the #713 requeue: {e:?}"
    );
    let first = invariant_violation_decisions(&rig);
    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(
        first[0].prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue]
    );

    // The authorized requeue fires, then the admission path preempts it
    // into another hold: the lane re-opens waiting with a newer produced
    // v2 Fix handoff whose verification has not landed.
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "{scan:?}");
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let fix_produced = "head-fix-915".to_string();
    pending_v2_fix_produced(&rig, "inv-fix-915", &fix_produced);

    for _ in 0..3 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "the pending verification holds the lane; a stale mechanical \
         assessment must not park it for an operator decision: {e:?}"
    );
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(
        decisions.len(),
        1,
        "the repeated passes record no duplicate invariant_violation \
         decision: {decisions:?}"
    );
    assert_eq!(
        decisions[0].prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "the one recorded decision keeps the automatic-repair \
         prerequisite: {decisions:?}"
    );
    assert!(
        decisions
            .iter()
            .all(|d| d.detail != "invariant assessment recorded a violation"),
        "the mechanical assessment never raises the semantic operator hold: {decisions:?}"
    );
    assert_ne!(
        e.pause_reason.as_deref(),
        Some("invariant assessment recorded a violation"),
        "{e:?}"
    );
}

/// #915 acceptance 2: a negative assessment bound to a superseded
/// produced revision never pauses the lane. The lane binds reads to the
/// newest produced artifact, so the old head's negative assessment is
/// history while the newer produced revision awaits judgment.
#[test]
fn a_negative_assessment_on_a_superseded_produced_revision_never_pauses_the_lane() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-stale-sem", ic_argv("[]"), true, &cfg, items);
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    pending_v2_fix_produced(&rig, "inv-fix-915-sem", "head-fix-915-sem");
    // The superseded head's semantic negative assessment stays durable
    // history, bound to the old target the newer produced revision moved past.
    let old_target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: rig.head.clone(),
        base: None,
        target_revision: Some(fixture_target_revision()),
    };
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Assessment {
                        invocation_id: None,
                        target: old_target,
                        set_digest: "invariants-1".into(),
                        complete: false,
                        items: vec![AssessmentItem {
                            id: "no-todo".into(),
                            verdict: AssessmentVerdict::Negative,
                            refs: vec![],
                        }],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();

    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_ne!(
        e.pause_reason.as_deref(),
        Some("invariant assessment recorded a violation"),
        "the superseded assessment must not pause the lane: {e:?}"
    );
    let decisions = invariant_violation_decisions(&rig);
    assert!(
        decisions
            .iter()
            .all(|d| d.detail != "invariant assessment recorded a violation"),
        "no stale operator pause decision is recorded: {decisions:?}"
    );
}

/// #915 acceptance 3: identical mechanical invariant_violation evidence
/// (same artifact, verification results, and negative items) records
/// one recovery decision and one requeue intent across repeated
/// reconciliation passes.
#[test]
fn identical_mechanical_violation_evidence_records_one_decision_and_intent() {
    let (cfg, rig) = mechanical_negative_rig("ic-915-dedupe", false);
    assert_eq!(invariant_violation_decisions(&rig).len(), 1);
    assert_eq!(invariant_violation_requeue_intents(&rig).len(), 1);
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "{scan:?}");
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);

    for _ in 0..3 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(
        decisions.len(),
        1,
        "unchanged evidence records one decision, not duplicates: {decisions:?}"
    );
    let intents = invariant_violation_requeue_intents(&rig);
    assert_eq!(
        intents.len(),
        1,
        "unchanged evidence schedules one requeue intent, not duplicates: {intents:?}"
    );
    assert_eq!(
        execution(&rig.store, &rig.execution_id).state,
        ExecutionState::Waiting,
        "the repeated pass neither re-pauses nor advances past the standing violation"
    );
}

/// #915 review finding FIND-001: repeated evaluation of the same
/// mechanical negative after its first requeue intent was consumed
/// must leave the lane blocked — no publish intent may mint over the
/// live mechanical violation while the decision/intent stays singular.
#[test]
fn repeated_mechanical_negative_after_consumed_requeue_remains_blocked() {
    let (cfg, rig) = mechanical_negative_rig("ic-915-repeat-blocked", false);
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "{scan:?}");
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    // Make every publication precondition available: if the gate ever
    // let the live mechanical negative through, a PushRef intent would mint.
    authorize_push(&rig.store);

    for _ in 0..3 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Waiting, "{e:?}");
    assert_ne!(e.terminal_code.as_deref(), Some("succeeded"), "{e:?}");
    assert!(
        work_intents(&rig)
            .iter()
            .all(|i| !matches!(i.action, HostAction::PushRef { .. })),
        "the live mechanical negative never authorizes a publish: {:?}",
        work_intents(&rig)
    );
    assert_eq!(
        invariant_violation_decisions(&rig).len(),
        1,
        "the repeated pass records one decision"
    );
    assert_eq!(
        invariant_violation_requeue_intents(&rig).len(),
        1,
        "the repeated pass records one requeue intent"
    );
}

/// #915 review finding FIND-002: only a wholly verification-ref-backed
/// Core-minted fact is mechanical evidence. A legacy semantic negative
/// mixed with a verification-ref sibling keeps the operator hold.
#[test]
fn legacy_semantic_negative_with_verification_ref_still_pauses_for_operator_decision() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-legacy-mixed", ic_argv("[]"), true, &cfg, items);
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: rig.head.clone(),
        base: None,
        target_revision: Some(fixture_target_revision()),
    };
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Assessment {
                        invocation_id: None,
                        target,
                        set_digest: "invariants-1".into(),
                        complete: false,
                        items: vec![
                            AssessmentItem {
                                id: "no-todo".into(),
                                verdict: AssessmentVerdict::Negative,
                                refs: vec![],
                            },
                            AssessmentItem {
                                id: "tests-pass".into(),
                                verdict: AssessmentVerdict::Positive,
                                refs: vec![EvidenceRef {
                                    id: "verification:vr-1".into(),
                                    digest: "a".repeat(64),
                                }],
                            },
                        ],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();

    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(
        decisions[0].prerequisites,
        vec![RepairPrerequisite::OperatorDecision],
        "the semantic negative keeps the operator gate: {decisions:?}"
    );
    assert_eq!(
        decisions[0].detail, "invariant assessment recorded a violation",
        "{decisions:?}"
    );
}

/// #915 review round 2 FIND-001a: a legacy non-v2 artifact token whose
/// produced value differs from the accepted head keeps the existing
/// semantic assessment read (no request body proves supersession), so
/// its negative assessment still pauses for operator decision.
#[test]
fn legacy_non_v2_target_with_changed_produced_token_keeps_semantic_violation_hold() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-legacy-token", ic_argv("[]"), true, &cfg, items);
    rig.store
        .transact(|tx| {
            let mut handoff = tx
                .artifact_handoff(&rig.artifact_id)?
                .expect("legacy handoff row exists");
            let expected_seq = handoff.recorded_seq;
            handoff.produced = Some("legacy-produced-token".into());
            handoff.recorded_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff,
                expected_seq,
            })
        })
        .unwrap();
    assert!(
        rig.store
            .transact(|tx| tx.worker_request_body(&format!("{}:inv:0", rig.execution_id.0)))
            .unwrap()
            .is_none(),
        "the legacy producer carries no v2 request body"
    );
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: rig.head.clone(),
        base: None,
        target_revision: Some(fixture_target_revision()),
    };
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Assessment {
                        invocation_id: None,
                        target,
                        set_digest: "invariants-1".into(),
                        complete: false,
                        items: vec![AssessmentItem {
                            id: "no-todo".into(),
                            verdict: AssessmentVerdict::Negative,
                            refs: vec![],
                        }],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(
        decisions[0].detail, "invariant assessment recorded a violation",
        "{decisions:?}"
    );
}

/// #915 review round 2 FIND-001b: with the newest produced Fix handoff
/// still in flight (`PendingNewest`) and push capability authorized, a
/// superseded head's negative assessment never authorizes publication.
#[test]
fn pending_newer_produced_verification_never_mints_publish_intent() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-pending-newest", ic_argv("[]"), true, &cfg, items);
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    authorize_push(&rig.store);
    pending_handoff_v2_fix(&rig, "inv-fix-915-pending", &rig.produced);
    let old_target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: rig.head.clone(),
        base: None,
        target_revision: Some(fixture_target_revision()),
    };
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Assessment {
                        invocation_id: None,
                        target: old_target,
                        set_digest: "invariants-1".into(),
                        complete: false,
                        items: vec![AssessmentItem {
                            id: "no-todo".into(),
                            verdict: AssessmentVerdict::Negative,
                            refs: vec![],
                        }],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    for _ in 0..3 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    assert!(
        work_intents(&rig)
            .iter()
            .all(|i| !matches!(i.action, HostAction::PushRef { .. })),
        "PendingNewest holds the lane and never mints a publish intent: {:?}",
        work_intents(&rig)
    );
}

/// #915 review round 2 FIND-002: multiple failed verification results
/// produce one canonical signature, so repeated passes still record one
/// decision and one requeue intent.
#[test]
fn identical_mechanical_violation_evidence_with_multiple_results_dedupes() {
    let items = vec![InvariantItem::Bound(InvariantItemBody {
        id: "tests-pass".into(),
        proof: InvariantProof {
            mechanical: vec!["verification_argv[1]".into(), "verification_argv[2]".into()],
        },
    })];
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-915-multi-fail-dedupe", ic_argv("[]"), true, &cfg, items);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    seed_verification_row(
        &rig.store,
        "vr-doc-fail",
        &rig.artifact_id,
        "verification_argv[2]",
        &["cargo", "doc"],
        &rig.produced,
        "env-1",
        VerificationOutcome::Fail,
    );
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    assert_eq!(invariant_violation_decisions(&rig).len(), 1);
    assert_eq!(invariant_violation_requeue_intents(&rig).len(), 1);
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "{scan:?}");
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    for _ in 0..3 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    assert_eq!(
        invariant_violation_decisions(&rig).len(),
        1,
        "multiple failed results still dedupe to one decision"
    );
    assert_eq!(
        invariant_violation_requeue_intents(&rig).len(),
        1,
        "multiple failed results still dedupe to one intent"
    );
}

/// #915 shadow review FIND-001: an external push moving the accepted
/// head past the newest Work-produced v2 commit does not make the
/// current head stale; a negative assessment bound to that current
/// head still pauses for an operator decision.
#[test]
fn external_head_move_past_produced_keeps_current_head_violation_hold() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-external-head", ic_argv("[]"), true, &cfg, items);
    pending_v2_fix_produced(&rig, "inv-fix-915-external", "internal-produced-head");
    let external_head = CommitRevision::new(repo(), "external-head-915").unwrap();
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: rig.change.clone(),
                head: external_head.clone(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: external_head,
        base: None,
        target_revision: Some(fixture_target_revision()),
    };
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Assessment {
                        invocation_id: None,
                        target,
                        set_digest: "invariants-1".into(),
                        complete: false,
                        items: vec![AssessmentItem {
                            id: "no-todo".into(),
                            verdict: AssessmentVerdict::Negative,
                            refs: vec![],
                        }],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(
        decisions[0].detail, "invariant assessment recorded a violation",
        "the external current head's negative assessment keeps its hold: {decisions:?}"
    );
}

/// #915 shadow review FIND-002: an external or legacy Assessment that
/// merely carries verification:* refs is not Core-minted mechanical
/// evidence; its negative item still pauses for an operator decision.
#[test]
fn external_semantic_assessment_with_verification_refs_still_pauses_for_operator_decision() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-external-mech-ref", ic_argv("[]"), true, &cfg, items);
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: rig.head.clone(),
        base: None,
        target_revision: Some(fixture_target_revision()),
    };
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: Some(workloop_core::observation::DeliveryId {
                        scope: workloop_core::observation::DeliveryScope::Host { host: host() },
                        source: "external.semantic".into(),
                        event_id: "ev-external-semantic-915".into(),
                    }),
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Assessment {
                        invocation_id: None,
                        target,
                        set_digest: "invariants-1".into(),
                        complete: false,
                        items: vec![AssessmentItem {
                            id: "no-todo".into(),
                            verdict: AssessmentVerdict::Negative,
                            refs: vec![EvidenceRef {
                                id: "verification:external-1".into(),
                                digest: "b".repeat(64),
                            }],
                        }],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(
        decisions[0].detail, "invariant assessment recorded a violation",
        "external verification refs never impost as Core mechanical provenance: {decisions:?}"
    );
}

/// #915 shadow review round 4: a legacy non-v2 newest writer has no
/// handoff row or v2 body, so it never produces `PendingNewest`; the
/// Work's durable head keeps its semantic violation hold.
#[test]
fn legacy_non_v2_newest_writer_keeps_work_owned_head_violation_hold() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-legacy-v1-writer", ic_argv("[]"), true, &cfg, items);
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-legacy-v1-newest".into()),
                    request_id: "req-legacy-v1-newest".into(),
                    execution_id: rig.execution_id.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![RequiredArtifact {
                        kind: "artifact.json".into(),
                        path: "artifact.json".into(),
                        expected_digest: None,
                    }],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId("inv-legacy-v1-newest".into()),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Present {
                            digest: "ef".repeat(32),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: rig.head.clone(),
        base: None,
        target_revision: Some(fixture_target_revision()),
    };
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Assessment {
                        invocation_id: None,
                        target,
                        set_digest: "invariants-1".into(),
                        complete: false,
                        items: vec![AssessmentItem {
                            id: "no-todo".into(),
                            verdict: AssessmentVerdict::Negative,
                            refs: vec![],
                        }],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(
        decisions[0].detail, "invariant assessment recorded a violation",
        "{decisions:?}"
    );
}

/// #915 shadow review round 3: an `adopted_artifact` provenance row
/// minted for the current accepted head is not proof that the head is
/// Work-owned — the adopted sweep mints rows for external pushes too.
/// An older acknowledged v2 handoff must not suppress the externally
/// moved current head's negative assessment through that row.
#[test]
fn adopted_artifact_row_for_external_head_keeps_current_head_violation_hold() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-adopted-ext-head", ic_argv("[]"), true, &cfg, items);
    pending_v2_fix_produced(&rig, "inv-fix-915-adopted-ext", "internal-produced-head");
    let external_head = CommitRevision::new(repo(), "external-adopted-head-915").unwrap();
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: rig.change.clone(),
                head: external_head.clone(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let artifact_id = format!(
        "{ADOPTED_ARTIFACT_PREFIX}{}/{}",
        rig.work_id.0, external_head.object
    );
    rig.store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertAdoptedArtifact {
                artifact: AdoptedArtifact {
                    artifact_id,
                    work_id: rig.work_id.clone(),
                    produced: external_head.object.clone(),
                    base: rig.base.clone(),
                    verification_placement: None,
                    manifest_digest: "ef".repeat(32),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: external_head,
        base: None,
        target_revision: Some(fixture_target_revision()),
    };
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Assessment {
                        invocation_id: None,
                        target,
                        set_digest: "invariants-1".into(),
                        complete: false,
                        items: vec![AssessmentItem {
                            id: "no-todo".into(),
                            verdict: AssessmentVerdict::Negative,
                            refs: vec![],
                        }],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(
        decisions[0].detail, "invariant assessment recorded a violation",
        "{decisions:?}"
    );
}

/// #915 shadow review round 2 FIND-001: a pending in-flight production
/// must not hide a current-head negative assessment when the accepted
/// head is not a Work-owned produced revision (external move).
#[test]
fn external_head_move_past_pending_produced_keeps_current_head_violation_hold() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-external-pending", ic_argv("[]"), true, &cfg, items);
    let external_head = CommitRevision::new(repo(), "external-head-pending-915").unwrap();
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: rig.change.clone(),
                head: external_head.clone(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    pending_newest_with_produced_revision(
        &rig,
        "inv-fix-915-pending-ext",
        "internal-pending-produced-915",
    );
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: external_head,
        base: None,
        target_revision: Some(fixture_target_revision()),
    };
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Assessment {
                        invocation_id: None,
                        target,
                        set_digest: "invariants-1".into(),
                        complete: false,
                        items: vec![AssessmentItem {
                            id: "no-todo".into(),
                            verdict: AssessmentVerdict::Negative,
                            refs: vec![],
                        }],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(
        decisions[0].detail, "invariant assessment recorded a violation",
        "{decisions:?}"
    );
}

/// #915 shadow review round 2 FIND-002: even a Core-delivery
/// assessment carrying semantic/non-verification items is not treated
/// as mechanical evidence; its negative item keeps the operator hold.
#[test]
fn core_minted_mechanical_assessment_with_semantic_negative_item_still_pauses_for_operator_decision()
 {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full(
        "ic-915-core-semantic-mixed",
        ic_argv("[]"),
        true,
        &cfg,
        items,
    );
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: rig.head.clone(),
        base: None,
        target_revision: Some(fixture_target_revision()),
    };
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: Some(workloop_core::observation::DeliveryId {
                        scope: workloop_core::observation::DeliveryScope::Local,
                        source: "core".into(),
                        event_id: "mech-assessment:forged-semantic-items".into(),
                    }),
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Assessment {
                        invocation_id: None,
                        target,
                        set_digest: "invariants-1".into(),
                        complete: false,
                        items: vec![AssessmentItem {
                            id: "no-todo".into(),
                            verdict: AssessmentVerdict::Negative,
                            refs: vec![],
                        }],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(
        decisions[0].detail, "invariant assessment recorded a violation",
        "{decisions:?}"
    );
}

/// #915 shadow review round 2 FIND-003: dedupe must be evidence-scoped
/// — a new failed artifact still records its own invariant_violation
/// decision and requeue intent.
#[test]
fn a_new_failed_artifact_records_a_new_violation_decision_and_intent() {
    let (cfg, rig) = mechanical_negative_rig("ic-915-new-failed-artifact", false);
    assert_eq!(invariant_violation_decisions(&rig).len(), 1);
    assert_eq!(invariant_violation_requeue_intents(&rig).len(), 1);
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "{scan:?}");
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);

    let fix_produced = "head-fix-915-second".to_string();
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        "req-fix-915-second",
        InvocationRole::Fix,
        serde_json::json!({"required_artifacts": []}),
    );
    let fix_artifact = done_writer_named_role_with_handoff(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        "inv-fix-915-second",
        "req-fix-915-second",
        &rig.base,
        &fix_produced,
        InvocationRole::Fix,
    );
    save_v2_request_body(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        "req-fix-915-second",
        "inv-fix-915-second",
        &rig.base,
    );
    seed_verification_row(
        &rig.store,
        "vr-second-fail",
        &fix_artifact,
        "verification_argv[1]",
        &["cargo", "clippy"],
        &fix_produced,
        "env-1",
        VerificationOutcome::Fail,
    );
    sweep(&rig.store, &cfg, NOW).unwrap();
    assert_eq!(
        invariant_violation_decisions(&rig).len(),
        2,
        "a new failed artifact earns a second violation decision"
    );
    assert_eq!(
        invariant_violation_requeue_intents(&rig).len(),
        2,
        "a new failed artifact earns its own requeue intent"
    );
}

/// #915 pi review round 3 FIND-001: each mechanical-exemption
/// subcondition is independently pinned — mixed verification/semantic
/// items, missing event prefix, and non-core source all keep the
/// semantic operator hold.
#[test]
fn mechanical_exemption_requires_core_mech_provenance_and_all_verification_items() {
    let cases = [
        (
            "mixed-items",
            workloop_core::observation::DeliveryId {
                scope: workloop_core::observation::DeliveryScope::Local,
                source: "core".into(),
                event_id: "mech-assessment:mixed".into(),
            },
            vec![
                AssessmentItem {
                    id: "no-todo".into(),
                    verdict: AssessmentVerdict::Negative,
                    refs: vec![],
                },
                AssessmentItem {
                    id: "tests-pass".into(),
                    verdict: AssessmentVerdict::Positive,
                    refs: vec![EvidenceRef {
                        id: "verification:vr-1".into(),
                        digest: "b".repeat(64),
                    }],
                },
            ],
        ),
        (
            "wrong-event-prefix",
            workloop_core::observation::DeliveryId {
                scope: workloop_core::observation::DeliveryScope::Local,
                source: "core".into(),
                event_id: "not-mech-assessment:1".into(),
            },
            vec![AssessmentItem {
                id: "no-todo".into(),
                verdict: AssessmentVerdict::Negative,
                refs: vec![EvidenceRef {
                    id: "verification:vr-1".into(),
                    digest: "b".repeat(64),
                }],
            }],
        ),
        (
            "non-core-source",
            workloop_core::observation::DeliveryId {
                scope: workloop_core::observation::DeliveryScope::Local,
                source: "external.semantic".into(),
                event_id: "mech-assessment:1".into(),
            },
            vec![AssessmentItem {
                id: "no-todo".into(),
                verdict: AssessmentVerdict::Negative,
                refs: vec![EvidenceRef {
                    id: "verification:vr-1".into(),
                    digest: "b".repeat(64),
                }],
            }],
        ),
    ];
    for (tag, delivery, items) in cases {
        let set = vec![
            InvariantItem::Id("no-todo".into()),
            InvariantItem::Id("tests-pass".into()),
        ];
        let mut cfg = stamped_cfg(&set);
        cfg.lanes = LanePolicy {
            invariant_check: true,
            code_review: false,
        };
        let rig = assess_rig_full(
            &format!("ic-915-provenance-{tag}"),
            ic_argv("[]"),
            true,
            &cfg,
            set,
        );
        reopen_waiting_without_hold(&rig.store, &rig.execution_id);
        let target = workloop_core::identity::DiffTarget {
            change: rig.change.clone(),
            head: rig.head.clone(),
            base: None,
            target_revision: Some(fixture_target_revision()),
        };
        rig.store
            .transact(|tx| {
                tx.apply(&Effect::InsertObservation {
                    observation: Observation {
                        delivery: Some(delivery),
                        subject_work_id: Some(rig.work_id.clone()),
                        subject_execution_id: None,
                        fact: ObservationFact::Assessment {
                            invocation_id: None,
                            target,
                            set_digest: "invariants-1".into(),
                            complete: false,
                            items,
                        },
                        observed_unix_seconds: NOW,
                    },
                })
            })
            .unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        let e = execution(&rig.store, &rig.execution_id);
        assert_eq!(e.state, ExecutionState::Paused, "{tag}: {e:?}");
        let decisions = invariant_violation_decisions(&rig);
        assert_eq!(decisions.len(), 1, "{tag}: {decisions:?}");
        assert_eq!(
            decisions[0].detail, "invariant assessment recorded a violation",
            "{tag}: {decisions:?}"
        );
    }
}

/// #915 pi review round 3 FIND-003: stale incomplete/unproven
/// assessments on a superseded head must not hold, terminal, or park
/// the lane through the incomplete/unproven reads either.
#[test]
fn superseded_incomplete_unproven_assessment_does_not_hold_or_park_the_lane() {
    for (tag, fact) in [
        ("incomplete", (false, Vec::<AssessmentItem>::new())),
        (
            "unproven",
            (
                true,
                vec![AssessmentItem {
                    id: "no-todo".into(),
                    verdict: AssessmentVerdict::Inconclusive,
                    refs: vec![],
                }],
            ),
        ),
    ] {
        let set = vec![
            InvariantItem::Id("no-todo".into()),
            InvariantItem::Id("tests-pass".into()),
        ];
        let mut cfg = stamped_cfg(&set);
        cfg.lanes = LanePolicy {
            invariant_check: true,
            code_review: false,
        };
        let rig = assess_rig_full(
            &format!("ic-915-stale-{tag}"),
            ic_argv("[]"),
            true,
            &cfg,
            set,
        );
        pending_v2_fix_produced(
            &rig,
            &format!("inv-fix-915-stale-{tag}"),
            "newer-produced-915",
        );
        reopen_waiting_without_hold(&rig.store, &rig.execution_id);
        let target = workloop_core::identity::DiffTarget {
            change: rig.change.clone(),
            head: rig.head.clone(),
            base: None,
            target_revision: Some(fixture_target_revision()),
        };
        let (complete, items) = fact;
        rig.store
            .transact(|tx| {
                tx.apply(&Effect::InsertObservation {
                    observation: Observation {
                        delivery: None,
                        subject_work_id: Some(rig.work_id.clone()),
                        subject_execution_id: None,
                        fact: ObservationFact::Assessment {
                            invocation_id: None,
                            target,
                            set_digest: "invariants-1".into(),
                            complete,
                            items,
                        },
                        observed_unix_seconds: NOW,
                    },
                })
            })
            .unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        let e = execution(&rig.store, &rig.execution_id);
        assert_ne!(
            e.state,
            ExecutionState::Failed,
            "{tag}: stale assessment must not terminal the lane: {e:?}"
        );
        assert!(
            e.terminal_code.is_none(),
            "{tag}: stale assessment sets no terminal code: {e:?}"
        );
        assert!(
            e.repair_prerequisites.is_empty(),
            "{tag}: stale assessment adds no repair prerequisite: {e:?}"
        );
        let decisions = rig
            .store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap();
        assert!(
            !decisions.iter().any(|d| {
                matches!(
                    d.classification.as_str(),
                    "invariant_violation"
                        | "invariant_unproven"
                        | "invariant_assessment_incomplete"
                )
            }),
            "{tag}: stale assessment records no hold/terminal decision: {decisions:?}"
        );
    }
}

/// #915 acceptance 4: a semantic checker violation — a bound v2 check
/// report whose negative assessment carries no mechanical verification
/// refs — still pauses for an operator decision; the mechanical
/// exemption never weakens the semantic hold.
#[test]
fn a_semantic_checker_violation_still_pauses_for_operator_decision() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_cfg(
        "ic-915-semantic-negative",
        ic_argv(
            r#"[{"id":"no-todo","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]},{"id":"tests-pass","verdict":"conforms"}]"#,
        ),
        true,
        &cfg,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(
        decisions[0].prerequisites,
        vec![RepairPrerequisite::OperatorDecision],
        "semantic negatives keep the operator gate: {decisions:?}"
    );
    assert_eq!(
        decisions[0].detail, "invariant assessment recorded a violation",
        "the semantic violation keeps its operator hold wording: {decisions:?}"
    );
}

/// #713: an Execution admitted for a conflict repair keeps the
/// episode's `conflict_repair` payload on `input.input` — nothing
/// rewrites the field after `trigger_conflict_repair`. When the bound
/// verification of the repair's produced artifact then fails, the
/// `automatic_requeue` arm authorizes a verification-repair fix, not
/// another conflict repair: the recorded pause must drop the stale
/// payload so the armed Fix admission falls through `conflict_origin`
/// and binds the stored `Fail` row. Carrying the payload forward would
/// mint a `conflict` origin against the pre-repair pair, refuse
/// `head_stale` on the moved produced commit, and — `DispatchRefused`
/// re-arms `Fix` — re-issue the identical refusal on every resume.
#[test]
fn an_auto_requeue_drops_the_stale_conflict_repair_payload() {
    let items = bound_only_set("verification_argv[1]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-autoreq-conflict", ic_argv("[]"), true, &cfg, items);
    // The payload `trigger_conflict_repair` records on the Execution
    // (work.rs's queued-reenter and successor paths): the source head
    // is the revision the repair diffed from — not the commit the fix
    // then produced, so the pair is stale the moment verification
    // runs against the produced artifact.
    let conflict_head = CommitRevision::new(repo(), rig.base.clone()).unwrap();
    let conflict_base = CommitRevision::new(repo(), rig.base.clone()).unwrap();
    let episode = ConflictEpisode::new(rig.change.clone(), conflict_head, conflict_base).unwrap();
    rig.store
        .transact(|tx| {
            let mut e = tx.execution(&rig.execution_id)?.unwrap();
            let expected_state = e.state.clone();
            e.input.input = conflict_payload(&episode, &["src/lib.rs".to_string()]);
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state,
            })
        })
        .unwrap();
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "the pause authorizes its own requeue: {e:?}"
    );
    assert_eq!(
        e.next_role,
        Some(InvocationRole::Fix),
        "the armed continuation is the bounded fix round: {e:?}"
    );
    assert_ne!(
        e.input.input.get("kind").and_then(|k| k.as_str()),
        Some("conflict_repair"),
        "the authorized requeue must not carry the stale conflict payload: {:?}",
        e.input.input
    );
    assert!(
        e.input.input.get("intent").is_some() && e.input.input.get("verification_argv").is_some(),
        "the pause restores the spec-shaped input the payload displaced: {:?}",
        e.input.input
    );
    assert!(
        e.input.input.get("episode_id").is_none(),
        "the cleared row no longer witnesses the episode for \
         conflict_episode_already_recorded: {:?}",
        e.input.input
    );

    // The fired requeue admits the armed Fix — the minted request
    // binds the stored `Fail` row under the prepublication origin,
    // never the stale conflict pair.
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "the authorized requeue fired: {scan:?}");
    let scan = rig
        .store
        .transact(|tx| dispatch_scan(tx, &cfg, &mut || NOW, None, None))
        .unwrap();
    assert_eq!(scan.admitted, vec![rig.execution_id.clone()]);
    let fix_rid = format!("{}:inv:1", rig.execution_id.0);
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    let wire = WorkerRequestV2::parse(&request_body(&rig.store, &fix_rid).canonical_body).unwrap();
    let TaskBody::Fix { origin, .. } = &wire.task else {
        panic!("expected fix task: {:?}", wire.task)
    };
    let FixOrigin::Prepublication { failed_evidence } = origin.as_ref() else {
        panic!("expected prepublication origin, not the stale conflict pair: {origin:?}")
    };
    assert_eq!(
        failed_evidence
            .iter()
            .map(|f| (f.evidence_id.as_str(), f.kind.as_str()))
            .collect::<Vec<_>>(),
        [
            ("vr-a", "verification"),
            (
                format!("invariant:{}:tests-pass", rig.produced).as_str(),
                "invariant"
            ),
        ],
        "the fix binds the stored `Fail` row and the judged violation item"
    );
}

/// #693: a bound failure the unmodified base already exhibited
/// settles `invariant_base_degradation` instead of
/// `invariant_violation` — the recorded baseline plus the artifact's
/// per-requirement environment pin let the settle split attribute
/// the failure to the base.
#[test]
fn a_base_exhibited_failure_settles_as_base_degradation() {
    let items = bound_only_set("verification_argv[1]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-mech-base", ic_argv("[]"), true, &cfg, items);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);

    // The baseline the same environment already measured on base:
    // `verification_argv[1]` fails there too. The spec's declared
    // argv mirrors the rig's — the digest must match the settle
    // side's recompute.
    let spec_argv = vec![
        vec!["cargo".to_string(), "test".to_string()],
        vec!["cargo".to_string(), "clippy".to_string()],
        vec!["cargo".to_string(), "doc".to_string()],
    ];
    let command_set_digest =
        workloop_core::executor::verify_command_set_digest(&spec_argv).unwrap();
    rig.store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertVerificationBaseline {
                baseline: VerificationBaseline {
                    id: "vb-base".into(),
                    repository: repo().to_string(),
                    base: rig.base.clone(),
                    environment_key: "env-x".into(),
                    command_set_digest,
                    known_base_failures: vec!["verification_argv[1]".to_string()],
                    state: VerificationBaselineState::Recorded,
                    detail: None,
                    recorded_seq: seq,
                },
            })?;
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertArtifactVerifyEnv {
                env: ArtifactVerifyEnv {
                    artifact_id: rig.artifact_id.clone(),
                    requirement: "verification_argv[1]".into(),
                    environment_key: "env-x".into(),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();

    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the bound failure settles the lane to the repair hold"
    );
    assert!(
        e.repair_prerequisites
            .contains(&RepairPrerequisite::OperatorDecision),
        "every failure pre-existing on base is not a defect the produced \
         change owns — the hold stays an operator decision (#713): {e:?}"
    );
    assert_eq!(
        e.next_role, None,
        "no continuation is armed for an operator-decision hold: {e:?}"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "invariant_base_degradation"),
        "every bound failure pre-existing on base classifies as base \
         degradation, not a fresh violation: {decisions:?}"
    );
}

/// A fully proven produced revision that never published never
/// completes the Work at the previous head (#602): the fix writer's
/// new commit resolves every stamped item `Positive` on its own
/// verification rows, but its republish failed and sits under
/// persisted retry backoff — a `Failed` intent leaves no *pending*
/// host intent for the outstanding-writes guard to hold on.
/// `succeeded` recorded at the previous head would certify "verified
/// target P1" beside a fix that never shipped: the machine
/// settlement binds the accepted target, so produced ≠ target head
/// holds completion exactly as a pending-produced check does — until
/// the landed republish moves the target and the deferred mint
/// binds the Assessment to it.
#[test]
fn an_unpublished_proven_revision_never_completes_at_the_previous_head() {
    let items = bound_only_set("verification_argv[0]");
    let mut cfg = stamped_cfg(&items);
    // The review lane is orthogonal evidence — this test exercises
    // the invariant gate's completion rule alone.
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-mech-unpub", ic_argv("[]"), true, &cfg, items);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);

    // The fix writer resolves `Done` having produced a new commit —
    // the newest acknowledged handoff, hence the artifact the lane
    // assesses — carrying its own `Present` produce evidence and a
    // bound `pass` row for the stamped slot.
    let fix_produced = "head-fix".to_string();
    let fix_head = CommitRevision::new(repo(), fix_produced.clone()).unwrap();
    let fix_artifact = "inv-fix/artifact.json";
    insert_writer(
        &rig.store,
        &rig.execution_id,
        "inv-fix",
        "req-fix",
        InvocationState::Done,
    );
    rig.store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: fix_artifact.into(),
                    invocation_id: InvocationId("inv-fix".into()),
                    request_id: "req-fix".into(),
                    work_id: rig.work_id.clone(),
                    execution_id: rig.execution_id.clone(),
                    base: rig.base.clone(),
                    produced: Some(fix_produced.clone()),
                    manifest_digest: Some("cd".repeat(32)),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: seq,
                },
                expected_seq: 0,
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId("inv-fix".into()),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Present {
                            digest: "cd".repeat(32),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            })?;
            Ok(())
        })
        .unwrap();
    recorded_verification_tagged(&rig.store, fix_artifact, &fix_produced, "vr-fix");

    // The first revision shipped — an applied `push_ref` whose
    // `RefPublished` read-back binds the accepted head — while the
    // fix's republish failed and owns a persisted retry intent: the
    // publish chain waits out the backoff, so no stage re-mint
    // covers the gap.
    rig.store
        .transact(|tx| {
            let seq_a = tx.alloc_seq()?;
            let seq_b = tx.alloc_seq()?;
            let seq_c = tx.alloc_seq()?;
            let work = tx.work(&rig.work_id)?.expect("work recorded");
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-push-p1".into(),
                    work_id: rig.work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: config().host.actors[0].actor.clone(),
                    action: HostAction::PushRef {
                        branch: format!("work/{}", rig.work_id.0),
                        produced: rig.head.clone(),
                        expected_prior: None,
                    },
                    payload_digest: "digest".into(),
                    status: HostActionStatus::Applied,
                    authenticated_actor: None,
                    effects: vec![NormalizedEffectFact::RefPublished {
                        repository: repo(),
                        branch: format!("work/{}", rig.work_id.0),
                        produced: rig.head.clone(),
                        observed: rig.head.clone(),
                        relation: RefRelation::Equal,
                    }],
                    created_seq: seq_a,
                },
            })?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-push-p2".into(),
                    work_id: rig.work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: config().host.actors[0].actor.clone(),
                    action: HostAction::PushRef {
                        branch: format!("work/{}", rig.work_id.0),
                        produced: fix_head.clone(),
                        expected_prior: Some(rig.head.clone()),
                    },
                    payload_digest: "digest".into(),
                    status: HostActionStatus::Failed {
                        reason: "transport lost".into(),
                    },
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: seq_b,
                },
            })?;
            tx.apply(&Effect::InsertRecoveryIntent {
                intent: RecoveryIntent {
                    intent_id: "ri-retry-p2".into(),
                    work_id: rig.work_id.clone(),
                    execution_id: Some(rig.execution_id.clone()),
                    kind: "retry".into(),
                    due_at_unix_seconds: NOW + 60,
                    generation: work.version,
                    evidence_basis: "push_ref transport failure".into(),
                    state: RecoveryIntentState::Pending,
                    retirement_reason: None,
                    retirement_generation: None,
                    scheduled_seq: seq_c,
                },
            })?;
            Ok(())
        })
        .unwrap();
    park_waiting(&rig.store, &rig.execution_id);

    for _ in 0..20 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "the unpublished produced revision holds completion: {e:?}"
    );
    assert!(
        newest_assessment(&rig.store, &rig.work_id).is_none(),
        "a produced commit that is not the accepted target never \
         carries a bound Assessment"
    );

    // The republish landing moves the accepted target to the fix
    // commit: the same resolution now mints its bound Assessment and
    // the gate settles — deferred, never stale-bound.
    rig.store
        .transact(|tx| {
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-push-p2b".into(),
                    work_id: rig.work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: config().host.actors[0].actor.clone(),
                    action: HostAction::PushRef {
                        branch: format!("work/{}", rig.work_id.0),
                        produced: fix_head.clone(),
                        expected_prior: Some(rig.head.clone()),
                    },
                    payload_digest: "digest".into(),
                    status: HostActionStatus::Applied,
                    authenticated_actor: None,
                    effects: vec![NormalizedEffectFact::RefPublished {
                        repository: repo(),
                        branch: format!("work/{}", rig.work_id.0),
                        produced: fix_head.clone(),
                        observed: fix_head.clone(),
                        relation: RefRelation::Equal,
                    }],
                    created_seq,
                },
            })
        })
        .unwrap();
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: rig.change.clone(),
                head: fix_head.clone(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    for _ in 0..20 {
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Succeeded {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Succeeded,
        "once the proven revision is the accepted head the lane settles: {e:?}"
    );
    let mech_facts: Vec<_> = rig
        .store
        .transact(|tx| tx.observations_for_work(&rig.work_id))
        .unwrap()
        .into_iter()
        .filter_map(|o| match o.fact {
            ObservationFact::Assessment {
                target,
                invocation_id: None,
                ..
            } => Some(target),
            _ => None,
        })
        .collect();
    assert_eq!(
        mech_facts.len(),
        1,
        "the mint is dedupe-idempotent: {mech_facts:?}"
    );
    assert_eq!(mech_facts[0].head, fix_head, "the fact binds the fix head");
}

/// A `succeeded` Outcome's evidence set names the lane evidence the
/// verdict actually used (Stage C, M14): the bound `Assessment` fact
/// and the proving `VerificationResult` rows are referenced by their
/// durable identities.
#[test]
fn a_succeeded_outcome_references_the_used_assessment_and_verification_rows() {
    let items = bound_only_set("verification_argv[0]");
    let mut cfg = stamped_cfg(&items);
    // The review lane is orthogonal evidence — this test exercises the
    // mechanical lane's outcome record alone.
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-mech-outcome", ic_argv("[]"), true, &cfg, items);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if newest_assessment(&rig.store, &rig.work_id).is_some() {
            break;
        }
    }
    assert!(
        newest_assessment(&rig.store, &rig.work_id).is_some(),
        "the mechanical settle minted the lane's assessment"
    );
    // The revision landed: an applied `push_ref` whose `RefPublished`
    // read-back names the produced commit.
    rig.store
        .transact(|tx| {
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-push-outcome".into(),
                    work_id: rig.work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: config().host.actors[0].actor.clone(),
                    action: HostAction::PushRef {
                        branch: format!("work/{}", rig.work_id.0),
                        produced: rig.head.clone(),
                        expected_prior: None,
                    },
                    payload_digest: "digest".into(),
                    status: HostActionStatus::Applied,
                    authenticated_actor: None,
                    effects: vec![NormalizedEffectFact::RefPublished {
                        repository: repo(),
                        branch: format!("work/{}", rig.work_id.0),
                        produced: rig.head.clone(),
                        observed: rig.head.clone(),
                        relation: RefRelation::Equal,
                    }],
                    created_seq,
                },
            })
        })
        .unwrap();
    for _ in 0..20 {
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Succeeded {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Succeeded,
        "the proven, published revision completes: {e:?}"
    );
    let refs = e
        .outcome
        .expect("succeeded carries an outcome")
        .evidence_refs;
    let ids: Vec<&str> = refs.iter().map(|r| r.id.as_str()).collect();
    assert!(
        ids.iter().any(|id| id.starts_with("assessment:")),
        "the used lane assessment is referenced: {ids:?}"
    );
    assert!(
        ids.iter().any(|id| id.starts_with("verification_result:")),
        "the used verification rows are referenced: {ids:?}"
    );
}

/// A bound `pass` recorded on a superseded produced commit, or under an
/// argv the stamped spec never declared for the slot, is stale or
/// foreign proof (#602): the item stays unresolved, no mechanical
/// Assessment lands, and the lane falls back to its ordinary checker
/// mint — which binds the approval-stamped set, never live
/// configuration.
#[test]
fn a_stale_produced_pass_proves_nothing_and_the_stamped_set_governs() {
    let items = mixed_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    // The store keeps one row per `(artifact_id, requirement)` — each
    // case runs its own rig so the second insert cannot upsert over
    // the first and leave one negative case unexercised.
    for (tag, id, argv, produced) in [
        // A `pass` on a superseded commit — stale proof.
        (
            "ic-mech-stale",
            "vr-stale",
            vec!["cargo".to_string(), "test".to_string()],
            "old-superseded-commit".to_string(),
        ),
        // A `pass` on the live commit recorded under a foreign
        // argv — the slot's command is not what the stamped
        // spec declares, so it binds nothing either (#602).
        (
            "ic-mech-foreign-argv",
            "vr-foreign",
            vec!["cargo".to_string(), "build".to_string()],
            String::new(),
        ),
    ] {
        // The dispatch profile's configured set deliberately
        // disagrees — the stamped set is the binding either way.
        let rig = assess_rig_full(
            tag,
            ic_argv("[]"),
            true,
            &cfg,
            vec![InvariantItem::Id("other".into())],
        );
        pin_remote_verification(&rig.store, &rig.artifact_id);
        rig.store
            .transact(|tx| {
                let seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertVerificationResult {
                    result: VerificationResult {
                        id: id.into(),
                        artifact_id: rig.artifact_id.clone(),
                        requirement: "verification_argv[0]".into(),
                        argv,
                        produced: if produced.is_empty() {
                            rig.produced.clone()
                        } else {
                            produced
                        },
                        environment_digest: "env-1".into(),
                        result: VerificationOutcome::Pass,
                        output: "test result: ok".into(),
                        recorded_seq: seq,
                    },
                })
            })
            .unwrap();
        writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
        for _ in 0..10 {
            rig.sup.run_once(&rig.store, NOW).unwrap();
            sweep(&rig.store, &cfg, NOW).unwrap();
        }
        // The stale/foreign row binds nothing — the item is machine-
        // owned and pending, so the lane HOLDS: no machine verdict,
        // no checker mint even for the semantic sibling (D-1).
        assert!(
            newest_assessment(&rig.store, &rig.work_id)
                .is_none_or(|(_, bound_to, _)| bound_to.is_some()),
            "{tag}: stale or foreign evidence never mints a machine verdict"
        );
        assert_no_check_minted(&rig.store, &rig.execution_id);
        // Fresh bound evidence lands — the pending item resolves and
        // the semantic item's ordinary check mints on the stamped set.
        seed_verification_row(
            &rig.store,
            &format!("{id}-fresh"),
            &rig.artifact_id,
            "verification_argv[0]",
            &["cargo", "test"],
            &rig.produced,
            "env-1",
            VerificationOutcome::Pass,
        );
        let mut check_request = None;
        for _ in 0..20 {
            rig.sup.run_once(&rig.store, NOW).unwrap();
            sweep(&rig.store, &cfg, NOW).unwrap();
            check_request = rig
                .store
                .transact(|tx| tx.invocations_for_execution(&rig.execution_id))
                .unwrap()
                .iter()
                .find(|i| i.role == InvocationRole::InvariantCheck)
                .map(|i| i.request_id.clone());
            if check_request.is_some() {
                break;
            }
        }
        let request_id = check_request.expect("resolved proof releases the semantic check");
        rig.sup.consume_requests(&rig.store, NOW).unwrap();
        let body = rig
            .store
            .transact(|tx| tx.worker_request_body(&request_id))
            .unwrap()
            .expect("the v2 request materialized");
        let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
        let TaskBody::InvariantCheck { invariant_set, .. } = &wire.task else {
            panic!("expected invariant_check task: {:?}", wire.task)
        };
        assert_eq!(invariant_set.id, "invariants-1", "{tag}");
        assert_eq!(
            invariant_set.digest,
            InvariantSetBody::new("invariants-1", 1, mixed_set("verification_argv[0]"))
                .wire_digest(),
            "{tag}: the request judges the approval-stamped set, not the configured one"
        );
    }
}

// -------------------------------------------------------------------
// #602 Stage B — unresolved-requirement lifecycle dispositions (D-1):
// pending verification holds every check mint, exhausted/unavailable/
// unsupported paths settle their named nonpositive dispositions, and
// late-arriving bound evidence releases the lane without a model pass.
// -------------------------------------------------------------------

/// Pending bound evidence holds the whole lane — no `InvariantCheck`
/// mints while machine-owned requirements can still deliver proof,
/// including for a mixed set's semantic sibling (D-1). When the bound
/// evidence lands, the machine verdict mints and the lane proceeds
/// with no checker ever having run.
#[test]
fn a_pending_mechanical_binding_holds_then_releases_on_evidence() {
    let items = bound_only_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-mech-hold", ic_argv("[]"), true, &cfg, items);
    pin_remote_verification(&rig.store, &rig.artifact_id);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    // The remote arm writes placement markers and — with no session
    // configured — owes a run that never arrives: pending forever.
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "pending machine evidence holds, never settles: {e:?}"
    );
    assert!(
        newest_assessment(&rig.store, &rig.work_id).is_none(),
        "no machine verdict while evidence is pending"
    );
    assert_no_check_minted(&rig.store, &rig.execution_id);
    assert!(
        rig.store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap()
            .is_empty(),
        "pending evidence spends no recheck budget and mints no repair decision"
    );

    // The bound row lands through the guarded write path — the lane
    // resolves mechanically on the next pass.
    let (outcome, _) = record_verification_result(
        &rig.store,
        VerificationResult {
            id: String::new(),
            artifact_id: rig.artifact_id.clone(),
            requirement: "verification_argv[0]".into(),
            argv: vec!["cargo".to_string(), "test".to_string()],
            produced: rig.produced.clone(),
            environment_digest: "env-1".into(),
            result: VerificationOutcome::Pass,
            output: "test result: ok".into(),
            recorded_seq: 0,
        },
    )
    .expect("marker rows yield to real evidence");
    assert_eq!(outcome, VerificationRecordOutcome::Recorded);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if newest_assessment(&rig.store, &rig.work_id).is_some() {
            break;
        }
    }
    let (complete, bound_to, _) =
        newest_assessment(&rig.store, &rig.work_id).expect("evidence released the settle");
    assert!(complete);
    assert_eq!(bound_to, None);
    assert_no_check_minted(&rig.store, &rig.execution_id);
}

/// A pending requirement on a remote-pinned artifact reads the run
/// records: a live (non-terminal) run is evidence in flight — the
/// lane holds exactly as for an owed run.
#[test]
fn a_live_remote_run_is_pending_evidence() {
    let items = bound_only_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-mech-live", ic_argv("[]"), true, &cfg, items);
    pin_remote_verification(&rig.store, &rig.artifact_id);
    seed_verify_run(&rig.store, &rig.artifact_id, 0, "started", None);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "a live run is pending evidence, never a settle: {e:?}"
    );
    assert_no_check_minted(&rig.store, &rig.execution_id);
}

/// A terminal run with attempts remaining is still pending — the
/// drive owes the bounded retry. Once every attempt is acknowledged
/// without proof, the requirement is honestly unproven: the named
/// nonpositive terminal, no model call, no checker.
#[test]
fn an_exhausted_remote_verification_settles_unproven() {
    let items = bound_only_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    // Arm 1 — one acknowledged run out of three attempts: pending.
    {
        let rig = assess_rig_full("ic-mech-retry", ic_argv("[]"), true, &cfg, items.clone());
        pin_remote_verification(&rig.store, &rig.artifact_id);
        seed_verify_run(&rig.store, &rig.artifact_id, 0, "acknowledged", None);
        writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
        for _ in 0..10 {
            rig.sup.run_once(&rig.store, NOW).unwrap();
            sweep(&rig.store, &cfg, NOW).unwrap();
        }
        let e = execution(&rig.store, &rig.execution_id);
        assert_eq!(
            e.state,
            ExecutionState::Waiting,
            "attempts remain — the bounded retry is owed: {e:?}"
        );
        assert_no_check_minted(&rig.store, &rig.execution_id);
    }
    // Arm 2 — every attempt acknowledged without proof: unproven.
    {
        let rig = assess_rig_full("ic-mech-exh", ic_argv("[]"), true, &cfg, items);
        pin_remote_verification(&rig.store, &rig.artifact_id);
        for attempt in 0..MAX_VERIFY_ATTEMPTS {
            seed_verify_run(&rig.store, &rig.artifact_id, attempt, "acknowledged", None);
        }
        writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
        for _ in 0..15 {
            rig.sup.run_once(&rig.store, NOW).unwrap();
            sweep(&rig.store, &cfg, NOW).unwrap();
            if execution(&rig.store, &rig.execution_id).state == ExecutionState::Failed {
                break;
            }
        }
        let e = execution(&rig.store, &rig.execution_id);
        assert_eq!(
            e.state,
            ExecutionState::Failed,
            "exhausted verification settles nonpositively: {e:?}"
        );
        assert_eq!(
            e.terminal_code.as_deref(),
            Some("invariant_unproven"),
            "exhaustion is the unproven class, not a repair pause"
        );
        assert_no_check_minted(&rig.store, &rig.execution_id);
    }
}

/// A deterministically refused remote run can never deliver proof no
/// matter how many attempts remain — the refusal is a custody or
/// environment defect: the `invariant_verification_unavailable`
/// repair pause, not the unproven terminal.
#[test]
fn a_deterministically_refused_remote_verification_pauses_for_repair() {
    let items = bound_only_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-mech-ref", ic_argv("[]"), true, &cfg, items);
    pin_remote_verification(&rig.store, &rig.artifact_id);
    seed_verify_run(
        &rig.store,
        &rig.artifact_id,
        0,
        "refused",
        Some(r#"{"deterministic_refusal":true}"#),
    );
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "a deterministic refusal pauses for repair: {e:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap()
            .iter()
            .any(|d| d.classification == "invariant_verification_unavailable"),
        "the ledger names the unavailable class"
    );
    assert_no_check_minted(&rig.store, &rig.execution_id);
}

/// #726 regression — the verify-144/145 shape (execution e-2156):
/// three consecutive refusals whose recorded detail proves the remote
/// run never started — the deadline elapsed in `bound`/`prepared`
/// staging under coordinator starvation — never consume the attempt
/// bound. The requirement stays retry-eligible pending and no
/// `invariant_verification_unavailable` repair pause mints. Pre-flag
/// rows carry only the deadline note plus an unspent start ordinal.
#[test]
fn pre_launch_deadline_refusals_do_not_spend_the_verify_attempt_bound() {
    let items = bound_only_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-mech-prelaunch", ic_argv("[]"), true, &cfg, items);
    pin_remote_verification(&rig.store, &rig.artifact_id);
    for attempt in 0..MAX_VERIFY_ATTEMPTS {
        seed_verify_run(
            &rig.store,
            &rig.artifact_id,
            attempt,
            "refused",
            Some(
                r#"{"note":"verification deadline elapsed before the remote run started","deterministic_refusal":false,"op_counts":{"prepare":37}}"#,
            ),
        );
    }
    // The inconclusive bound-marker rows verify-144/145 recorded —
    // freed refusals leave the slot unsettled, never repair-owed.
    seed_verification_row(
        &rig.store,
        "verify-144",
        &rig.artifact_id,
        "verification_argv[0]",
        &["cargo", "test"],
        &rig.produced,
        &placement_bound_marker("executor-a"),
        VerificationOutcome::Inconclusive,
    );
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "pre-launch refusals keep the requirement retry-eligible: {e:?}"
    );
    assert!(
        !rig.store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap()
            .iter()
            .any(|d| d.classification == "invariant_verification_unavailable"),
        "no repair pause mints for coordinator-side slowness"
    );
    assert_no_check_minted(&rig.store, &rig.execution_id);
}

/// #738: a complete-but-unproven checker assessment holds while the
/// artifact's machine evidence is still retryable — a refused remote
/// run that spent its staging window owes its bounded attempts, and
/// the `verification_argv` rows it could still land are the staged
/// `verification_evidence` the unproven read depends on. Pending
/// machine evidence outranks the settle exactly as it outranks every
/// other nonconclusive class (#602 D-1); once the attempts exhaust,
/// the unproven settle proceeds. Production shape: run
/// `verify/inv-454/artifact.json` refused on consumed transport time
/// (`deterministic_refusal: false`) and the Execution terminalled
/// `invariant_unproven` while the retry was still owed.
#[test]
fn pending_bound_evidence_holds_the_unproven_assessment_settle() {
    let rig = assess_rig(
        "ic-unproven-hold",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "inconclusive",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"conforms"},{"id":"tests-pass","verdict":"inconclusive"}]"#,
            ],
        ),
        true,
    );
    // The retryable refusal is seeded before the checker binds its
    // assessment — the lane's own passes see pending machine evidence
    // from the first sweep.
    pin_remote_verification(&rig.store, &rig.artifact_id);
    seed_verify_run(
        &rig.store,
        &rig.artifact_id,
        0,
        "refused",
        Some(r#"{"deterministic_refusal":false}"#),
    );
    // The checker judged the current head and honestly reported
    // unproven — complete evidence carrying an inconclusive item.
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert_eq!(facts.len(), 1, "{facts:?}");
    assert!(facts[0].0, "the bound assessment is complete: {facts:?}");
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &config(), NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "pending machine evidence holds the unproven settle: {e:?}"
    );

    // The bounded attempts exhaust without a verdict — evidence can
    // no longer arrive, and the assessment's unproven read settles
    // the lane.
    for attempt in 1..MAX_VERIFY_ATTEMPTS {
        seed_verify_run(&rig.store, &rig.artifact_id, attempt, "acknowledged", None);
    }
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &config(), NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Failed {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Failed, "{e:?}");
    assert_eq!(e.terminal_code.as_deref(), Some("invariant_unproven"));
}

/// #738: a bound-marker row whose outcome field reads `pass` carries
/// no proof authority (D-7) — it is corrupt evidence, not a settled
/// verdict, so it cannot close out the slot a retryable run still
/// owes. The pending-evidence read must see through it to the live
/// lifecycle: the unproven assessment settle holds until the bounded
/// attempts exhaust, then proceeds.
#[test]
fn a_marker_bound_row_does_not_settle_pending_evidence() {
    let rig = assess_rig(
        "ic-unproven-hold-marker",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "inconclusive",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"conforms"},{"id":"tests-pass","verdict":"inconclusive"}]"#,
            ],
        ),
        true,
    );
    pin_remote_verification(&rig.store, &rig.artifact_id);
    // The deadline marker records that no environment ever resolved —
    // the `pass` in its outcome field is not a verdict — while the
    // run behind it stays retryable.
    seed_verification_row(
        &rig.store,
        "vr-marker",
        &rig.artifact_id,
        "verification_argv[0]",
        &["cargo", "test"],
        &rig.produced,
        &deadline_bound_marker(),
        VerificationOutcome::Pass,
    );
    // The sibling slots carry resolved-environment verdicts, so the
    // marker-bound row is the only thing between the pending read
    // and the retryable run behind it.
    for (id, index, argv) in [
        (
            "vr-clippy",
            "verification_argv[1]",
            &["cargo", "clippy"][..],
        ),
        ("vr-doc", "verification_argv[2]", &["cargo", "doc"][..]),
    ] {
        seed_verification_row(
            &rig.store,
            id,
            &rig.artifact_id,
            index,
            argv,
            &rig.produced,
            "env-resolved",
            VerificationOutcome::Pass,
        );
    }
    seed_verify_run(
        &rig.store,
        &rig.artifact_id,
        0,
        "refused",
        Some(r#"{"deterministic_refusal":false}"#),
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &config(), NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "a marker-bound row is not settled evidence: {e:?}"
    );

    // The bounded attempts exhaust without a verdict — evidence can
    // no longer arrive, and the assessment's unproven read settles
    // the lane.
    for attempt in 1..MAX_VERIFY_ATTEMPTS {
        seed_verify_run(&rig.store, &rig.artifact_id, attempt, "acknowledged", None);
    }
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &config(), NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Failed {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Failed, "{e:?}");
    assert_eq!(e.terminal_code.as_deref(), Some("invariant_unproven"));
}

/// #738 (review): suppressing the `invariant_unproven` terminal on
/// pending machine evidence must not fall through to the v1 publish
/// branch. A v1 check — `Done`+exit0 with no `worker_request_body` —
/// whose unbound lane assessment is complete-but-inconclusive reached
/// `return Ok(true)` and authorized publication while the retryable
/// remote run was still owed: the held "could not prove" became a
/// released revision.
#[test]
fn pending_evidence_holds_the_v1_publish_fallthrough() {
    let rig = assess_rig("ic-v1-pendpub", v2_argv("clean-exit", &[]), true);
    pin_remote_verification(&rig.store, &rig.artifact_id);
    seed_verify_run(
        &rig.store,
        &rig.artifact_id,
        0,
        "refused",
        Some(r#"{"deterministic_refusal":false}"#),
    );

    // A v1-shaped check: a `Done` InvariantCheck with a proven exit0
    // process fact and — unlike `run_assessment_role`'s v2 dispatch —
    // no `worker_request_body`, so the gate classifies it v1.
    let rid = format!("{}:inv:7", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("ic-v1".into()),
                    request_id: rid.clone(),
                    execution_id: rig.execution_id.clone(),
                    role: InvocationRole::InvariantCheck,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::MarkRequestConsumed { request_id: rid })?;
            Ok(())
        })
        .unwrap();
    handle_observation(
        &rig.store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: Some(rig.execution_id.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("ic-v1".into()),
                process_identity: "4242@11".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    // The unbound lane assessment the v1 gate reads separately: a
    // complete pass carrying an inconclusive item — the unproven
    // settle the pending run may still contradict.
    let target = rig
        .store
        .transact(|tx| workloop_core::work::current_target(tx, &rig.work_id))
        .unwrap()
        .expect("an accepted target exists");
    let set_digest = InvariantSetBody::new(
        "invariants-1",
        1,
        vec!["no-todo".into(), "tests-pass".into()],
    )
    .wire_digest();
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::Assessment {
                        target: target.clone(),
                        set_digest,
                        complete: true,
                        items: vec![
                            workloop_core::observation::AssessmentItem {
                                id: "no-todo".into(),
                                verdict: AssessmentVerdict::Positive,
                                refs: vec![],
                            },
                            workloop_core::observation::AssessmentItem {
                                id: "tests-pass".into(),
                                verdict: AssessmentVerdict::Inconclusive,
                                refs: vec![],
                            },
                        ],
                        invocation_id: None,
                    },
                    observed_unix_seconds: NOW,
                },
            })?;
            Ok(())
        })
        .unwrap();
    authorize_push(&rig.store);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &config(), NOW).unwrap();
    }

    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "pending machine evidence holds the suppressed unproven settle: {e:?}"
    );
    let pushes = rig
        .store
        .transact(|tx| tx.action_intents())
        .unwrap()
        .into_iter()
        .filter(|i| matches!(i.action, HostAction::PushRef { .. }))
        .count();
    assert_eq!(
        pushes, 0,
        "the held unproven read must not fall through to an authorized publish"
    );
}

/// A requirement naming a slot the spec never declared has no
/// supported verification path — the explicit `unsupported` repair
/// pause, never a semantic fallback and never a checker mint.
#[test]
fn an_unsupported_requirement_pauses_without_a_check() {
    let items = bound_only_set("verification_argv[9]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-mech-unsup", ic_argv("[]"), true, &cfg, items);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "an unsupported requirement pauses for repair: {e:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap()
            .iter()
            .any(|d| d.classification == "invariant_verification_unsupported"),
        "the ledger names the unsupported class"
    );
    assert!(
        e.pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("no supported verification path")),
        "{:?}",
        e.pause_reason
    );
    assert_no_check_minted(&rig.store, &rig.execution_id);
}

/// A contested slot is settled evidence — no resend under the same
/// binding can un-contest it, so neither a run whose attempt bound
/// is not yet spent nor a live run holds it `Pending` (#602 Stage
/// D, A2). Both run shapes settle the conflict repair class.
#[test]
fn a_contested_remote_binding_is_settled_evidence_not_pending() {
    for (tag, phase) in [("refused", "refused"), ("live", "started")] {
        let items = bound_only_set("verification_argv[0]");
        let cfg = stamped_cfg(&items);
        let rig = assess_rig_full(
            &format!("ic-mech-contested-{tag}"),
            ic_argv("[]"),
            true,
            &cfg,
            items,
        );
        pin_remote_verification(&rig.store, &rig.artifact_id);
        seed_verify_run(&rig.store, &rig.artifact_id, 0, phase, None);
        seed_verification_row(
            &rig.store,
            "v-conflict",
            &rig.artifact_id,
            "verification_argv[0]",
            &["cargo", "test"],
            &rig.produced,
            &conflict_bound_marker(),
            VerificationOutcome::Inconclusive,
        );
        writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
        for _ in 0..15 {
            rig.sup.run_once(&rig.store, NOW).unwrap();
            sweep(&rig.store, &cfg, NOW).unwrap();
            if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
                break;
            }
        }
        let e = execution(&rig.store, &rig.execution_id);
        assert_eq!(
            e.state,
            ExecutionState::Paused,
            "{tag}: a contested slot settles repair — run state never holds it pending: {e:?}"
        );
        assert!(
            rig.store
                .transact(|tx| tx.recovery_decisions(&rig.work_id))
                .unwrap()
                .iter()
                .any(|d| d.classification == "invariant_verification_conflict"),
            "{tag}: the ledger names the contested class"
        );
        assert_no_check_minted(&rig.store, &rig.execution_id);
    }
}

/// Repair-owed classes outrank the honest-exhaustion terminal in
/// either declaration order — an unproven sibling never hides a
/// repairable one (#602 Stage D, R2). `{unproven, unavailable}`
/// settles `invariant_verification_unavailable` and `{unproven,
/// contested}` settles `invariant_verification_conflict`, both
/// independent of which requirement the spec declares first.
#[test]
fn an_unproven_requirement_never_hides_a_repairable_sibling() {
    // (sibling marker, expected repair classification)
    for (sibling_env, expected_class) in [
        (
            operational_bound_marker(),
            "invariant_verification_unavailable",
        ),
        (conflict_bound_marker(), "invariant_verification_conflict"),
    ] {
        for order in [
            ["verification_argv[0]", "verification_argv[1]"],
            ["verification_argv[1]", "verification_argv[0]"],
        ] {
            let items = vec![InvariantItem::Bound(InvariantItemBody {
                id: "tests-pass".into(),
                proof: InvariantProof {
                    mechanical: order.iter().map(|r| r.to_string()).collect(),
                },
            })];
            let cfg = stamped_cfg(&items);
            let rig = assess_rig_full(
                &format!(
                    "ic-mix-{}-{}",
                    expected_class.trim_start_matches("invariant_verification_"),
                    order[0].contains("[1]") as usize
                ),
                ic_argv("[]"),
                true,
                &cfg,
                items,
            );
            // `verification_argv[0]` concluded inconclusively under a
            // resolved environment — honest unproven; `[1]` carries
            // the repairable sibling's marker.
            seed_verification_row(
                &rig.store,
                "v-0",
                &rig.artifact_id,
                "verification_argv[0]",
                &["cargo", "test"],
                &rig.produced,
                "env-resolved",
                VerificationOutcome::Inconclusive,
            );
            seed_verification_row(
                &rig.store,
                "v-1",
                &rig.artifact_id,
                "verification_argv[1]",
                &["cargo", "clippy"],
                &rig.produced,
                &sibling_env,
                VerificationOutcome::Inconclusive,
            );
            writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
            for _ in 0..15 {
                rig.sup.run_once(&rig.store, NOW).unwrap();
                sweep(&rig.store, &cfg, NOW).unwrap();
                if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
                    break;
                }
            }
            let e = execution(&rig.store, &rig.execution_id);
            assert_eq!(
                e.state,
                ExecutionState::Paused,
                "{expected_class} order {order:?}: the repair class outranks unproven: {e:?}"
            );
            assert!(
                rig.store
                    .transact(|tx| tx.recovery_decisions(&rig.work_id))
                    .unwrap()
                    .iter()
                    .any(|d| d.classification == expected_class),
                "order {order:?}: the ledger names the repairable class"
            );
            assert_no_check_minted(&rig.store, &rig.execution_id);
        }
    }
}

/// #854: the typed exit-contract outcomes settle distinct
/// repair-owed classes on the mechanical lane — never a certified
/// `invariant_violation`, handled without minting a checker.
#[test]
fn insufficient_and_infrastructure_outcomes_settle_distinct_repairs_without_violation() {
    for (outcome, expected_class) in [
        (
            VerificationOutcome::Insufficient,
            "invariant_verification_insufficient",
        ),
        (
            VerificationOutcome::InfrastructureError,
            "invariant_verification_infrastructure_error",
        ),
    ] {
        let items = bound_only_set("verification_argv[0]");
        let cfg = stamped_cfg(&items);
        let rig = assess_rig_full(
            &format!(
                "ic-settle-{}",
                expected_class.trim_start_matches("invariant_")
            ),
            ic_argv("[]"),
            true,
            &cfg,
            items,
        );
        seed_verification_row(
            &rig.store,
            "v-typed",
            &rig.artifact_id,
            "verification_argv[0]",
            &["cargo", "test"],
            &rig.produced,
            "env-resolved",
            outcome.clone(),
        );
        writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
        for _ in 0..15 {
            rig.sup.run_once(&rig.store, NOW).unwrap();
            sweep(&rig.store, &cfg, NOW).unwrap();
            if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
                break;
            }
        }
        let e = execution(&rig.store, &rig.execution_id);
        assert_eq!(
            e.state,
            ExecutionState::Paused,
            "{outcome:?}: repair-owed, never a violation terminal: {e:?}"
        );
        let decisions = rig
            .store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap();
        assert!(
            decisions.iter().any(|d| d.classification == expected_class),
            "{outcome:?}: the ledger names {expected_class}: {decisions:?}"
        );
        assert!(
            !decisions
                .iter()
                .any(|d| d.classification == "invariant_violation"),
            "{outcome:?}: a verifier-class failure is never certified negative: {decisions:?}"
        );
        assert_no_check_minted(&rig.store, &rig.execution_id);
    }
}

/// #854 (shadow review round 2): a typed non-verdict row is
/// repair-owed **immediately** — never held pending until remote
/// attempt exhaustion — and the pause is recoverable: the operator
/// repairs, the drive re-verifies the same binding, the verdict
/// supersedes the typed row, and the resumed Execution converges on
/// the proof instead of re-issuing the same repair pause forever.
#[test]
fn a_typed_remote_row_pauses_for_repair_with_attempts_remaining_and_converges_after_pass() {
    for (outcome, expected_class) in [
        (
            VerificationOutcome::Insufficient,
            "invariant_verification_insufficient",
        ),
        (
            VerificationOutcome::InfrastructureError,
            "invariant_verification_infrastructure_error",
        ),
    ] {
        let items = bound_only_set("verification_argv[0]");
        let cfg = stamped_cfg(&items);
        let rig = assess_rig_full(
            &format!("ic-typed-conv-{}", format!("{outcome:?}").to_lowercase()),
            ic_argv("[]"),
            true,
            &cfg,
            items,
        );
        pin_remote_verification(&rig.store, &rig.artifact_id);
        seed_verification_row(
            &rig.store,
            "v-typed-conv",
            &rig.artifact_id,
            "verification_argv[0]",
            &["cargo", "test"],
            &rig.produced,
            "env-resolved",
            outcome.clone(),
        );
        // One acknowledged run of three attempts — the bounded retry
        // is still owed, yet the typed row settles its repair class
        // now: never `Waiting` on the remaining attempts.
        seed_verify_run(&rig.store, &rig.artifact_id, 0, "acknowledged", None);
        writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
        for _ in 0..15 {
            rig.sup.run_once(&rig.store, NOW).unwrap();
            sweep(&rig.store, &cfg, NOW).unwrap();
            if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
                break;
            }
        }
        let e = execution(&rig.store, &rig.execution_id);
        assert_eq!(
            e.state,
            ExecutionState::Paused,
            "{outcome:?}: repair-owed now, never pending on attempts: {e:?}"
        );
        let decisions = rig
            .store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap();
        assert!(
            decisions.iter().any(|d| d.classification == expected_class),
            "{outcome:?}: the ledger names {expected_class}: {decisions:?}"
        );

        // The operator repaired the verifier's input/infrastructure:
        // the drive re-ran the same binding and the verdict landed —
        // a Pass supersedes the typed non-verdict row, never a
        // contest.
        let landed = record_verification_result(
            &rig.store,
            evidence_row(
                &rig.artifact_id,
                "verification_argv[0]",
                &["cargo", "test"],
                &rig.produced,
                "env-resolved",
                VerificationOutcome::Pass,
            ),
        )
        .unwrap();
        assert_eq!(
            landed.0,
            VerificationRecordOutcome::Recorded,
            "{outcome:?}: the post-repair Pass supersedes the typed row"
        );
        assert_eq!(landed.1.result, VerificationOutcome::Pass);

        // The resumed Execution converges on the proof — the same
        // repair pause never re-issues.
        let d = resume_answer(
            &rig,
            &format!("ic-typed-conv-{}", format!("{outcome:?}").to_lowercase()),
            None,
            None,
        );
        assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
        for _ in 0..15 {
            rig.sup.run_once(&rig.store, NOW).unwrap();
            sweep(&rig.store, &cfg, NOW).unwrap();
            let e = execution(&rig.store, &rig.execution_id);
            if matches!(
                e.state,
                ExecutionState::Succeeded | ExecutionState::Waiting | ExecutionState::Running
            ) {
                break;
            }
        }
        let e = execution(&rig.store, &rig.execution_id);
        assert_ne!(
            e.state,
            ExecutionState::Paused,
            "{outcome:?}: a proven requirement un-pauses the repair hold: {e:?}"
        );
        assert_ne!(
            e.state,
            ExecutionState::Failed,
            "{outcome:?}: proof after repair never settles nonpositively: {e:?}"
        );
    }
}

/// A `Fail` recorded under a bound-marker `environment_digest` is
/// never genuine negative evidence (#602 Stage D final, L1): the
/// marker says the machinery never ran the command, so the row is
/// corrupt as a verdict — the lane settles the repair-owed
/// `invariant_verification_unavailable`, never `invariant_violation`.
/// The read side must refuse the negative mint even when such a row
/// exists in the store (the recorder's own parity is proven by the
/// real-relay probe in `handoff_contract`).
#[test]
fn a_fail_under_an_operational_marker_is_never_a_negative() {
    let items = bound_only_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-mech-markerfail", ic_argv("[]"), true, &cfg, items);
    // The corrupt shape: outcome `Fail` under the operational marker —
    // the machinery's own signature, so no genuine verdict possible.
    seed_verification_row(
        &rig.store,
        "v-opfail",
        &rig.artifact_id,
        "verification_argv[0]",
        &["cargo", "test"],
        &rig.produced,
        &operational_bound_marker(),
        VerificationOutcome::Fail,
    );
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "a marker-bound row settles repair, never a violation: {e:?}"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "invariant_verification_unavailable"),
        "the repair-owed class, not the violation: {decisions:?}"
    );
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "machinery failure is never certified negative: {decisions:?}"
    );
    assert_no_check_minted(&rig.store, &rig.execution_id);
}

/// A v1 file-only produce leaves only its Invocation row and
/// `Present` fact — that pipeline never staged an
/// `artifact_handoffs` row nor a `worker_request_body`, so the lane
/// must not hold `PendingNewest` for a row that can never exist
/// (#602 Stage D, R1). It falls through to the checker path the
/// legacy contract owns.
#[test]
fn a_v1_file_only_produce_does_not_hold_for_a_handoff() {
    let items = bound_only_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_driven(
        "ic-v1-fileonly",
        ic_argv("[]"),
        true,
        &cfg,
        items,
        None,
        done_writer_fileonly,
    );
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..15 {
        sweep(&rig.store, &cfg, NOW).unwrap();
        let minted = rig
            .store
            .transact(|tx| tx.invocations_for_execution(&rig.execution_id))
            .unwrap()
            .iter()
            .any(|i| i.role == InvocationRole::InvariantCheck)
            || rig
                .store
                .transact(|tx| tx.pending_requests())
                .unwrap()
                .iter()
                .any(|r| r.role == InvocationRole::InvariantCheck);
        if minted {
            return;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    panic!("a v1 file-only produce fell through to the checker lane, never held pending: {e:?}")
}

/// A live verification run survives its Execution's terminal
/// settle — the endpoint's staged collection set stays reserved
/// until the run's acknowledge issues, so the handoff sweep keeps
/// driving live runs on acknowledged rows whatever the Execution's
/// state (#602 Stage D, R3). The seeded run names a different
/// endpoint than the configured drive: the drive records the
/// pin-mismatch deferral, observable without any session.
#[test]
fn a_terminal_executions_live_verification_run_is_still_driven() {
    let items = bound_only_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    let drive = workloop_exec::remote_verify::RemoteVerifyDrive {
        port: std::sync::Arc::new(NeverDispatch),
        endpoint: workloop_core::placement::BoundEndpoint {
            installation_id: "install-a".into(),
            endpoint_id: "executor-a".into(),
            kind: "ssh".into(),
            host: "executor.internal".into(),
            port: 22,
            expected_identity_digest: "e".repeat(64),
            endpoint_credential_ref: "env:EXECUTOR_CRED".into(),
            coordinator_credential_ref: "env:COORDINATOR_CRED".into(),
            allowed_protocols: vec![EXECUTOR_PROTOCOL_V1.into()],
            limits: ExecutorLimits::default(),
        },
        limits: ExecutorLimits {
            max_input_bytes: 64 * 1024 * 1024,
            max_output_bytes: 64 * 1024 * 1024,
            max_item_count: 4096,
            operation_timeout_ms: 120_000,
        },
        scratch_root: tmp_root("ic-r3-drive").join("io"),
        profile_id: workloop_core::worker::FIXTURE_ISOLATION_PROFILE_ID.into(),
    };
    let rig = assess_rig_driven(
        "ic-live-run",
        ic_argv("[]"),
        true,
        &cfg,
        items,
        Some(drive),
        done_writer_with_handoff,
    );
    pin_remote_verification(&rig.store, &rig.artifact_id);
    // A live run bound to a *different* endpoint — its staged
    // collection set stays reserved until the acknowledge issues.
    rig.store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: VerificationRunRecord {
                    verification_id: format!("verify/{}", rig.artifact_id),
                    artifact_id: rig.artifact_id.clone(),
                    endpoint_id: "executor-b".into(),
                    bound_incarnation_id: "boot-1".into(),
                    endpoint_identity_digest: "e".repeat(64),
                    protocol_version: EXECUTOR_PROTOCOL_V1.into(),
                    capabilities_digest: "c".repeat(64),
                    launch_config_digest: "l".repeat(64),
                    request_digest: "r".repeat(64),
                    deadline_unix_seconds: NOW + 3600,
                    phase: "started".into(),
                    stop_intent: false,
                    collection_body: None,
                    collection_digest: None,
                    detail: None,
                    updated_seq: seq,
                },
                expected_seq: 0,
            })
        })
        .unwrap();
    // The Execution settles terminal while the run stays live.
    rig.store
        .transact(|tx| {
            let mut exec = tx.execution(&rig.execution_id)?.expect("execution");
            let expected_state = exec.state.clone();
            exec.state = ExecutionState::Failed;
            tx.apply(&Effect::UpdateExecution {
                execution: exec,
                expected_state,
            })
        })
        .unwrap();
    rig.sup
        .drive_handoffs_scoped(&rig.store, None, &mut || NOW, None)
        .unwrap();
    let rows = rig
        .store
        .transact(|tx| tx.verification_results(&rig.artifact_id))
        .unwrap();
    assert!(
        rows.iter()
            .any(|r| deferred_marker_class(&r.environment_digest) == Some("pin_mismatch")),
        "the live run drove and recorded its deferral even on a terminal Execution: {rows:?}"
    );
}

/// The dispatch port a test drive never calls — the pin-mismatch
/// deferral records before any session opens.
struct NeverDispatch;

impl workloop_exec::remote_dispatch::RemoteDispatch for NeverDispatch {
    fn dispatch(
        &self,
        _store: &dyn workloop_exec::remote_dispatch::RemoteStore,
        _request: &InvocationRequest,
        _invocation_id: &InvocationId,
        _body: &WorkerRequestBody,
        _launch: &workloop_exec::remote_dispatch::RemoteLaunch<'_>,
    ) -> Result<
        workloop_exec::remote_dispatch::RemoteDispatchOutcome,
        workloop_exec::remote_dispatch::RemoteDispatchError,
    > {
        Err(workloop_exec::remote_dispatch::RemoteDispatchError::Fault(
            "no dispatch in this test".into(),
        ))
    }

    fn session(
        &self,
        _endpoint: &workloop_core::placement::BoundEndpoint,
        _now_unix_ms: i64,
    ) -> Result<
        Box<dyn workloop_exec::remote_reconcile::RemoteTransport>,
        workloop_exec::remote_dispatch::RemoteDispatchError,
    > {
        Err(
            workloop_exec::remote_dispatch::RemoteDispatchError::Unavailable {
                detail: "no session in this test".into(),
            },
        )
    }
}

/// D-7: a `pass` whose `environment_digest` is a bound marker records
/// that no environment was ever resolved — it is corrupt evidence,
/// never proof authority. The deadline marker additionally names the
/// spent deadline: the settle is the honest `invariant_unproven`
/// terminal, not the positive the row claims.
#[test]
fn a_bound_marker_pass_carries_no_proof_authority() {
    let items = bound_only_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-mech-mark", ic_argv("[]"), true, &cfg, items);
    seed_verification_row(
        &rig.store,
        "vr-mark",
        &rig.artifact_id,
        "verification_argv[0]",
        &["cargo", "test"],
        &rig.produced,
        &deadline_bound_marker(),
        VerificationOutcome::Pass,
    );
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Failed {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Failed,
        "a marker-bound pass is never authority: {e:?}"
    );
    assert_eq!(
        e.terminal_code.as_deref(),
        Some("invariant_unproven"),
        "the spent-deadline marker settles unproven"
    );
    assert_no_check_minted(&rig.store, &rig.execution_id);
}

/// D-7 companion: a placement bound-marker row on a locally verified
/// artifact records a placement that once pinned remote and moved —
/// no environment ever resolved, so the settle is the repair class.
#[test]
fn a_displaced_placement_marker_pauses_for_repair() {
    let items = bound_only_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-mech-pmark", ic_argv("[]"), true, &cfg, items);
    seed_verification_row(
        &rig.store,
        "vr-pmark",
        &rig.artifact_id,
        "verification_argv[0]",
        &["cargo", "test"],
        &rig.produced,
        &placement_bound_marker("executor-a"),
        VerificationOutcome::Inconclusive,
    );
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "a displaced placement marker pauses for repair: {e:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap()
            .iter()
            .any(|d| d.classification == "invariant_verification_unavailable"),
        "the ledger names the unavailable class"
    );
    assert_no_check_minted(&rig.store, &rig.execution_id);
}

/// Precedence (decision doc §6): pending evidence outranks a sibling
/// requirement's nonpositive class — the pending requirement may yet
/// resolve negative — while conclusive negative outranks pending.
#[test]
fn lifecycle_precedence_negative_over_pending_over_nonpositive() {
    // Pending outranks nonpositive: argv[0] remote-pending +
    // argv[9] unsupported → hold, no pause.
    {
        let items = vec![InvariantItem::Bound(InvariantItemBody {
            id: "tests-pass".into(),
            proof: InvariantProof {
                mechanical: vec![
                    "verification_argv[0]".to_string(),
                    "verification_argv[9]".to_string(),
                ],
            },
        })];
        let cfg = stamped_cfg(&items);
        let rig = assess_rig_full("ic-mech-prec1", ic_argv("[]"), true, &cfg, items);
        pin_remote_verification(&rig.store, &rig.artifact_id);
        writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
        for _ in 0..15 {
            rig.sup.run_once(&rig.store, NOW).unwrap();
            sweep(&rig.store, &cfg, NOW).unwrap();
        }
        let e = execution(&rig.store, &rig.execution_id);
        assert_eq!(
            e.state,
            ExecutionState::Waiting,
            "pending outranks a sibling's unsupported class: {e:?}"
        );
        assert_no_check_minted(&rig.store, &rig.execution_id);
    }
    // Negative outranks pending: argv[1] fail + argv[0] remote-pending
    // → violated pause, the lane never waits on the pending row.
    {
        let items = vec![InvariantItem::Bound(InvariantItemBody {
            id: "tests-pass".into(),
            proof: InvariantProof {
                mechanical: vec![
                    "verification_argv[0]".to_string(),
                    "verification_argv[1]".to_string(),
                ],
            },
        })];
        let cfg = stamped_cfg(&items);
        let rig = assess_rig_full("ic-mech-prec2", ic_argv("[]"), true, &cfg, items);
        pin_remote_verification(&rig.store, &rig.artifact_id);
        seed_verification_row(
            &rig.store,
            "vr-neg",
            &rig.artifact_id,
            "verification_argv[1]",
            &["cargo", "clippy"],
            &rig.produced,
            "env-1",
            VerificationOutcome::Fail,
        );
        writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
        for _ in 0..15 {
            rig.sup.run_once(&rig.store, NOW).unwrap();
            sweep(&rig.store, &cfg, NOW).unwrap();
            if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
                break;
            }
        }
        let e = execution(&rig.store, &rig.execution_id);
        assert_eq!(
            e.state,
            ExecutionState::Paused,
            "conclusive negative settles ahead of pending: {e:?}"
        );
        assert!(
            rig.store
                .transact(|tx| tx.recovery_decisions(&rig.work_id))
                .unwrap()
                .iter()
                .any(|d| d.classification == "invariant_violation")
        );
        assert_no_check_minted(&rig.store, &rig.execution_id);
    }
}

// -------------------------------------------------------------------
// #664 — adopted-head verification (D-2 lifted): admission accepts
// `adopt` + proof-bound set; the supervisor sweep mints the
// provenance row, establishes custody from the configured source
// mirror, pins placement on the row, and records the same evidence a
// lane artifact carries; custody the mirror cannot supply records the
// typed repair-owed marker rather than a silent pending; a head
// change reverifies the new artifact id.
// -------------------------------------------------------------------

/// Admission accepts `adopt` + proof-bound set — the adopted head is
/// a verification subject under the sweep, so the combination is
/// provable (#664 supersedes the D-2 refusal).
#[test]
fn adopt_with_a_proof_bound_set_is_accepted() {
    let store = SqliteStore::in_memory(1).unwrap();
    let root = tmp_root("adopt-bound");
    let (_src, base, head) = git_source(&root);
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-adopt-bound"),
        display_number: Some(6),
    };
    let d = handle_command(
        &store,
        &stamped_cfg(&bound_only_set("verification_argv[0]")),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "ic-adopt-bound".into(),
            body: CommandBody::Adopt {
                intent: "converge the adopted change".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![vec!["cargo".to_string(), "test".to_string()]],
                verification_writable_paths: vec![],
                invariant_set: None,
                binding: Box::new(AdoptBinding {
                    change,
                    source_branch: "feat/adopted".into(),
                    target_branch: "main".into(),
                    head: CommitRevision::new(repo(), head).unwrap(),
                    base: CommitRevision::new(repo(), base).unwrap(),
                }),
            },
        },
        NOW,
    )
    .unwrap();
    match d {
        CommandDecision::Accepted {
            work_id: Some(work_id),
            ..
        } => {
            let work = store
                .transact(|tx| tx.work(&work_id))
                .unwrap()
                .expect("the admitted work exists");
            assert!(
                work.change_binding.is_some(),
                "the adopted work records its change binding"
            );
        }
        other => panic!("the adopted + bound combination admits (#664): {other:?}"),
    }
}

/// Drive the `adopt` command the sweep tests verify — one helper
/// keeps the binding shape identical across them. Returns the admitted
/// Work id; the caller still owns the source repo the mirror reads.
fn adopt_bound_work(
    store: &SqliteStore,
    change_request: &str,
    display: u64,
    head: &str,
    base: &str,
) -> WorkId {
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted(change_request),
        display_number: Some(display),
    };
    let d = handle_command(
        store,
        &stamped_cfg(&bound_only_set("verification_argv[0]")),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: format!("ic-{change_request}"),
            body: CommandBody::Adopt {
                intent: "converge the adopted change".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![vec!["true".to_string()]],
                verification_writable_paths: vec![],
                invariant_set: None,
                binding: Box::new(AdoptBinding {
                    change,
                    source_branch: "feat/adopted".into(),
                    target_branch: "main".into(),
                    head: CommitRevision::new(repo(), head).unwrap(),
                    base: CommitRevision::new(repo(), base).unwrap(),
                }),
            },
        },
        NOW,
    )
    .unwrap();
    match d {
        CommandDecision::Accepted {
            work_id: Some(work_id),
            ..
        } => work_id,
        other => panic!("the adopted + bound combination admits (#664): {other:?}"),
    }
}

// -------------------------------------------------------------------
// #688 — `adopt --invariant-set <id>`: a named approved-registry set
// stamps the Work's spec in place of the installation default; an id
// the registry does not carry refuses at admission naming both
// recovery paths; a named proof-bound set admits verbatim — the flag
// widens which approved set an adoption carries, never weakens one.
// -------------------------------------------------------------------

/// A `WorkloopConfig` whose default approved set is proof-bound and
/// whose registry additionally approves `named` (#688).
fn stamped_cfg_with_named_set(
    default_items: &[InvariantItem],
    named: SpecInvariantSet,
) -> WorkloopConfig {
    let mut cfg = stamped_cfg(default_items);
    cfg.invariant_sets = vec![named];
    cfg
}

/// One registry entry — id/revision/items plus the canonical-body
/// digest the stamp recomputes to.
fn named_set(id: &str, revision: u64, items: Vec<InvariantItem>) -> SpecInvariantSet {
    SpecInvariantSet {
        id: id.into(),
        revision,
        digest: InvariantSetBody::new(id, revision, items.clone()).wire_digest(),
        items,
    }
}

/// Drive an `adopt` carrying `invariant_set` — the same shape the
// sweep tests verify, with the flag's set id as the only variation.
#[allow(clippy::too_many_arguments)]
fn adopt_with_named_set(
    store: &SqliteStore,
    cfg: &WorkloopConfig,
    key: &str,
    change_request: &str,
    display: u64,
    head: &str,
    base: &str,
    set_id: Option<&str>,
) -> CommandDecision {
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted(change_request),
        display_number: Some(display),
    };
    handle_command(
        store,
        cfg,
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: key.into(),
            body: CommandBody::Adopt {
                intent: "converge the adopted change".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![vec!["true".to_string()]],
                verification_writable_paths: vec![],
                invariant_set: set_id.map(String::from),
                binding: Box::new(AdoptBinding {
                    change,
                    source_branch: "feat/adopted".into(),
                    target_branch: "main".into(),
                    head: CommitRevision::new(repo(), head).unwrap(),
                    base: CommitRevision::new(repo(), base).unwrap(),
                }),
            },
        },
        NOW,
    )
    .unwrap()
}

/// The named approved set stamps the spec (#688): adopt under a
/// proof-bound installation default succeeds with a semantic-only
/// registry set, and the spec binds that set's id, revision, items,
/// and recomputed digest — never the default's.
#[test]
fn adopt_with_a_named_invariant_set_stamps_that_set() {
    let store = SqliteStore::in_memory(1).unwrap();
    let root = tmp_root("adopt-named-set");
    let (_src, base, head) = git_source(&root);
    let cfg = stamped_cfg_with_named_set(
        &bound_only_set("verification_argv[0]"),
        named_set(
            "semantic-only",
            3,
            vec![InvariantItem::Id("no-todo".into())],
        ),
    );
    let d = adopt_with_named_set(
        &store,
        &cfg,
        "ic-adopt-named",
        "cr-adopt-named",
        8,
        &head,
        &base,
        Some("semantic-only"),
    );
    let CommandDecision::Accepted {
        work_id: Some(work_id),
        ..
    } = d
    else {
        panic!("a named registry set admits: {d:?}");
    };
    let stamped = store
        .transact(|tx| Ok(tx.spec(&work_id, Some(1))?.map(|s| s.payload.invariant_set)))
        .unwrap()
        .expect("spec exists")
        .expect("the named set stamps the spec");
    assert_eq!(stamped.id, "semantic-only");
    assert_eq!(stamped.revision, 3);
    assert_eq!(
        stamped.items,
        vec![InvariantItem::Id("no-todo".into())],
        "the stamp carries the named set's items, not the default's"
    );
    assert_eq!(
        stamped.digest,
        InvariantSetBody::new("semantic-only", 3, stamped.items.clone()).wire_digest(),
        "the stamp recomputes to the named set's canonical-body digest"
    );
}

/// A named set that is *itself* proof-bound admits verbatim (#688 —
/// same rule as the default set after the #664 D-2 lift): the flag
/// widens which approved set an adoption carries, never drops a
/// stamped item's proof binding.
#[test]
fn adopt_with_a_named_proof_bound_set_is_accepted() {
    let store = SqliteStore::in_memory(1).unwrap();
    let root = tmp_root("adopt-named-bound");
    let (_src, base, head) = git_source(&root);
    let cfg = stamped_cfg_with_named_set(
        &[InvariantItem::Id("no-todo".into())],
        named_set("bound-set", 2, bound_only_set("verification_argv[0]")),
    );
    let d = adopt_with_named_set(
        &store,
        &cfg,
        "ic-adopt-named-bound",
        "cr-adopt-named-bound",
        9,
        &head,
        &base,
        Some("bound-set"),
    );
    let CommandDecision::Accepted {
        work_id: Some(work_id),
        ..
    } = d
    else {
        panic!("a named proof-bound set admits like the default: {d:?}");
    };
    let stamped = store
        .transact(|tx| Ok(tx.spec(&work_id, Some(1))?.map(|s| s.payload.invariant_set)))
        .unwrap()
        .expect("spec exists")
        .expect("the named bound set stamps the spec");
    assert_eq!(stamped.id, "bound-set");
    assert!(
        stamped.items.iter().all(|i| i.proof().is_some()),
        "proof bindings ride the named stamp verbatim: {:?}",
        stamped.items
    );
}

/// An id the approved registry does not carry refuses at admission
/// (#688): typed `unsupported_capability`, no Work created, and the
/// evidence names the refused id plus both recovery paths — the
/// `--invariant-set` flag and the alternate `--config`.
#[test]
fn adopt_with_an_unapproved_invariant_set_is_refused() {
    let store = SqliteStore::in_memory(1).unwrap();
    let root = tmp_root("adopt-bad-set");
    let (_src, base, head) = git_source(&root);
    let cfg = stamped_cfg_with_named_set(
        &bound_only_set("verification_argv[0]"),
        named_set(
            "semantic-only",
            3,
            vec![InvariantItem::Id("no-todo".into())],
        ),
    );
    let d = adopt_with_named_set(
        &store,
        &cfg,
        "ic-adopt-bad-set",
        "cr-adopt-bad-set",
        10,
        &head,
        &base,
        Some("no-such-set"),
    );
    let CommandDecision::Rejected {
        reason, evidence, ..
    } = d
    else {
        panic!("an unapproved set id refuses at admission: {d:?}");
    };
    assert_eq!(reason, RejectionCode::UnsupportedCapability);
    let evidence = evidence.join("\n");
    assert!(
        evidence.contains("no-such-set"),
        "the refusal names the refused set id: {evidence}"
    );
    assert!(
        evidence.contains("--invariant-set"),
        "the refusal names the flag recovery path: {evidence}"
    );
    assert!(
        evidence.contains("--config"),
        "the refusal names the alternate-config path: {evidence}"
    );
    assert!(
        store.transact(|tx| tx.works()).unwrap().is_empty(),
        "no Work is created by a refused adoption"
    );
}

/// The adoption keeps working when the flag names the default set's
/// own id (#688): the registry covers `invariant_set` too, so naming
/// the default is the same stamp as omitting the flag.
#[test]
fn adopt_naming_the_default_set_resolves() {
    let store = SqliteStore::in_memory(1).unwrap();
    let root = tmp_root("adopt-default-id");
    let (_src, base, head) = git_source(&root);
    let cfg = stamped_cfg(&bound_only_set("verification_argv[0]"));
    let d = adopt_with_named_set(
        &store,
        &cfg,
        "ic-adopt-default-id",
        "cr-adopt-default-id",
        11,
        &head,
        &base,
        Some("invariants-1"),
    );
    match d {
        CommandDecision::Accepted { .. } => {}
        other => panic!("naming the default set id resolves: {other:?}"),
    }
}

/// A malformed `worker_dispatch` set declaration is a configuration
/// error, never "no sets" (#688): `adopt` refuses
/// `configuration_invalid` naming the bounded detail — no silent
/// stamp, no Work created — whether the flag is carried or not.
#[test]
fn a_malformed_invariant_registry_refuses_adopt() {
    let store = SqliteStore::in_memory(1).unwrap();
    let root = tmp_root("adopt-bad-registry");
    let (_src, base, head) = git_source(&root);
    let mut cfg = stamped_cfg_with_named_set(
        &bound_only_set("verification_argv[0]"),
        named_set(
            "semantic-only",
            3,
            vec![InvariantItem::Id("no-todo".into())],
        ),
    );
    // `workloop_config` drops both fields and carries the bounded
    // error when the set declarations fail validation.
    cfg.invariant_set = None;
    cfg.invariant_sets = vec![];
    cfg.invariant_set_error = Some(
        "installation worker_dispatch.invariant_sets: invariant set id `set-1` is \
         declared twice — each approved set id names one set"
            .into(),
    );
    for (key, cr, set_id) in [
        ("ic-adopt-cfg-err", "cr-adopt-cfg-err", None),
        (
            "ic-adopt-cfg-err-named",
            "cr-adopt-cfg-err-named",
            Some("semantic-only"),
        ),
    ] {
        let d = adopt_with_named_set(&store, &cfg, key, cr, 12, &head, &base, set_id);
        let CommandDecision::Rejected {
            reason, evidence, ..
        } = d
        else {
            panic!("a malformed registry refuses adoption: {d:?}");
        };
        assert_eq!(reason, RejectionCode::ConfigurationInvalid);
        let evidence = evidence.join("\n");
        assert!(
            evidence.contains("declared twice"),
            "the refusal names the configuration error: {evidence}"
        );
        assert!(
            !evidence.contains("not an approved set"),
            "never the misleading approved-id report: {evidence}"
        );
    }
    assert!(
        store.transact(|tx| tx.works()).unwrap().is_empty(),
        "no Work is created under a malformed registry"
    );
}

/// `submit` refuses the same configuration error (#688): a spec is
/// never stamped without the set the operator configured.
#[test]
fn a_malformed_invariant_registry_refuses_submit() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = stamped_cfg(&bound_only_set("verification_argv[0]"));
    cfg.invariant_set = None;
    cfg.invariant_set_error = Some(
        "installation worker_dispatch.invariant_set.items: must name at least \
         one invariant"
            .into(),
    );
    let d = handle_command(
        &store,
        &cfg,
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "ic-submit-cfg-err".into(),
            body: CommandBody::Submit {
                intent: "work under a broken set declaration".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
            },
        },
        NOW,
    )
    .unwrap();
    let CommandDecision::Rejected {
        reason, evidence, ..
    } = d
    else {
        panic!("a malformed default refuses submission: {d:?}");
    };
    assert_eq!(reason, RejectionCode::ConfigurationInvalid);
    assert!(
        evidence
            .join("\n")
            .contains("must name at least one invariant"),
        "the refusal names the configuration error"
    );
    assert!(
        store.transact(|tx| tx.works()).unwrap().is_empty(),
        "no Work is created under a malformed set declaration"
    );
}

/// The adopted head verifies like a lane artifact (#664): the sweep
/// mints the provenance row, fetches custody from the configured
/// mirror into the durable artifact ref, pins the placement on the
/// row, and records the declared argv's terminal evidence keyed on
/// the adopted artifact id. A repeat drive — the restart case —
/// settles nothing twice.
#[test]
fn an_adopted_head_verifies_through_the_sweep() {
    let root = tmp_root("adopt-verify");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, head) = git_source(&root);
    let w = adopt_bound_work(&store, "cr-adopt-verify", 7, &head, &base);
    let sup = supervisor_v2_argv(&root, &state_root, &src, v2_argv("clean-exit", &[]));

    sup.drive_handoffs(&store).unwrap();
    let artifact_id = format!("adopted/{}/{}", w.0, head);
    let row = store
        .transact(|tx| tx.adopted_artifact(&artifact_id))
        .unwrap()
        .expect("the sweep mints the provenance row");
    assert_eq!(row.produced, head);
    assert_eq!(row.base, base);
    assert!(!row.manifest_digest.is_empty());
    assert_eq!(
        row.verification_placement
            .as_ref()
            .map(|p| p.executor.as_str()),
        Some("local"),
        "the first pass pins the placement on the row"
    );
    assert_eq!(
        git(
            &layout(&root).repository,
            &["rev-parse", &artifact_ref(&artifact_id)]
        ),
        head,
        "custody: the durable artifact ref names the adopted head"
    );
    let results = store
        .transact(|tx| tx.verification_results(&artifact_id))
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].requirement, "verification_argv[0]");
    assert_eq!(results[0].result, VerificationOutcome::Pass);
    assert_eq!(results[0].produced, head);

    // A re-drive is idempotent: the settled slot records once.
    sup.drive_handoffs(&store).unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.verification_results(&artifact_id))
            .unwrap()
            .len(),
        1,
        "the restart pass re-verifies nothing"
    );
}

/// A mirror that cannot supply the head is never a silent pending
/// (#664): the sweep's mint fails on custody and every unsettled
/// requirement records the executor-free operational marker — the
/// repair-owed disposition the gate reads as `Unavailable`.
#[test]
fn an_adopted_head_without_a_mirror_records_the_operational_marker() {
    let root = tmp_root("adopt-nomirror");
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, head) = git_source(&root);
    let _ = src;
    let w = adopt_bound_work(&store, "cr-adopt-nomirror", 9, &head, &base);
    // A supervisor with a handoff layout but no v2 dispatch profile —
    // `source_for` resolves nothing, so custody is unmet.
    let handoff = layout(&root);
    std::fs::create_dir_all(&handoff.workspace_root).unwrap();
    let sup = fixture_sup(
        PosixProcessControl,
        handoff.workspace_root.clone(),
        v2_argv("clean-exit", &[]),
        config(),
    )
    .with_handoff(handoff);

    sup.drive_handoffs(&store).unwrap();
    let artifact_id = format!("adopted/{}/{}", w.0, head);
    let results = store
        .transact(|tx| tx.verification_results(&artifact_id))
        .unwrap();
    assert_eq!(results.len(), 1, "the custody failure records a marker");
    assert_eq!(results[0].result, VerificationOutcome::Inconclusive);
    assert_eq!(
        results[0].environment_digest,
        workloop_core::domain::operational_bound_marker(),
        "the marker is the operational bound, not a resolved environment"
    );
    // Repeat passes are quiet: the marker stands and nothing grows.
    sup.drive_handoffs(&store).unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.verification_results(&artifact_id))
            .unwrap()
            .len(),
        1
    );
}

/// A remote-pinned adopted head defers exactly like a remote-pinned
/// handoff (#664): the placement pins on the provenance row, each
/// unsettled requirement records the deferred marker bound to the
/// pinned executor, and no local run ever executes.
#[test]
fn a_remote_pinned_adopted_head_defers_like_a_handoff() {
    let root = tmp_root("adopt-remote");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, head) = git_source(&root);
    let w = adopt_bound_work(&store, "cr-adopt-remote", 11, &head, &base);
    let mut handoff = layout(&root);
    handoff.verification_placement = PlacementTarget::Remote;
    handoff.remote_verification_executor = Some("verify-exec".into());
    std::fs::create_dir_all(&handoff.workspace_root).unwrap();
    let mut profile = dispatch_profile(&state_root, &src);
    profile.verification_egress_hosts = vec![];
    let sup = fixture_sup(
        PosixProcessControl,
        handoff.workspace_root.clone(),
        v2_argv("clean-exit", &[]),
        config(),
    )
    .with_handoff(handoff)
    .with_v2_dispatch(profile);

    sup.drive_handoffs(&store).unwrap();
    let artifact_id = format!("adopted/{}/{}", w.0, head);
    let row = store
        .transact(|tx| tx.adopted_artifact(&artifact_id))
        .unwrap()
        .expect("the sweep mints the provenance row");
    let pin = row
        .verification_placement
        .expect("the remote placement pins on the row");
    assert_eq!(pin.target, PlacementTarget::Remote);
    assert_eq!(pin.executor, "verify-exec");
    let results = store
        .transact(|tx| tx.verification_results(&artifact_id))
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].result, VerificationOutcome::Inconclusive);
    let class = workloop_core::domain::deferred_marker_class(&results[0].environment_digest)
        .expect("the deferral marker names a typed class");
    assert_eq!(
        results[0].environment_digest,
        workloop_core::domain::deferred_bound_marker(class, "verify-exec"),
        "the deferral binds the pinned executor"
    );
}

/// #760 regression: an adopted head has no producing invocation, so
/// `artifact_handoff` yields no row — the bound lookup fell through
/// to the 300 s v1 class and a real test suite could never finish
/// (`verify/adopted/w-143/…` runs minted `timeout_ms: 300000` under
/// `npm test`, staying `inconclusive` forever). The sweep-minted
/// adopted row is the subject's own trusted declaration, so the
/// bound is the approved v2 class; a bare `adopted/` id with no
/// recorded row — like any non-subject — keeps the recorded v1 class.
#[test]
fn an_adopted_head_verification_gets_the_v2_bound() {
    let root = tmp_root("adopt-v2-bound");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, head) = git_source(&root);
    let w = adopt_bound_work(&store, "cr-adopt-v2bound", 13, &head, &base);
    let sup = supervisor_v2_argv(&root, &state_root, &src, v2_argv("clean-exit", &[]));

    sup.drive_handoffs(&store).unwrap();
    let artifact_id = format!("adopted/{}/{}", w.0, head);
    assert!(
        store
            .transact(|tx| tx.artifact_handoff(&artifact_id))
            .unwrap()
            .is_none(),
        "an adopted subject has no handoff row — the #760 fall-through"
    );
    let (timeout, output_cap) =
        workloop_exec::handoff::verification_bounds(&store, &artifact_id, NOW).unwrap();
    assert_eq!(timeout, Duration::from_secs(30 * 60));
    assert_eq!(output_cap, 8 * 1024 * 1024);

    // A bare `adopted/` id with no provenance row — like any artifact
    // id that is no verification subject — keeps the v1 class.
    let (timeout, output_cap) =
        workloop_exec::handoff::verification_bounds(&store, "adopted/w-none/deadbeef", NOW)
            .unwrap();
    assert_eq!(timeout, Duration::from_secs(300));
    assert_eq!(output_cap, 64 * 1024);
}

/// A moved head mints a new artifact id and reverifies it (#664):
/// the recorded `ChangeHead` observation moves the assessed subject,
/// the new head's row mints, custody lands, and the declared argv's
/// evidence records against the new id — the old head's Pass never
/// transfers, and its row stays for audit.
#[test]
fn an_adopted_head_change_reverifies_the_new_artifact_id() {
    let root = tmp_root("adopt-move");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, head) = git_source(&root);
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-adopt-move"),
        display_number: Some(13),
    };
    let w = adopt_bound_work(&store, "cr-adopt-move", 13, &head, &base);
    let sup = supervisor_v2_argv(&root, &state_root, &src, v2_argv("clean-exit", &[]));
    sup.drive_handoffs(&store).unwrap();

    // The head moves: a third commit lands on the source branch and
    // the refresh records the observed ChangeHead.
    std::fs::write(src.join("seed.txt"), "moved").unwrap();
    git(&src, &["add", "."]);
    git(&src, &["commit", "-m", "moved"]);
    let head2 = git(&src, &["rev-parse", "HEAD"]);
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change,
                head: CommitRevision::new(repo(), head2.clone()).unwrap(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    sup.drive_handoffs(&store).unwrap();
    let old_id = format!("adopted/{}/{}", w.0, head);
    let new_id = format!("adopted/{}/{}", w.0, head2);
    let old_results = store
        .transact(|tx| tx.verification_results(&old_id))
        .unwrap();
    assert_eq!(old_results.len(), 1, "the old head's evidence stays");
    assert_eq!(old_results[0].result, VerificationOutcome::Pass);
    let new_row = store
        .transact(|tx| tx.adopted_artifact(&new_id))
        .unwrap()
        .expect("the moved head mints its own provenance row");
    assert_eq!(new_row.produced, head2);
    let new_results = store
        .transact(|tx| tx.verification_results(&new_id))
        .unwrap();
    assert_eq!(new_results.len(), 1);
    assert_eq!(new_results[0].result, VerificationOutcome::Pass);
    assert_eq!(new_results[0].produced, head2);
}

/// A live verification run on a superseded adopted head is still
/// driven (#664): the sweep collects live `adopted/` runs independent
/// of the current target, so a head move never strands an in-flight
/// run — the drive reconciles it under the recorded identity. The
/// seeded run binds a different endpoint than the pinned drive, so
/// its reconcile records the `pin_mismatch` deferral on the old
/// artifact id — observable proof the pass visited it — while the new
/// head mints and drives its own subject.
#[test]
fn a_live_run_on_a_superseded_adopted_head_is_still_driven() {
    let root = tmp_root("adopt-live-run");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, head) = git_source(&root);
    let w = adopt_bound_work(&store, "cr-adopt-live", 15, &head, &base);
    let mut handoff = layout(&root);
    handoff.verification_placement = PlacementTarget::Remote;
    handoff.remote_verification_executor = Some("executor-a".into());
    handoff.remote_verify = Some(workloop_exec::remote_verify::RemoteVerifyDrive {
        port: std::sync::Arc::new(NeverDispatch),
        endpoint: workloop_core::placement::BoundEndpoint {
            installation_id: "install-a".into(),
            endpoint_id: "executor-a".into(),
            kind: "ssh".into(),
            host: "executor.internal".into(),
            port: 22,
            expected_identity_digest: "e".repeat(64),
            endpoint_credential_ref: "env:EXECUTOR_CRED".into(),
            coordinator_credential_ref: "env:COORDINATOR_CRED".into(),
            allowed_protocols: vec![EXECUTOR_PROTOCOL_V1.into()],
            limits: ExecutorLimits::default(),
        },
        limits: ExecutorLimits {
            max_input_bytes: 64 * 1024 * 1024,
            max_output_bytes: 64 * 1024 * 1024,
            max_item_count: 4096,
            operation_timeout_ms: 120_000,
        },
        scratch_root: root.join("io"),
        profile_id: workloop_core::worker::FIXTURE_ISOLATION_PROFILE_ID.into(),
    });
    std::fs::create_dir_all(&handoff.workspace_root).unwrap();
    let mut profile = dispatch_profile(&state_root, &src);
    profile.verification_egress_hosts = vec![];
    let sup = fixture_sup(
        PosixProcessControl,
        handoff.workspace_root.clone(),
        v2_argv("clean-exit", &[]),
        config(),
    )
    .with_handoff(handoff)
    .with_v2_dispatch(profile);

    // First pass: the current head mints, pins remote, and defers.
    sup.drive_handoffs(&store).unwrap();
    let old_id = format!("adopted/{}/{}", w.0, head);

    // A run goes live on the head, bound to a different endpoint
    // than the pinned drive's — the reconcile-visible shape an
    // in-flight remote run holds.
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: VerificationRunRecord {
                    verification_id: format!("verify/{old_id}"),
                    artifact_id: old_id.clone(),
                    endpoint_id: "executor-b".into(),
                    bound_incarnation_id: "boot-1".into(),
                    endpoint_identity_digest: "e".repeat(64),
                    protocol_version: EXECUTOR_PROTOCOL_V1.into(),
                    capabilities_digest: "c".repeat(64),
                    launch_config_digest: "l".repeat(64),
                    request_digest: "r".repeat(64),
                    deadline_unix_seconds: NOW + 3600,
                    phase: "started".into(),
                    stop_intent: false,
                    collection_body: None,
                    collection_digest: None,
                    detail: None,
                    updated_seq: seq,
                },
                expected_seq: 0,
            })
        })
        .unwrap();

    // The head moves: the run's artifact id is now the superseded
    // subject, but the live set still owes it the drive.
    std::fs::write(src.join("seed.txt"), "moved").unwrap();
    git(&src, &["add", "."]);
    git(&src, &["commit", "-m", "moved"]);
    let head2 = git(&src, &["rev-parse", "HEAD"]);
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: ChangeRequestRef {
                    repository: repo(),
                    change_request: ChangeRequestId::trusted("cr-adopt-live"),
                    display_number: Some(15),
                },
                head: CommitRevision::new(repo(), head2.clone()).unwrap(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    sup.drive_handoffs(&store).unwrap();

    let rows = store
        .transact(|tx| tx.verification_results(&old_id))
        .unwrap();
    assert!(
        rows.iter()
            .any(|r| deferred_marker_class(&r.environment_digest) == Some("pin_mismatch")),
        "the superseded head's live run still drove — its reconcile \
         recorded the pin-mismatch deferral: {rows:?}"
    );
    let new_id = format!("adopted/{}/{}", w.0, head2);
    assert!(
        store
            .transact(|tx| tx.adopted_artifact(&new_id))
            .unwrap()
            .is_some(),
        "the moved head minted and drove its own subject too"
    );
}

/// A semantic-only adopted Work is untouched by the refusal:
/// admission accepts it (D-2 compatibility; the adopted check lane
/// itself is covered by the #653 regression test).
#[test]
fn an_adopted_semantic_set_is_accepted() {
    let store = SqliteStore::in_memory(1).unwrap();
    let root = tmp_root("adopt-sem");
    let (_src, base, head) = git_source(&root);
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-adopt-sem"),
        display_number: Some(8),
    };
    let d = handle_command(
        &store,
        &stamped_cfg(&[InvariantItem::Id("no-todo".into())]),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "ic-adopt-sem".into(),
            body: CommandBody::Adopt {
                intent: "converge the adopted change".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
                invariant_set: None,
                binding: Box::new(AdoptBinding {
                    change,
                    source_branch: "feat/adopted".into(),
                    target_branch: "main".into(),
                    head: CommitRevision::new(repo(), head).unwrap(),
                    base: CommitRevision::new(repo(), base).unwrap(),
                }),
            },
        },
        NOW,
    )
    .unwrap();
    match d {
        CommandDecision::Accepted { work_id, .. } => {
            assert!(work_id.is_some(), "a semantic set adopts normally")
        }
        other => panic!("a semantic-only set is never refused: {other:?}"),
    }
}

// -------------------------------------------------------------------
// #602 Stage B — terminal-finality of mechanical evidence (D-5): the
// guarded in-transaction write helper deduplicates identical terminal
// deliveries, preserves recorded terminal rows against weaker
// incoming states, and refuses a contradictory terminal.
// -------------------------------------------------------------------

/// Build a `VerificationResult` the way a producer would hand it to
/// the guarded writer — `id`/`recorded_seq` are assigned inside the
/// transaction.
fn evidence_row(
    artifact_id: &str,
    requirement: &str,
    argv: &[&str],
    produced: &str,
    env: &str,
    result: VerificationOutcome,
) -> VerificationResult {
    VerificationResult {
        id: String::new(),
        artifact_id: artifact_id.into(),
        requirement: requirement.into(),
        argv: argv.iter().map(|s| s.to_string()).collect(),
        produced: produced.into(),
        environment_digest: env.into(),
        result,
        output: "out".into(),
        recorded_seq: 0,
    }
}

/// Terminal evidence is final: an identical redelivery deduplicates,
/// a weaker incoming state preserves the recorded terminal row, a
/// contradictory terminal is a typed conflict — while evidence under
/// a fresh binding and writes over non-terminal rows still land.
#[test]
fn terminal_verification_evidence_is_final() {
    // The rows key on a real artifact — the store enforces the
    // handoff FK — so the cases run against a rig's durable artifact.
    let rig = assess_rig_full(
        "ic-d5",
        ic_argv("[]"),
        true,
        &config(),
        vec![InvariantItem::Id("no-todo".into())],
    );
    let store = &rig.store;
    let aid = rig.artifact_id.as_str();
    let produced = rig.produced.as_str();

    // Idempotent: the identical terminal row replays without writing.
    let first = record_verification_result(
        store,
        evidence_row(
            aid,
            "verification_argv[0]",
            &["cargo", "test"],
            produced,
            "env-1",
            VerificationOutcome::Pass,
        ),
    )
    .unwrap();
    assert_eq!(first.0, VerificationRecordOutcome::Recorded);
    let replay = record_verification_result(
        store,
        evidence_row(
            aid,
            "verification_argv[0]",
            &["cargo", "test"],
            produced,
            "env-1",
            VerificationOutcome::Pass,
        ),
    )
    .unwrap();
    assert_eq!(replay.0, VerificationRecordOutcome::Idempotent);
    assert_eq!(replay.1.id, first.1.id, "the recorded row stands");

    // Preserved: an inconclusive for the same binding never
    // overwrites the recorded terminal.
    let weaker = record_verification_result(
        store,
        evidence_row(
            aid,
            "verification_argv[0]",
            &["cargo", "test"],
            produced,
            "env-9",
            VerificationOutcome::Inconclusive,
        ),
    )
    .unwrap();
    assert_eq!(weaker.0, VerificationRecordOutcome::Preserved);
    assert_eq!(weaker.1.result, VerificationOutcome::Pass);

    // Contested (#602 Stage C, M11): a different terminal verdict for
    // the same binding supersedes the slot with a conflict-marker
    // Inconclusive — two terminal claims never reconcile silently,
    // and neither stands as positive evidence.
    let conflict = record_verification_result(
        store,
        evidence_row(
            aid,
            "verification_argv[0]",
            &["cargo", "test"],
            produced,
            "env-2",
            VerificationOutcome::Fail,
        ),
    )
    .unwrap();
    assert_eq!(conflict.0, VerificationRecordOutcome::Contested);
    assert_eq!(conflict.1.result, VerificationOutcome::Inconclusive);
    assert!(
        workloop_core::domain::is_conflict_bound_marker(&conflict.1.environment_digest),
        "the contested slot records the conflict marker: {conflict:?}"
    );

    // Sticky: nothing under the same binding un-contests the slot —
    // not a replay of the recorded verdict, not a fresh run's claim.
    for verdict in [VerificationOutcome::Pass, VerificationOutcome::Fail] {
        let blocked = record_verification_result(
            store,
            evidence_row(
                aid,
                "verification_argv[0]",
                &["cargo", "test"],
                produced,
                "env-3",
                verdict,
            ),
        )
        .unwrap();
        assert_eq!(
            blocked.0,
            VerificationRecordOutcome::Preserved,
            "a contested binding stays contested: {blocked:?}"
        );
        assert!(workloop_core::domain::is_conflict_bound_marker(
            &blocked.1.environment_digest
        ));
    }

    // Supersede: the same requirement re-bound to a fresh produced
    // commit is legitimately new evidence — the write proceeds.
    let rebound = record_verification_result(
        store,
        evidence_row(
            aid,
            "verification_argv[0]",
            &["cargo", "test"],
            "p2",
            "env-1",
            VerificationOutcome::Pass,
        ),
    )
    .unwrap();
    assert_eq!(rebound.0, VerificationRecordOutcome::Recorded);

    // Non-terminal yields: a marker row is overwritten by real
    // evidence for the same binding.
    let marker = record_verification_result(
        store,
        evidence_row(
            aid,
            "verification_argv[1]",
            &["cargo", "clippy"],
            produced,
            &placement_bound_marker("executor-a"),
            VerificationOutcome::Inconclusive,
        ),
    )
    .unwrap();
    assert_eq!(marker.0, VerificationRecordOutcome::Recorded);
    let landed = record_verification_result(
        store,
        evidence_row(
            aid,
            "verification_argv[1]",
            &["cargo", "clippy"],
            produced,
            "env-1",
            VerificationOutcome::Pass,
        ),
    )
    .unwrap();
    assert_eq!(landed.0, VerificationRecordOutcome::Recorded);
}

/// #854 (shadow review round 2): the typed exit-contract outcomes
/// are non-verdicts and hold no finality over their binding — a
/// recorded typed row is superseded by a later verdict under the
/// same binding (the operator repairs, the re-verification lands),
/// an incoming typed non-verdict never dislodges a recorded verdict,
/// and only contradicting verdicts (`Pass` vs `Fail`) contest the
/// slot.
#[test]
fn typed_non_verdict_rows_stay_re_runnable_and_never_contest_a_verdict() {
    for outcome in [
        VerificationOutcome::Insufficient,
        VerificationOutcome::InfrastructureError,
    ] {
        let tag = format!(
            "ic-typed-reverify-{}",
            format!("{outcome:?}").to_lowercase()
        );
        let rig = assess_rig_full(
            &tag,
            ic_argv("[]"),
            true,
            &config(),
            vec![InvariantItem::Id("no-todo".into())],
        );
        let store = &rig.store;
        let aid = rig.artifact_id.as_str();
        let produced = rig.produced.as_str();
        let row = |requirement: &str, env: &str, result: VerificationOutcome| {
            evidence_row(
                aid,
                requirement,
                if requirement == "verification_argv[0]" {
                    &["cargo", "test"]
                } else {
                    &["cargo", "clippy"]
                },
                produced,
                env,
                result,
            )
        };
        let first = record_verification_result(
            store,
            row("verification_argv[0]", "env-1", outcome.clone()),
        )
        .unwrap();
        assert_eq!(first.0, VerificationRecordOutcome::Recorded);
        assert_eq!(first.1.result, outcome);

        // Identical re-delivery dedups — the typed row is durable
        // evidence of what the verifier reported.
        let again = record_verification_result(
            store,
            row("verification_argv[0]", "env-1", outcome.clone()),
        )
        .unwrap();
        assert_eq!(
            again.0,
            VerificationRecordOutcome::Idempotent,
            "{outcome:?}: identical typed row replays without writing"
        );

        // The stranding fix: a post-repair re-verification's verdict
        // supersedes the typed non-verdict under the same binding —
        // never a contest.
        let repaired = record_verification_result(
            store,
            row("verification_argv[0]", "env-1", VerificationOutcome::Pass),
        )
        .unwrap();
        assert_eq!(
            repaired.0,
            VerificationRecordOutcome::Recorded,
            "{outcome:?}: a later Pass supersedes the typed non-verdict"
        );
        assert_eq!(repaired.1.result, VerificationOutcome::Pass);
        assert!(!workloop_core::domain::is_conflict_bound_marker(
            &repaired.1.environment_digest
        ));

        // A recorded verdict stands over an incoming typed non-verdict
        // — the slot is proof, and a later verifier failure cannot
        // dislodge it.
        let weaker = record_verification_result(
            store,
            row("verification_argv[0]", "env-9", outcome.clone()),
        )
        .unwrap();
        assert_eq!(
            weaker.0,
            VerificationRecordOutcome::Preserved,
            "{outcome:?}: a typed non-verdict never overwrites a verdict"
        );
        assert_eq!(weaker.1.result, VerificationOutcome::Pass);

        // Same rule over a recorded `Fail`, and a `Fail` after a typed
        // row supersedes it — the verifier actually judged.
        let judged = record_verification_result(
            store,
            row("verification_argv[1]", "env-1", outcome.clone()),
        )
        .unwrap();
        assert_eq!(judged.0, VerificationRecordOutcome::Recorded);
        let violation = record_verification_result(
            store,
            row("verification_argv[1]", "env-1", VerificationOutcome::Fail),
        )
        .unwrap();
        assert_eq!(
            violation.0,
            VerificationRecordOutcome::Recorded,
            "{outcome:?}: a later Fail supersedes the typed non-verdict"
        );
        assert_eq!(violation.1.result, VerificationOutcome::Fail);
        let weaker_fail = record_verification_result(
            store,
            row("verification_argv[1]", "env-9", outcome.clone()),
        )
        .unwrap();
        assert_eq!(
            weaker_fail.0,
            VerificationRecordOutcome::Preserved,
            "{outcome:?}: a recorded verdict stands over a typed non-verdict"
        );

        // Verdict-vs-verdict contradiction still contests — the
        // guard's original #602 Stage C, M11 rule is untouched.
        let conflict = record_verification_result(
            store,
            row("verification_argv[1]", "env-2", VerificationOutcome::Pass),
        )
        .unwrap();
        assert_eq!(
            conflict.0,
            VerificationRecordOutcome::Contested,
            "a contradicting Pass contests the recorded Fail"
        );
        assert_eq!(conflict.1.result, VerificationOutcome::Inconclusive);
        assert!(
            workloop_core::domain::is_conflict_bound_marker(&conflict.1.environment_digest),
            "the conflict marker supersedes the slot: {conflict:?}"
        );
    }
}

// -------------------------------------------------------------------
// #602 Stage B — cross-component contract (D-3, D-8): the proof-item
// capability gates dispatch of the full item grammar, and the staged
// evidence order prefers the rows the bound requirements name.
// -------------------------------------------------------------------

/// A minted `invariant_check` request over a bound set declares
/// `invariant_set_proof_items` in `required_capabilities`, and
/// negotiation refuses a worker that never declared it — before
/// dispatch, never mid-run (D-3).
#[test]
fn an_invariant_check_requiring_proof_items_names_the_capability() {
    let items = mixed_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-cap", ic_argv(IC_CONFORMS), true, &cfg, items);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    let mut check_request = None;
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        check_request = rig
            .store
            .transact(|tx| tx.invocations_for_execution(&rig.execution_id))
            .unwrap()
            .iter()
            .find(|i| i.role == InvocationRole::InvariantCheck)
            .map(|i| i.request_id.clone());
        if check_request.is_some() {
            break;
        }
    }
    let request_id = check_request.expect("the resolved bound item mints the semantic check");
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    let body = rig
        .store
        .transact(|tx| tx.worker_request_body(&request_id))
        .unwrap()
        .expect("the v2 request materialized");
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    assert!(
        wire.required_capabilities
            .capabilities
            .iter()
            .any(|c| c == INVARIANT_SET_PROOF_ITEMS_CAPABILITY),
        "the full item grammar is a declared dispatch requirement: {:?}",
        wire.required_capabilities.capabilities
    );
    // A worker that never declared the grammar is refused before any
    // process exists — it carries every other required capability so
    // the refusal isolates the missing proof grammar.
    let rest: Vec<&str> = wire
        .required_capabilities
        .capabilities
        .iter()
        .filter(|c| *c != INVARIANT_SET_PROOF_ITEMS_CAPABILITY)
        .map(String::as_str)
        .collect();
    let undeclared: WorkerDeclarationV1 =
        serde_json::from_str(&v2_decl(&["invariant_check"], &rest)).unwrap();
    let refusal = undeclared
        .negotiate_v2(&wire)
        .expect_err("an undeclared worker must fail negotiation");
    assert!(
        format!("{refusal:?}").contains(INVARIANT_SET_PROOF_ITEMS_CAPABILITY),
        "the refusal names the missing capability: {refusal:?}"
    );
}

/// D-8: the staged `verification_evidence` prefers the rows the bound
/// requirements name — under the retained bound the proof rows never
/// drop behind unrelated evidence.
#[test]
fn invariant_check_evidence_prefers_bound_requirement_rows() {
    let items = mixed_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-evorder", ic_argv(IC_CONFORMS), true, &cfg, items);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    let mut check_request = None;
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        check_request = rig
            .store
            .transact(|tx| tx.invocations_for_execution(&rig.execution_id))
            .unwrap()
            .iter()
            .find(|i| i.role == InvocationRole::InvariantCheck)
            .map(|i| i.request_id.clone());
        if check_request.is_some() {
            break;
        }
    }
    let request_id = check_request.expect("the check minted");
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    let body = rig
        .store
        .transact(|tx| tx.worker_request_body(&request_id))
        .unwrap()
        .expect("the v2 request materialized");
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    let TaskBody::InvariantCheck {
        verification_evidence,
        ..
    } = &wire.task
    else {
        panic!("expected invariant_check task: {:?}", wire.task)
    };
    assert!(
        !verification_evidence.is_empty(),
        "the staged evidence rides the request"
    );
    // The bound requirement's row leads; the unbound evidence fills
    // the remaining slack. `recorded_verification`'s ids: `vr-b` is
    // the argv[0] row, `vr-a`/`vr-0` the others.
    assert_eq!(
        verification_evidence[0].evidence_id, "vr-b",
        "the bound requirement's evidence leads the stage: {verification_evidence:?}"
    );
    assert_eq!(verification_evidence.len(), 3, "all rows fit the bound");
}

// -------------------------------------------------------------------
// #602 Stage B — spec persistence round-trip (T3/T20): a stamped spec
// serializes the full item grammar and a legacy spec without the
// field parses with `invariant_set: None`.
// -------------------------------------------------------------------

/// T3/T20: the stamped `SpecPayload` round-trips the full item
/// grammar, and a payload serialized before the field existed parses
/// with `invariant_set: None` — the upgrade keeps old stores valid.
#[test]
fn the_stamped_spec_round_trips_and_legacy_specs_parse() {
    let items = mixed_set("verification_argv[0]");
    let payload = SpecPayload {
        intent: "prove it".into(),
        sources: vec![],
        constraints: vec![],
        verification_argv: vec![vec!["cargo".to_string(), "test".to_string()]],
        verification_writable_paths: None,
        required_checks: vec![],
        lanes: LanePolicy {
            invariant_check: true,
            code_review: false,
        },
        invariant_set: Some(SpecInvariantSet {
            id: "invariants-1".into(),
            revision: 1,
            digest: InvariantSetBody::new("invariants-1", 1, items.clone()).wire_digest(),
            items,
        }),
    };
    let json = serde_json::to_value(&payload).unwrap();
    let back: SpecPayload = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(
        back.invariant_set.as_ref().unwrap().items,
        payload.invariant_set.unwrap().items
    );
    // The bound item is an object on the wire — the full grammar.
    let wire_items = json["invariant_set"]["items"].as_array().unwrap();
    assert!(
        wire_items[0].is_object(),
        "bound items serialize as objects"
    );
    assert!(wire_items[1].is_string(), "legacy items stay strings");

    // A spec payload recorded before stamping existed: the field is
    // absent and parses to `None` — T20's upgrade arm.
    let mut legacy = json;
    legacy.as_object_mut().unwrap().remove("invariant_set");
    let upgraded: SpecPayload = serde_json::from_value(legacy).unwrap();
    assert!(upgraded.invariant_set.is_none());
}

/// #660: an `inconclusive`/`completed` report is the
/// completed-but-unproven class — the binder mints a complete
/// assessment carrying the honest per-item verdicts, the report fact
/// records `unproven`, and the lane settles the `invariant_unproven`
/// terminal (#575) instead of reading the items as a positive claim.
#[test]
fn an_inconclusive_invariant_check_binds_a_complete_unproven_assessment() {
    let rig = assess_rig(
        "ic-unproven",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "inconclusive",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"conforms"},{"id":"tests-pass","verdict":"inconclusive"}]"#,
            ],
        ),
        true,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert_eq!(facts.len(), 1, "{facts:?}");
    assert!(
        facts[0].0,
        "a completed unproven pass is complete evidence: {facts:?}"
    );
    assert_eq!(
        facts[0].1.as_slice(),
        [
            ("no-todo".to_string(), AssessmentVerdict::Positive),
            ("tests-pass".to_string(), AssessmentVerdict::Inconclusive),
        ]
    );
    // The classification is recorded on the report fact itself — the
    // durable evidence names the settled class the worker claimed.
    let classifications: Vec<_> = rig
        .store
        .transact(|tx| tx.observations_for_execution(&rig.execution_id))
        .unwrap()
        .into_iter()
        .filter_map(|o| match o.fact {
            ObservationFact::WorkerReport { classification, .. } => Some(classification),
            _ => None,
        })
        .collect();
    assert!(
        classifications.contains(&ReportClassification::Unproven),
        "the report fact records the unproven class: {classifications:?}"
    );
    // The lane settles the named terminal — settled evidence, never
    // a publish and never an open-ended hold.
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Failed, "{e:?}");
    assert_eq!(e.terminal_code.as_deref(), Some("invariant_unproven"));
}

/// #660: an `inconclusive` report carrying a `violates` member
/// contradicts its own status — `classify_report` classifies the
/// carried violation claim `negative` (the member outranks the
/// status's "no violation" implication), so the assessment never
/// seals complete; the violation claim itself is still recorded
/// evidence the lane dispositions as `invariant_violation`.
#[test]
fn an_inconclusive_report_carrying_a_violation_is_contradictory() {
    let rig = assess_rig(
        "ic-inc-viol",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "inconclusive",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]},{"id":"tests-pass","verdict":"inconclusive"}]"#,
            ],
        ),
        true,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert_eq!(facts.len(), 1, "{facts:?}");
    assert!(
        !facts[0].0,
        "a contradictory claim never seals complete: {facts:?}"
    );
    assert_eq!(
        facts[0].1.as_slice(),
        [
            ("no-todo".to_string(), AssessmentVerdict::Negative),
            ("tests-pass".to_string(), AssessmentVerdict::Inconclusive),
        ],
        "the claim evidence is retained, complete:false"
    );
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "the recorded violation claim settles the lane: {decisions:?}"
    );
}

/// #660: an `inconclusive` report whose members all `conforms`
/// contradicts its own status just as a carried `violates` does —
/// the pass claims at least one unproven item its members do not
/// name. `classify_report` refuses the contradictory claim at
/// ingestion (`invalid`, `report.contradictory`): no assessment
/// binds, and the lane takes the bounded re-check path on every
/// subject the way it does for any rejected report — never a wedge,
/// never a publish.
#[test]
fn an_inconclusive_report_with_no_unproven_member_is_contradictory() {
    let rig = assess_rig(
        "ic-inc-conform",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "inconclusive",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"conforms"},{"id":"tests-pass","verdict":"conforms"}]"#,
            ],
        ),
        true,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    assert!(
        assessment_facts(&rig.store, &rig.work_id).is_empty(),
        "a contradictory claim binds no assessment"
    );
    assert!(
        report_facts(&rig.store, &rig.execution_id)
            .iter()
            .any(|f| matches!(
                f,
                ObservationFact::WorkerReport {
                    classification: ReportClassification::Invalid { reasons },
                    ..
                } if reasons.iter().any(|r| r.starts_with("report.contradictory"))
            )),
        "the contradictory claim records the invalid classification"
    );
    // The incomplete assessment re-drives the lane through the bounded
    // recheck mint — never the publish gate, never an open-ended
    // `waiting` that only the work-wide time limit would break.
    for _ in 0..10 {
        if execution(&rig.store, &rig.execution_id).state != ExecutionState::Waiting {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the contradictory report re-drives the lane: {e:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the lane bound"
    );
}

/// #660 pre-publication shape: the check judged the pending produced
/// revision and honestly reported it unproven — the publish it judged
/// never lands; the lane settles `invariant_unproven` directly rather
/// than minting a publication intent over an unproven revision.
#[test]
fn a_pending_inconclusive_check_settles_invariant_unproven() {
    let rig = assess_rig(
        "ic-pend-unproven",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "inconclusive",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"conforms"},{"id":"tests-pass","verdict":"inconclusive"}]"#,
            ],
        ),
        false,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Failed, "{e:?}");
    assert_eq!(e.terminal_code.as_deref(), Some("invariant_unproven"));
    assert!(
        rig.store
            .transact(|tx| tx.action_intents())
            .unwrap()
            .iter()
            .all(|i| i.work_id != rig.work_id),
        "no publication intent mints over an unproven revision"
    );
}

/// #660 pre-publication shape: a `violates` member inside an
/// `inconclusive` report is classified `negative` at ingestion —
/// the carried violation claim settles the pending revision as
/// `invariant_violation` paused for an operator decision, exactly
/// the disposition the identical report earns on the current head.
/// The status's "no violation" implication never downgrades a
/// member's violation claim to `invariant_unproven`.
#[test]
fn a_pending_inconclusive_check_carrying_a_violation_pauses_invariant_violation() {
    let rig = assess_rig(
        "ic-pend-inc-viol",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "inconclusive",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]},{"id":"tests-pass","verdict":"inconclusive"}]"#,
            ],
        ),
        false,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "the pending revision's violation claim pauses the lane: {decisions:?}"
    );
}

// ------------------------------------------------------------------
// #793 — a `violates` claim citing no `refs` is unfalsifiable: the
// lane adjudicates it inconclusive (re-drivable), never the
// operator-decision `invariant_violation` pause. The durable fact
// still enumerates the claim under `violated_ids` — its presence in
// `inconclusive_ids` marks the unsubstantiated side, and only
// `violated_ids − inconclusive_ids` is a pausable violation.
// ------------------------------------------------------------------

/// The accepted report's enumerable fields, panicking unless it is a
/// `negative` claim.
fn negative_report_sets(rig: &AssessRig) -> (Vec<String>, Vec<String>) {
    let reports = report_facts(&rig.store, &rig.execution_id);
    let ObservationFact::WorkerReport {
        classification,
        violated_ids,
        inconclusive_ids,
        ..
    } = the_report_fact(&reports)
    else {
        unreachable!()
    };
    assert_eq!(
        *classification,
        ReportClassification::Negative,
        "a refs-empty `violates` member still classifies the report negative"
    );
    (violated_ids.clone(), inconclusive_ids.clone())
}

/// #793 pending shape: a `violates` member with `refs: []` keeps the
/// claim enumerable but substantiates no violation — the pending
/// revision takes the bounded recheck like any unsettled judgment,
/// never the operator-decision pause.
#[test]
fn a_refs_empty_violation_rechecks_the_pending_revision() {
    let rig = assess_rig(
        "ic-pend-noref-viol",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "violated",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"violates"},{"id":"tests-pass","verdict":"conforms"}]"#,
            ],
        ),
        false,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let (violated_ids, inconclusive_ids) = negative_report_sets(&rig);
    assert_eq!(
        violated_ids.as_slice(),
        ["no-todo"],
        "the claim stays enumerable"
    );
    assert_eq!(
        inconclusive_ids.as_slice(),
        ["no-todo"],
        "the unsubstantiated claim adjudicates inconclusive"
    );
    for _ in 0..10 {
        if execution(&rig.store, &rig.execution_id).state != ExecutionState::Waiting {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the refs-empty negative re-drives the lane: {e:?}"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "an unsubstantiated claim never pauses as a violation: {decisions:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the lane bound"
    );
}

/// Shadow review round 10 (#871): a mixed Negative report with an
/// unsubstantiated `violates` claim (unresolved refs) and an honest
/// `inconclusive` sibling takes the bounded recheck — the honest
/// sibling never prematurely settles `invariant_unproven` while the
/// invalid reference still owes re-driving.
#[test]
fn a_mixed_unsubstantiated_violation_and_unproven_sibling_rechecks() {
    let fabricated = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    let rig = assess_rig(
        "ic-pend-mixed-invalid",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "violated",
                "--invariant-items",
                &format!(
                    r#"[{{"id":"no-todo","verdict":"violates","refs":[{{"id":"artifact:inv-prev/artifact.json","digest":"{fabricated}"}}]}},{{"id":"tests-pass","verdict":"inconclusive"}}]"#
                ),
            ],
        ),
        false,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let (violated_ids, inconclusive_ids) = negative_report_sets(&rig);
    assert_eq!(violated_ids.as_slice(), ["no-todo"]);
    assert_eq!(
        inconclusive_ids.as_slice(),
        ["no-todo", "tests-pass"],
        "both the unresolved violation and the honest inconclusive sibling are unproven"
    );
    for _ in 0..10 {
        if execution(&rig.store, &rig.execution_id).state != ExecutionState::Waiting {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the unsubstantiated claim re-drives the bounded check: {e:?}"
    );
    assert!(
        e.terminal_code.is_none(),
        "the mixed unsubstantiated report never settles a terminal: {e:?}"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "an unsubstantiated claim never pauses as a violation: {decisions:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the bounded recheck"
    );
}

/// #793 pending shape, bound exhaustion: the same unfalsifiable
/// report on every minted check spends the per-subject recheck bound
/// and the exhaustion hold names the assessment disposition —
/// `invariant_assessment_incomplete` — never `invariant_violation`.
#[test]
fn a_refs_empty_violation_exhaustion_names_the_assessment_disposition() {
    let rig = assess_rig(
        "ic-pend-noref-exh",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "violated",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"violates"},{"id":"tests-pass","verdict":"conforms"}]"#,
            ],
        ),
        false,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    for _ in 0..10 {
        let state = execution(&rig.store, &rig.execution_id).state;
        if state == ExecutionState::Paused {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Ready {
            drive_minted_check(&rig);
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the bounded recheck exhausts into a hold: {e:?}"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "invariant_assessment_incomplete"),
        "the exhaustion hold names the assessment disposition: {decisions:?}"
    );
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "never the operator-decision violation pause: {decisions:?}"
    );
}

/// #793 current-head shape: the bound Assessment records the
/// unsubstantiated member `Inconclusive` — `complete` never seals on
/// the negative classification — so the lane re-drives instead of
/// pausing `invariant_violation`.
#[test]
fn a_refs_empty_violation_binds_an_inconclusive_item_on_the_head() {
    let rig = assess_rig(
        "ic-head-noref-viol",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "violated",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"violates"},{"id":"tests-pass","verdict":"conforms"}]"#,
            ],
        ),
        true,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let (violated_ids, inconclusive_ids) = negative_report_sets(&rig);
    assert_eq!(violated_ids.as_slice(), ["no-todo"]);
    assert_eq!(inconclusive_ids.as_slice(), ["no-todo"]);
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert_eq!(facts.len(), 1, "{facts:?}");
    assert!(
        !facts[0].0,
        "a refs-empty violation never seals complete: {facts:?}"
    );
    assert_eq!(
        facts[0].1.as_slice(),
        [
            ("no-todo".to_string(), AssessmentVerdict::Inconclusive),
            ("tests-pass".to_string(), AssessmentVerdict::Positive),
        ],
        "the unsubstantiated claim adjudicates inconclusive"
    );
    for _ in 0..10 {
        if execution(&rig.store, &rig.execution_id).state != ExecutionState::Waiting {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the refs-empty negative re-drives the lane: {e:?}"
    );
    assert!(
        !rig.store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap()
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "an unsubstantiated claim never pauses as a violation"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the lane bound"
    );
}

/// #793 mixed claims: the refs-bearing `violates` still pauses the
/// lane while its refs-empty sibling adjudicates inconclusive — the
/// enumerated sets split per member, never flipping the whole report.
#[test]
fn a_partially_substantiated_violation_still_pauses() {
    let rig = assess_rig(
        "ic-pend-mixed-viol",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "violated",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"violates"},{"id":"tests-pass","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]}]"#,
            ],
        ),
        false,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let (violated_ids, inconclusive_ids) = negative_report_sets(&rig);
    assert_eq!(violated_ids.as_slice(), ["no-todo", "tests-pass"]);
    assert_eq!(inconclusive_ids.as_slice(), ["no-todo"]);
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the substantiated claim pauses the lane: {e:?}"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "the refs-bearing claim still owns the violation pause: {decisions:?}"
    );
}

/// #793 meets #772: the substantiated violation is discharged by
/// `invariant_override` while the only residual inconclusive id is a
/// refs-empty `violates` claim — unfalsifiable, so the lane owes the
/// pending revision the same bounded re-drive, never the
/// `invariant_unproven` terminal an honest inconclusive member earns.
#[test]
fn an_override_with_only_refs_empty_residuals_redrives_the_check() {
    let mut cfg = stamped_cfg(&[
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ]);
    cfg.allowed_effects.host_write = true;
    let rig = violating_rig(
        "ic-override-noref",
        r#"[{"id":"no-todo","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]},{"id":"tests-pass","verdict":"violates"}]"#,
        false,
        &cfg,
    );
    authorize_push(&rig.store);
    pause_on_violation(&rig);

    let d = resume_answer(
        &rig,
        "ic-noref-answer",
        Some("no-todo".into()),
        Some("the TODOs predate the work".into()),
    );
    assert!(
        matches!(
            d,
            CommandDecision::Accepted {
                effect: CommandEffect::InvariantOverridden { .. },
                ..
            }
        ),
        "{d:?}"
    );

    for _ in 0..10 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        let state = execution(&rig.store, &rig.execution_id).state;
        if state.is_terminal() || state == ExecutionState::Ready {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the unfalsifiable residual re-drives the lane: {e:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the lane bound"
    );
}

/// #793 pending shape meets pending machine evidence: a refused
/// remote verify run that still owes attempts outranks the unsettled
/// negative exactly as it outranks every other nonconclusive class —
/// the lane holds without minting the recheck; once the attempts
/// exhaust, the bounded recheck proceeds.
#[test]
fn a_refs_empty_violation_waits_for_pending_machine_evidence() {
    let rig = assess_rig(
        "ic-pend-noref-evid",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "violated",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"violates"},{"id":"tests-pass","verdict":"conforms"}]"#,
            ],
        ),
        false,
    );
    pin_remote_verification(&rig.store, &rig.artifact_id);
    seed_verify_run(
        &rig.store,
        &rig.artifact_id,
        0,
        "refused",
        Some(r#"{"deterministic_refusal":false}"#),
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    for _ in 0..10 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &config(), NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "pending machine evidence holds the recheck: {e:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .all(|r| r.role != InvocationRole::InvariantCheck),
        "no recheck mints while machine evidence is owed"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "an unsubstantiated claim never pauses as a violation: {decisions:?}"
    );
    // The bounded attempts exhaust without a verdict — the unsettled
    // negative then takes the same bounded recheck as before.
    for attempt in 1..MAX_VERIFY_ATTEMPTS {
        seed_verify_run(&rig.store, &rig.artifact_id, attempt, "acknowledged", None);
    }
    for _ in 0..10 {
        if execution(&rig.store, &rig.execution_id).state != ExecutionState::Waiting {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &config(), NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the recheck proceeds once evidence can no longer arrive: {e:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the lane bound"
    );
}

/// #660 pre-publication shape: an `inconclusive` report backing no
/// `inconclusive` member is `invalid` at ingestion — the pending
/// revision takes the same bounded re-check the rejected report
/// earns on the current head instead of settling `invariant_unproven`
/// on a claim no member backs.
#[test]
fn a_pending_inconclusive_check_with_no_unproven_member_rechecks() {
    let rig = assess_rig(
        "ic-pend-inc-conform",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "inconclusive",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"conforms"},{"id":"tests-pass","verdict":"conforms"}]"#,
            ],
        ),
        false,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    for _ in 0..10 {
        if execution(&rig.store, &rig.execution_id).state != ExecutionState::Waiting {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_ne!(
        e.state,
        ExecutionState::Failed,
        "a contradictory claim never settles a terminal code: {e:?}"
    );
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the rejected report re-drives the lane: {e:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the lane bound"
    );
}

/// #660 pre-publication shape: an `inconclusive` report that never
/// claims `tests-pass` does not back the status's "judged every
/// approved item" claim — `invalid` at ingestion, and the pending
/// revision takes the same bounded re-check the identical report
/// earns on the current head.
#[test]
fn a_pending_inconclusive_check_with_partial_coverage_rechecks() {
    let rig = assess_rig(
        "ic-pend-inc-partial",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "inconclusive",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"inconclusive"}]"#,
            ],
        ),
        false,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    for _ in 0..10 {
        if execution(&rig.store, &rig.execution_id).state != ExecutionState::Waiting {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the coverage-contradictory report re-drives the lane: {e:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the lane bound"
    );
}

// ------------------------------------------------------------------
// #660 bounded fix batch — evidence-authority counterexamples.
// A judgment status (`success`/`negative`/`inconclusive`) is only a
// claim until its `invariant_items` verify against the approved set
// the request bound: member verification decides the classification,
// never the status alone.
// ------------------------------------------------------------------

/// Consume the lane-minted invariant-check request and drive it to
/// `Done` — the `waiting → ready` re-mint's real dispatch, not a
/// synthetic request.
fn drive_minted_check(rig: &AssessRig) -> String {
    let rid = rig
        .store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.role == InvocationRole::InvariantCheck)
        .expect("the lane minted a check request")
        .request_id;
    std::fs::create_dir_all(rig.sup.workspace_of(&rig.work_id)).unwrap();
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    drive_to_done(&rig.sup, &rig.store, &rid);
    rid
}

/// This Work's recorded host-action intents.
fn work_intents(rig: &AssessRig) -> Vec<HostActionIntent> {
    rig.store
        .transact(|tx| tx.action_intents())
        .unwrap()
        .into_iter()
        .filter(|i| i.work_id == rig.work_id)
        .collect()
}

/// The produced revision a pending check request binds once dispatched.
fn check_bound_produced(rig: &AssessRig, request_id: &str) -> String {
    let body = request_body(&rig.store, request_id);
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    let TaskBody::InvariantCheck { artifact, .. } = wire.task else {
        panic!("expected invariant_check task: {:?}", wire.task)
    };
    artifact.produced
}

/// Move the producing Invocation's acknowledged result to a different
/// produced revision — the shape an amended produced commit leaves:
/// the acknowledged row's `produced` advances while requests minted
/// earlier keep the revision they bound. The `HandoffAcknowledged`
/// observation rides with it — the same durable moment that re-drives
/// `maybe_publish` for a waiting Execution in production.
fn rehandoff_produced(rig: &AssessRig, artifact_id: &str, produced: &str) {
    rig.store
        .transact(|tx| {
            let row = tx.artifact_handoff(artifact_id)?.expect("handoff recorded");
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    produced: Some(produced.into()),
                    recorded_seq: seq,
                    ..row.clone()
                },
                expected_seq: row.recorded_seq,
            })
        })
        .unwrap();
    handle_observation(
        &rig.store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: Some(rig.execution_id.clone()),
            fact: ObservationFact::HandoffAcknowledged {
                artifact_id: artifact_id.into(),
                produced: produced.into(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// Resolve the newest PushRef intent as `Applied` — the receipt a
/// successful push lands, with the `RefPublished` effect the stage
/// re-derives satisfaction from. The intent names the produced
/// revision it was minted for.
fn apply_push_intent(rig: &AssessRig) {
    let intent = work_intents(rig)
        .into_iter()
        .rev()
        .find(|i| matches!(i.action, HostAction::PushRef { .. }))
        .expect("a push intent exists");
    let HostAction::PushRef {
        produced, branch, ..
    } = &intent.action
    else {
        unreachable!("filtered to PushRef")
    };
    handle_observation(
        &rig.store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: Some(rig.execution_id.clone()),
            fact: ObservationFact::HostActionResult {
                action_id: intent.action_id.clone(),
                authenticated_actor: None,
                status: HostActionStatus::Applied,
                effects: vec![NormalizedEffectFact::RefPublished {
                    repository: repo(),
                    branch: branch.clone(),
                    produced: produced.clone(),
                    observed: produced.clone(),
                    relation: RefRelation::Equal,
                }],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// #660 batch A/C pre-publication: `status: success` alone never
/// certifies the positive claim — the verified members say the
/// pending revision is unproven, so the lane settles
/// `invariant_unproven` and no PushRef mints.
#[test]
fn a_pending_success_report_with_an_unproven_member_never_publishes() {
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    let rig = assess_rig_cfg(
        "ic-pend-succ-inc",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "success",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"conforms"},{"id":"tests-pass","verdict":"inconclusive"}]"#,
            ],
        ),
        false,
        &cfg,
    );
    authorize_push(&rig.store);
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Failed, "{e:?}");
    assert_eq!(e.terminal_code.as_deref(), Some("invariant_unproven"));
    assert!(
        work_intents(&rig).is_empty(),
        "a success label never publishes a verified-unproven claim"
    );
}

/// #660 batch A/C: `status: success` carrying a verified `violates`
/// member is the confirmed `negative` class — the pending revision's
/// violation pauses the lane for an operator decision, never a
/// publish.
#[test]
fn a_pending_success_report_with_a_violation_never_publishes() {
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    let rig = assess_rig_cfg(
        "ic-pend-succ-viol",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "success",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]},{"id":"tests-pass","verdict":"conforms"}]"#,
            ],
        ),
        false,
        &cfg,
    );
    authorize_push(&rig.store);
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "the verified violation pauses the lane: {decisions:?}"
    );
    assert!(
        work_intents(&rig).is_empty(),
        "a success label never publishes a verified violation"
    );
}

/// #660 batch A/C: `status: success` with coverage that fails
/// verification — a missing id, an unknown id, or a member the closed
/// grammar rejects — is `invalid`: the lane takes the bounded
/// recheck, never a publish, never a settled verdict.
#[test]
fn a_pending_success_report_with_unverifiable_coverage_never_publishes() {
    for (tag, items) in [
        (
            "ic-pend-succ-missing",
            r#"[{"id":"no-todo","verdict":"conforms"}]"#,
        ),
        (
            "ic-pend-succ-unknown",
            r#"[{"id":"no-todo","verdict":"conforms"},{"id":"tests-pass","verdict":"conforms"},{"id":"bogus","verdict":"conforms"}]"#,
        ),
        ("ic-pend-succ-malformed", r#"[{"id":"no-todo"}]"#),
    ] {
        let mut cfg = config();
        cfg.allowed_effects.host_write = true;
        let rig = assess_rig_cfg(
            tag,
            v2_argv(
                "clean-exit",
                &["--report-mode", "success", "--invariant-items", items],
            ),
            false,
            &cfg,
        );
        authorize_push(&rig.store);
        run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
        for _ in 0..10 {
            if execution(&rig.store, &rig.execution_id).state != ExecutionState::Waiting {
                break;
            }
            rig.sup.run_once(&rig.store, NOW).unwrap();
        }
        let e = execution(&rig.store, &rig.execution_id);
        assert_eq!(
            e.state,
            ExecutionState::Ready,
            "{tag}: the unverifiable claim re-drives the lane: {e:?}"
        );
        assert!(
            rig.store
                .transact(|tx| tx.pending_requests())
                .unwrap()
                .iter()
                .any(|r| r.role == InvocationRole::InvariantCheck),
            "{tag}: a fresh check is minted under the lane bound"
        );
        assert!(
            work_intents(&rig).is_empty(),
            "{tag}: no publication over an unverifiable claim"
        );
    }
}

/// #660 M02 pre-publication: a `violates` member inside a report that
/// does not cover the approved set is diagnostic evidence only — it
/// never mints the confirmed `invariant_violation` disposition. The
/// lane takes the bounded recheck and exhausts it into
/// `invariant_check_unsatisfied`, and the incomplete report never
/// publishes either.
#[test]
fn a_pending_violation_with_incomplete_coverage_is_only_diagnostic() {
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    let rig = assess_rig_cfg(
        "ic-pend-neg-partial",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "violated",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"violates"}]"#,
            ],
        ),
        false,
        &cfg,
    );
    authorize_push(&rig.store);
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    // The lane re-mints bounded checks over the same subject until
    // the recheck bound spends — every minted check re-reports the
    // same unverifiable claim.
    for _ in 0..8 {
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Ready {
            drive_minted_check(&rig);
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "invariant_check_unsatisfied"),
        "the unverifiable report exhausts the bounded recheck: {decisions:?}"
    );
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "an unverified violation never mints the confirmed pause: {decisions:?}"
    );
    assert!(
        work_intents(&rig).is_empty(),
        "the incomplete report never publishes either"
    );
}

/// #660 M03: a check that judged the accepted head can never settle
/// the *newer* produced revision the publish would land. When the
/// producing Invocation's acknowledged result moves past it, the
/// check's evidence is superseded-for-publication — the lane owes the
/// pending revision its own bounded judgment; no PushRef authorizes
/// the unjudged revision.
#[test]
fn a_check_on_a_superseded_head_never_authorizes_the_new_pending() {
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    let rig = assess_rig_cfg("ic-superseded-head", ic_argv(IC_CONFORMS), true, &cfg);
    authorize_push(&rig.store);
    // The check judged `produced` — the accepted head at dispatch —
    // and its positive assessment bound.
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    assert_eq!(
        assessment_facts(&rig.store, &rig.work_id).len(),
        1,
        "the check's verdict bound the head it judged"
    );
    // The judged revision's publish legitimately lands — the intent
    // names `produced`, the exact revision the check judged.
    apply_push_intent(&rig);
    // The producing Invocation's acknowledged result then moves to a
    // newer produced revision — the pending the republish would land.
    rehandoff_produced(&rig, "inv-prev/artifact.json", &rig.base);
    for _ in 0..10 {
        if execution(&rig.store, &rig.execution_id).state != ExecutionState::Waiting {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    // No intent may name `rig.base` — the pending revision no check
    // ever judged. The stale head's evidence is superseded-for-
    // publication, never carried forward.
    assert!(
        !work_intents(&rig).iter().any(|i| matches!(
            &i.action,
            HostAction::PushRef { produced, .. } if produced.object == rig.base
        )),
        "a check on the accepted head never publishes the unjudged pending revision: {:?}",
        work_intents(&rig)
    );
    let pending = rig.store.transact(|tx| tx.pending_requests()).unwrap();
    let recheck = pending
        .iter()
        .find(|r| r.role == InvocationRole::InvariantCheck)
        .expect("the lane owes the pending revision a fresh check");
    std::fs::create_dir_all(rig.sup.workspace_of(&rig.work_id)).unwrap();
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    assert_eq!(
        check_bound_produced(&rig, &recheck.request_id),
        rig.base,
        "the recheck judges the pending revision, not the head"
    );
}

/// #660 M03: the bounded recheck is per judged subject — rechecks a
/// superseded produced revision spent do not consume the fresh
/// subject's bound. A pending subject that moves mid-lane earns the
/// full bound again against its own revisions; the lane still
/// converges into the named hold.
#[test]
fn a_new_pending_subject_gets_its_own_recheck_bound() {
    let rig = assess_rig(
        "ic-subject-budget",
        v2_argv("clean-exit", &["--report-mode", "malformed"]),
        true,
    );
    // Subject `produced` spends its first recheck: the malformed
    // report classifies `invalid` and the lane re-mints.
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    for _ in 0..10 {
        if execution(&rig.store, &rig.execution_id).state != ExecutionState::Waiting {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    drive_minted_check(&rig);
    // The pending produced revision moves while the second recheck is
    // minted-but-undispatched: it binds the new subject at dispatch,
    // and the rechecks the old subject spent stay with it.
    rehandoff_produced(&rig, "inv-prev/artifact.json", &rig.base);
    let mut rechecks = 0;
    for _ in 0..8 {
        match execution(&rig.store, &rig.execution_id).state {
            ExecutionState::Paused => break,
            ExecutionState::Ready => {
                drive_minted_check(&rig);
                rechecks += 1;
            }
            _ => rig.sup.run_once(&rig.store, NOW).unwrap(),
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    // The new subject earned its own full bound — more than the count
    // the superseded subject had already spent — and the lane still
    // converged into the named hold.
    assert!(
        rechecks >= 3,
        "the fresh subject's own bound, not the inherited count: {rechecks}"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "invariant_check_unsatisfied"),
        "the exhausted bound still pauses the lane: {decisions:?}"
    );
}

// -------------------------------------------------------------------
// #660 batch D (M05): the real `taisan-worker-claude` serializer's
// report — produced by the reference adapter binary driving a
// scriptable fake runtime through the same dispatch path the fixture
// worker uses, never a hand-shaped body — runs the whole pipeline:
// envelope validation, approved-set resolution, exact-coverage
// verification, member-derived classification, assessment binding,
// and the gate's disposition. Local collection shares the classifier
// and binding the remote inline/chunked/terminal and replay paths
// call with the identical `ReportBinding`, so one real-serializer
// body proves the contract across every collection surface.
// -------------------------------------------------------------------

/// The reference-adapter binary this dispatch path launches.
fn shim_bin() -> String {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/debug/taisan-worker-claude")
        .to_string_lossy()
        .into_owned()
}

/// A scriptable fake `claude` runtime: answers the `--version` probe,
/// then emits one stream-json `result` event whose text carries the
/// fenced `taisan-result` block the real serializer extracts.
fn fake_claude_result(dir: &Path, result_block_json: &str) -> PathBuf {
    let path = dir.join("fake-claude");
    let event = serde_json::json!({
        "type": "result",
        "subtype": "success",
        "is_error": false,
        "result": format!("assessed\n\n```taisan-result\n{result_block_json}\n```"),
        "num_turns": 2,
        "duration_ms": 10,
    });
    std::fs::write(
        &path,
        format!(
            "#!/bin/sh\nfor a in \"$@\"; do\n  if [ \"$a\" = \"--version\" ]; then echo \"fake-claude 9.9.9\"; exit 0; fi\ndone\nprintf '%s\\n' '{event}'\nexit 0\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

/// An `assess_rig` whose worker is the reference shim driving the
/// fake runtime — every report its invocations collect is the real
/// serializer's output.
fn assess_shim_rig(
    tag: &str,
    result_block_json: &str,
    with_target: bool,
    cfg: &WorkloopConfig,
) -> AssessRig {
    let dir = tmp_root(&format!("{tag}-fake"));
    let fake = fake_claude_result(&dir, result_block_json);
    assess_rig_cfg(
        tag,
        vec![
            shim_bin(),
            "--runtime".into(),
            fake.to_string_lossy().into_owned(),
        ],
        with_target,
        cfg,
    )
}

/// A complete conforming claim from the real serializer classifies
/// `success`, binds the complete assessment, and leaves the lane
/// ready to publish — the same disposition a fixture body earns.
#[test]
fn a_reference_serializer_success_runs_the_full_pipeline() {
    let mut cfg = config();
    // The request deadline anchors at the Execution's recorded start
    // (the test clock's NOW) — the shim's real wall clock must still
    // see it in the future, so the limit spans both clocks.
    cfg.budget.runtime_limit_seconds = 100 * 365 * 24 * 3600;
    let rig = assess_shim_rig(
        "ic-shim-ok",
        r#"{"invariant_items":[{"id":"no-todo","verdict":"conforms"},{"id":"tests-pass","verdict":"conforms"}]}"#,
        true,
        &cfg,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let reports = report_facts(&rig.store, &rig.execution_id);
    let ObservationFact::WorkerReport { classification, .. } = the_report_fact(&reports) else {
        unreachable!()
    };
    assert_eq!(
        *classification,
        ReportClassification::Success,
        "the real serializer's exact claim classifies positive"
    );
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert_eq!(facts.len(), 1, "{facts:?}");
    assert!(facts[0].0, "exact verified coverage binds complete");
    assert_eq!(
        facts[0].1.as_slice(),
        [
            ("no-todo".to_string(), AssessmentVerdict::Positive),
            ("tests-pass".to_string(), AssessmentVerdict::Positive),
        ]
    );
}

/// A complete-but-unproven claim from the real serializer classifies
/// `unproven` and settles the pending lane into the named
/// `invariant_unproven` terminal — a normal complete Unproven reaches
/// its proper end, never a publish and never a silent pass.
#[test]
fn a_reference_serializer_unproven_settles_the_pending_lane() {
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    cfg.budget.runtime_limit_seconds = 100 * 365 * 24 * 3600;
    let rig = assess_shim_rig(
        "ic-shim-inc",
        r#"{"invariant_items":[{"id":"no-todo","verdict":"conforms"},{"id":"tests-pass","verdict":"inconclusive"}]}"#,
        false,
        &cfg,
    );
    authorize_push(&rig.store);
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let reports = report_facts(&rig.store, &rig.execution_id);
    let ObservationFact::WorkerReport { classification, .. } = the_report_fact(&reports) else {
        unreachable!()
    };
    assert_eq!(
        *classification,
        ReportClassification::Unproven,
        "the real serializer's unproven claim classifies unproven"
    );
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Failed, "{e:?}");
    assert_eq!(e.terminal_code.as_deref(), Some("invariant_unproven"));
    assert!(
        work_intents(&rig).is_empty(),
        "a verified unproven never publishes"
    );
}

/// A partial claim from the real serializer is the shim's own typed
/// failure (the member-contract cross-check), which the lane records
/// as `invariant_check_failed` — a repair pause, never a publish and
/// never a settled verdict.
#[test]
fn a_reference_serializer_typed_failure_pauses_for_repair() {
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    cfg.budget.runtime_limit_seconds = 100 * 365 * 24 * 3600;
    let rig = assess_shim_rig(
        "ic-shim-partial",
        r#"{"invariant_items":[{"id":"no-todo","verdict":"conforms"}]}"#,
        false,
        &cfg,
    );
    authorize_push(&rig.store);
    let rid = run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let _ = rid;
    let reports = report_facts(&rig.store, &rig.execution_id);
    let ObservationFact::WorkerReport { classification, .. } = the_report_fact(&reports) else {
        unreachable!()
    };
    assert!(
        matches!(classification, ReportClassification::Failure { .. }),
        "the shim's member-contract failure classifies failure: {classification:?}"
    );
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "invariant_check_failed"),
        "the typed failure pauses for repair: {decisions:?}"
    );
    assert!(
        work_intents(&rig).is_empty(),
        "a member-contract failure never publishes"
    );
}

#[test]
fn an_invariant_check_on_a_moved_head_never_binds() {
    let rig = assess_rig("ic-stale", ic_argv(IC_CONFORMS), true);
    // Split dispatch from completion: the accepted head moves to a
    // different commit while the check worker runs — the check covered
    // `produced`, not this head, so its evidence binds nothing.
    std::fs::create_dir_all(rig.sup.workspace_of(&rig.work_id)).unwrap();
    let rid = format!("{}:inv:1", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    let moved = CommitRevision::new(repo(), rig.base.clone()).unwrap();
    open_change_target(&rig.store, &rig.work_id, &rig.change, &moved, "main");
    drive_to_done(&rig.sup, &rig.store, &rid);
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    assert!(
        assessment_facts(&rig.store, &rig.work_id).is_empty(),
        "a stale artifact's assessment never binds the moved head"
    );
}

#[test]
fn invalid_and_absent_reports_emit_no_assessment_facts() {
    for (tag, mode) in [("ic-invalid", "malformed"), ("ic-absent", "skip")] {
        let argv = v2_argv(
            "clean-exit",
            &["--report-mode", mode, "--invariant-items", IC_CONFORMS],
        );
        let rig = assess_rig(tag, argv, true);
        run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
        for _ in 0..3 {
            rig.sup.run_once(&rig.store, NOW).unwrap();
        }
        assert!(
            assessment_facts(&rig.store, &rig.work_id).is_empty(),
            "{tag}: {mode} classification emits no gate fact"
        );
    }
}

/// #653 regression, T-1b producing path: the lane's check refused the
/// request `failed/invalid_request` — the wire shape the external
/// worker emitted when it rejected the malformed request
/// (coding-worker#514). A `Done`+exit0 check with no usable
/// Assessment parked the Execution `waiting|reconciliation` while a
/// minted publish intent sat undelivered: the failed report is the
/// contract's no-automatic-retry class (v0.3 §6.1), so the lane
/// settles to a named repair pause before any publication intent is
/// recorded.
#[test]
fn a_refused_invariant_check_pauses_the_lane() {
    let rig = assess_rig(
        "ic-refused",
        v2_argv("clean-exit", &["--report-mode", "failed:invalid_request"]),
        false,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    // The report's collection pass lands a sweep later than `Done` —
    // then the lane's disposition settles.
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the refused check settles the lane to a named hold, not the waiting park: {e:?}"
    );
    assert!(
        e.pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("invalid_request")),
        "the pause names the closed reason code: {:?}",
        e.pause_reason
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "invariant_check_failed"),
        "the decision ledger names the disposition: {decisions:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.action_intents())
            .unwrap()
            .iter()
            .all(|i| i.work_id != rig.work_id),
        "no publication intent mints ahead of the settled verdict"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .all(|r| r.role != InvocationRole::InvariantCheck),
        "§6.1 authorizes no automatic retry mint"
    );
    assert!(
        assessment_facts(&rig.store, &rig.work_id).is_empty(),
        "no Assessment evidence is manufactured for a refused check"
    );
}

/// #653 regression, T-1b post-publish shape: the check ran against
/// the accepted head and reported `failed/internal_error`. Same gate,
/// same named pause — the disposition does not depend on which side
/// of publication the report lands.
#[test]
fn a_failed_invariant_check_pauses_the_lane() {
    let rig = assess_rig(
        "ic-failed",
        v2_argv("clean-exit", &["--report-mode", "failed"]),
        true,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the failed check settles the lane, not the park: {e:?}"
    );
    assert!(
        e.pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("internal_error")),
        "{:?}",
        e.pause_reason
    );
    assert!(
        assessment_facts(&rig.store, &rig.work_id).is_empty(),
        "no Assessment evidence is manufactured for a failed check"
    );
}

/// #653 regression, T-1b adopted path: an `adopt`-bound Work's check
/// ran against the adopted head and reported `failed/internal_error`
/// — the exact wedge Track B observed. The adopted scope reads every
/// recorded check the same way: the named pause, never the
/// `waiting|reconciliation` park.
#[test]
fn a_failed_invariant_check_pauses_the_adopted_lane() {
    let root = tmp_root("ic-adopted-fail");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, head) = git_source(&root);
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-adopt-fail"),
        display_number: Some(5),
    };
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "ic-adopted-fail".into(),
            body: CommandBody::Adopt {
                intent: "converge the adopted change".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
                invariant_set: None,
                binding: Box::new(AdoptBinding {
                    change: change.clone(),
                    source_branch: "feat/adopted".into(),
                    target_branch: "main".into(),
                    head: CommitRevision::new(repo(), head.clone()).unwrap(),
                    base: CommitRevision::new(repo(), base).unwrap(),
                }),
            },
        },
        NOW,
    )
    .unwrap();
    let (w, e1) = match d {
        CommandDecision::Accepted {
            work_id: Some(work_id),
            effect: CommandEffect::WorkCreated { execution_id },
            ..
        } => (work_id, execution_id),
        other => panic!("adopt rejected: {other:?}"),
    };
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        v2_argv("clean-exit", &["--report-mode", "failed"]),
    );
    // The check snapshot pins its evidence to the produced (adopted)
    // commit and clones it from the durable handoff repository — the
    // same object store `publish_predecessor` seeds for a produced
    // lane.
    publish_predecessor(&layout(&root), &src, "adopted/artifact.json", &head);
    let rid = format!("{}:inv:1", e1.0);
    insert_request(
        &store,
        &w,
        &e1,
        &rid,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    // InvariantCheck snapshots the producing workspace — the dir must
    // exist even though this adopted Execution never launched a writer.
    std::fs::create_dir_all(sup.workspace_of(&w)).unwrap();
    // Adopt leaves the Execution `Queued`; the dispatch gate only
    // launches for `Ready`. The terminal `Exited` fact then re-drives
    // `Ready → waiting|reconciliation` exactly as on the real lane.
    store
        .transact(|tx| {
            let exec = tx.execution(&e1)?.expect("execution exists");
            let mut next = exec.clone();
            next.state = ExecutionState::Ready;
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: exec.state.clone(),
            })
        })
        .unwrap();
    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);
    for _ in 0..3 {
        sup.run_once(&store, NOW).unwrap();
    }

    let e = execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the adopted lane settles the failed check, not the park: {e:?}"
    );
    assert!(
        e.pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("internal_error")),
        "{:?}",
        e.pause_reason
    );
}

/// #653 D6 — an `unavailable` check report is settled non-positive
/// evidence: the lane answers with the bounded recheck (#456's class
/// shares this one mechanism) instead of counting `Done`+exit0 as
/// `checked` and parking on the missing Assessment.
#[test]
fn an_unavailable_invariant_check_rechecks_the_lane() {
    let rig = assess_rig(
        "ic-unavail",
        v2_argv("clean-exit", &["--report-mode", "unavailable"]),
        true,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    // Drain until the report's recheck mint leaves `waiting` — but no
    // further: the next pass would consume the minted request and the
    // unavailable fixture would spend the recheck bound.
    for _ in 0..10 {
        if execution(&rig.store, &rig.execution_id).state != ExecutionState::Waiting {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the unavailable check re-drives the lane: {e:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the lane bound"
    );
    assert!(
        assessment_facts(&rig.store, &rig.work_id)
            .iter()
            .all(|(complete, _)| !complete),
        "no completed Assessment is manufactured for an unavailable check"
    );
}

#[test]
fn a_code_review_with_findings_seals_occurrences_for_judgment() {
    let argv = v2_argv(
        "clean-exit",
        &[
            "--report-mode",
            "findings",
            "--findings",
            r#"[{"key":"f-1","summary":"off by one in the bound check","severity":"high","position":"handoff.rs:12"}]"#,
        ],
    );
    let rig = assess_rig("review-findings", argv, true);
    run_assessment_role(&rig, 1, InvocationRole::Review);

    let reviews = review_facts(&rig.store, &rig.work_id);
    assert_eq!(reviews.len(), 1, "{reviews:?}");
    assert_eq!(reviews[0].0, Completeness::Complete);
    assert_eq!(reviews[0].1, 1);

    // The fact sealed an immutable round whose occurrence carries the
    // supervisor-derived content digest a judgment/Fix origin binds.
    let rounds = sealed_rounds(&rig.store, &rig.work_id);
    assert_eq!(rounds.len(), 1, "{rounds:?}");
    let round = &rounds[0];
    assert_eq!(round.completeness, "complete");
    assert_eq!(round.target.head.object, rig.produced);
    let occurrences = rig.store.transact(|tx| tx.occurrences(&round.id)).unwrap();
    assert_eq!(occurrences.len(), 1);
    assert_eq!(occurrences[0].source_key, "f-1");
    assert_eq!(occurrences[0].severity.as_deref(), Some("high"));
    assert_eq!(
        occurrences[0].summary.as_deref(),
        Some("off by one in the bound check")
    );
    let digest = occurrences[0]
        .content_digest
        .clone()
        .expect("worker findings carry a content digest");
    assert_eq!(digest.len(), 64);
}

#[test]
fn a_clean_code_review_seals_a_zero_finding_round() {
    let rig = assess_rig("review-clean", v2_argv("clean-exit", &[]), true);
    run_assessment_role(&rig, 1, InvocationRole::Review);
    let reviews = review_facts(&rig.store, &rig.work_id);
    assert_eq!(reviews.len(), 1, "{reviews:?}");
    assert_eq!(reviews[0], (Completeness::Complete, 0));
    let rounds = sealed_rounds(&rig.store, &rig.work_id);
    assert_eq!(rounds.len(), 1);
    assert_eq!(rounds[0].completeness, "complete");
    assert!(
        rig.store
            .transact(|tx| tx.occurrences(&rounds[0].id))
            .unwrap()
            .is_empty()
    );
}

/// A finished Review report whose binding is pending still binds when
/// the pass deadline has already elapsed (#872): the tick deadline cut
/// e-2250's supervision passes before their end-of-pass bind, leaving
/// six done review invocations with zero rounds and zero publications.
/// Binding is bounded by nonterminal Executions' done assessment
/// Invocations and runs before the deadline-gated loops.
#[test]
fn a_review_report_binds_before_a_past_deadline_cuts_the_pass() {
    let rig = assess_rig("review-deadline-bind", v2_argv("clean-exit", &[]), true);
    let rid = format!("{}:inv:1", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );
    rig.sup.consume_requests(&rig.store, NOW).unwrap();

    // The accepted head moves before the report is collected, so the
    // retained report has nothing to bind yet.
    let moved = CommitRevision::new(repo(), rig.base.clone()).unwrap();
    open_change_target(&rig.store, &rig.work_id, &rig.change, &moved, "main");
    drive_to_done(&rig.sup, &rig.store, &rid);
    assert!(
        review_facts(&rig.store, &rig.work_id).is_empty(),
        "a moved head binds no review yet"
    );
    assert!(sealed_rounds(&rig.store, &rig.work_id).is_empty());

    // The target is accepted again while the done report still awaits
    // binding. A pass whose deadline is already spent reports the cut
    // but still binds the pending evidence before any gated loop runs.
    open_change_target(&rig.store, &rig.work_id, &rig.change, &rig.head, "main");
    let cut = rig
        .sup
        .run_once_scoped(&rig.store, NOW, None, &mut || NOW, Some(NOW))
        .unwrap();
    assert!(cut, "the pass reports the deadline stopped it");
    assert_eq!(
        review_facts(&rig.store, &rig.work_id),
        vec![(Completeness::Complete, 0)],
        "the pending review binds despite the deadline cut"
    );
    assert_eq!(
        sealed_rounds(&rig.store, &rig.work_id).len(),
        1,
        "the bound complete review seals its round"
    );
}

/// A corrupt retained assessment report makes assessment binding fail,
/// but that fault must not abort the supervisor pass before the
/// protective supervision loops run (#872): a writerless stopping
/// Execution still settles to its terminal outcome, and the bind error
/// is reported after the pass.
#[test]
fn an_assessment_bind_fault_never_skips_protective_supervision() {
    let rig = assess_rig("review-bind-fault", v2_argv("clean-exit", &[]), true);
    let rid = format!("{}:inv:1", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    let moved = CommitRevision::new(repo(), rig.base.clone()).unwrap();
    open_change_target(&rig.store, &rig.work_id, &rig.change, &moved, "main");
    drive_to_done(&rig.sup, &rig.store, &rid);

    let body_id = report_facts(&rig.store, &rig.execution_id)
        .into_iter()
        .find_map(|fact| match fact {
            ObservationFact::WorkerReport {
                request_id,
                report: Some(report),
                ..
            } if request_id == rid => Some(report.body_id),
            _ => None,
        })
        .expect("the done review report is retained");
    let body_path = rig.state_root.join("bodies").join(&body_id);
    assert!(
        body_path.is_file(),
        "the CAS body exists before corruption: {}",
        body_path.display()
    );
    std::fs::write(&body_path, b"{corrupt").unwrap();

    // A second Work's writerless stopping Execution is protective work
    // drive_stops must settle in the same pass.
    let decision = handle_command(
        &rig.store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "k-bind-fault-stop".into(),
            body: CommandBody::Submit {
                intent: "stop".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
            },
        },
        NOW,
    )
    .unwrap();
    let stop_eid = match decision {
        CommandDecision::Accepted {
            effect: CommandEffect::WorkCreated { execution_id },
            ..
        } => execution_id,
        other => panic!("submit must succeed: {other:?}"),
    };
    let parked = execution(&rig.store, &stop_eid);
    let from = parked.state.clone();
    let mut parked = parked;
    parked.state = ExecutionState::Stopping;
    parked.desired_action = Some(DesiredAction::Fail);
    parked.stop_cause = Some("automatic_time_exhausted".into());
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::UpdateExecution {
                execution: parked,
                expected_state: from,
            })
        })
        .unwrap();

    let error = rig
        .sup
        .run_once_scoped(&rig.store, NOW, None, &mut || NOW, None)
        .expect_err("the bind fault is still reported");
    assert!(
        error.to_string().contains("resolve worker report body"),
        "the assessment-bind fault is surfaced: {error}"
    );
    let stopped = execution(&rig.store, &stop_eid);
    assert_eq!(
        stopped.state,
        ExecutionState::Failed,
        "protective stop supervision still ran despite the bind fault"
    );
    assert_eq!(
        stopped.terminal_code.as_deref(),
        Some("automatic_time_exhausted")
    );
}

/// An assessment-bind fault that appears only before the end-of-pass
/// bind (early bind still sees the valid report) must still not abort
/// the pass before recovery supervision runs (#872). The clock hook
/// corrupts the retained report after the early bind, so only the late
/// bind faults; the waiting ArtifactRecovery Execution still charges
/// its bounded attempt and the bind error is returned after the pass.
#[test]
fn a_late_assessment_bind_fault_never_skips_recovery_supervision() {
    let rig = assess_rig("review-late-bind-fault", v2_argv("clean-exit", &[]), true);
    let rid = format!("{}:inv:1", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    let moved = CommitRevision::new(repo(), rig.base.clone()).unwrap();
    open_change_target(&rig.store, &rig.work_id, &rig.change, &moved, "main");
    drive_to_done(&rig.sup, &rig.store, &rid);

    let body_id = report_facts(&rig.store, &rig.execution_id)
        .into_iter()
        .find_map(|fact| match fact {
            ObservationFact::WorkerReport {
                request_id,
                report: Some(report),
                ..
            } if request_id == rid => Some(report.body_id),
            _ => None,
        })
        .expect("the done review report is retained");
    let body_path = rig.state_root.join("bodies").join(&body_id);
    assert!(body_path.is_file(), "the CAS body exists before corruption");

    // A second Work's Execution waiting on bounded artifact recovery is
    // recovery work run_recovery_scoped must service in the same pass.
    let decision = handle_command(
        &rig.store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "k-late-bind-fault-recovery".into(),
            body: CommandBody::Submit {
                intent: "recover".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
            },
        },
        NOW,
    )
    .unwrap();
    let recovery_eid = match decision {
        CommandDecision::Accepted {
            effect: CommandEffect::WorkCreated { execution_id },
            ..
        } => execution_id,
        other => panic!("submit must succeed: {other:?}"),
    };
    let parked = execution(&rig.store, &recovery_eid);
    let from = parked.state.clone();
    let mut parked = parked;
    parked.state = ExecutionState::Waiting;
    parked.waiting_reason = Some(WaitingReason::ArtifactRecovery);
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::UpdateExecution {
                execution: parked,
                expected_state: from,
            })
        })
        .unwrap();

    // The clock is first consulted after the early bind has passed over
    // the still-valid report, so the corruption lands before the
    // end-of-pass bind only.
    let mut corrupt_once = Some(body_path);
    let mut clock = || {
        if let Some(path) = corrupt_once.take() {
            std::fs::write(&path, b"{corrupt").unwrap();
        }
        NOW
    };
    let error = rig
        .sup
        .run_once_scoped(&rig.store, NOW, None, &mut clock, Some(NOW + 100))
        .expect_err("the late bind fault is still reported");
    assert!(
        error.to_string().contains("resolve worker report body"),
        "the assessment-bind fault is surfaced: {error}"
    );
    let recovered = execution(&rig.store, &recovery_eid);
    assert_eq!(
        recovered.recovery_attempts_used, 1,
        "recovery supervision still ran after the late bind fault"
    );
    assert_eq!(recovered.state, ExecutionState::Waiting);
}

/// A Negative review report that names no findings — `checks_failed`
/// or `invariant_violated` — records partial evidence under its own
/// reason code and never seals a clean round, so a report that
/// explicitly failed can never authorize completion. A negative
/// report carrying findings still seals them as occurrences: the
/// lane then stands on the judgment path, never the report's claim.
#[test]
fn a_negative_review_report_is_partial_and_never_seals_a_round() {
    // `checks_failed` is the writer-role negative vocabulary — a
    // Review worker reporting it claims checks failed, not that a
    // review ran. It must never seal a complete zero-occurrence
    // round that satisfies the review gate.
    let rig = assess_rig(
        "review-negative",
        v2_argv("clean-exit", &["--report-mode", "negative"]),
        true,
    );
    run_assessment_role(&rig, 1, InvocationRole::Review);
    let reviews = review_facts(&rig.store, &rig.work_id);
    assert_eq!(reviews.len(), 1, "{reviews:?}");
    assert!(
        matches!(&reviews[0].0, Completeness::Partial { reason } if reason == "checks_failed"),
        "a non-review negative is partial, never complete: {:?}",
        reviews[0].0
    );
    assert_eq!(reviews[0].1, 0);
    assert!(
        sealed_rounds(&rig.store, &rig.work_id).is_empty(),
        "a negative report never seals a round"
    );
}

#[test]
fn a_review_with_malformed_findings_records_partial_and_never_seals() {
    let argv = v2_argv(
        "clean-exit",
        &[
            "--report-mode",
            "findings",
            // `summary` missing — outside the closed member grammar.
            "--findings",
            r#"[{"key":"f-1"},{"key":"f-2","summary":"ok"}]"#,
        ],
    );
    let rig = assess_rig("review-partial", argv, true);
    run_assessment_role(&rig, 1, InvocationRole::Review);
    let reviews = review_facts(&rig.store, &rig.work_id);
    assert_eq!(reviews.len(), 1, "{reviews:?}");
    assert!(
        matches!(reviews[0].0, Completeness::Partial { .. }),
        "malformed members degrade to partial: {:?}",
        reviews[0].0
    );
    assert!(
        sealed_rounds(&rig.store, &rig.work_id).is_empty(),
        "a partial review never seals a round"
    );
}

#[test]
fn a_review_reported_unavailable_records_unavailable_never_seals() {
    let rig = assess_rig(
        "review-unavailable",
        v2_argv("clean-exit", &["--report-mode", "unavailable"]),
        true,
    );
    run_assessment_role(&rig, 1, InvocationRole::Review);
    let reviews = review_facts(&rig.store, &rig.work_id);
    assert_eq!(reviews.len(), 1, "{reviews:?}");
    assert!(
        matches!(reviews[0].0, Completeness::Unavailable { .. }),
        "{:?}",
        reviews[0].0
    );
    assert!(sealed_rounds(&rig.store, &rig.work_id).is_empty());
}

#[test]
fn a_review_for_a_moved_head_emits_no_gate_fact() {
    let rig = assess_rig("review-stale", v2_argv("clean-exit", &[]), true);
    // Dispatch binds the target current *now*; the head moves before
    // the report binds — the review covers a superseded target.
    let rid = format!("{}:inv:1", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    let moved = CommitRevision::new(repo(), rig.base.clone()).unwrap();
    open_change_target(&rig.store, &rig.work_id, &rig.change, &moved, "main");
    drive_to_done(&rig.sup, &rig.store, &rid);
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    assert!(
        review_facts(&rig.store, &rig.work_id).is_empty(),
        "a stale-head review binds no gate fact"
    );
    assert!(sealed_rounds(&rig.store, &rig.work_id).is_empty());
}

/// A Negative report claiming failure while every member verifies
/// `conforms` is a contradictory claim — #660 batch A classifies it
/// `invalid` at ingestion (the members verified less than the status
/// claims, so neither is certifiable). It binds no Assessment fact;
/// the retained report body stays the diagnostic record.
#[test]
fn a_negative_invariant_report_is_never_a_complete_assessment() {
    let argv = v2_argv(
        "clean-exit",
        &[
            "--report-mode",
            "violated",
            "--invariant-items",
            IC_CONFORMS,
        ],
    );
    let rig = assess_rig("ic-negative", argv, true);
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let reports = report_facts(&rig.store, &rig.execution_id);
    let ObservationFact::WorkerReport { classification, .. } = the_report_fact(&reports) else {
        unreachable!()
    };
    let ReportClassification::Invalid { reasons } = classification else {
        panic!("a self-contradicting report is invalid, got {classification:?}")
    };
    assert!(
        reasons
            .iter()
            .any(|r| r.starts_with("report.contradictory")),
        "contradictory reason recorded: {reasons:?}"
    );
    assert!(
        assessment_facts(&rig.store, &rig.work_id).is_empty(),
        "a contradictory report binds no assessment fact"
    );
}

/// A Negative review report whose reason is not `findings_reported`
/// but which still carries findings seals those members for the
/// judgment path — the reason code describes the report's claim, not
/// the member set's disposition. Silently dropping the members would
/// lose real findings a judgment must answer.
#[test]
fn a_negative_review_report_with_findings_seals_them_as_occurrences() {
    let argv = v2_argv(
        "clean-exit",
        &[
            "--report-mode",
            "negative",
            "--findings",
            r#"[{"key":"f-1","summary":"dropped bound check","severity":"high"}]"#,
        ],
    );
    let rig = assess_rig("review-negative-findings", argv, true);
    run_assessment_role(&rig, 1, InvocationRole::Review);
    let reviews = review_facts(&rig.store, &rig.work_id);
    assert_eq!(reviews.len(), 1, "{reviews:?}");
    assert_eq!(reviews[0].0, Completeness::Complete, "{:?}", reviews[0].0);
    assert_eq!(reviews[0].1, 1, "the member seals as an occurrence");
    let rounds = sealed_rounds(&rig.store, &rig.work_id);
    assert_eq!(rounds.len(), 1, "{rounds:?}");
    let occurrences = rig
        .store
        .transact(|tx| tx.occurrences(&rounds[0].id))
        .unwrap();
    assert_eq!(occurrences.len(), 1);
    assert_eq!(occurrences[0].source_key, "f-1");
}

/// A review whose report carries more members than the ceiling never
/// reaches the gate binder: ingestion classifies the envelope
/// `invalid(report.oversize)`, so no `Review` fact and no occurrence is
/// recorded for a verdict that exceeded the declared fan-out bound.
#[test]
fn a_review_over_the_member_cap_is_invalid_and_binds_no_review() {
    let flood = serde_json::Value::Array(
        (0..=MAX_REPORT_MEMBERS)
            .map(|i| serde_json::json!({"key": format!("f-{i}"), "summary": "s"}))
            .collect(),
    )
    .to_string();
    // A success report carrying more members than the cap is invalid
    // evidence at ingestion; the gate binder emits nothing from it.
    let argv = v2_argv("clean-exit", &["--findings", &flood]);
    let rig = assess_rig("review-flood", argv, true);
    run_assessment_role(&rig, 1, InvocationRole::Review);
    assert!(
        review_facts(&rig.store, &rig.work_id).is_empty(),
        "an over-cap verdict binds no Review fact"
    );
    assert!(sealed_rounds(&rig.store, &rig.work_id).is_empty());
    let facts = report_facts(&rig.store, &rig.execution_id);
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport { classification, .. } = fact else {
        unreachable!()
    };
    assert_eq!(
        *classification,
        ReportClassification::Invalid {
            reasons: vec!["report.oversize".into()]
        }
    );
}

/// Record a target-branch revision observation — the axis
/// `DiffTarget.target_revision` tracks so a target-branch-only move
/// changes the diff target.
fn observe_branch_state(store: &SqliteStore, work_id: &WorkId, revision: &CommitRevision) {
    let cfg = config();
    handle_observation(
        store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::BranchState {
                repository: cfg.host.repository.clone(),
                branch: "main".into(),
                state: BranchState::At {
                    revision: revision.clone(),
                },
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// The review binds the exact dispatch-time target — including the
/// target-branch revision: a target-branch-only move supersedes it
/// just as a head move does, and the retained report seals no round
/// for a target it never examined.
#[test]
fn a_review_binds_only_to_the_dispatch_time_target_revision() {
    let rev_a = CommitRevision::new(repo(), "a".repeat(40)).unwrap();
    let rev_b = CommitRevision::new(repo(), "b".repeat(40)).unwrap();

    // Control: the dispatch-time revision still holds at bind time.
    let rig = assess_rig("review-rev-stable", v2_argv("clean-exit", &[]), true);
    observe_branch_state(&rig.store, &rig.work_id, &rev_a);
    run_assessment_role(&rig, 1, InvocationRole::Review);
    assert_eq!(
        review_facts(&rig.store, &rig.work_id),
        vec![(Completeness::Complete, 0)]
    );
    assert_eq!(sealed_rounds(&rig.store, &rig.work_id).len(), 1);

    // Same change and head, a new target-branch revision: the report
    // binds nothing.
    let rig = assess_rig("review-rev-moved", v2_argv("clean-exit", &[]), true);
    observe_branch_state(&rig.store, &rig.work_id, &rev_a);
    let rid = format!("{}:inv:1", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::Review,
        serde_json::json!({"required_artifacts": []}),
    );
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    observe_branch_state(&rig.store, &rig.work_id, &rev_b);
    drive_to_done(&rig.sup, &rig.store, &rid);
    assert!(
        review_facts(&rig.store, &rig.work_id).is_empty(),
        "the retained report for the superseded target binds no review fact"
    );
    assert!(
        sealed_rounds(&rig.store, &rig.work_id).is_empty(),
        "the retained report for the superseded target seals no round"
    );
    // #893: the stale result leaves an unowned current-target obligation,
    // so the drive reassesses with a fresh Review bound to r_b and seals
    // exactly one round for that current target; the superseded r_a
    // report still never seals a round.
    // Drive a fixed number of passes so a duplicate mint after the first
    // seal is still detected instead of breaking out early.
    for _ in 0..5 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let rounds = sealed_rounds(&rig.store, &rig.work_id);
    assert_eq!(
        rounds.len(),
        1,
        "the fresh reassessment seals exactly one round: {rounds:?}"
    );
    assert_eq!(
        rounds[0]
            .target
            .target_revision
            .as_ref()
            .map(|r| r.object.as_str()),
        Some(rev_b.object.as_str()),
        "the reassessed round binds the current r_b target, never r_a"
    );
    assert_eq!(
        review_facts(&rig.store, &rig.work_id),
        vec![(Completeness::Complete, 0)],
        "the fresh reassessment emits one complete Review fact for r_b"
    );
    let review_targets: Vec<workloop_core::identity::DiffTarget> = rig
        .store
        .transact(|tx| tx.observations_for_work(&rig.work_id))
        .unwrap()
        .into_iter()
        .filter_map(|o| match o.fact {
            ObservationFact::Review { target, .. } => Some(target),
            _ => None,
        })
        .collect();
    assert_eq!(review_targets.len(), 1, "{review_targets:?}");
    assert_eq!(
        review_targets[0]
            .target_revision
            .as_ref()
            .map(|r| r.object.as_str()),
        Some(rev_b.object.as_str()),
        "the review evidence names the current r_b target: {review_targets:?}"
    );
}

/// Drive the real human-judgment path over the newest sealed round:
/// `JudgeFindings` with one decision per occurrence (in sealed
/// order), then `ReleaseJudgment` — leaving the Execution `queued`
/// for the next admission exactly as an operator release does.
fn judge_and_release(rig: &AssessRig, choices: &[FindingChoice]) {
    // Undecided findings pause gracefully: `Stopping` drains to
    // `Paused` on the stop sweep, and only `Paused` releases.
    for _ in 0..100 {
        let state = rig
            .store
            .transact(|tx| tx.execution(&rig.execution_id))
            .unwrap()
            .unwrap()
            .state;
        if state == ExecutionState::Paused {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
        std::thread::sleep(Duration::from_millis(20));
    }
    let state = rig
        .store
        .transact(|tx| tx.execution(&rig.execution_id))
        .unwrap()
        .unwrap()
        .state;
    assert_eq!(state, ExecutionState::Paused, "findings pause for judgment");

    let (version, head, occurrences) = rig
        .store
        .transact(|tx| {
            let work = tx.work(&rig.work_id)?.unwrap();
            let round = tx.latest_round(&rig.work_id)?.unwrap();
            let occurrences = tx.occurrences(&round.id)?;
            Ok::<_, StoreError>((work.version, round.target.head, occurrences))
        })
        .unwrap();
    assert_eq!(
        occurrences.len(),
        choices.len(),
        "one decision per occurrence"
    );
    let d = handle_command(
        &rig.store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "judge-1".into(),
            body: CommandBody::JudgeFindings {
                work_id: rig.work_id.clone(),
                expected_work_version: version,
                expected_head: head,
                decisions: occurrences
                    .iter()
                    .zip(choices.iter())
                    .map(|(occ, choice)| FindingDecision {
                        occurrence_id: occ.id.clone(),
                        // `dismiss`/`accept` dispositions must record
                        // their rationale verbatim.
                        rationale: matches!(choice, FindingChoice::Accept | FindingChoice::Dismiss)
                            .then(|| "operator reviewed the claim".to_string()),
                        choice: choice.clone(),
                    })
                    .collect(),
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");

    let version = rig
        .store
        .transact(|tx| tx.work(&rig.work_id).map(|w| w.unwrap().version))
        .unwrap();
    let head = rig
        .store
        .transact(|tx| {
            tx.latest_round(&rig.work_id)
                .map(|r| r.unwrap().target.head)
        })
        .unwrap();
    let d = handle_command(
        &rig.store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "release-1".into(),
            body: CommandBody::ReleaseJudgment {
                work_id: rig.work_id.clone(),
                expected_work_version: version,
                expected_head: head,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
}

/// The request id `admit_queued*` just created for the Execution.
fn admitted_request_id(rig: &AssessRig) -> String {
    rig.store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.execution_id == rig.execution_id)
        .expect("admission left a pending request")
        .request_id
}

#[test]
fn same_head_finding_growth_seals_a_new_round() {
    // `--findings-file` is read at report time, so two sequential
    // review Invocations under one argv can carry different claims.
    let root = tmp_root("review-growth");
    let findings_path = root.join("findings.json");
    std::fs::write(&findings_path, r#"[{"key":"f-1","summary":"first"}]"#).unwrap();
    let argv = v2_argv(
        "clean-exit",
        &[
            "--report-mode",
            "findings",
            "--findings-file",
            findings_path.to_str().unwrap(),
        ],
    );
    let rig = assess_rig("review-growth", argv, true);
    run_assessment_role(&rig, 1, InvocationRole::Review);
    let first = sealed_rounds(&rig.store, &rig.work_id);
    assert_eq!(first.len(), 1);
    // Undecided findings on the current target stop the Execution
    // for human judgment — the gate the second review must pass
    // through, not around. The pause is level-triggered: the lane's
    // minted check may spend one bounded attempt ahead of it, so
    // drain passes until the Execution comes back to `waiting` and
    // the sealed round holds it there.
    std::fs::create_dir_all(rig.sup.workspace_of(&rig.work_id)).unwrap();
    let mut state = rig
        .store
        .transact(|tx| tx.execution(&rig.execution_id))
        .unwrap()
        .unwrap()
        .state;
    for _ in 0..10 {
        if matches!(state, ExecutionState::Stopping | ExecutionState::Paused) {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
        state = rig
            .store
            .transact(|tx| tx.execution(&rig.execution_id))
            .unwrap()
            .unwrap()
            .state;
    }
    assert!(
        matches!(state, ExecutionState::Stopping | ExecutionState::Paused),
        "findings stop the Execution for judgment, got {state:?}"
    );

    // Same head, more findings: the operator accepts round 1's
    // finding, releases the judgment gate, and Core admits another
    // review — the occurrence set differs, so the seal records a NEW
    // round, never a silent overwrite of the judged one.
    judge_and_release(&rig, &[FindingChoice::Accept]);
    rig.store
        .transact(|tx| {
            admit_queued_role(
                tx,
                &config(),
                &rig.execution_id,
                InvocationRole::Review,
                NOW,
            )
        })
        .unwrap();
    std::fs::write(
        &findings_path,
        r#"[{"key":"f-1","summary":"first"},{"key":"f-2","summary":"second"}]"#,
    )
    .unwrap();
    let rid2 = admitted_request_id(&rig);
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    drive_to_done(&rig.sup, &rig.store, &rid2);

    let rounds = sealed_rounds(&rig.store, &rig.work_id);
    assert_eq!(rounds.len(), 2, "{rounds:?}");
    let latest = rounds
        .iter()
        .max_by_key(|r| r.generation)
        .expect("a latest round");
    assert_eq!(latest.generation, 1);
    assert_ne!(
        latest.set_digest, first[0].set_digest,
        "different occurrence sets seal different rounds"
    );
    assert_eq!(
        rig.store
            .transact(|tx| tx.occurrences(&latest.id))
            .unwrap()
            .len(),
        2
    );
    // Both review facts bind the same accepted target.
    assert_eq!(review_facts(&rig.store, &rig.work_id).len(), 2);
}

#[test]
fn sealed_findings_feed_the_bounded_fix_origin() {
    let argv = v2_argv(
        "clean-exit",
        &[
            "--report-mode",
            "findings",
            "--findings",
            r#"[{"key":"f-1","summary":"off by one","severity":"high"}]"#,
        ],
    );
    let rig = assess_rig("review-fix", argv, true);
    run_assessment_role(&rig, 1, InvocationRole::Review);
    let round = sealed_rounds(&rig.store, &rig.work_id)
        .into_iter()
        .next()
        .expect("findings sealed a round");
    let occurrences = rig.store.transact(|tx| tx.occurrences(&round.id)).unwrap();
    assert_eq!(occurrences.len(), 1);

    // The real human path: the operator judges the finding for repair,
    // releases the gate, and admission routes the bounded Fix request.
    judge_and_release(&rig, &[FindingChoice::Fix]);
    let admitted = rig
        .store
        .transact(|tx| admit_queued(tx, &config(), &rig.execution_id, NOW))
        .unwrap();
    assert!(admitted.is_some(), "fix disposition admits a Fix request");
    let rid2 = admitted_request_id(&rig);
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    let wire = WorkerRequestV2::parse(&request_body(&rig.store, &rid2).canonical_body).unwrap();
    let TaskBody::Fix { origin, .. } = &wire.task else {
        panic!("expected fix task: {:?}", wire.task)
    };
    let FixOrigin::Review {
        round: bound_round,
        judgment,
        findings,
        ..
    } = origin.as_ref()
    else {
        panic!("expected review origin: {origin:?}")
    };
    let recorded = rig
        .store
        .transact(|tx| tx.judgment_for_round(&round.id))
        .unwrap()
        .expect("the judgment is durable");
    assert_eq!(bound_round, &round.id);
    assert_eq!(judgment.as_str(), recorded.id.as_str());
    assert_eq!(findings.len(), 1);
    assert_eq!(findings[0].occurrence, occurrences[0].id);
    assert_eq!(
        findings[0].digest,
        occurrences[0].content_digest.clone().unwrap(),
        "the Fix origin binds the worker-derived occurrence digest"
    );
}

#[test]
fn assessment_facts_bind_identically_with_lanes_disabled() {
    // Lane policy lives in the completion gate, not the binder: with
    // both lanes off the spec records it, and the same durable report
    // still binds the same evidence — the gate alone decides whether
    // the lane requires it.
    let mut cfg = stamped_cfg(&["no-todo".into(), "tests-pass".into()]);
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let rig = assess_rig_cfg("lanes-off", ic_argv(IC_CONFORMS), true, &cfg);
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert_eq!(facts.len(), 1, "{facts:?}");
    assert!(facts[0].0);
    let spec = rig
        .store
        .transact(|tx| {
            let work = tx.work(&rig.work_id)?.unwrap();
            tx.spec(&rig.work_id, Some(work.approved_spec))
        })
        .unwrap()
        .unwrap();
    assert!(!spec.payload.lanes.invariant_check);
    assert!(!spec.payload.lanes.code_review);
}

/// A supervisor that dies after spawn but before report collection
/// still collects the exited writer's report exactly once: the
/// restarted supervisor reconciles the recorded identity, proves the
/// tree stopped, and ingests the same durable report — never a
/// second writer, never a duplicate fact.
#[test]
fn a_restart_before_report_collection_ingests_the_same_report_once() {
    let root = tmp_root("report-restart");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-report-restart", vec![]);
    // `hang` writes report.json/runtime.log then loops forever: the
    // out dir is complete on disk while the writer still lives.
    let argv = v2_argv("hang", &[]);
    let sup = supervisor_v2_argv(&root, &state_root, &src, argv.clone());
    sup.consume_requests(&store, NOW).unwrap();
    sup.run_once(&store, NOW).unwrap();
    wait_for(
        || invocation_for(&store, &rid).is_some_and(|i| i.process_identity.is_some()),
        "writer launched",
    );
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");

    // The crash: the writer keeps running under the recorded identity
    // while a fresh supervisor takes over the same store and roots.
    drop(sup);
    let restarted = supervisor_v2_argv(&root, &state_root, &src, argv);
    assert!(
        report_facts(&store, &e).is_empty(),
        "no report evidence before the tree proves stopped"
    );

    let version = store.transact(|tx| tx.work(&w)).unwrap().unwrap().version;
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "v2-report-restart-cancel".into(),
            body: CommandBody::Cancel {
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    for _ in 0..60 {
        restarted.run_once(&store, NOW).unwrap();
        if !execution_invocation(&store, &e, &invocation.id)
            .state
            .is_unresolved_writer()
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        !execution_invocation(&store, &e, &invocation.id)
            .state
            .is_unresolved_writer(),
        "the restarted supervisor resolved the same writer"
    );
    let facts = report_facts(&store, &e);
    let fact = the_report_fact(&facts);
    let ObservationFact::WorkerReport { classification, .. } = fact else {
        unreachable!()
    };
    assert_eq!(
        *classification,
        ReportClassification::Success,
        "the completed report is collected exactly once after restart"
    );
}

/// The stop path persists its intent and descendant snapshot before
/// the first signal; a supervisor that dies inside that window leaves
/// the durable intent behind, and the restarted supervisor resumes
/// signaling and inspection from it — never re-deriving the tree,
/// never spawning a writer.
#[test]
fn a_durable_stop_intent_resumes_the_stop_after_a_supervisor_restart() {
    let root = tmp_root("stop-restart");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-stop-restart", vec![]);
    let argv = v2_argv("hang", &[]);
    let sup = supervisor_v2_argv(&root, &state_root, &src, argv.clone());
    sup.consume_requests(&store, NOW).unwrap();
    sup.run_once(&store, NOW).unwrap();
    wait_for(
        || invocation_for(&store, &rid).is_some_and(|i| i.process_identity.is_some()),
        "writer launched",
    );
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    let leader = invocation
        .process_identity
        .clone()
        .expect("the writer identity is recorded");

    // Cancel, then crash inside the stop window: the intent — with
    // the descendant snapshot — is durable but no signal was sent.
    let version = store.transact(|tx| tx.work(&w)).unwrap().unwrap().version;
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "v2-stop-restart-cancel".into(),
            body: CommandBody::Cancel {
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    let record = sup
        .record_stop_intent(&store, &invocation, &leader)
        .unwrap();
    assert!(
        matches!(record, StopRecord::Recorded(_)),
        "the intent persisted before the crash: {record:?}"
    );
    drop(sup);

    // The restarted supervisor holds no memory of the stop; the stop
    // pass must resume signaling and inspection from the durable
    // intent alone — never re-deriving the tree, never spawning.
    let restarted = supervisor_v2_argv(&root, &state_root, &src, argv);
    for _ in 0..60 {
        restarted.run_once(&store, NOW).unwrap();
        if execution(&store, &e).state == ExecutionState::Cancelled {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        execution(&store, &e).state,
        ExecutionState::Cancelled,
        "the durable intent carried the stop across the restart"
    );
}

/// A terminally failed Execution keeps its cumulative Work-wide
/// accounting: charged usage, a retry into a successor Execution,
/// and a fresh real worker dispatch preserve every counter — nothing
/// is refunded by the succession — while the failed Execution keeps
/// surfacing actionable Attention and its collected evidence.
#[test]
fn a_retry_launches_a_successor_execution_without_refunding_cumulative_usage() {
    let root = tmp_root("retry-successor");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-retry-successor", vec![]);
    // `exit-no-artifact` exits cleanly without producing the required
    // artifact: bounded recovery exhausts and the Execution fails.
    let sup = supervisor_v2(&root, &state_root, &src, "exit-no-artifact", true);
    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);
    for _ in 0..40 {
        sup.run_once(&store, NOW).unwrap();
        sweep(&store, &config(), NOW).unwrap();
        if execution(&store, &e).state == ExecutionState::Failed {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        execution(&store, &e).state,
        ExecutionState::Failed,
        "bounded artifact recovery exhausted"
    );

    // The failure surfaces actionable Attention for the operator.
    let attention = store
        .transact(|tx| workloop_core::projection::attention(tx, Some(&w), NOW + 60))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = attention else {
        panic!("attention query found nothing")
    };
    assert!(
        value.iter().any(|a| a.reason == "confirmed_failure"),
        "the failed Execution surfaces confirmed_failure: {value:?}"
    );

    // Charge the cumulative counters the way spent transport retries
    // and fix dispatches would have.
    store
        .transact(|tx| {
            let mut usage = tx.work_usage(&w)?.unwrap();
            usage.transport_retries_used = 2;
            usage.fix_invocations_used = 1;
            usage.equivalent_failure_streak = 1;
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();

    // Retry: the successor Execution is a new row on the same Work.
    let version = store.transact(|tx| tx.work(&w)).unwrap().unwrap().version;
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "v2-retry-successor-1".into(),
            body: CommandBody::Retry {
                work_id: w.clone(),
                expected_work_version: version,
                expected_execution_id: e.clone(),
            },
        },
        NOW,
    )
    .unwrap();
    let e2 = match d {
        CommandDecision::Accepted { effect, .. } => match effect {
            CommandEffect::ExecutionCreated { execution_id } => execution_id,
            other => panic!("unexpected retry effect {other:?}"),
        },
        other => panic!("retry rejected: {other:?}"),
    };
    assert_ne!(e2, e, "the successor is a distinct Execution");
    assert_eq!(
        execution(&store, &e2).ordinal,
        execution(&store, &e).ordinal + 1,
        "the successor advances the Execution ordinal"
    );

    // The successor admits and dispatches a fresh real worker; its
    // durable request identity is new, never a replay of the failed
    // one's.
    let admitted = store
        .transact(|tx| admit_queued(tx, &config(), &e2, NOW))
        .unwrap();
    assert!(admitted.is_some(), "the successor admits");
    sup.consume_requests(&store, NOW).unwrap();
    sup.run_once(&store, NOW).unwrap();
    for _ in 0..200 {
        if store
            .transact(|tx| tx.invocations_for_execution(&e2))
            .unwrap()
            .iter()
            .any(|i| i.process_identity.is_some())
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let successor_invocations = store
        .transact(|tx| tx.invocations_for_execution(&e2))
        .unwrap();
    assert_eq!(successor_invocations.len(), 1);
    assert!(
        successor_invocations[0].process_identity.is_some(),
        "the successor's writer launched"
    );
    assert_ne!(
        successor_invocations[0].request_id, rid,
        "a fresh durable request identity"
    );

    // Cumulative Work-wide usage survived the succession untouched.
    let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
    assert_eq!(usage.transport_retries_used, 2, "no refund");
    assert_eq!(usage.fix_invocations_used, 1, "no refund");
    assert_eq!(usage.equivalent_failure_streak, 1, "no refund");
    assert_eq!(
        usage.first_dispatch_unix_seconds,
        Some(NOW),
        "the budget anchor is never re-armed"
    );
    // The failed Execution's collected report evidence is retained.
    assert_eq!(report_facts(&store, &e).len(), 1);
}

/// A manifest a previous round left at the workspace root is stale
/// output, never this Invocation's evidence: bound to a different
/// request and invocation it reads exactly like a file that was never
/// written — recovery may find and promote it, but it is never
/// reported `Present`.
#[test]
fn a_stale_manifest_is_never_present_for_the_new_invocation() {
    let root = tmp_root("stale-manifest");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-stale-manifest", vec![]);
    // The writer exits with no artifact: the Execution waits on the
    // bounded recovery pass.
    let sup = supervisor_v2(&root, &state_root, &src, "exit-no-artifact", true);
    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);
    for _ in 0..40 {
        let exec = execution(&store, &e);
        if exec.state == ExecutionState::Waiting
            && exec.waiting_reason == Some(WaitingReason::ArtifactRecovery)
        {
            break;
        }
        sup.run_once(&store, NOW).unwrap();
        std::thread::sleep(Duration::from_millis(50));
    }
    let exec = execution(&store, &e);
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "bounded recovery entered: {exec:?}"
    );

    // A manifest bound to another request and invocation — the shape a
    // reused workspace carries over from the previous round — is found
    // at the root and promoted, but its binding is not this
    // Invocation's: it must never surface as `Present` evidence.
    let ws = sup.workspace_of(&w);
    std::fs::write(
        ws.join("artifact.json"),
        serde_json::json!({
            "format_version": "taisan.worker.artifact/1",
            "worker": "taisan-worker-claude",
            "request_id": "other-execution:inv:0",
            "invocation_id": "inv-foreign",
            "status": "success",
        })
        .to_string(),
    )
    .unwrap();
    sup.run_recovery(&store, NOW).unwrap();
    let present = store
        .transact(|tx| tx.observations_for_execution(&e))
        .unwrap()
        .iter()
        .any(|o| {
            matches!(
                &o.fact,
                ObservationFact::Artifact {
                    state: workloop_core::observation::ArtifactFact::Present { .. },
                    ..
                }
            )
        });
    assert!(
        !present,
        "a manifest bound to another invocation is stale, never Present"
    );
}

/// A tracked workspace-root `artifact.json` is repository content the
/// shim never rewrites. Under a v2 dispatch that slot must hold the
/// bound handoff manifest, so the declared required artifact is
/// unfulfillable by construction: the first finish fails the Execution
/// with a distinct collision code instead of entering — and eventually
/// exhausting — bounded artifact recovery.
#[test]
fn a_tracked_artifact_json_fails_unfulfillable_on_the_first_finish() {
    let root = tmp_root("tracked-artifact");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    // The source repository tracks the workspace-root manifest path, so
    // the prepared workspace inherits it as repository content.
    std::fs::write(src.join("artifact.json"), "repository content\n").unwrap();
    git(&src, &["add", "artifact.json"]);
    git(&src, &["commit", "-m", "track artifact.json"]);
    let (_w, e, rid) = admit(&store, "v2-tracked-artifact", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "exit-no-artifact", true);
    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);

    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Failed,
        "the first finish fails the request: {exec:?}"
    );
    assert_eq!(
        exec.terminal_code.as_deref(),
        Some("artifact_unfulfillable"),
        "the tracked collision is a distinct, diagnosable failure: {exec:?}"
    );
    assert_ne!(
        exec.waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "no ArtifactRecovery budget is burned: {exec:?}"
    );
    assert_eq!(
        exec.recovery_attempts_used, 0,
        "the collision never charges a recovery attempt"
    );
    let outcome = exec.outcome.as_ref().expect("failed terminal outcome");
    assert!(
        outcome
            .detail
            .as_deref()
            .is_some_and(|detail| detail.contains("tracked repository content")),
        "the failure keeps the collision reason for diagnosis: {outcome:?}"
    );
}

/// A tracked `artifact.json` whose worktree entry is *absent* is not
/// the collision — nothing at the slot proves different bytes, and
/// the worker-runtime artifact store may still hold this
/// invocation's bound manifest. The finish reports `missing`, the
/// Execution enters bounded recovery, and the recovery pass promotes
/// the store copy into the root and reports `Present`: an outcome
/// the fast-fail on absence would have made unreachable.
#[test]
fn an_absent_tracked_artifact_json_stays_on_the_recovery_path() {
    let root = tmp_root("tracked-artifact-absent");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    std::fs::write(src.join("artifact.json"), "repository content\n").unwrap();
    git(&src, &["add", "artifact.json"]);
    git(&src, &["commit", "-m", "track artifact.json"]);
    let (w, e, rid) = admit(&store, "v2-tracked-absent", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "exit-no-artifact", true);
    sup.consume_requests(&store, NOW).unwrap();

    // The workspace is prepared and the writer launched. The tracked
    // worktree entry disappears while the index still tracks it — a
    // deletion, not a foreign file — and the runtime's artifact store
    // holds this invocation's bound manifest.
    let ws = sup.workspace_of(&w);
    std::fs::remove_file(ws.join("artifact.json")).unwrap();
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    let store_dir = ws.join(".artifact-store");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(
        store_dir.join("artifact.json"),
        serde_json::json!({
            "format_version": "taisan.worker.artifact/1",
            "worker": "taisan-worker-claude",
            "request_id": rid,
            "invocation_id": invocation.id.0,
            "status": "success",
        })
        .to_string(),
    )
    .unwrap();
    drive_to_done(&sup, &store, &rid);

    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Waiting,
        "absent tracked slot enters bounded recovery, not fast-fail: {exec:?}"
    );
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "the finish reported `missing`, never `unfulfillable`: {exec:?}"
    );
    assert!(
        store
            .transact(|tx| tx.observations_for_execution(&e))
            .unwrap()
            .iter()
            .any(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::Artifact {
                        invocation_id,
                        state: workloop_core::observation::ArtifactFact::Present { .. },
                        ..
                    } if invocation_id == &invocation.id
                )
            }),
        "recovery promoted the bound store copy and reported Present"
    );
    assert!(
        !store
            .transact(|tx| tx.observations_for_execution(&e))
            .unwrap()
            .iter()
            .any(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::Artifact {
                        state: workloop_core::observation::ArtifactFact::Unfulfillable { .. },
                        ..
                    }
                )
            }),
        "no unfulfillable refusal was ever recorded"
    );
}

/// A store copy bound to another producer is never promoted onto a
/// tracked slot (#826): superseding nothing, writing it would only
/// manufacture debris the slot never held, so the pass leaves the
/// absent slot absent — the verdict stays recoverable `missing`, no
/// `ManifestDebris` or `Unfulfillable` fact is minted, and the
/// Execution keeps the bounded-recovery path for a bound copy that
/// may still appear on a later pass.
#[test]
fn a_foreign_store_copy_is_never_promoted_onto_a_tracked_slot() {
    let root = tmp_root("tracked-artifact-foreign");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    std::fs::write(src.join("artifact.json"), "repository content\n").unwrap();
    git(&src, &["add", "artifact.json"]);
    git(&src, &["commit", "-m", "track artifact.json"]);
    let (w, e, rid) = admit(&store, "v2-tracked-foreign", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "exit-no-artifact", true);
    sup.consume_requests(&store, NOW).unwrap();

    // The tracked worktree entry is absent while the index still
    // tracks it, and the runtime's artifact store holds a manifest
    // bound to a DIFFERENT producer — foreign to every local
    // Invocation, so the recovery pass promotes nothing and the slot
    // keeps its recoverable `missing` verdict.
    let ws = sup.workspace_of(&w);
    std::fs::remove_file(ws.join("artifact.json")).unwrap();
    let store_dir = ws.join(".artifact-store");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(
        store_dir.join("artifact.json"),
        serde_json::json!({
            "format_version": "taisan.worker.artifact/1",
            "worker": "taisan-worker-claude",
            "request_id": "other-execution:inv:0",
            "invocation_id": "inv-foreign",
            "status": "success",
        })
        .to_string(),
    )
    .unwrap();
    drive_to_done(&sup, &store, &rid);

    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Waiting,
        "debris is recoverable — the wait is bounded recovery, not a refusal: {exec:?}"
    );
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "the debris verdict keeps the recovery lane: {exec:?}"
    );
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert!(
        !ws.join("artifact.json").exists(),
        "a foreign store copy supersedes nothing — the slot stays absent"
    );
    assert!(
        !store
            .transact(|tx| tx.observations_for_execution(&e))
            .unwrap()
            .iter()
            .any(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::Artifact {
                        invocation_id,
                        state: workloop_core::observation::ArtifactFact::ManifestDebris { .. },
                        ..
                    } if invocation_id == &invocation.id
                )
            }),
        "no debris verdict is manufactured for a copy that was never promoted"
    );
    assert!(
        !store
            .transact(|tx| tx.observations_for_execution(&e))
            .unwrap()
            .iter()
            .any(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::Artifact {
                        state: workloop_core::observation::ArtifactFact::Unfulfillable { .. },
                        ..
                    }
                )
            }),
        "debris never records the structural refusal"
    );
}

/// A tracked `artifact.json` whose bytes are a manifest bound to
/// another producer is superseded shim debris at the finish itself
/// (#826 class D): the finish reports `ManifestDebris` — the
/// `missing`/recoverable path with the foreign binding retained —
/// and bounded recovery then promotes this invocation's bound copy
/// over it exactly like an absent slot.
#[test]
fn a_tracked_foreign_manifest_at_finish_is_recoverable_debris() {
    let root = tmp_root("tracked-artifact-debris");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    // The source repository tracks a manifest bound to a previous
    // invocation — the shape a merged produced commit re-seeds onto
    // `main` while the custody contracts disagree (#826).
    std::fs::write(
        src.join("artifact.json"),
        serde_json::json!({
            "format_version": "taisan.worker.artifact/1",
            "worker": "taisan-worker-claude",
            "request_id": "predecessor:inv:0",
            "invocation_id": "inv-predecessor",
            "status": "success",
        })
        .to_string(),
    )
    .unwrap();
    git(&src, &["add", "artifact.json"]);
    git(&src, &["commit", "-m", "track predecessor manifest"]);
    let (w, e, rid) = admit(&store, "v2-tracked-debris", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "exit-no-artifact", true);
    sup.consume_requests(&store, NOW).unwrap();

    // The runtime's artifact store holds this invocation's bound
    // manifest — the copy bounded recovery promotes over the debris.
    let ws = sup.workspace_of(&w);
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    let store_dir = ws.join(".artifact-store");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(
        store_dir.join("artifact.json"),
        serde_json::json!({
            "format_version": "taisan.worker.artifact/1",
            "worker": "taisan-worker-claude",
            "request_id": rid,
            "invocation_id": invocation.id.0,
            "status": "success",
        })
        .to_string(),
    )
    .unwrap();
    drive_to_done(&sup, &store, &rid);

    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Waiting,
        "debris is recoverable — the wait is bounded recovery, not a refusal: {exec:?}"
    );
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "the debris verdict keeps the recovery lane: {exec:?}"
    );
    let observations = store
        .transact(|tx| tx.observations_for_execution(&e))
        .unwrap();
    assert!(
        observations.iter().any(|o| {
            matches!(
                &o.fact,
                ObservationFact::Artifact {
                    invocation_id,
                    state: workloop_core::observation::ArtifactFact::ManifestDebris { reason },
                    ..
                } if invocation_id == &invocation.id && reason.contains("inv-predecessor")
            )
        }),
        "the finish recorded the debris class with the foreign binding"
    );
    assert!(
        !observations.iter().any(|o| {
            matches!(
                &o.fact,
                ObservationFact::Artifact {
                    state: workloop_core::observation::ArtifactFact::Unfulfillable { .. },
                    ..
                }
            )
        }),
        "debris never records the structural refusal"
    );

    // The debris is supersede-able in fact: the same bounded pass
    // promotes this invocation's bound store copy over the tracked
    // debris — the root entry never needs deleting — and reports
    // `Present`, exactly like an absent slot.
    sup.run_recovery(&store, NOW + 1).unwrap();
    assert!(
        std::fs::read_to_string(ws.join("artifact.json"))
            .unwrap()
            .contains(&invocation.id.0),
        "the bound manifest replaced the foreign debris at the slot"
    );
    let observations = store
        .transact(|tx| tx.observations_for_execution(&e))
        .unwrap();
    assert!(
        observations.iter().any(|o| {
            matches!(
                &o.fact,
                ObservationFact::Artifact {
                    invocation_id,
                    state: workloop_core::observation::ArtifactFact::Present { .. },
                    ..
                } if invocation_id == &invocation.id
            )
        }),
        "recovery promoted the bound copy over the debris"
    );
    assert_eq!(
        execution(&store, &e).recovery_attempts_used,
        2,
        "the finish-pass read and the promotion each consumed one bounded attempt"
    );
}

/// A tracked non-manifest `artifact.json` keeps the structural
/// `Unfulfillable` verdict (#826 class E) — but it never masks the
/// request-level outcome: a writer that refused the request records
/// its own report classification, and that terminal report settles
/// the Execution before the artifact collision is read (#826 class
/// A). The collision evidence stays on the record for diagnosis.
#[test]
fn a_refused_run_over_a_tracked_collision_reports_its_own_failure() {
    let root = tmp_root("tracked-artifact-refused");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    std::fs::write(src.join("artifact.json"), "repository content\n").unwrap();
    git(&src, &["add", "artifact.json"]);
    git(&src, &["commit", "-m", "track artifact.json"]);
    let (_w, e, rid) = admit(&store, "v2-tracked-refused", vec![]);
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        v2_argv(
            "exit-no-artifact",
            &["--report-mode", "failed:invalid_request"],
        ),
    );
    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);

    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Failed,
        "the refused run settles the request-level outcome: {exec:?}"
    );
    assert_eq!(
        exec.terminal_code.as_deref(),
        Some("worker_report_failure"),
        "the primary failure is the refused request, never the secondary \
         artifact collision: {exec:?}"
    );
    let outcome = exec.outcome.as_ref().expect("failed terminal outcome");
    assert!(
        outcome
            .detail
            .as_deref()
            .is_some_and(|detail| detail.contains("invalid_request")),
        "the request-level refusal keeps its closed code: {outcome:?}"
    );
    assert!(
        store
            .transact(|tx| tx.observations_for_execution(&e))
            .unwrap()
            .iter()
            .any(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::Artifact {
                        state: workloop_core::observation::ArtifactFact::Unfulfillable { .. },
                        ..
                    }
                )
            }),
        "the collision stays recorded as diagnostic evidence"
    );
}

/// The same precedence holds while the Execution is parked on bounded
/// artifact recovery: tracked manifest debris records `ManifestDebris`
/// and keeps the recovery lane, but a refused run's terminal report
/// still settles the request-level outcome — never a masked
/// `artifact_recovery_exhausted` (#826 classes A and D).
#[test]
fn a_refused_run_over_manifest_debris_reports_its_own_failure() {
    let root = tmp_root("tracked-debris-refused");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    std::fs::write(
        src.join("artifact.json"),
        serde_json::json!({
            "format_version": "taisan.worker.artifact/1",
            "worker": "taisan-worker-claude",
            "request_id": "predecessor:inv:0",
            "invocation_id": "inv-predecessor",
            "status": "success",
        })
        .to_string(),
    )
    .unwrap();
    git(&src, &["add", "artifact.json"]);
    git(&src, &["commit", "-m", "track predecessor manifest"]);
    let (_w, e, rid) = admit(&store, "v2-debris-refused", vec![]);
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        v2_argv(
            "exit-no-artifact",
            &["--report-mode", "failed:invalid_request"],
        ),
    );
    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);

    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Failed,
        "the refused run settles the request-level outcome: {exec:?}"
    );
    assert_eq!(
        exec.terminal_code.as_deref(),
        Some("worker_report_failure"),
        "the report classification owns the outcome, never recovery \
         exhaustion: {exec:?}"
    );
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    assert!(
        store
            .transact(|tx| tx.observations_for_execution(&e))
            .unwrap()
            .iter()
            .any(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::Artifact {
                        invocation_id,
                        state: workloop_core::observation::ArtifactFact::ManifestDebris { .. },
                        ..
                    } if invocation_id == &invocation.id
                )
            }),
        "the debris class stays recorded as diagnostic evidence"
    );
    assert_eq!(
        exec.recovery_attempts_used, 0,
        "the decided request burns no recovery attempt: {exec:?}"
    );
}

/// A symlinked slot is never written through: the store holds this
/// invocation's bound manifest and recovery would promote it, but the
/// destination is a symlink a writer could have planted — copying
/// onto it would overwrite a file outside the workspace. The
/// promotion is refused, the target is left untouched, and no
/// evidence is fabricated: the Execution stays on the bounded
/// recovery path.
#[test]
fn a_symlinked_slot_is_never_written_through_by_recovery() {
    let root = tmp_root("symlink-slot");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-symlink-slot", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "exit-no-artifact", true);
    sup.consume_requests(&store, NOW).unwrap();

    // The slot is a symlink pointing at a file outside the workspace,
    // while the runtime store holds this invocation's bound manifest —
    // the promotion copy's destination must never follow the link.
    let ws = sup.workspace_of(&w);
    let victim = root.join("victim-outside-workspace.json");
    std::fs::write(&victim, "original content\n").unwrap();
    std::os::unix::fs::symlink(&victim, ws.join("artifact.json")).unwrap();
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    let store_dir = ws.join(".artifact-store");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(
        store_dir.join("artifact.json"),
        serde_json::json!({
            "format_version": "taisan.worker.artifact/1",
            "worker": "taisan-worker-claude",
            "request_id": rid,
            "invocation_id": invocation.id.0,
            "status": "success",
        })
        .to_string(),
    )
    .unwrap();
    drive_to_done(&sup, &store, &rid);
    for _ in 0..20 {
        if execution(&store, &e).recovery_attempts_used > 0 {
            break;
        }
        sup.run_once(&store, NOW).unwrap();
        std::thread::sleep(Duration::from_millis(50));
    }

    assert_eq!(
        std::fs::read_to_string(&victim).unwrap(),
        "original content\n",
        "the symlink target outside the workspace is untouched"
    );
    assert!(
        ws.join("artifact.json").is_symlink(),
        "the slot symlink is never replaced by a copy"
    );
    let exec = execution(&store, &e);
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "a symlinked slot reports no fabricated evidence: {exec:?}"
    );
    assert!(
        !store
            .transact(|tx| tx.observations_for_execution(&e))
            .unwrap()
            .iter()
            .any(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::Artifact {
                        state: ArtifactFact::Present { .. },
                        ..
                    }
                )
            }),
        "no Present fact was ever recorded through the link"
    );
}

/// A caller-declared artifact path may nest: `out/report.json` is a
/// valid declaration the workspace gate normalizes verbatim. A writer
/// can then plant `out/` as a link to a directory outside the
/// workspace — every ancestor is still followed by a leaf-only check.
/// The promotion copy's destination resolves through that link, so
/// copying the store's bound manifest would create a file on the
/// host. The component-wise walk refuses the promotion, the outside
/// directory gains nothing, and no evidence is fabricated: the
/// Execution stays on the bounded recovery path.
#[test]
fn a_symlinked_ancestor_dir_is_never_written_through_by_recovery() {
    let root = tmp_root("symlink-ancestor-write");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-symlink-ancestor-write", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "exit-no-artifact", true);
    sup.consume_requests(&store, NOW).unwrap();

    // Rebind the durable Invocation to the nested declaration — the
    // same record `required_artifacts` parsing would write for a
    // caller-supplied `path` object.
    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    let expected_state = invocation.state.clone();
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateInvocation {
                invocation: Invocation {
                    required_artifacts: vec![RequiredArtifact {
                        kind: "report".into(),
                        path: "out/report.json".into(),
                        expected_digest: None,
                    }],
                    ..invocation.clone()
                },
                expected_state,
            })
        })
        .unwrap();

    // `out/` is a symlink to an empty directory outside the workspace,
    // while the runtime store holds this invocation's bound manifest
    // under the same nested name — the promotion copy's destination
    // must never follow the ancestor link.
    let ws = sup.workspace_of(&w);
    let outside = root.join("outside-workspace");
    std::fs::create_dir_all(&outside).unwrap();
    std::os::unix::fs::symlink(&outside, ws.join("out")).unwrap();
    let store_dir = ws.join(".artifact-store").join("out");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(
        store_dir.join("report.json"),
        serde_json::json!({
            "format_version": "taisan.worker.artifact/1",
            "worker": "taisan-worker-claude",
            "request_id": rid,
            "invocation_id": invocation.id.0,
            "status": "success",
        })
        .to_string(),
    )
    .unwrap();
    drive_to_done(&sup, &store, &rid);
    for _ in 0..20 {
        if execution(&store, &e).recovery_attempts_used > 0 {
            break;
        }
        sup.run_once(&store, NOW).unwrap();
        std::thread::sleep(Duration::from_millis(50));
    }

    assert!(
        !outside.join("report.json").exists(),
        "the promotion copy never creates a file through the link"
    );
    assert!(
        ws.join("out").is_symlink(),
        "the ancestor link is never replaced by a real directory"
    );
    let exec = execution(&store, &e);
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "a refused promotion reports no fabricated evidence: {exec:?}"
    );
    assert!(
        !store
            .transact(|tx| tx.observations_for_execution(&e))
            .unwrap()
            .iter()
            .any(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::Artifact {
                        state: ArtifactFact::Present { .. },
                        ..
                    }
                )
            }),
        "no Present fact was ever recorded through the link"
    );
}

/// The mirror image on the read path: `out/` is a link to a host
/// directory that holds a readable `report.json` — even one carrying
/// this invocation's bound manifest. A leaf-only check would lstat
/// through the link and report the outside file as `Present`
/// evidence; the component-wise walk refuses the path instead, the
/// slot records `missing`, and the Execution stays on bounded
/// recovery. The outside file is never read and never touched.
#[test]
fn a_symlinked_ancestor_dir_is_never_read_through_as_evidence() {
    let root = tmp_root("symlink-ancestor-read");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit(&store, "v2-symlink-ancestor-read", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "exit-no-artifact", true);
    sup.consume_requests(&store, NOW).unwrap();

    let invocation = invocation_for(&store, &rid).expect("invocation recorded");
    let expected_state = invocation.state.clone();
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateInvocation {
                invocation: Invocation {
                    required_artifacts: vec![RequiredArtifact {
                        kind: "report".into(),
                        path: "out/report.json".into(),
                        expected_digest: None,
                    }],
                    ..invocation.clone()
                },
                expected_state,
            })
        })
        .unwrap();

    // The strongest case: the outside file is this invocation's own
    // bound manifest — following the link would read it as `Present`.
    let ws = sup.workspace_of(&w);
    let outside = root.join("outside-workspace");
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(
        outside.join("report.json"),
        serde_json::json!({
            "format_version": "taisan.worker.artifact/1",
            "worker": "taisan-worker-claude",
            "request_id": rid,
            "invocation_id": invocation.id.0,
            "status": "success",
        })
        .to_string(),
    )
    .unwrap();
    let outside_bytes = std::fs::read(outside.join("report.json")).unwrap();
    std::os::unix::fs::symlink(&outside, ws.join("out")).unwrap();
    drive_to_done(&sup, &store, &rid);
    for _ in 0..20 {
        if execution(&store, &e).recovery_attempts_used > 0 {
            break;
        }
        sup.run_once(&store, NOW).unwrap();
        std::thread::sleep(Duration::from_millis(50));
    }

    assert_eq!(
        std::fs::read(outside.join("report.json")).unwrap(),
        outside_bytes,
        "the outside file is never touched"
    );
    assert!(
        ws.join("out").is_symlink(),
        "the ancestor link is never replaced"
    );
    let exec = execution(&store, &e);
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "a refused read reports no fabricated evidence: {exec:?}"
    );
    let observations = store
        .transact(|tx| tx.observations_for_execution(&e))
        .unwrap();
    assert!(
        !observations.iter().any(|o| {
            matches!(
                &o.fact,
                ObservationFact::Artifact {
                    state: ArtifactFact::Present { .. },
                    ..
                }
            )
        }),
        "the outside file was never reported as evidence"
    );
    assert!(
        observations.iter().any(|o| {
            matches!(
                &o.fact,
                ObservationFact::Artifact {
                    required_artifact,
                    state: ArtifactFact::Missing,
                    ..
                } if required_artifact.as_str() == "report"
            )
        }),
        "the linked slot records missing, like a failed write"
    );
}

/// Insert a resolved writer bound to `request_id` requiring the
/// workspace-root `artifact.json` — the durable shape the artifact
/// gates read when they pick the producing Invocation.
fn insert_writer(
    store: &SqliteStore,
    execution_id: &ExecutionId,
    invocation_id: &str,
    request_id: &str,
    state: InvocationState,
) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(invocation_id.into()),
                    request_id: request_id.into(),
                    execution_id: execution_id.clone(),
                    role: InvocationRole::Coding,
                    state,
                    process_identity: None,
                    descendants: vec![],
                    required_artifacts: vec![RequiredArtifact {
                        kind: "artifact.json".into(),
                        path: "artifact.json".into(),
                        expected_digest: None,
                    }],
                    evidence_refs: vec![],
                },
            })
        })
        .unwrap();
}

/// Move the admitted Execution into the `waiting` settle position a
/// finished writer leaves — the only state `assess_completion` acts on.
fn park_waiting(store: &SqliteStore, execution_id: &ExecutionId) {
    store
        .transact(|tx| {
            let mut next = tx.execution(execution_id)?.expect("execution exists");
            let expected = next.state.clone();
            next.state = ExecutionState::Waiting;
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: expected,
            })
        })
        .unwrap();
}

/// Authorize `push_ref` on the fixture host: the capability report the
/// publish chain's guard reads before recording a stage-effect intent.
fn authorize_push(store: &SqliteStore) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: vec![CapabilityEntry {
                    capability: HostCapability::PushRef,
                    support: CapabilityState::Supported,
                    authorization: CapabilityState::Authorized,
                }],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// Record one `Artifact` fact the finish or recovery path reports for
/// an Invocation's required `artifact.json` kind — the append-only
/// evidence the artifact gates order by `(observed_unix_seconds,
/// index)`.
fn record_artifact_fact(
    store: &SqliteStore,
    execution_id: &ExecutionId,
    invocation_id: &InvocationId,
    state: ArtifactFact,
    at: i64,
) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(execution_id.clone()),
            fact: ObservationFact::Artifact {
                invocation_id: invocation_id.clone(),
                required_artifact: "artifact.json".into(),
                state,
            },
            observed_unix_seconds: at,
        },
        at,
    )
    .unwrap();
}

/// The collision refusal binds to its producing Invocation: an
/// `Unfulfillable` recorded under a superseded writer is stale
/// evidence, never the current writer's outcome. Artifact
/// observations survive the pause/resume and requeue that replace a
/// writer, so the settle pass reads the CURRENT producing
/// Invocation's latest fact per required kind — the same binding
/// `artifact_digests` applies to satisfying evidence (WC-REV-01).
#[test]
fn a_superseded_writers_collision_never_fails_the_current_writer() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (_w, e, rid) = admit_ex_cfg(
        &store,
        "v2-unfulfillable-stale",
        vec![],
        vec![],
        vec![],
        &cfg,
    );
    // The superseded writer whose finish recorded the tracked-artifact
    // collision, and the current writer admitted after the path was
    // untracked — both resolved `Done`.
    insert_writer(
        &store,
        &e,
        "inv-stale",
        &format!("{rid}:prev"),
        InvocationState::Done,
    );
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    park_waiting(&store, &e);
    authorize_push(&store);
    // The stale collision's durable fact lands ahead of the current
    // writer's evidence, exactly as a pause/resume replay delivers it.
    record_artifact_fact(
        &store,
        &e,
        &InvocationId("inv-stale".into()),
        ArtifactFact::Unfulfillable {
            reason: "required artifact path is tracked repository content".into(),
        },
        NOW,
    );
    let exec = execution(&store, &e);
    assert_ne!(
        exec.state,
        ExecutionState::Failed,
        "a superseded writer's collision is stale evidence: {exec:?}"
    );
    // The current writer's own `Present` — not the stale refusal —
    // drives the publish chain.
    record_artifact_fact(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        ArtifactFact::Present {
            digest: "cd".repeat(32),
        },
        NOW + 1,
    );
    let exec = execution(&store, &e);
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::HostWrite),
        "the current writer's evidence advanced publication: {exec:?}"
    );
    assert!(
        store
            .transact(|tx| tx.action_intents())
            .unwrap()
            .iter()
            .any(|i| matches!(i.action, HostAction::PushRef { .. })),
        "the publish intent is authorized by the current writer's artifact"
    );
}

/// Within one producing Invocation the latest fact per required kind
/// is the current evidence: a later `Present` for the same kind
/// supersedes an earlier `Unfulfillable`. The observation log is
/// append-only — the finish path can report a collision while the
/// writer is still unresolved, and a later recovery pass over the
/// same workspace then promotes a now-valid manifest under the same
/// Invocation identity. The gate reads the newest fact, never the
/// first.
#[test]
fn a_writers_later_present_supersedes_its_earlier_collision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (_w, e, rid) = admit_ex_cfg(
        &store,
        "v2-unfulfillable-supersede",
        vec![],
        vec![],
        vec![],
        &cfg,
    );
    // The writer is still unresolved while its finish path reports
    // the collision — the settle pass defers to a live writer's later
    // evidence, never settling on a mid-flight fact.
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Running);
    authorize_push(&store);
    record_artifact_fact(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        ArtifactFact::Unfulfillable {
            reason: "required artifact path is tracked repository content".into(),
        },
        NOW,
    );
    // The path is untracked and the recovery pass promotes a valid
    // manifest under the same Invocation: the writer resolves `Done`
    // and the Execution waits for the settle pass.
    store
        .transact(|tx| {
            let mut writer = tx
                .invocations_for_execution(&e)?
                .into_iter()
                .next()
                .expect("writer recorded");
            let expected_writer = writer.state.clone();
            writer.state = InvocationState::Done;
            tx.apply(&Effect::UpdateInvocation {
                invocation: writer,
                expected_state: expected_writer,
            })?;
            Ok(())
        })
        .unwrap();
    park_waiting(&store, &e);
    record_artifact_fact(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        ArtifactFact::Present {
            digest: "ef".repeat(32),
        },
        NOW + 1,
    );
    let exec = execution(&store, &e);
    assert_ne!(
        exec.state,
        ExecutionState::Failed,
        "a superseded collision is not the Invocation's evidence: {exec:?}"
    );
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::HostWrite),
        "the latest fact — `Present` — drove publication: {exec:?}"
    );
}

/// An `artifact_unfulfillable` settle honors the terminal-settle rule
/// every other failure path applies: a delivery-bound intent that may
/// still be drained must not land under an already-recorded failure.
/// While the publish chain's `push_ref` intent stays `pending`, the
/// collision defers as `outbox_reconciliation` instead of failing;
/// the reconciling receipt then re-drives the settle and the failure
/// lands — never ahead of it.
#[test]
fn an_unfulfillable_settle_defers_until_the_outstanding_write_reconciles() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (w, e, rid) = admit_ex_cfg(
        &store,
        "v2-unfulfillable-defer",
        vec![],
        vec![],
        vec![],
        &cfg,
    );
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    park_waiting(&store, &e);
    authorize_push(&store);
    // The producing writer's evidence lands: the publish chain records
    // a `push_ref` intent that stays `pending` — an effect whose
    // receipt may still arrive.
    record_artifact_fact(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        ArtifactFact::Present {
            digest: "ab".repeat(32),
        },
        NOW,
    );
    let pending = store
        .transact(|tx| tx.action_intents())
        .unwrap()
        .into_iter()
        .find(|i| matches!(i.action, HostAction::PushRef { .. }))
        .expect("the publish chain recorded a push_ref intent");
    assert_eq!(pending.status, HostActionStatus::Pending);

    // The collision fact lands while the write is still outstanding:
    // the settle defers, it does not fail.
    record_artifact_fact(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        ArtifactFact::Unfulfillable {
            reason: "required artifact path is tracked repository content".into(),
        },
        NOW + 1,
    );
    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Waiting,
        "the outstanding host write defers the terminal failure: {exec:?}"
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == e && d.reason == "outbox_reconciliation"),
        "the deferred settle explains itself as outbox reconciliation"
    );

    // The reconciling receipt re-drives the settle: with the outbox
    // resolved, the same collision now fails the request.
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostActionResult {
                action_id: pending.action_id.clone(),
                authenticated_actor: None,
                status: HostActionStatus::Failed {
                    reason: "transport lost".into(),
                },
                effects: vec![],
            },
            observed_unix_seconds: NOW + 2,
        },
        NOW + 2,
    )
    .unwrap();
    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Failed,
        "the deferred failure lands once the outbox reconciles: {exec:?}"
    );
    assert_eq!(
        exec.terminal_code.as_deref(),
        Some("artifact_unfulfillable")
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .all(|d| d.execution_id != e),
        "a terminal Execution carries no stale deferral"
    );
}

/// `park_waiting` at a named `waiting_reason` — the reconciliation
/// park a finished writer leaves when its collection resolved no
/// produce evidence for the declared set.
fn park_waiting_reason(store: &SqliteStore, execution_id: &ExecutionId, reason: WaitingReason) {
    store
        .transact(|tx| {
            let mut next = tx.execution(execution_id)?.expect("execution exists");
            let expected = next.state.clone();
            next.state = ExecutionState::Waiting;
            next.waiting_reason = Some(reason);
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: expected,
            })
        })
        .unwrap();
}

/// Emit the `WorkerReport` fact a collection commits for one finished
/// Invocation — the classification the envelope earned against the
/// exact request binding; the retained body references stay `None`,
/// exactly as an absent or unretained report's fact carries.
fn record_worker_report(
    store: &SqliteStore,
    execution_id: &ExecutionId,
    invocation_id: &InvocationId,
    request_id: &str,
    classification: ReportClassification,
) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(execution_id.clone()),
            fact: ObservationFact::WorkerReport {
                violated_ids: vec![],
                inconclusive_ids: vec![],
                invocation_id: invocation_id.clone(),
                request_id: request_id.to_string(),
                classification,
                reason_code: None,
                detail: None,
                report: None,
                log: None,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// A collected terminal report is the produce lane's own verdict: a
/// `failure` classification on the latest `Done` writer means its
/// declared set can never be satisfied from this Invocation, and the
/// report contract's failure class authorizes no automatic retry —
/// parked at `waiting|reconciliation` the Execution would hold until
/// the runtime bound with no lane in flight (#641). The Execution
/// settles `failed` naming the closed classification, and the
/// derived `confirmed_failure` attention carries the retry/repair
/// decision `taisan retry` requires.
#[test]
fn a_collected_failure_report_settles_failed_instead_of_parking() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (w, e, rid) = admit_ex_cfg(&store, "v2-terminal-failure", vec![], vec![], vec![], &cfg);
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    park_waiting_reason(&store, &e, WaitingReason::Reconciliation);

    record_worker_report(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        &rid,
        ReportClassification::Failure {
            code: "unsupported_role".into(),
        },
    );

    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Failed,
        "a terminal report settles the parked Execution: {exec:?}"
    );
    assert_eq!(
        exec.terminal_code.as_deref(),
        Some("worker_report_failure"),
        "the failure names the report class: {exec:?}"
    );
    let outcome = exec.outcome.as_ref().expect("failed terminal outcome");
    assert!(
        outcome
            .detail
            .as_deref()
            .is_some_and(|detail| detail.contains("unsupported_role")),
        "the closed report reason is retained for diagnosis: {outcome:?}"
    );
    let attention = store
        .transact(|tx| workloop_core::projection::attention(tx, Some(&w), NOW + 1))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value: views, .. } = attention else {
        panic!("attention query must resolve")
    };
    assert!(
        views.iter().any(|v| v.reason == "confirmed_failure"),
        "the settle produces the retry/repair attention: {views:?}"
    );
}

/// `unavailable` is the report contract's other no-retry terminal
/// class (`docs/v0.3.md` §6.1), but its closed reason set —
/// `auth_unavailable`, `provider_unavailable`,
/// `missing_required_input` — is all environment repair in the
/// protocol's failure mapping (`docs/worker-protocol.md`), never a
/// permanent failure: the parked Execution pauses with an operator
/// prerequisite over the writer's already-recorded stop proof and
/// schedules its potential requeue, so an operator repair plus
/// `resume` — not cancel+resubmit — is the bounded exit (#641).
#[test]
fn a_collected_unavailable_report_pauses_for_environment_repair() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (_w, e, rid) = admit_ex_cfg(
        &store,
        "v2-terminal-unavailable",
        vec![],
        vec![],
        vec![],
        &cfg,
    );
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    park_waiting_reason(&store, &e, WaitingReason::Reconciliation);

    record_worker_report(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        &rid,
        ReportClassification::Unavailable,
    );

    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Paused,
        "an unavailable report pauses the parked Execution for repair: {exec:?}"
    );
    assert!(
        exec.pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("worker report classified unavailable")),
        "the pause names the closed report class: {exec:?}"
    );
    assert!(
        exec.repair_prerequisites
            .contains(&RepairPrerequisite::OperatorDecision),
        "the resume is the recorded prerequisite: {exec:?}"
    );
    assert!(
        exec.terminal_code.is_none() && exec.outcome.is_none(),
        "a repair pause is never a terminal outcome: {exec:?}"
    );
    let intents = store.transact(|tx| tx.recovery_intents()).unwrap();
    assert!(
        intents.iter().any(|i| i.execution_id.as_ref() == Some(&e)
            && i.kind == "requeue"
            && i.state == RecoveryIntentState::Pending),
        "the pause schedules its potential requeue: {intents:?}"
    );
}

/// The report contract's remaining classes are the lane's own
/// evidence question, never a settle verdict: an `absent` report's
/// `collection_incomplete` park is deliberate until the bounded
/// recovery policy or the runtime bound owns it (the issue's e-25
/// evidence), and an `invalid` or `negative` report still owes the
/// lane its own disposition. None of them route to the terminal
/// failure.
#[test]
fn a_non_terminal_report_keeps_the_reconciliation_park() {
    let mut cfg = config();
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    for (key, classification) in [
        ("v2-report-absent", ReportClassification::Absent),
        (
            "v2-report-invalid",
            ReportClassification::Invalid {
                reasons: vec!["collection_incomplete".into()],
            },
        ),
        ("v2-report-negative", ReportClassification::Negative),
    ] {
        // One store per scenario: a parked Execution still holds its
        // capacity slot, so the next admit needs a fresh coordinator.
        let store = SqliteStore::in_memory(1).unwrap();
        let (_w, e, rid) = admit_ex_cfg(&store, key, vec![], vec![], vec![], &cfg);
        insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
        park_waiting_reason(&store, &e, WaitingReason::Reconciliation);
        record_worker_report(
            &store,
            &e,
            &InvocationId("inv-current".into()),
            &rid,
            classification.clone(),
        );
        let exec = execution(&store, &e);
        assert_eq!(
            exec.state,
            ExecutionState::Waiting,
            "{key}: a non-terminal report keeps the deliberate park: {exec:?}"
        );
        assert_eq!(
            exec.waiting_reason,
            Some(WaitingReason::Reconciliation),
            "{key}: still the reconciliation wait, not a settled outcome: {exec:?}"
        );
    }
}

/// Seal the durable `nothing_produced` collection the remote produce
/// records when the writer's validated collection carried no
/// revision — the terminally-empty wedge #577's bounded requeue owns.
fn seed_nothing_produced_collection(store: &SqliteStore, request_id: &str, invocation_id: &str) {
    store
        .transact(|tx| {
            let binding = ExecutorBinding::new(ExecutorBindingFields {
                installation_id: "install-a".into(),
                endpoint_id: "executor-a".into(),
                endpoint_identity_digest: "a".repeat(64),
                bound_incarnation_id: "boot-7f1c".into(),
                protocol_version: EXECUTOR_PROTOCOL_V1.into(),
                capabilities_digest: "e".repeat(64),
                launch_config_digest: "c".repeat(64),
                request_id: request_id.into(),
                invocation_id: invocation_id.into(),
                request_digest: "b".repeat(64),
                deadline_unix_ms: 1_800_000_000_000,
                limits: ExecutorLimits {
                    max_input_bytes: 4 * 1024 * 1024,
                    max_output_bytes: 4 * 1024 * 1024,
                    max_item_count: 64,
                    operation_timeout_ms: 3_600_000,
                },
            })
            .map_err(|e| StoreError::Internal {
                detail: e.to_string(),
            })?;
            tx.apply(&Effect::InsertExecutorBinding { binding })?;
            let record = ExecutorCollectionRecord {
                request_id: request_id.into(),
                invocation_id: invocation_id.into(),
                collection_id: "col-1".into(),
                collection_digest: collection_digest(&[]).unwrap(),
                stop_proof: "stop-proof".into(),
                entries: vec![],
                artifact_ids: vec![],
                report_truncated: false,
                log_truncated: false,
            };
            let mut row = ExecutorCollection::new(
                record,
                ExecutorCollectionState::Invalid,
                Some("nothing_produced".into()),
                0,
            )
            .map_err(|e| StoreError::Internal {
                detail: e.to_string(),
            })?;
            row.recorded_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertExecutorCollection {
                collection: row,
                expected_seq: 0,
            })
        })
        .unwrap();
}

/// A non-terminal report over a terminally empty produce — every
/// durable produce record settled `nothing_produced` — is the
/// bounded-requeue wedge #577 owns: the report carries no disposition
/// of its own, so the clean-exit verdict re-drives the producing role
/// through the ordinary admission seam on the invocation budget.
#[test]
fn a_non_terminal_report_over_nothing_produced_requeues_the_producing_role() {
    let mut cfg = config();
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    for (key, classification) in [
        ("v2-empty-success", ReportClassification::Success),
        ("v2-empty-absent", ReportClassification::Absent),
    ] {
        // One store per scenario: a re-queued Execution still holds
        // its capacity slot, so the next admit needs a fresh
        // coordinator.
        let store = SqliteStore::in_memory(1).unwrap();
        let (_w, e, rid) = admit_ex_cfg(&store, key, vec![], vec![], vec![], &cfg);
        insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
        seed_nothing_produced_collection(&store, &rid, "inv-current");
        park_waiting_reason(&store, &e, WaitingReason::Reconciliation);

        record_worker_report(
            &store,
            &e,
            &InvocationId("inv-current".into()),
            &rid,
            classification.clone(),
        );

        let exec = execution(&store, &e);
        assert_eq!(
            exec.state,
            ExecutionState::Ready,
            "{key}: the empty-produce requeue owns a report with no terminal disposition: {exec:?}"
        );
        assert_eq!(
            exec.terminal_code, None,
            "{key}: no terminal outcome rides the requeue: {exec:?}"
        );
        let pending = store.transact(|tx| tx.pending_requests()).unwrap();
        assert!(
            pending.iter().any(|r| r.execution_id == e
                && r.role == InvocationRole::Coding
                && r.request_id != rid),
            "{key}: the admission seam minted the producing role's re-drive: {pending:?}"
        );
    }
}

/// A terminal report keeps its own disposition over a terminally
/// empty produce: `settled_empty_produce`'s premise is a clean exit,
/// so the requeue never rescues a report that says otherwise — a
/// `failure` authorizes no automatic outer retry (v0.3 §6: the
/// Execution settles `failed` with the confirmed-failure attention),
/// and `unavailable` is environment repair, paused with an operator
/// prerequisite after stop proof, never retried into the same broken
/// environment (worker-protocol.md §failure mapping).
#[test]
fn a_terminal_report_over_nothing_produced_keeps_the_reports_disposition() {
    let mut cfg = config();
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    for (key, classification, expected) in [
        (
            "v2-empty-failure",
            ReportClassification::Failure {
                code: "max_turns_reached".into(),
            },
            "failed",
        ),
        (
            "v2-empty-unavailable",
            ReportClassification::Unavailable,
            "paused",
        ),
    ] {
        // One store per scenario: a settled Execution still holds its
        // capacity slot, so the next admit needs a fresh coordinator.
        let store = SqliteStore::in_memory(1).unwrap();
        let (_w, e, rid) = admit_ex_cfg(&store, key, vec![], vec![], vec![], &cfg);
        insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
        seed_nothing_produced_collection(&store, &rid, "inv-current");
        park_waiting_reason(&store, &e, WaitingReason::Reconciliation);

        record_worker_report(
            &store,
            &e,
            &InvocationId("inv-current".into()),
            &rid,
            classification.clone(),
        );

        let exec = execution(&store, &e);
        match expected {
            "failed" => {
                assert_eq!(
                    exec.state,
                    ExecutionState::Failed,
                    "{key}: a permanent failure settles on the report's own disposition: {exec:?}"
                );
                assert_eq!(
                    exec.terminal_code.as_deref(),
                    Some("worker_report_failure"),
                    "{key}: the failure names the report class: {exec:?}"
                );
            }
            _ => {
                assert_eq!(
                    exec.state,
                    ExecutionState::Paused,
                    "{key}: environment unavailability pauses for repair: {exec:?}"
                );
                assert!(
                    exec.repair_prerequisites
                        .contains(&RepairPrerequisite::OperatorDecision),
                    "{key}: the resume is the recorded prerequisite: {exec:?}"
                );
                assert!(
                    exec.terminal_code.is_none() && exec.outcome.is_none(),
                    "{key}: a repair pause is never a terminal outcome: {exec:?}"
                );
            }
        }
        assert!(
            store
                .transact(|tx| tx.pending_requests())
                .unwrap()
                .iter()
                .all(|r| r.execution_id != e || r.request_id == rid),
            "{key}: the report's disposition mints no re-drive request"
        );
    }
}

/// The same wedge observed by the sweep's own ordering: `sweep_one`
/// runs the level-triggered `maybe_publish` ahead of
/// `assess_completion`, so a report fact already durable when the pass
/// begins must earn the identical disposition — the empty-produce
/// requeue inside `maybe_publish` can never outrun the terminal
/// report's verdict (#641). The observation is seeded directly so no
/// ingest-side assessment runs first: only the sweep pass decides.
#[test]
fn a_terminal_report_over_nothing_produced_holds_through_the_sweep_pass() {
    let mut cfg = config();
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    for (key, classification, expected) in [
        (
            "v2-sweep-empty-failure",
            ReportClassification::Failure {
                code: "max_turns_reached".into(),
            },
            "failed",
        ),
        (
            "v2-sweep-empty-unavailable",
            ReportClassification::Unavailable,
            "paused",
        ),
    ] {
        // One store per scenario: a settled Execution still holds its
        // capacity slot, so the next admit needs a fresh coordinator.
        let store = SqliteStore::in_memory(1).unwrap();
        let (_w, e, rid) = admit_ex_cfg(&store, key, vec![], vec![], vec![], &cfg);
        insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
        seed_nothing_produced_collection(&store, &rid, "inv-current");
        park_waiting_reason(&store, &e, WaitingReason::Reconciliation);
        // The report fact is already durable when the sweep pass
        // begins: `InsertObservation` bypasses ingest, so no
        // `assess_completion` can decide ahead of the sweep's own
        // `maybe_publish` — this exercises the pass's real ordering.
        store
            .transact(|tx| {
                tx.apply(&Effect::InsertObservation {
                    observation: Observation {
                        delivery: None,
                        subject_work_id: None,
                        subject_execution_id: Some(e.clone()),
                        fact: ObservationFact::WorkerReport {
                            violated_ids: vec![],
                            inconclusive_ids: vec![],
                            invocation_id: InvocationId("inv-current".into()),
                            request_id: rid.clone(),
                            classification: classification.clone(),
                            reason_code: None,
                            detail: None,
                            report: None,
                            log: None,
                        },
                        observed_unix_seconds: NOW,
                    },
                })
            })
            .unwrap();

        sweep(&store, &config(), NOW + 5).unwrap();

        let exec = execution(&store, &e);
        match expected {
            "failed" => {
                assert_eq!(
                    exec.state,
                    ExecutionState::Failed,
                    "{key}: the sweep's own pass keeps the report's disposition: {exec:?}"
                );
                assert_eq!(
                    exec.terminal_code.as_deref(),
                    Some("worker_report_failure"),
                    "{key}: the failure names the report class: {exec:?}"
                );
            }
            _ => {
                assert_eq!(
                    exec.state,
                    ExecutionState::Paused,
                    "{key}: environment unavailability pauses for repair through the sweep: {exec:?}"
                );
                assert!(
                    exec.repair_prerequisites
                        .contains(&RepairPrerequisite::OperatorDecision),
                    "{key}: the resume is the recorded prerequisite: {exec:?}"
                );
                assert!(
                    exec.terminal_code.is_none() && exec.outcome.is_none(),
                    "{key}: a repair pause is never a terminal outcome: {exec:?}"
                );
            }
        }
        assert!(
            store
                .transact(|tx| tx.pending_requests())
                .unwrap()
                .iter()
                .all(|r| r.execution_id != e || r.request_id == rid),
            "{key}: the sweep pass mints no re-drive request"
        );
    }
}

/// #780: `commit_screen_refused` is the one `failed` verdict the
/// orchestrator retries — the managed-commit custody screen refused
/// the staged diff, so the produce settles terminally empty and
/// #577's bounded requeue owns the re-drive, never the
/// `worker_report_failure` settle. The retried request carries the
/// report's bounded `reason.refusal` evidence as the marked
/// `commit-screen-refusal:` `constraints` entry — rendered into the
/// retained goal body the same way the resume note is.
#[test]
fn a_commit_screen_refused_report_requeues_with_refusal_evidence() {
    let root = tmp_root("refusal-retry");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (_w, e, rid) = admit_ex_cfg(&store, "v2-refusal", vec![], vec![], vec![], &cfg);
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    seed_nothing_produced_collection(&store, &rid, "inv-current");
    park_waiting_reason(&store, &e, WaitingReason::Reconciliation);

    // The retained report bytes a collection keeps: `reason.refusal`
    // carries closed pattern-class labels and flagged coordinates —
    // never the matched literals themselves.
    let report_json = serde_json::json!({
        "claimed_checks": [],
        "claimed_head": null,
        "continuation": {"report_refs": [], "workspace_commit": null},
        "findings": [],
        "format_version": "taisan.worker.report/2",
        "invariant_items": [],
        "invocation_id": "inv-current",
        "reason": {
            "code": "commit_screen_refused",
            "refusal": {
                "locations": [
                    {"file": "src/config.ts", "line": 42, "pattern_class": "private_key_block"},
                    {"pattern_class": "token_assignment"}
                ],
                "pattern_classes": ["private_key_block", "token_assignment"],
                "sentinel_form": "sk-ant-sentinel-<label>"
            }
        },
        "report_digest": "d".repeat(64),
        "request_digest": "d".repeat(64),
        "request_id": rid,
        "role": "coding",
        "status": "failed"
    });
    let report_bytes = serde_json::to_vec(&report_json).unwrap();
    let bodies = BodyStore::new(state_root.to_path_buf());
    let body_id = bodies
        .retain(store.body_catalog(), CAS_CATEGORY, &report_bytes, NOW, None)
        .unwrap();
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e.clone()),
            fact: ObservationFact::WorkerReport {
                violated_ids: vec![],
                inconclusive_ids: vec![],
                invocation_id: InvocationId("inv-current".into()),
                request_id: rid.clone(),
                classification: ReportClassification::Failure {
                    code: "commit_screen_refused".into(),
                },
                reason_code: Some("commit_screen_refused".into()),
                detail: None,
                report: Some(WorkerReportEvidence {
                    body_id,
                    bytes: report_bytes.len() as u64,
                    truncated: false,
                }),
                log: None,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    // The custody refusal is orchestrator-retryable: the parked
    // Execution re-drives the producing role through the ordinary
    // admission seam, never the `worker_report_failure` settle.
    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Ready,
        "a refused empty produce requeues, never settles: {exec:?}"
    );
    assert_eq!(exec.terminal_code, None, "no terminal outcome: {exec:?}");
    let retry = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.execution_id == e && r.request_id != rid)
        .expect("the requeue minted a producing request");

    // The retry's request context carries the bounded refusal
    // evidence as the marked trailing constraint — identical inside
    // the retained goal body.
    let body = build_request_body(
        &store,
        &dispatch_profile(&state_root, &src),
        &retry,
        "inv-retry",
        NOW + 1,
    )
    .unwrap();
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    let TaskBody::Coding {
        goal, constraints, ..
    } = &wire.task
    else {
        panic!("expected coding task: {:?}", wire.task)
    };
    let entry = constraints
        .iter()
        .find(|c| c.starts_with(REFUSAL_CONSTRAINT_PREFIX))
        .expect("the retry carries the marked refusal entry");
    assert!(
        entry.contains("sk-ant-sentinel-<label>")
            && entry.contains("private_key_block@src/config.ts:42")
            && entry.contains("token_assignment (unattributed)"),
        "coordinates and the sentinel form forward: {entry}"
    );
    assert!(entry.len() <= MAX_REFUSAL_CONSTRAINT_BYTES);
    let resolved = bodies
        .resolve_at(store.body_catalog(), CAS_CATEGORY, &goal.body_ref)
        .unwrap()
        .expect("goal body resolves");
    let goal_text = String::from_utf8(resolved.bytes).unwrap();
    assert!(
        goal_text.contains(entry.as_str()),
        "the retained goal renders the same entry: {goal_text}"
    );
}

/// The marker still forwards when the retained report carried no
/// `reason.refusal` member — or the fact kept no bytes at all: the
/// durable classification, not the body, is the evidence a refusal
/// happened, and the retry is told to re-check its diff (#780).
#[test]
fn a_commit_screen_refused_report_without_evidence_forwards_the_bare_marker() {
    let root = tmp_root("refusal-bare");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (_w, e, rid) = admit_ex_cfg(&store, "v2-refusal-bare", vec![], vec![], vec![], &cfg);
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    seed_nothing_produced_collection(&store, &rid, "inv-current");
    park_waiting_reason(&store, &e, WaitingReason::Reconciliation);
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e.clone()),
            fact: ObservationFact::WorkerReport {
                violated_ids: vec![],
                inconclusive_ids: vec![],
                invocation_id: InvocationId("inv-current".into()),
                request_id: rid.clone(),
                classification: ReportClassification::Failure {
                    code: "commit_screen_refused".into(),
                },
                reason_code: Some("commit_screen_refused".into()),
                detail: None,
                report: None,
                log: None,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    let retry = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.execution_id == e && r.request_id != rid)
        .expect("the requeue minted a producing request");
    let body = build_request_body(
        &store,
        &dispatch_profile(&state_root, &src),
        &retry,
        "inv-retry",
        NOW + 1,
    )
    .unwrap();
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    let TaskBody::Coding { constraints, .. } = &wire.task else {
        panic!("expected coding task: {:?}", wire.task)
    };
    let entry = constraints
        .iter()
        .find(|c| c.starts_with(REFUSAL_CONSTRAINT_PREFIX))
        .expect("the retry carries the bare refusal marker");
    assert!(
        entry.contains("carried no refusal evidence"),
        "the fallback marker names the missing evidence: {entry}"
    );
}

/// #879: an `absent` successor left no report and consumed no verdict,
/// so a standing `commit_screen_refused` still forwards — with its
/// retained bounded evidence — to the next request.
#[test]
fn a_commit_screen_refusal_survives_an_absent_successor() {
    let root = tmp_root("refusal-absent");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (_w, e, rid) = admit_ex_cfg(&store, "v2-refusal-absent", vec![], vec![], vec![], &cfg);
    insert_writer(&store, &e, "inv-refused", &rid, InvocationState::Done);

    let report_json = serde_json::json!({
        "claimed_checks": [],
        "claimed_head": null,
        "continuation": {"report_refs": [], "workspace_commit": null},
        "findings": [],
        "format_version": "taisan.worker.report/2",
        "invariant_items": [],
        "invocation_id": "inv-refused",
        "reason": {
            "code": "commit_screen_refused",
            "refusal": {
                "locations": [
                    {"file": "src/config.ts", "line": 42, "pattern_class": "private_key_block"},
                    {"pattern_class": "token_assignment"}
                ],
                "pattern_classes": ["private_key_block", "token_assignment"],
                "sentinel_form": "sk-ant-sentinel-<label>"
            }
        },
        "report_digest": "d".repeat(64),
        "request_digest": "d".repeat(64),
        "request_id": rid,
        "role": "coding",
        "status": "failed"
    });
    let report_bytes = serde_json::to_vec(&report_json).unwrap();
    let bodies = BodyStore::new(state_root.to_path_buf());
    let body_id = bodies
        .retain(store.body_catalog(), CAS_CATEGORY, &report_bytes, NOW, None)
        .unwrap();
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e.clone()),
            fact: ObservationFact::WorkerReport {
                violated_ids: vec![],
                inconclusive_ids: vec![],
                invocation_id: InvocationId("inv-refused".into()),
                request_id: rid.clone(),
                classification: ReportClassification::Failure {
                    code: "commit_screen_refused".into(),
                },
                reason_code: Some("commit_screen_refused".into()),
                detail: None,
                report: Some(WorkerReportEvidence {
                    body_id,
                    bytes: report_bytes.len() as u64,
                    truncated: false,
                }),
                log: None,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    // The retried writer then ended without a report (`absent`): it
    // left no verdict and must not consume the standing refusal.
    insert_writer(
        &store,
        &e,
        "inv-absent",
        "req-absent",
        InvocationState::Done,
    );
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e.clone()),
            fact: ObservationFact::WorkerReport {
                violated_ids: vec![],
                inconclusive_ids: vec![],
                invocation_id: InvocationId("inv-absent".into()),
                request_id: "req-absent".into(),
                classification: ReportClassification::Absent,
                reason_code: None,
                detail: None,
                report: None,
                log: None,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    let request = store
        .transact(|tx| tx.request(&rid))
        .unwrap()
        .expect("the admitted request row exists");
    let body = build_request_body(
        &store,
        &dispatch_profile(&state_root, &src),
        &request,
        "inv-next",
        NOW + 1,
    )
    .unwrap();
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    let TaskBody::Coding { constraints, .. } = &wire.task else {
        panic!("expected coding task: {:?}", wire.task)
    };
    let entry = constraints
        .iter()
        .find(|c| c.starts_with(REFUSAL_CONSTRAINT_PREFIX))
        .expect("the absent successor does not consume the refusal");
    assert!(
        entry.contains("sk-ant-sentinel-<label>")
            && entry.contains("private_key_block@src/config.ts:42")
            && entry.contains("token_assignment (unattributed)"),
        "the retained refusal evidence still forwards: {entry}"
    );
}

/// The absent lookback stays bounded: once the newest report-bearing
/// producing Invocation falls outside the window, an old refusal cannot
/// resurface (#879).
#[test]
fn a_commit_screen_refusal_does_not_resurface_past_the_lookback_bound() {
    let root = tmp_root("refusal-bound");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (_w, e, rid) = admit_ex_cfg(&store, "v2-refusal-bound", vec![], vec![], vec![], &cfg);
    insert_writer(&store, &e, "inv-refused", &rid, InvocationState::Done);
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e.clone()),
            fact: ObservationFact::WorkerReport {
                violated_ids: vec![],
                inconclusive_ids: vec![],
                invocation_id: InvocationId("inv-refused".into()),
                request_id: rid.clone(),
                classification: ReportClassification::Failure {
                    code: "commit_screen_refused".into(),
                },
                reason_code: Some("commit_screen_refused".into()),
                detail: None,
                report: None,
                log: None,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    // Eight `absent` successors push the refusal out of the window of
    // REFUSAL_LOOKBACK_INVOCATIONS = 8 producing Invocations (newest included).
    for index in 0..8 {
        let invocation_id = format!("inv-absent-{index}");
        let request_id = format!("req-absent-{index}");
        insert_writer(
            &store,
            &e,
            &invocation_id,
            &request_id,
            InvocationState::Done,
        );
        record_worker_report(
            &store,
            &e,
            &InvocationId(invocation_id),
            &request_id,
            ReportClassification::Absent,
        );
    }

    let request = store
        .transact(|tx| tx.request(&rid))
        .unwrap()
        .expect("the admitted request row exists");
    let body = build_request_body(
        &store,
        &dispatch_profile(&state_root, &src),
        &request,
        "inv-next",
        NOW + 1,
    )
    .unwrap();
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    let TaskBody::Coding { constraints, .. } = &wire.task else {
        panic!("expected coding task: {:?}", wire.task)
    };
    assert!(
        constraints
            .iter()
            .all(|c| !c.starts_with(REFUSAL_CONSTRAINT_PREFIX)),
        "an old refusal outside the lookback window does not resurface: {constraints:?}"
    );
}

/// The refusal evidence binds the freshest producing outcome only: a
/// successor whose accepted report is anything else forwards nothing —
/// an older refusal is consumed context, never a permanent rider on
/// every later request (#780).
#[test]
fn a_later_non_refusal_report_forwards_no_refusal_evidence() {
    let root = tmp_root("refusal-stale");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (_w, e, rid) = admit_ex_cfg(&store, "v2-refusal-stale", vec![], vec![], vec![], &cfg);
    insert_writer(&store, &e, "inv-refused", &rid, InvocationState::Done);
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e.clone()),
            fact: ObservationFact::WorkerReport {
                violated_ids: vec![],
                inconclusive_ids: vec![],
                invocation_id: InvocationId("inv-refused".into()),
                request_id: rid.clone(),
                classification: ReportClassification::Failure {
                    code: "commit_screen_refused".into(),
                },
                reason_code: Some("commit_screen_refused".into()),
                detail: None,
                report: None,
                log: None,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    // The retried writer then finished with a non-refused report: the
    // newest producing outcome is a verdict that consumed the refusal,
    // so nothing forwards.
    insert_writer(
        &store,
        &e,
        "inv-retried",
        "req-retried",
        InvocationState::Done,
    );
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e.clone()),
            fact: ObservationFact::WorkerReport {
                violated_ids: vec![],
                inconclusive_ids: vec![],
                invocation_id: InvocationId("inv-retried".into()),
                request_id: "req-retried".into(),
                classification: ReportClassification::Success,
                reason_code: None,
                detail: None,
                report: None,
                log: None,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    let request = store
        .transact(|tx| tx.request(&rid))
        .unwrap()
        .expect("the admitted request row exists");
    let body = build_request_body(
        &store,
        &dispatch_profile(&state_root, &src),
        &request,
        "inv-fresh",
        NOW + 1,
    )
    .unwrap();
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    let TaskBody::Coding { constraints, .. } = &wire.task else {
        panic!("expected coding task: {:?}", wire.task)
    };
    assert!(
        constraints
            .iter()
            .all(|c| !c.starts_with(REFUSAL_CONSTRAINT_PREFIX)),
        "a consumed refusal forwards nothing: {constraints:?}"
    );
}

/// The empty-produce requeue drains behind the same outstanding-outbox
/// rule the terminal arms apply (`maybe_publish` holds the ordering by
/// sitting behind its own outstanding gate): a pending delivery-bound
/// intent reconciles before the producing role is re-driven — the
/// requeue never mints a fresh request ahead of the write the lane
/// still owes (#641). Once the receipt settles the intent the
/// level-triggered re-assessment re-runs and the requeue proceeds.
#[test]
fn an_empty_produce_requeue_defers_behind_the_outstanding_outbox() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (w, e, rid) = admit_ex_cfg(&store, "v2-empty-defer", vec![], vec![], vec![], &cfg);
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    seed_nothing_produced_collection(&store, &rid, "inv-current");
    park_waiting_reason(&store, &e, WaitingReason::Reconciliation);
    // A pending delivery-bound intent the lane still owes — the
    // outbox write the requeue must wait behind (`host_write`
    // granted, so the intent is still attemptable).
    let action_id = store
        .transact(|tx| {
            let action_id = tx.alloc_id("act")?;
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: action_id.clone(),
                    work_id: w.clone(),
                    host: cfg.host.repository.host.clone(),
                    repository: cfg.host.repository.clone(),
                    role: ActorRole::Publication,
                    actor: cfg.host.actors[0].actor.clone(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: "work/w".into(),
                        target_branch: "main".into(),
                        title: "t".into(),
                        body: String::new(),
                    },
                    payload_digest: "digest".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq,
                },
            })?;
            Ok(action_id)
        })
        .unwrap();

    record_worker_report(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        &rid,
        ReportClassification::Success,
    );

    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Waiting,
        "the requeue defers behind the outstanding intent: {exec:?}"
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == e && d.reason == "outbox_reconciliation"),
        "the deferral is recorded against the Execution"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .all(|r| r.execution_id != e || r.request_id == rid),
        "no re-drive request mints ahead of the write"
    );

    // The reconciled receipt retires the intent (durable update — a
    // `HostActionResult` observation would also move the publish
    // lane's own stages, which is not what this arm isolates); the
    // level-triggered sweep then re-runs the requeue.
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id,
                status: HostActionStatus::Applied,
                authenticated_actor: None,
                effects: vec![],
            })
        })
        .unwrap();
    sweep(&store, &config(), NOW + 5).unwrap();

    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Ready,
        "the drained outbox releases the requeue: {exec:?}"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.execution_id == e
                && r.role == InvocationRole::Coding
                && r.request_id != rid),
        "the re-drive mints once the write reconciled"
    );
}

/// A `failure` report whose writer's produce evidence already landed
/// never fails the Execution: the produce lane owns its outcome — a
/// `max_turns_reached` writer can still have committed a publishable head
/// (v0.3 §6.4). The gate keys on the recorded artifact digests, not
/// the wait reason: even with the reason pinned to the gate's
/// `reconciliation` precondition, the landed `Present` holds the
/// report as evidence — no settle is attempted and no outbox
/// deferral is recorded while the pending host write still owns the
/// stage.
#[test]
fn a_terminal_report_never_fails_a_writer_whose_produce_landed() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (_w, e, rid) = admit_ex_cfg(&store, "v2-terminal-produced", vec![], vec![], vec![], &cfg);
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    park_waiting(&store, &e);
    authorize_push(&store);
    record_artifact_fact(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        ArtifactFact::Present {
            digest: "cd".repeat(32),
        },
        NOW,
    );
    let pending = store
        .transact(|tx| tx.action_intents())
        .unwrap()
        .into_iter()
        .find(|i| matches!(i.action, HostAction::PushRef { .. }))
        .expect("the landed produce recorded a push_ref intent");
    assert_eq!(pending.status, HostActionStatus::Pending);
    // Pin the gate's wait-reason precondition so the digest check —
    // not the reason ordering — is what holds the report back.
    park_waiting_reason(&store, &e, WaitingReason::Reconciliation);

    record_worker_report(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        &rid,
        ReportClassification::Failure {
            code: "max_turns_reached".into(),
        },
    );

    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Waiting,
        "produce evidence keeps the publish lane's ownership: {exec:?}"
    );
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::Reconciliation),
        "the pinned reason stands — the report changed nothing: {exec:?}"
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .all(|d| d.execution_id != e),
        "the digest guard skipped the settle before the outbox deferral ran"
    );
}

/// A collision detected on the bounded-recovery lane that defers for
/// an outstanding host write is no longer a recovery wait: the
/// refused slot can never hold the bound evidence, so the deferred
/// settle takes the Execution off `artifact_recovery` at once. The
/// recovery pass stops charging attempts and the sweep can never
/// settle the slot as `artifact_recovery_exhausted` — the reconciling
/// receipt lands `artifact_unfulfillable`, the same terminal outcome
/// the finish path records.
#[test]
fn a_deferred_unfulfillable_refusal_leaves_the_recovery_lane() {
    let root = tmp_root("unfulfillable-defer-recovery");
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (_w, e, rid) = admit_ex_cfg(
        &store,
        "v2-unfulfillable-defer-recovery",
        vec![],
        vec![],
        vec![],
        &cfg,
    );
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    park_waiting(&store, &e);

    // The recovery lane: a Missing fact parks the Execution in
    // `artifact_recovery` exactly as a finish-time recoverable absence
    // does.
    record_artifact_fact(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        ArtifactFact::Missing,
        NOW,
    );
    assert_eq!(
        execution(&store, &e).waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "the missing artifact parked the Execution on the recovery lane"
    );

    // The publish chain records a `push_ref` intent that stays
    // `pending` — the delivery-bound effect the settle must wait on.
    authorize_push(&store);
    record_artifact_fact(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        ArtifactFact::Present {
            digest: "ab".repeat(32),
        },
        NOW + 1,
    );
    let pending = store
        .transact(|tx| tx.action_intents())
        .unwrap()
        .into_iter()
        .find(|i| matches!(i.action, HostAction::PushRef { .. }))
        .expect("the publish chain recorded a push_ref intent");
    assert_eq!(pending.status, HostActionStatus::Pending);

    // The artifact is lost again while the write drains: the Execution
    // re-enters the recovery lane with the intent still outstanding.
    record_artifact_fact(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        ArtifactFact::Missing,
        NOW + 2,
    );
    assert_eq!(
        execution(&store, &e).waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "the re-lost artifact re-parked the Execution on the recovery lane"
    );

    // The recovery pass reports the structural refusal while the write
    // is outstanding: the settle defers — and the Execution leaves the
    // recovery lane at once, waiting on the outbox like every other
    // deferred terminal outcome.
    record_artifact_fact(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        ArtifactFact::Unfulfillable {
            reason: "required artifact path is tracked repository content".into(),
        },
        NOW + 3,
    );
    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Waiting,
        "the outstanding host write defers the terminal failure: {exec:?}"
    );
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::Reconciliation),
        "the deferred settle waits on the outbox, not on recovery: {exec:?}"
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == e && d.reason == "outbox_reconciliation"),
        "the deferred settle explains itself as outbox reconciliation"
    );

    // The recovery pass no longer selects it: the refused slot never
    // consumes the bounded-recovery budget.
    let sup = Supervisor::new(
        PosixProcessControl,
        root.join("workspaces"),
        vec!["true".into()],
        config(),
    );
    sup.run_recovery(&store, NOW + 4).unwrap();
    assert_eq!(
        execution(&store, &e).recovery_attempts_used,
        0,
        "a decided refusal is never charged a recovery attempt"
    );

    // Even fully spent, the lane no longer applies: the sweep cannot
    // settle the refused slot as exhausted recovery.
    store
        .transact(|tx| {
            let mut next = tx.execution(&e)?.expect("execution exists");
            let expected = next.state.clone();
            next.recovery_attempts_used = next.budget.artifact_recovery_attempts;
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: expected,
            })
        })
        .unwrap();
    sweep(&store, &config(), NOW + 5).unwrap();
    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Waiting,
        "a refused slot never settles as artifact_recovery_exhausted: {exec:?}"
    );

    // The reconciling receipt lands the deferred refusal: same
    // terminal outcome as the finish path.
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(exec.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostActionResult {
                action_id: pending.action_id.clone(),
                authenticated_actor: None,
                status: HostActionStatus::Failed {
                    reason: "transport lost".into(),
                },
                effects: vec![],
            },
            observed_unix_seconds: NOW + 6,
        },
        NOW + 6,
    )
    .unwrap();
    let exec = execution(&store, &e);
    assert_eq!(exec.state, ExecutionState::Failed);
    assert_eq!(
        exec.terminal_code.as_deref(),
        Some("artifact_unfulfillable"),
        "the deferred refusal, never recovery exhaustion: {exec:?}"
    );
}

/// Persist the durable v2 request body for `request_id` — the marker
/// `worker_request_body` reads to classify the dispatch as v2 for the
/// `artifact.json` manifest-slot rule. Same stored shape
/// `record_terminal_only_v2_invocation` writes, minus the Invocation:
/// the caller owns the writer row.
fn save_v2_request_body(
    store: &SqliteStore,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    request_id: &str,
    invocation_id: &str,
    base: &str,
) {
    let repository = WireRepository {
        host: "fixture".into(),
        repository: "repo".into(),
    };
    let mut wire = WorkerRequestV2 {
        format_version: WORKER_REQUEST_V2_FORMAT.into(),
        request_id: request_id.into(),
        invocation_id: invocation_id.into(),
        request_digest: String::new(),
        store_id: store.transact(|tx| tx.store_id()).unwrap().0,
        work_id: work_id.0.clone(),
        execution_id: execution_id.0.clone(),
        role: InvocationRole::Coding,
        repository: repository.clone(),
        base: RequestBase {
            repository,
            object: base.into(),
        },
        spec: SpecRef {
            revision: 1,
            digest: store
                .transact(|tx| tx.spec(work_id, Some(1)))
                .unwrap()
                .unwrap()
                .digest,
        },
        workspace: WorkspaceGrant {
            workspace_id: format!("ws-{}", work_id.0),
            mount: "/workspace".into(),
            read_only: false,
        },
        budget: RequestBudget {
            deadline_unix_seconds: NOW + 3600,
            max_runtime_seconds: 1800,
            max_turns: 200,
            max_report_bytes: 1 << 20,
            max_log_bytes: 1 << 25,
            max_verification_commands: 8,
            max_continuation_refs: 4,
        },
        required_capabilities: RequiredCapabilities {
            role: InvocationRole::Coding,
            protocol_versions: vec![WORKER_REQUEST_V2_FORMAT.into()],
            capabilities: vec![],
            resume: "unsupported".into(),
            verification_egress_hosts: vec![],
            verification_writable_paths: vec![],
        },
        continuation: vec![],
        task: TaskBody::Coding {
            goal: GoalRef {
                body_ref: "goal-1".into(),
                media_type: "text/markdown".into(),
                bytes: 4,
                digest: "0".repeat(64),
            },
            issues: vec![],
            constraints: vec![],
            verification_argv: vec![],
        },
    };
    wire.request_digest = wire.digest();
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertWorkerRequestBody {
                body: WorkerRequestBody {
                    request_id: request_id.into(),
                    format_version: WORKER_REQUEST_V2_FORMAT.into(),
                    canonical_body: wire.to_canonical_bytes(),
                    body_digest: wire.digest(),
                },
            })
        })
        .unwrap();
}

/// The recovery-detected half of the refused slot's zero-burn rule:
/// when the bounded-recovery pass itself uncovers the collision — a
/// non-manifest store copy promoted onto a tracked slot — the
/// refusal takes the Execution off the lane exactly like a
/// finish-detected one. The discovering pass charges no attempt: the
/// settle defers onto the outstanding write as outbox
/// reconciliation, no further pass selects the Execution, and the
/// reconciling receipt lands `artifact_unfulfillable`.
#[test]
fn a_recovery_detected_refusal_charges_no_attempt() {
    let root = tmp_root("unfulfillable-recovery-defer");
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (w, e, rid) = admit_ex_cfg(
        &store,
        "v2-unfulfillable-recovery-defer",
        vec![],
        vec![],
        vec![],
        &cfg,
    );
    let (_src, base, newer) = git_source(&root);
    let inv_current = InvocationId("inv-current".into());
    // The v2 durable shape: the saved request body is what marks the
    // `artifact.json` slot as bound-manifest territory for the
    // collision rule, and the acknowledged handoff names the produced
    // commit the pending push intent carries.
    save_v2_request_body(&store, &w, &e, &rid, "inv-current", &base);
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    // A v2 dispatch always owes the collected report fact — the
    // `absent` classification the deferred sweep would record — and
    // the collision settle reads it before the secondary artifact
    // evidence (#826): a non-terminal report lets the refusal stand
    // on its own.
    record_worker_report(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        &rid,
        ReportClassification::Absent,
    );
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: "inv-current/artifact.json".into(),
                    invocation_id: inv_current.clone(),
                    request_id: rid.clone(),
                    work_id: w.clone(),
                    execution_id: e.clone(),
                    base: base.clone(),
                    produced: Some(newer.clone()),
                    manifest_digest: Some("ab".repeat(32)),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: seq,
                },
                expected_seq: 0,
            })
        })
        .unwrap();
    park_waiting(&store, &e);

    // A recoverable absence parks the Execution on the lane; the
    // publish chain then leaves a delivery-bound intent outstanding —
    // the write the terminal settle must defer behind — and a second
    // loss re-parks the lane.
    record_artifact_fact(&store, &e, &inv_current, ArtifactFact::Missing, NOW);
    authorize_push(&store);
    record_artifact_fact(
        &store,
        &e,
        &inv_current,
        ArtifactFact::Present {
            digest: "ab".repeat(32),
        },
        NOW + 1,
    );
    let pending = store
        .transact(|tx| tx.action_intents())
        .unwrap()
        .into_iter()
        .find(|i| matches!(i.action, HostAction::PushRef { .. }))
        .expect("the publish chain recorded a push_ref intent");
    assert_eq!(pending.status, HostActionStatus::Pending);
    record_artifact_fact(&store, &e, &inv_current, ArtifactFact::Missing, NOW + 2);
    assert_eq!(
        execution(&store, &e).waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "the re-lost artifact re-parked the Execution on the recovery lane"
    );

    // A real workspace whose index still tracks `artifact.json` while
    // the worktree entry is absent, and a non-manifest store copy the
    // recovery pass promotes onto the slot — tracked *content*, never
    // supersede-able manifest debris (#826 class E).
    let sup = Supervisor::new(
        PosixProcessControl,
        root.join("workspaces"),
        vec!["true".into()],
        config(),
    );
    let ws = sup.workspace_of(&w);
    std::fs::create_dir_all(&ws).unwrap();
    git(&ws, &["init", "-b", "main"]);
    git(&ws, &["config", "user.email", "t@t"]);
    git(&ws, &["config", "user.name", "t"]);
    std::fs::write(ws.join("artifact.json"), "repository content\n").unwrap();
    git(&ws, &["add", "artifact.json"]);
    git(&ws, &["commit", "-m", "track artifact.json"]);
    std::fs::remove_file(ws.join("artifact.json")).unwrap();
    let store_dir = ws.join(".artifact-store");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(store_dir.join("artifact.json"), "foreign bytes\n").unwrap();

    // The discovering pass: the promoted non-manifest copy reports
    // the structural refusal, the settle defers onto the outstanding
    // write, and the refused slot never consumes the policy — no
    // attempt is charged.
    sup.run_recovery(&store, NOW + 3).unwrap();
    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Waiting,
        "the outstanding host write defers the terminal failure: {exec:?}"
    );
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::Reconciliation),
        "the deferred settle waits on the outbox, not on recovery: {exec:?}"
    );
    assert_eq!(
        exec.recovery_attempts_used, 0,
        "a refused slot is never charged a recovery attempt: {exec:?}"
    );
    assert!(
        store
            .transact(|tx| tx.observations_for_execution(&e))
            .unwrap()
            .iter()
            .any(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::Artifact {
                        invocation_id,
                        state: ArtifactFact::Unfulfillable { .. },
                        ..
                    } if invocation_id == &inv_current
                )
            }),
        "the recovery pass reported the structural refusal to Core"
    );

    // Off the lane, the pass selects nothing and still charges nothing.
    sup.run_recovery(&store, NOW + 4).unwrap();
    assert_eq!(
        execution(&store, &e).recovery_attempts_used,
        0,
        "the decided refusal keeps consuming no recovery attempts"
    );

    // The reconciling receipt lands the deferred refusal: the same
    // terminal outcome the finish path records.
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(exec.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostActionResult {
                action_id: pending.action_id.clone(),
                authenticated_actor: None,
                status: HostActionStatus::Failed {
                    reason: "transport lost".into(),
                },
                effects: vec![],
            },
            observed_unix_seconds: NOW + 5,
        },
        NOW + 5,
    )
    .unwrap();
    let exec = execution(&store, &e);
    assert_eq!(exec.state, ExecutionState::Failed);
    assert_eq!(
        exec.terminal_code.as_deref(),
        Some("artifact_unfulfillable"),
        "the deferred refusal, never recovery exhaustion: {exec:?}"
    );
}

/// The same lane handoff the collision deferral applies (#826): a
/// refused writer's terminal report settling behind an outstanding
/// host write leaves the recovery lane too — an Execution kept on
/// `artifact_recovery` would keep being selected, burn attempts, and
/// settle `artifact_recovery_exhausted` ahead of the outbox, masking
/// the request-level `worker_report_failure` the deferral is holding.
#[test]
fn a_deferred_report_failure_leaves_the_recovery_lane() {
    let root = tmp_root("deferred-report-debris");
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (w, e, rid) = admit_ex_cfg(
        &store,
        "v2-deferred-report-debris",
        vec![],
        vec![],
        vec![],
        &cfg,
    );
    let (_src, base, newer) = git_source(&root);
    let inv_current = InvocationId("inv-current".into());
    save_v2_request_body(&store, &w, &e, &rid, "inv-current", &base);
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: "inv-current/artifact.json".into(),
                    invocation_id: inv_current.clone(),
                    request_id: rid.clone(),
                    work_id: w.clone(),
                    execution_id: e.clone(),
                    base: base.clone(),
                    produced: Some(newer.clone()),
                    manifest_digest: Some("ab".repeat(32)),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: seq,
                },
                expected_seq: 0,
            })
        })
        .unwrap();
    park_waiting(&store, &e);

    // A recoverable absence parks the lane; the publish chain then
    // leaves a delivery-bound intent outstanding — the write the
    // terminal report settle must defer behind — and a second loss
    // re-parks the lane.
    record_artifact_fact(&store, &e, &inv_current, ArtifactFact::Missing, NOW);
    authorize_push(&store);
    record_artifact_fact(
        &store,
        &e,
        &inv_current,
        ArtifactFact::Present {
            digest: "ab".repeat(32),
        },
        NOW + 1,
    );
    let pending = store
        .transact(|tx| tx.action_intents())
        .unwrap()
        .into_iter()
        .find(|i| matches!(i.action, HostAction::PushRef { .. }))
        .expect("the publish chain recorded a push_ref intent");
    assert_eq!(pending.status, HostActionStatus::Pending);
    record_artifact_fact(&store, &e, &inv_current, ArtifactFact::Missing, NOW + 2);
    assert_eq!(
        execution(&store, &e).waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "the re-lost artifact re-parked the Execution on the recovery lane"
    );

    // The writer's refused terminal report lands: the settle defers
    // onto the outstanding write — and leaves the recovery lane,
    // never burning an attempt nor risking an exhaustion settle
    // ahead of the receipt.
    record_worker_report(
        &store,
        &e,
        &inv_current,
        &rid,
        ReportClassification::Failure {
            code: "invalid_request".into(),
        },
    );
    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Waiting,
        "the outstanding host write defers the report failure: {exec:?}"
    );
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::Reconciliation),
        "the deferred report settle waits on the outbox, not on recovery: {exec:?}"
    );
    assert_eq!(
        exec.recovery_attempts_used, 0,
        "a decided request burns no recovery attempt: {exec:?}"
    );

    // The reconciling receipt lands the request-level outcome the
    // report carried — never recovery exhaustion.
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(exec.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostActionResult {
                action_id: pending.action_id.clone(),
                authenticated_actor: None,
                status: HostActionStatus::Failed {
                    reason: "transport lost".into(),
                },
                effects: vec![],
            },
            observed_unix_seconds: NOW + 5,
        },
        NOW + 5,
    )
    .unwrap();
    let exec = execution(&store, &e);
    assert_eq!(exec.state, ExecutionState::Failed);
    assert_eq!(
        exec.terminal_code.as_deref(),
        Some("worker_report_failure"),
        "the deferred report outcome, never recovery exhaustion: {exec:?}"
    );
}

/// A settle deferred on the outbox is decided, not recovering (#826):
/// a late artifact fact landing while the deferral stands must not
/// re-park the Execution on `artifact_recovery` — the sweep's
/// exhaustion bound would then hold a settle the deferred terminal
/// outcome already owns.
#[test]
fn a_deferred_settle_is_never_re_parked_onto_the_recovery_lane() {
    let root = tmp_root("deferred-settle-repark");
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: false,
    };
    let (w, e, rid) = admit_ex_cfg(
        &store,
        "v2-deferred-settle-repark",
        vec![],
        vec![],
        vec![],
        &cfg,
    );
    let (_src, base, newer) = git_source(&root);
    let inv_current = InvocationId("inv-current".into());
    save_v2_request_body(&store, &w, &e, &rid, "inv-current", &base);
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: "inv-current/artifact.json".into(),
                    invocation_id: inv_current.clone(),
                    request_id: rid.clone(),
                    work_id: w.clone(),
                    execution_id: e.clone(),
                    base: base.clone(),
                    produced: Some(newer.clone()),
                    manifest_digest: Some("ab".repeat(32)),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: seq,
                },
                expected_seq: 0,
            })
        })
        .unwrap();
    park_waiting(&store, &e);
    record_artifact_fact(&store, &e, &inv_current, ArtifactFact::Missing, NOW);
    authorize_push(&store);
    record_artifact_fact(
        &store,
        &e,
        &inv_current,
        ArtifactFact::Present {
            digest: "ab".repeat(32),
        },
        NOW + 1,
    );
    let pending = store
        .transact(|tx| tx.action_intents())
        .unwrap()
        .into_iter()
        .find(|i| matches!(i.action, HostAction::PushRef { .. }))
        .expect("the publish chain recorded a push_ref intent");
    record_artifact_fact(&store, &e, &inv_current, ArtifactFact::Missing, NOW + 2);
    record_worker_report(
        &store,
        &e,
        &inv_current,
        &rid,
        ReportClassification::Failure {
            code: "invalid_request".into(),
        },
    );
    let exec = execution(&store, &e);
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::Reconciliation),
        "the deferred report settle waits on the outbox: {exec:?}"
    );

    // A late artifact fact landing while the deferral stands must not
    // move the wait back onto the recovery lane.
    record_artifact_fact(&store, &e, &inv_current, ArtifactFact::Missing, NOW + 3);
    let exec = execution(&store, &e);
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::Reconciliation),
        "a deferred settle is decided, not recovering: {exec:?}"
    );

    // The reconciling receipt still lands the deferred request-level
    // outcome.
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(exec.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostActionResult {
                action_id: pending.action_id.clone(),
                authenticated_actor: None,
                status: HostActionStatus::Failed {
                    reason: "transport lost".into(),
                },
                effects: vec![],
            },
            observed_unix_seconds: NOW + 5,
        },
        NOW + 5,
    )
    .unwrap();
    let exec = execution(&store, &e);
    assert_eq!(exec.state, ExecutionState::Failed);
    assert_eq!(
        exec.terminal_code.as_deref(),
        Some("worker_report_failure"),
        "the deferred report outcome survived the late fact: {exec:?}"
    );
}

/// The sweep's own backstop for the same rule (#826): an Execution
/// carrying an `outbox_reconciliation` deferral is never settled
/// `artifact_recovery_exhausted`, however it came to sit on the
/// recovery lane — the deferred terminal outcome owns the settle.
#[test]
fn an_outbox_deferred_execution_is_never_recovery_exhausted() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_w, e, _rid) = admit(&store, "v2-deferred-sweep-guard", vec![]);
    park_waiting(&store, &e);
    let inv_current = InvocationId("inv-current".into());
    record_artifact_fact(&store, &e, &inv_current, ArtifactFact::Missing, NOW);
    assert_eq!(
        execution(&store, &e).waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "the missing artifact parked the lane"
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::RecordDeferral {
                execution_id: e.clone(),
                reason: "outbox_reconciliation".into(),
                diagnostic: "a terminal settle is holding on the outbox".into(),
            })
        })
        .unwrap();

    // Past every recovery deadline and attempt bound the deferred
    // Execution is left alone — its settle waits on the outbox.
    sweep(&store, &config(), NOW + 10_000_000).unwrap();
    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Waiting,
        "the deferred Execution outlives the recovery bound: {exec:?}"
    );
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "the sweep did not settle the deferred Execution: {exec:?}"
    );
}

/// The bound keeps pricing a pass that does not end the wait: the
/// only stored copy is bound to a superseded Invocation — foreign to
/// the producing writer — so the pass promotes nothing, reports no
/// verdict at all, and stays bounded recovery, charged after its
/// reports prove the wait continued. Every later pass that re-finds
/// the same foreign-only store is charged again — the attempt bound,
/// not only the deadline, prices the loop.
#[test]
fn a_lane_bound_recovery_pass_still_charges_an_attempt() {
    let root = tmp_root("lane-bound-refusal");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e, rid) = admit(&store, "v2-lane-bound-refusal", vec![]);
    let (_src, base, _newer) = git_source(&root);
    let inv_current = InvocationId("inv-current".into());
    // Two resolved writers share the `artifact.json` requirement, but
    // only the superseded one's request carries the durable v2 body —
    // the tracked-slot rule reads it — so the promoted foreign
    // manifest is superseded shim debris under `inv-stale` (#826
    // class D) and an opaque foreign file under the producing
    // `inv-current`.
    insert_writer(&store, &e, "inv-stale", "rid-stale", InvocationState::Done);
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    insert_request(
        &store,
        &w,
        &e,
        "rid-stale",
        InvocationRole::Coding,
        serde_json::json!({}),
    );
    save_v2_request_body(&store, &w, &e, "rid-stale", "inv-stale", &base);
    park_waiting(&store, &e);
    record_artifact_fact(&store, &e, &inv_current, ArtifactFact::Missing, NOW);
    assert_eq!(
        execution(&store, &e).waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "the producing writer's missing artifact parked the lane"
    );

    // A tracked slot whose worktree entry is absent, and a store
    // copy bound to the superseded writer — foreign to the producing
    // `inv-current`, so the pass promotes nothing: a foreign copy
    // supersedes nothing and is never written (#826).
    let sup = Supervisor::new(
        PosixProcessControl,
        root.join("workspaces"),
        vec!["true".into()],
        config(),
    );
    let ws = sup.workspace_of(&w);
    std::fs::create_dir_all(&ws).unwrap();
    git(&ws, &["init", "-b", "main"]);
    git(&ws, &["config", "user.email", "t@t"]);
    git(&ws, &["config", "user.name", "t"]);
    std::fs::write(ws.join("artifact.json"), "repository content\n").unwrap();
    git(&ws, &["add", "artifact.json"]);
    git(&ws, &["commit", "-m", "track artifact.json"]);
    std::fs::remove_file(ws.join("artifact.json")).unwrap();
    let store_dir = ws.join(".artifact-store");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(
        store_dir.join("artifact.json"),
        serde_json::json!({
            "format_version": "taisan.worker.artifact/1",
            "worker": "taisan-worker-claude",
            "request_id": "other-execution:inv:0",
            "invocation_id": "inv-foreign",
            "status": "success",
        })
        .to_string(),
    )
    .unwrap();

    // The pass reports nothing — a foreign-only store promotes no
    // copy and manufactures no verdict — the Execution stays on the
    // lane, and the attempt is charged after the reports: in-flight
    // recovery like any other.
    sup.run_recovery(&store, NOW + 1).unwrap();
    let exec = execution(&store, &e);
    assert_eq!(
        exec.state,
        ExecutionState::Waiting,
        "a pass with nothing to promote settles nothing: {exec:?}"
    );
    assert_eq!(
        exec.waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "the Execution stays on the recovery lane: {exec:?}"
    );
    assert_eq!(
        exec.recovery_attempts_used, 1,
        "a pass that leaves the Execution on the lane is charged: {exec:?}"
    );
    assert!(
        !ws.join("artifact.json").exists(),
        "the superseded writer's bound copy is foreign to the producing writer — never promoted"
    );
    assert!(
        !store
            .transact(|tx| tx.observations_for_execution(&e))
            .unwrap()
            .iter()
            .any(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::Artifact {
                        state: ArtifactFact::ManifestDebris { .. },
                        ..
                    }
                )
            }),
        "no debris verdict is manufactured for a copy that was never promoted"
    );

    // The stale debris is re-found on every pass; the attempt bound
    // keeps applying until it — not the deadline — prices the loop
    // out.
    sup.run_recovery(&store, NOW + 2).unwrap();
    assert_eq!(
        execution(&store, &e).recovery_attempts_used,
        2,
        "each lane-bound debris pass keeps consuming the bound"
    );
}

/// Superseding root debris is the producing writer's move alone: a
/// superseded Invocation sharing the required set must never write
/// the slot — and nobody may copy the root file onto itself (a
/// self-copy truncates it). Here the root holds foreign debris while
/// only the stale writer has a bound store copy, so the pass leaves
/// the file byte-for-byte untouched.
#[test]
fn a_superseded_writers_store_copy_never_rewrites_the_slot() {
    let root = tmp_root("supersede-writer-gate");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e, rid) = admit(&store, "v2-supersede-gate", vec![]);
    let (_src, base, _newer) = git_source(&root);
    // inv-stale (superseded, v2) owns the store copy; inv-current is
    // the producing writer and holds nothing in the stores.
    insert_writer(&store, &e, "inv-stale", "rid-stale", InvocationState::Done);
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    insert_request(
        &store,
        &w,
        &e,
        "rid-stale",
        InvocationRole::Coding,
        serde_json::json!({}),
    );
    save_v2_request_body(&store, &w, &e, "rid-stale", "inv-stale", &base);
    save_v2_request_body(&store, &w, &e, &rid, "inv-current", &base);
    park_waiting(&store, &e);
    record_artifact_fact(
        &store,
        &e,
        &InvocationId("inv-current".into()),
        ArtifactFact::Missing,
        NOW,
    );

    let sup = Supervisor::new(
        PosixProcessControl,
        root.join("workspaces"),
        vec!["true".into()],
        config(),
    );
    let ws = sup.workspace_of(&w);
    std::fs::create_dir_all(&ws).unwrap();
    git(&ws, &["init", "-b", "main"]);
    git(&ws, &["config", "user.email", "t@t"]);
    git(&ws, &["config", "user.name", "t"]);
    std::fs::write(
        ws.join("artifact.json"),
        serde_json::json!({
            "format_version": "taisan.worker.artifact/1",
            "worker": "taisan-worker-claude",
            "request_id": "other-execution:inv:0",
            "invocation_id": "inv-foreign",
            "status": "success",
        })
        .to_string(),
    )
    .unwrap();
    git(&ws, &["add", "artifact.json"]);
    git(&ws, &["commit", "-m", "track foreign manifest"]);
    let store_dir = ws.join(".artifact-store");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(
        store_dir.join("artifact.json"),
        serde_json::json!({
            "format_version": "taisan.worker.artifact/1",
            "worker": "taisan-worker-claude",
            "request_id": "rid-stale",
            "invocation_id": "inv-stale",
            "status": "success",
        })
        .to_string(),
    )
    .unwrap();
    let before = std::fs::read(ws.join("artifact.json")).unwrap();

    sup.run_recovery(&store, NOW + 1).unwrap();

    assert_eq!(
        std::fs::read(ws.join("artifact.json")).unwrap(),
        before,
        "no invocation may rewrite the slot except the producing writer"
    );
    assert!(
        store
            .transact(|tx| tx.observations_for_execution(&e))
            .unwrap()
            .iter()
            .any(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::Artifact {
                        invocation_id,
                        state: ArtifactFact::ManifestDebris { .. },
                        ..
                    } if invocation_id.0 == "inv-current"
                )
            }),
        "the producing writer still reports the debris verdict"
    );
}

/// The supersede rule is the slot's verdict, not the foreign binding
/// (#826): an untracked opaque `artifact.json` — bytes that are not
/// this invocation's evidence — reads `Missing` like the absent slot,
/// so the producing writer's pass promotes its bound store copy over
/// it rather than letting a non-manifest payload shadow the copy to
/// exhaustion.
#[test]
fn an_untracked_opaque_slot_yields_to_the_producing_writers_bound_copy() {
    let root = tmp_root("supersede-opaque-slot");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e, rid) = admit(&store, "v2-supersede-opaque", vec![]);
    let (_src, base, _newer) = git_source(&root);
    let inv_current = InvocationId("inv-current".into());
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    save_v2_request_body(&store, &w, &e, &rid, "inv-current", &base);
    park_waiting(&store, &e);
    record_artifact_fact(&store, &e, &inv_current, ArtifactFact::Missing, NOW);

    let sup = Supervisor::new(
        PosixProcessControl,
        root.join("workspaces"),
        vec!["true".into()],
        config(),
    );
    let ws = sup.workspace_of(&w);
    std::fs::create_dir_all(&ws).unwrap();
    git(&ws, &["init", "-b", "main"]);
    git(&ws, &["config", "user.email", "t@t"]);
    git(&ws, &["config", "user.name", "t"]);
    // The root slot holds untracked non-manifest bytes — worker output
    // debris, never repository content and never this invocation's
    // evidence.
    std::fs::write(ws.join("artifact.json"), "not a manifest\n").unwrap();
    let bound = serde_json::json!({
        "format_version": "taisan.worker.artifact/1",
        "worker": "taisan-worker-claude",
        "request_id": rid,
        "invocation_id": "inv-current",
        "status": "success",
    })
    .to_string();
    let store_dir = ws.join(".artifact-store");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(store_dir.join("artifact.json"), &bound).unwrap();

    sup.run_recovery(&store, NOW + 1).unwrap();

    assert_eq!(
        std::fs::read_to_string(ws.join("artifact.json")).unwrap(),
        bound,
        "the bound store copy superseded the non-evidence slot bytes"
    );
    assert!(
        store
            .transact(|tx| tx.observations_for_execution(&e))
            .unwrap()
            .iter()
            .any(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::Artifact {
                        invocation_id,
                        state: ArtifactFact::Present { .. },
                        ..
                    } if invocation_id.0 == "inv-current"
                )
            }),
        "the promoted copy reports its own Present verdict"
    );
}

/// The same gate's protected direction (#826): a *tracked* opaque
/// `artifact.json` is repository content — class E `Unfulfillable` —
/// so the producing writer's pass reports the refusal but never
/// writes over it, bound store copy or not.
#[test]
fn a_tracked_opaque_slot_is_never_rewritten_by_recovery() {
    let root = tmp_root("supersede-tracked-opaque");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e, rid) = admit(&store, "v2-supersede-tracked", vec![]);
    let (_src, base, _newer) = git_source(&root);
    let inv_current = InvocationId("inv-current".into());
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    save_v2_request_body(&store, &w, &e, &rid, "inv-current", &base);
    park_waiting(&store, &e);
    record_artifact_fact(&store, &e, &inv_current, ArtifactFact::Missing, NOW);

    let sup = Supervisor::new(
        PosixProcessControl,
        root.join("workspaces"),
        vec!["true".into()],
        config(),
    );
    let ws = sup.workspace_of(&w);
    std::fs::create_dir_all(&ws).unwrap();
    git(&ws, &["init", "-b", "main"]);
    git(&ws, &["config", "user.email", "t@t"]);
    git(&ws, &["config", "user.name", "t"]);
    std::fs::write(ws.join("artifact.json"), "repository content\n").unwrap();
    git(&ws, &["add", "artifact.json"]);
    git(&ws, &["commit", "-m", "track opaque artifact.json"]);
    let bound = serde_json::json!({
        "format_version": "taisan.worker.artifact/1",
        "worker": "taisan-worker-claude",
        "request_id": rid,
        "invocation_id": "inv-current",
        "status": "success",
    })
    .to_string();
    let store_dir = ws.join(".artifact-store");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(store_dir.join("artifact.json"), &bound).unwrap();

    sup.run_recovery(&store, NOW + 1).unwrap();

    assert_eq!(
        std::fs::read_to_string(ws.join("artifact.json")).unwrap(),
        "repository content\n",
        "tracked repository content is never written over"
    );
    assert!(
        store
            .transact(|tx| tx.observations_for_execution(&e))
            .unwrap()
            .iter()
            .any(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::Artifact {
                        invocation_id,
                        state: ArtifactFact::Unfulfillable { .. },
                        ..
                    } if invocation_id.0 == "inv-current"
                )
            }),
        "the class E refusal was still reported"
    );
}

/// The absent-slot pick never takes directory precedence over the
/// bound copy (#826): a `.checkpoints` opaque payload sits ahead of
/// `.artifact-store` in the walk, but promoting it onto the tracked
/// slot would read `Unfulfillable` — a fast-fail ahead of the bound
/// copy that exists. The pass promotes the bound copy instead.
#[test]
fn an_absent_slot_promotes_the_bound_copy_over_earlier_debris() {
    let root = tmp_root("absent-slot-bound-pick");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e, rid) = admit(&store, "v2-absent-slot-pick", vec![]);
    let (_src, base, _newer) = git_source(&root);
    let inv_current = InvocationId("inv-current".into());
    // inv-stale (superseded) shares the required set: its earlier
    // iteration must not land a checkpoint copy ahead of the
    // producing writer's bound store copy either.
    insert_writer(&store, &e, "inv-stale", "rid-stale", InvocationState::Done);
    insert_writer(&store, &e, "inv-current", &rid, InvocationState::Done);
    insert_request(
        &store,
        &w,
        &e,
        "rid-stale",
        InvocationRole::Coding,
        serde_json::json!({}),
    );
    save_v2_request_body(&store, &w, &e, "rid-stale", "inv-stale", &base);
    save_v2_request_body(&store, &w, &e, &rid, "inv-current", &base);
    park_waiting(&store, &e);
    record_artifact_fact(&store, &e, &inv_current, ArtifactFact::Missing, NOW);

    let sup = Supervisor::new(
        PosixProcessControl,
        root.join("workspaces"),
        vec!["true".into()],
        config(),
    );
    let ws = sup.workspace_of(&w);
    std::fs::create_dir_all(&ws).unwrap();
    git(&ws, &["init", "-b", "main"]);
    git(&ws, &["config", "user.email", "t@t"]);
    git(&ws, &["config", "user.name", "t"]);
    // The slot is tracked but the worktree entry is absent — the
    // class D setup — while `.checkpoints` holds an opaque payload
    // ahead of the bound `.artifact-store` copy in walk order.
    std::fs::write(ws.join("artifact.json"), "repository content\n").unwrap();
    git(&ws, &["add", "artifact.json"]);
    git(&ws, &["commit", "-m", "track artifact.json"]);
    std::fs::remove_file(ws.join("artifact.json")).unwrap();
    let checkpoints = ws.join(".checkpoints");
    std::fs::create_dir_all(&checkpoints).unwrap();
    std::fs::write(checkpoints.join("artifact.json"), "checkpoint debris\n").unwrap();
    let bound = serde_json::json!({
        "format_version": "taisan.worker.artifact/1",
        "worker": "taisan-worker-claude",
        "request_id": rid,
        "invocation_id": "inv-current",
        "status": "success",
    })
    .to_string();
    let store_dir = ws.join(".artifact-store");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(store_dir.join("artifact.json"), &bound).unwrap();

    sup.run_recovery(&store, NOW + 1).unwrap();

    assert_eq!(
        std::fs::read_to_string(ws.join("artifact.json")).unwrap(),
        bound,
        "the bound store copy wins over the earlier-precedence checkpoint payload"
    );
    let observations = store
        .transact(|tx| tx.observations_for_execution(&e))
        .unwrap();
    let facts: Vec<&ArtifactFact> = observations
        .iter()
        .filter_map(|o| match &o.fact {
            ObservationFact::Artifact { state, .. } => Some(state),
            _ => None,
        })
        .collect();
    assert!(
        facts
            .iter()
            .any(|f| matches!(f, ArtifactFact::Present { .. })),
        "the promoted bound copy reported Present: {facts:?}"
    );
    assert!(
        !facts
            .iter()
            .any(|f| matches!(f, ArtifactFact::Unfulfillable { .. })),
        "no opaque checkpoint payload was promoted into a fast-fail: {facts:?}"
    );
}

/// A cancel committed while declared verification work is pending
/// does not skip the owned child: the bounded verification run still
/// executes and records its result while the Execution is stopping,
/// and the terminal release comes only afterwards — never while a
/// child could still be running.
#[test]
fn a_cancel_with_pending_verification_accounts_for_the_owned_child_before_release() {
    let root = tmp_root("cancel-verify");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let (w, e, rid) = admit_ex(
        &store,
        "v2-cancel-verify",
        vec![],
        vec![vec!["git".into(), "rev-parse".into(), "HEAD".into()]],
        vec![],
    );
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        v2_argv("clean-exit", &["--git-commit"]),
    );
    sup.consume_requests(&store, NOW).unwrap();
    poll_to_done(&sup, &store, &rid);

    // Cancel while the acknowledged artifact's declared verification
    // has not run yet: the Execution enters stopping but is not
    // released — the writer proof and the owned child both precede
    // the terminal commit.
    let version = store.transact(|tx| tx.work(&w)).unwrap().unwrap().version;
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "v2-cancel-verify-1".into(),
            body: CommandBody::Cancel {
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    assert_ne!(
        execution(&store, &e).state,
        ExecutionState::Cancelled,
        "cancel is not an immediate release"
    );

    // The handoff sweep still drives the acknowledged artifact's
    // declared verification — the owned child runs inside its
    // bounded call and its result is recorded as evidence before any
    // release.
    sup.drive_handoffs_scoped(&store, None, &mut || NOW, None)
        .unwrap();
    let inv = invocation_for(&store, &rid).expect("invocation recorded");
    let aid = format!("{}/artifact.json", inv.id.0);
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), 1, "the verification child was accounted");
    assert_eq!(
        results[0].result,
        VerificationOutcome::Pass,
        "{:?}",
        results[0]
    );

    // Only now can the Execution settle: the writer was already
    // proven stopped and every owned child is accounted.
    for _ in 0..40 {
        sup.run_once(&store, NOW).unwrap();
        sweep(&store, &config(), NOW).unwrap();
        if execution(&store, &e).state == ExecutionState::Cancelled {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(execution(&store, &e).state, ExecutionState::Cancelled);
    // The recorded verification is final: a later sweep never
    // duplicates the child or its evidence.
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), 1, "recorded terminal results are final");
}

/// §14.5 bounds the 30 min verification profile by the Execution
/// deadline: the immutable wire `deadline_unix_seconds` clamps the
/// per-command timeout, so a command can never outlive the budget the
/// request granted. A spent deadline bounds the run to zero — the
/// command times out immediately and records `Inconclusive`, the same
/// evidence a real timeout reports, never a pass.
#[test]
fn v2_verification_timeout_is_bounded_by_the_execution_deadline() {
    let root = tmp_root("verify-v2-deadline");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _base, _newer) = git_source(&root);
    let argv: Vec<Vec<String>> = vec![vec!["sh".into(), "-c".into(), "true".into()]];
    let (_w, _e, rid) = admit_ex(&store, "v2-verify-deadline", vec![], argv, vec![]);
    let sup = supervisor_v2_argv(
        &root,
        &state_root,
        &src,
        v2_argv("clean-exit", &["--git-commit"]),
    );
    sup.consume_requests(&store, NOW).unwrap();
    drive_to_done(&sup, &store, &rid);
    sup.drive_handoffs_scoped(&store, None, &mut || NOW, None)
        .unwrap();

    let inv = invocation_for(&store, &rid).expect("invocation recorded");
    let row = handoff_row(&store, &inv.id);
    assert_eq!(row.state, HandoffState::Acknowledged, "{row:?}");
    let wire = WorkerRequestV2::parse(&request_body(&store, &rid).canonical_body).unwrap();
    let deadline = wire.budget.deadline_unix_seconds;

    let bounds = |now| {
        workloop_exec::handoff::verification_bounds(&store, &row.artifact_id, now)
            .unwrap()
            .0
    };
    // The request's whole budget remains: the full 30 min profile.
    assert_eq!(bounds(NOW), Duration::from_secs(30 * 60));
    // One second remains: the deadline clamps below the profile.
    assert_eq!(bounds(deadline - 1), Duration::from_secs(1));
    // The deadline is spent: no command may run at all.
    assert_eq!(bounds(deadline), Duration::ZERO);
    assert_eq!(bounds(deadline + 600), Duration::ZERO);
}

// #604 independent Stage C verification probes (report.md P01–P04).
// Recovered verbatim from the independent review; each asserts the
// publication/lifecycle contract the named finding violated.
#[test]
fn independent_review_done_fix_with_present_artifact_waits_for_ack() {
    let items = bound_only_set("verification_argv[0]");
    let mut cfg = stamped_cfg(&items);
    // The review lane is orthogonal evidence — this test exercises
    // the invariant gate's completion rule alone.
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-mech-unpub", ic_argv("[]"), true, &cfg, items);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);

    // The fix writer resolves `Done` having produced a new commit —
    // the newest acknowledged handoff, hence the artifact the lane
    // assesses — carrying its own `Present` produce evidence and a
    // bound `pass` row for the stamped slot.
    let fix_artifact = "inv-fix/artifact.json";
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-fix".into()),
                    request_id: "req-fix".into(),
                    execution_id: rig.execution_id.clone(),
                    role: InvocationRole::Fix,
                    state: InvocationState::Done,
                    process_identity: None,
                    descendants: vec![],
                    required_artifacts: vec![RequiredArtifact {
                        kind: "artifact.json".into(),
                        path: "artifact.json".into(),
                        expected_digest: None,
                    }],
                    evidence_refs: vec![],
                },
            })
        })
        .unwrap();
    rig.store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: fix_artifact.into(),
                    invocation_id: InvocationId("inv-fix".into()),
                    request_id: "req-fix".into(),
                    work_id: rig.work_id.clone(),
                    execution_id: rig.execution_id.clone(),
                    base: rig.base.clone(),
                    produced: None,
                    manifest_digest: None,
                    state: HandoffState::ExportStarted,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: seq,
                },
                expected_seq: 0,
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId("inv-fix".into()),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Present {
                            digest: "cd".repeat(32),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            })?;
            Ok(())
        })
        .unwrap();

    // The first revision shipped — an applied `push_ref` whose
    // `RefPublished` read-back binds the accepted head — while the
    // fix's republish failed and owns a persisted retry intent: the
    // publish chain waits out the backoff, so no stage re-mint
    // covers the gap.
    rig.store
        .transact(|tx| {
            let seq_a = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-push-p1".into(),
                    work_id: rig.work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: config().host.actors[0].actor.clone(),
                    action: HostAction::PushRef {
                        branch: format!("work/{}", rig.work_id.0),
                        produced: rig.head.clone(),
                        expected_prior: None,
                    },
                    payload_digest: "digest".into(),
                    status: HostActionStatus::Applied,
                    authenticated_actor: None,
                    effects: vec![NormalizedEffectFact::RefPublished {
                        repository: repo(),
                        branch: format!("work/{}", rig.work_id.0),
                        produced: rig.head.clone(),
                        observed: rig.head.clone(),
                        relation: RefRelation::Equal,
                    }],
                    created_seq: seq_a,
                },
            })?;
            Ok(())
        })
        .unwrap();
    park_waiting(&rig.store, &rig.execution_id);

    for _ in 0..20 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "the unpublished produced revision holds completion: {e:?}"
    );
}

#[test]
fn independent_review_passing_sibling_does_not_hide_unavailable_requirement() {
    for (tag, requirements) in [
        (
            "unavailable-first",
            ["verification_argv[0]", "verification_argv[1]"],
        ),
        (
            "unavailable-last",
            ["verification_argv[1]", "verification_argv[0]"],
        ),
    ] {
        let items = vec![InvariantItem::Bound(InvariantItemBody {
            id: "tests-pass".into(),
            proof: InvariantProof {
                mechanical: requirements.iter().map(|id| id.to_string()).collect(),
            },
        })];
        let cfg = stamped_cfg(&items);
        let rig = assess_rig_full(tag, ic_argv("[]"), true, &cfg, items);
        let reference = workloop_core::domain::artifact_ref(&rig.artifact_id);
        let argv = vec!["cargo".to_string(), "test".to_string()];
        let refused_digest = workloop_core::domain::refused_verification_env_digest(
            &argv,
            &rig.produced,
            &reference,
        );
        seed_verification_row(
            &rig.store,
            "vr-refused",
            &rig.artifact_id,
            "verification_argv[0]",
            &["cargo", "test"],
            &rig.produced,
            &refused_digest,
            VerificationOutcome::Inconclusive,
        );
        seed_verification_row(
            &rig.store,
            "vr-pass",
            &rig.artifact_id,
            "verification_argv[1]",
            &["cargo", "clippy"],
            &rig.produced,
            "env-1",
            VerificationOutcome::Pass,
        );
        writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
        for _ in 0..15 {
            sweep(&rig.store, &cfg, NOW).unwrap();
        }
        let result = execution(&rig.store, &rig.execution_id);
        assert_eq!(
            result.state,
            ExecutionState::Paused,
            "{tag}: only the unavailable requirement remains unresolved: {result:?}"
        );
    }
}

#[test]
fn independent_review_unstamped_work_rejects_unapproved_proof_retrofit() {
    let rig = assess_rig_full(
        "legacy-retrofit",
        ic_argv(r#"[{"id":"no-todo","verdict":"conforms"}]"#),
        true,
        &config(),
        mixed_set("verification_argv[0]"),
    );
    let unstamped = rig
        .store
        .transact(|tx| {
            let work = tx.work(&rig.work_id)?.unwrap();
            Ok::<_, workloop_core::store::StoreError>(
                tx.spec(&work.id, Some(work.approved_spec))?
                    .unwrap()
                    .payload
                    .invariant_set
                    .is_none(),
            )
        })
        .unwrap();
    assert!(unstamped);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert!(
        !facts.iter().any(|(complete, items)| *complete
            && items.contains(&("tests-pass".into(), AssessmentVerdict::Positive))),
        "a retained spec never approved a machine verdict for tests-pass: {facts:?}"
    );
}

#[test]
fn independent_review_pending_mixed_checks_coverage_before_push() {
    let items = mixed_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full(
        "mixed-uncovered-push",
        ic_argv(r#"[{"id":"tests-pass","verdict":"conforms"}]"#),
        false,
        &cfg,
        items,
    );
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    authorize_push(&rig.store);
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    park_waiting(&rig.store, &rig.execution_id);
    for _ in 0..15 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let pushed = rig
        .store
        .transact(|tx| {
            Ok(tx.action_intents()?.into_iter().any(|intent| {
                intent.work_id == rig.work_id && matches!(intent.action, HostAction::PushRef { .. })
            }))
        })
        .unwrap();
    assert!(
        !pushed,
        "success envelope cannot publish with missing semantic coverage and a prohibited machine claim"
    );
}

/// The spec the rig admitted carries no stamped invariant set — the
/// legacy shape every unstamped-spec contract reads.
fn assert_unstamped(rig: &AssessRig) {
    let unstamped = rig
        .store
        .transact(|tx| {
            let work = tx.work(&rig.work_id)?.unwrap();
            Ok::<_, workloop_core::store::StoreError>(
                tx.spec(&work.id, Some(work.approved_spec))?
                    .unwrap()
                    .payload
                    .invariant_set
                    .is_none(),
            )
        })
        .unwrap();
    assert!(unstamped, "the rig's spec must be the unstamped shape");
}

/// Unstamped-spec consistency: the effective invariant set an
/// unapproved spec grants is fixed at request mint — the shipped body
/// is the semantic-only set, so the worker, the collection classifier,
/// and the binder all judge the same contract and no proof-item
/// capability is demanded.
#[test]
fn an_unstamped_spec_mints_the_semantic_only_set() {
    let rig = assess_rig_full(
        "legacy-semset",
        ic_argv(IC_CONFORMS),
        true,
        &config(),
        mixed_set("verification_argv[0]"),
    );
    assert_unstamped(&rig);
    let rid = run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let body = request_body(&rig.store, &rid);
    let wire = WorkerRequestV2::parse(&body.canonical_body).unwrap();
    let TaskBody::InvariantCheck { invariant_set, .. } = wire.task else {
        panic!("expected invariant_check task: {:?}", wire.task)
    };
    let degraded = InvariantSetBody::new(
        invariant_set.id.clone(),
        invariant_set.revision,
        vec![
            InvariantItem::Id("tests-pass".into()),
            InvariantItem::Id("no-todo".into()),
        ],
    );
    assert_eq!(
        invariant_set.digest,
        degraded.wire_digest(),
        "an unstamped spec ships the semantic-only set"
    );
    assert!(
        !wire
            .required_capabilities
            .capabilities
            .iter()
            .any(|c| c == INVARIANT_SET_PROOF_ITEMS_CAPABILITY),
        "an unapproved set demands no proof grammar: {:?}",
        wire.required_capabilities.capabilities
    );
}

/// Complete semantic claims on the unstamped set publish and complete
/// — the same contract the classifier judged at ingestion.
#[test]
fn an_unstamped_spec_publishes_on_complete_semantic_claims() {
    let mut cfg = config();
    // The review lane is orthogonal evidence — this probe exercises
    // the invariant gate's completion rule alone.
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full(
        "legacy-publish",
        ic_argv(IC_CONFORMS),
        true,
        &cfg,
        mixed_set("verification_argv[0]"),
    );
    assert_unstamped(&rig);
    authorize_push(&rig.store);
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    park_waiting(&rig.store, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert!(
        facts.iter().any(|(complete, items)| *complete
            && items.contains(&("tests-pass".into(), AssessmentVerdict::Positive))
            && items.contains(&("no-todo".into(), AssessmentVerdict::Positive))),
        "complete semantic claims bind a complete assessment: {facts:?}"
    );
    assert!(
        work_intents(&rig).iter().any(|i| matches!(
            &i.action,
            HostAction::PushRef { produced, .. } if produced.object == rig.produced
        )),
        "complete claims publish the produced revision"
    );
    apply_push_intent(&rig);
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: rig.change.clone(),
                head: rig.head.clone(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Succeeded {
            break;
        }
    }
    assert_eq!(
        execution(&rig.store, &rig.execution_id).state,
        ExecutionState::Succeeded,
        "complete claims publish and the work completes"
    );
}

/// Incomplete semantic claims never mint a PushRef — missing coverage
/// stays unproven, never a partial pass.
#[test]
fn an_unstamped_spec_never_publishes_on_incomplete_claims() {
    let cfg = config();
    let rig = assess_rig_full(
        "legacy-partial",
        ic_argv(r#"[{"id":"no-todo","verdict":"conforms"}]"#),
        true,
        &cfg,
        mixed_set("verification_argv[0]"),
    );
    assert_unstamped(&rig);
    authorize_push(&rig.store);
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    park_waiting(&rig.store, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert!(
        !facts.iter().any(|(complete, _)| *complete),
        "missing coverage is never a complete assessment: {facts:?}"
    );
    assert!(
        !work_intents(&rig)
            .iter()
            .any(|i| matches!(&i.action, HostAction::PushRef { .. })),
        "incomplete claims never publish"
    );
}

/// The same contract on the pending-produced subject: the check
/// judged the produced revision while the accepted head is still the
/// base — the pre-publication shape the `PendingProduced` arm routes.
/// Incomplete claims classify `invalid` at ingestion (coverage is
/// part of the claim the classification verifies), so the lane owes
/// the subject a bounded recheck, never a PushRef.
#[test]
fn an_unstamped_spec_never_publishes_a_pending_subject_on_incomplete_claims() {
    let cfg = config();
    let rig = assess_rig_full(
        "legacy-pending-incomp",
        ic_argv(r#"[{"id":"no-todo","verdict":"conforms"}]"#),
        false,
        &cfg,
        mixed_set("verification_argv[0]"),
    );
    // The produced revision is pending: the accepted head is the base.
    open_change_target(
        &rig.store,
        &rig.work_id,
        &rig.change,
        &CommitRevision::new(repo(), rig.base.clone()).unwrap(),
        "main",
    );
    assert_unstamped(&rig);
    authorize_push(&rig.store);
    let rid = run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    assert_eq!(
        check_bound_produced(&rig, &rid),
        rig.produced,
        "the check judges the pending produced revision"
    );
    park_waiting(&rig.store, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    assert!(
        !work_intents(&rig)
            .iter()
            .any(|i| matches!(&i.action, HostAction::PushRef { .. })),
        "incomplete claims never publish the pending subject: {:?}",
        work_intents(&rig)
    );
}

/// The mirror for complete claims on the pending subject: the check's
/// `success` verdict authorizes the publish — it judged the exact
/// revision the publish lands — and once the published revision is
/// the head the deferred bind lands, the lane reads the complete
/// positive assessment, and the work completes. This is the
/// publish-then-bind order the `PendingProduced` arm documents.
#[test]
fn an_unstamped_spec_publishes_a_pending_subject_on_complete_claims() {
    let mut cfg = config();
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full(
        "legacy-pending-pub",
        ic_argv(IC_CONFORMS),
        false,
        &cfg,
        mixed_set("verification_argv[0]"),
    );
    open_change_target(
        &rig.store,
        &rig.work_id,
        &rig.change,
        &CommitRevision::new(repo(), rig.base.clone()).unwrap(),
        "main",
    );
    assert_unstamped(&rig);
    authorize_push(&rig.store);
    let rid = run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    assert_eq!(
        check_bound_produced(&rig, &rid),
        rig.produced,
        "the check judges the pending produced revision"
    );
    park_waiting(&rig.store, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    assert!(
        work_intents(&rig).iter().any(|i| matches!(
            &i.action,
            HostAction::PushRef { produced, .. } if produced.object == rig.produced
        )),
        "the judged pending revision publishes: {:?}",
        work_intents(&rig)
    );
    apply_push_intent(&rig);
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: rig.change.clone(),
                head: rig.head.clone(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Succeeded {
            break;
        }
    }
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert!(
        facts.iter().any(|(complete, _)| *complete),
        "the deferred bind lands once the judged revision is the head: {facts:?}"
    );
    assert_eq!(
        execution(&rig.store, &rig.execution_id).state,
        ExecutionState::Succeeded,
        "the work completes on the bound assessment"
    );
}

/// Marker-authority parity (r4834732847): a `Pass` recorded under a
/// bound-marker `environment_digest` proves nothing binder-side either
/// — the same exclusion `mechanical_item_verdict` applies at the gate.
/// A marker-bound row bound as request evidence can never complete an
/// assessment, so the lane never publishes on it.
#[test]
fn a_marker_bound_pass_proves_nothing_at_bind() {
    let items = mixed_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full(
        "ic-markpass-bind",
        ic_argv(r#"[{"id":"no-todo","verdict":"conforms"}]"#),
        true,
        &cfg,
        items,
    );
    seed_verification_row(
        &rig.store,
        "vr-mark",
        &rig.artifact_id,
        "verification_argv[0]",
        &["cargo", "test"],
        &rig.produced,
        &deadline_bound_marker(),
        VerificationOutcome::Pass,
    );
    authorize_push(&rig.store);
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    park_waiting(&rig.store, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert!(
        facts.iter().any(|(complete, _)| !*complete),
        "the binder ran and recorded the incomplete assessment — the refusal \
         is the binder's own verdict, not only the gate's: {facts:?}"
    );
    assert!(
        !facts
            .iter()
            .any(|(complete, items)| *complete && items.iter().any(|i| i.0 == "tests-pass")),
        "a marker-bound pass is never proven at bind: {facts:?}"
    );
    assert!(
        !work_intents(&rig)
            .iter()
            .any(|i| matches!(&i.action, HostAction::PushRef { .. })),
        "a marker-bound pass never publishes"
    );
}

/// The mirror: a `Fail` under a bound marker is corrupt evidence too —
/// it binds no mechanical Negative item and never publishes.
#[test]
fn a_marker_bound_fail_binds_no_negative_item() {
    let items = mixed_set("verification_argv[0]");
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full(
        "ic-markfail-bind",
        ic_argv(r#"[{"id":"no-todo","verdict":"conforms"}]"#),
        true,
        &cfg,
        items,
    );
    seed_verification_row(
        &rig.store,
        "vr-mark",
        &rig.artifact_id,
        "verification_argv[0]",
        &["cargo", "test"],
        &rig.produced,
        &deadline_bound_marker(),
        VerificationOutcome::Fail,
    );
    authorize_push(&rig.store);
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    park_waiting(&rig.store, &rig.execution_id);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert!(
        facts.iter().any(|(complete, _)| !*complete),
        "the binder ran and recorded the incomplete assessment — the refusal \
         is the binder's own verdict, not only the gate's: {facts:?}"
    );
    assert!(
        !facts.iter().any(|(_, items)| items
            .iter()
            .any(|i| i.0 == "tests-pass" && i.1 == AssessmentVerdict::Negative)),
        "a marker-bound fail is never a negative at bind: {facts:?}"
    );
    assert!(
        !work_intents(&rig)
            .iter()
            .any(|i| matches!(&i.action, HostAction::PushRef { .. })),
        "a marker-bound fail never publishes"
    );
}

// ------------------------------------------------------------------
// #772 — the `invariant_violation` pause's three explicit operator
// dispositions. A bare `resume` is the repair disposition: it
// re-drives the bounded fix lane. `--override-invariant` records a
// durable, attributed discharge scoped to the produced revision the
// judgment bound, then releases the lane back to the ordinary
// publish/completion gates once no undischarged item stands —
// the judged negative evidence is never deleted. `cancel` remains
// the termination disposition.
// ------------------------------------------------------------------

const IC_ONE_VIOLATION: &str = r#"[{"id":"no-todo","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]},{"id":"tests-pass","verdict":"conforms"}]"#;
const IC_TWO_VIOLATIONS: &str = r#"[{"id":"no-todo","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]},{"id":"tests-pass","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]}]"#;
const IC_VIOLATION_AND_INCONCLUSIVE: &str = r#"[{"id":"no-todo","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]},{"id":"tests-pass","verdict":"inconclusive"}]"#;
const IC_VIOLATION_AND_UNSUBSTANTIATED: &str = r#"[{"id":"no-todo","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]},{"id":"tests-pass","verdict":"violates"}]"#;

/// The `success` report carrying `items` — member verification makes
/// a `violates` member the confirmed `negative` class (#660).
fn violating_rig(tag: &str, items: &str, with_target: bool, cfg: &WorkloopConfig) -> AssessRig {
    assess_rig_cfg(
        tag,
        v2_argv(
            "clean-exit",
            &["--report-mode", "success", "--invariant-items", items],
        ),
        with_target,
        cfg,
    )
}

/// Drive a violating check to the `invariant_violation` pause and
/// return the pause detail the operator answers.
fn pause_on_violation(rig: &AssessRig) {
    run_assessment_role(rig, 1, InvocationRole::InvariantCheck);
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    if e.state != ExecutionState::Paused {
        let reports = rig
            .store
            .transact(|tx| tx.observations_for_execution(&rig.execution_id))
            .unwrap()
            .into_iter()
            .filter_map(|o| match o.fact {
                ObservationFact::WorkerReport {
                    classification,
                    violated_ids,
                    ..
                } => Some(format!("{classification:?} violated={violated_ids:?}")),
                _ => None,
            })
            .collect::<Vec<_>>();
        let decisions = rig
            .store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap()
            .into_iter()
            .map(|d| format!("{}:{}", d.classification, d.detail))
            .collect::<Vec<_>>();
        let pending = rig
            .store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .into_iter()
            .map(|r| format!("{}:{:?}", r.request_id, r.role))
            .collect::<Vec<_>>();
        panic!(
            "the violation paused: {e:?} reports: {reports:?} decisions: {decisions:?} pending: {pending:?}"
        );
    }
    assert!(
        rig.store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap()
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "the pause is a recorded invariant_violation"
    );
}

/// Issue `resume` against the paused Execution — the Work's live
/// version read at command time, exactly as the CLI binds it.
fn resume_answer(
    rig: &AssessRig,
    key: &str,
    override_invariant: Option<String>,
    rationale: Option<String>,
) -> CommandDecision {
    let version = rig
        .store
        .transact(|tx| tx.work(&rig.work_id))
        .unwrap()
        .expect("work exists")
        .version;
    handle_command(
        &rig.store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: key.into(),
            body: CommandBody::Resume {
                override_invariant,
                rationale,
                note: None,
                work_id: rig.work_id.clone(),
                expected_work_version: version,
                execution_id: rig.execution_id.clone(),
            },
        },
        NOW,
    )
    .unwrap()
}

/// Repair disposition: a bare `resume` on an `invariant_violation`
/// pause answers "fix it" — the Execution requeues with the bounded
/// fix lane's `next_role`, so the next mint is a Fix request, not a
/// re-minted Coding pass that would re-produce the same violation.
#[test]
fn a_bare_resume_on_a_violation_pause_redrives_the_fix_lane() {
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    let rig = violating_rig("ic-resume-repair", IC_ONE_VIOLATION, false, &cfg);
    authorize_push(&rig.store);
    pause_on_violation(&rig);

    let d = resume_answer(&rig, "ic-repair-answer", None, None);
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Queued,
        "the repair answer requeues: {e:?}"
    );
    assert_eq!(
        e.next_role,
        Some(InvocationRole::Fix),
        "the violation pause's repair answer routes the bounded fix lane: {e:?}"
    );

    rig.store
        .transact(|tx| admit_queued(tx, &cfg, &rig.execution_id, NOW + 1))
        .unwrap()
        .expect("the resumed execution re-admits");
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::Fix),
        "the re-driven lane mints a Fix request"
    );
}

/// The repair routing is violation-pause-specific: a pause carrying
/// no `invariant_violation` decision requeues under the default role
/// — `resume` stays the generic continuation it always was.
#[test]
fn a_bare_resume_on_an_unrelated_pause_keeps_the_default_role() {
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    let rig = assess_rig_cfg("ic-resume-plain", ic_argv(IC_CONFORMS), false, &cfg);
    authorize_push(&rig.store);
    rig.store
        .transact(|tx| {
            let mut e = tx.execution(&rig.execution_id)?.expect("execution exists");
            let from = e.state.clone();
            e.state = ExecutionState::Paused;
            e.paused_since_unix_seconds = Some(NOW);
            e.pause_reason = Some("operator hold".into());
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: from,
            })
        })
        .unwrap();

    let d = resume_answer(&rig, "ic-plain-answer", None, None);
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Queued, "{e:?}");
    assert_eq!(
        e.next_role, None,
        "a non-violation pause never routes into the fix lane: {e:?}"
    );
}

/// Override disposition, pre-publication: discharging the only
/// violated item un-pauses into `waiting|reconciliation`, the publish
/// gate re-derives the discharge from the durable decision — the
/// settled negative report itself is never touched — and the pending
/// revision's PushRef mints. Publication then lets completion record
/// an honest outcome naming the override.
#[test]
fn a_violation_override_releases_the_pending_revision_to_publish() {
    let mut cfg = stamped_cfg(&[
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ]);
    cfg.allowed_effects.host_write = true;
    // The review lane is orthogonal evidence — this probe exercises
    // the invariant gate's completion rule alone.
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = violating_rig("ic-override-pub", IC_ONE_VIOLATION, false, &cfg);
    authorize_push(&rig.store);
    pause_on_violation(&rig);

    // The override discharges the judgment, it never rewrites it:
    // snapshot the violation evidence the ledger already carries so
    // the completed lane proves every fact survived verbatim.
    let evidence_facts: Vec<String> = rig
        .store
        .transact(|tx| tx.observations_for_work(&rig.work_id))
        .unwrap()
        .iter()
        .filter(|o| {
            matches!(
                o.fact,
                ObservationFact::WorkerReport { .. } | ObservationFact::Assessment { .. }
            )
        })
        .map(|o| serde_json::to_string(&o.fact).unwrap())
        .collect();
    assert!(
        !evidence_facts.is_empty(),
        "the violation pause owns recorded evidence"
    );

    // Every exit path bills the pause as human-decision waiting —
    // backdate the recorded open span so the override release's
    // charge is observable on the usage row.
    rig.store
        .transact(|tx| {
            let mut e = tx.execution(&rig.execution_id)?.expect("execution exists");
            let from = e.state.clone();
            e.paused_since_unix_seconds = Some(NOW - 120);
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: from,
            })
        })
        .unwrap();

    let d = resume_answer(
        &rig,
        "ic-override-answer",
        Some("no-todo".into()),
        Some("pre-existing TODOs are out of this work's scope".into()),
    );
    let CommandDecision::Accepted {
        effect:
            CommandEffect::InvariantOverridden {
                invariant_id,
                uncovered_remaining,
            },
        ..
    } = d
    else {
        panic!("the override disposition records its effect: {d:?}");
    };
    assert_eq!(invariant_id, "no-todo");
    assert!(
        uncovered_remaining.is_empty(),
        "the only violated item discharged fully"
    );

    // The discharge is durable and attributed: id + produced scope on
    // the signature, the operator's rationale verbatim on the detail.
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    let override_decision = decisions
        .iter()
        .find(|d| d.classification == "invariant_override")
        .expect("the override is a recorded recovery decision");
    let signature = override_decision.signature.clone().unwrap_or_default();
    assert!(
        signature.contains("no-todo") && signature.contains(&rig.produced),
        "the discharge is scoped to the judged produced revision: {signature}"
    );
    assert!(
        override_decision
            .detail
            .contains("pre-existing TODOs are out of this work's scope"),
        "the rationale records verbatim: {}",
        override_decision.detail
    );

    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Waiting, "{e:?}");
    assert_eq!(e.waiting_reason, Some(WaitingReason::Reconciliation));

    // The judged violation is never re-raised once discharged: the
    // publish gate re-evaluates under the discharge and mints the
    // produced revision's PushRef.
    for _ in 0..10 {
        if !work_intents(&rig).is_empty() {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    assert!(
        work_intents(&rig).iter().any(|i| matches!(
            &i.action,
            HostAction::PushRef { produced, .. } if produced.object == rig.produced
        )),
        "the discharged lane publishes the revision the check judged: {:?}",
        work_intents(&rig)
    );
    apply_push_intent(&rig);
    for _ in 0..10 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if work_intents(&rig)
            .iter()
            .any(|i| matches!(&i.action, HostAction::OpenChangeRequest { .. }))
        {
            break;
        }
    }
    // The chained stage effect resolves: the ref is published, the
    // change opens, the head lands — completion then re-evaluates
    // under the discharge.
    open_change_target(&rig.store, &rig.work_id, &rig.change, &rig.head, "main");
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Succeeded {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Succeeded, "{e:?}");
    let detail = e
        .outcome
        .as_ref()
        .and_then(|o| o.detail.clone())
        .unwrap_or_default();
    assert!(
        detail.contains("under operator override: no-todo"),
        "the success record names the discharge honestly: {detail}"
    );

    // Append-only: every evidence fact recorded before the override —
    // the negative report, the negative assessment — is still recorded
    // byte-for-byte after the discharged lane succeeded.
    let after: Vec<String> = rig
        .store
        .transact(|tx| tx.observations_for_work(&rig.work_id))
        .unwrap()
        .iter()
        .filter_map(|o| serde_json::to_string(&o.fact).ok())
        .collect();
    for fact in &evidence_facts {
        assert!(
            after.contains(fact),
            "the override never rewrites the violation evidence"
        );
    }

    // The released pause span billed as human-decision waiting, the
    // same accounting every paused exit path applies.
    let usage = rig
        .store
        .transact(|tx| tx.work_usage(&rig.work_id))
        .unwrap()
        .expect("the release wrote usage");
    assert!(
        usage.human_wait_seconds_total >= 120,
        "the pause span charged to human wait: {usage:?}"
    );
}

/// Override disposition, post-acceptance: the bound assessment's
/// `Negative` item discharges the same way — the completion gate
/// counts it satisfied only under the recorded override, and the
/// lane never re-pauses on the judgment it keeps durably.
#[test]
fn a_violation_override_completes_the_bound_assessment_lane() {
    let mut cfg = stamped_cfg(&[
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ]);
    cfg.allowed_effects.host_write = true;
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = violating_rig("ic-override-head", IC_ONE_VIOLATION, true, &cfg);
    authorize_push(&rig.store);
    pause_on_violation(&rig);

    let d = resume_answer(
        &rig,
        "ic-override-head-answer",
        Some("no-todo".into()),
        Some("accepted by the reviewer on the ticket".into()),
    );
    assert!(
        matches!(
            d,
            CommandDecision::Accepted {
                effect: CommandEffect::InvariantOverridden { .. },
                ..
            }
        ),
        "{d:?}"
    );
    for _ in 0..10 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if !work_intents(&rig).is_empty() {
            break;
        }
    }
    apply_push_intent(&rig);
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        let e = execution(&rig.store, &rig.execution_id);
        if e.state == ExecutionState::Succeeded {
            break;
        }
        assert_ne!(
            e.state,
            ExecutionState::Paused,
            "the discharged judgment never re-pauses the lane: {e:?}"
        );
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Succeeded, "{e:?}");
    let detail = e.outcome.and_then(|o| o.detail.clone()).unwrap_or_default();
    assert!(
        detail.contains("under operator override: no-todo"),
        "the outcome records the discharge, never a clean pass: {detail}"
    );
}

/// A partially-covered override records the discharge but keeps the
/// lane honestly paused: the uncovered item would re-pause on the
/// next gate pass anyway. Discharging it too releases the lane.
#[test]
fn an_uncovered_violation_keeps_the_lane_paused_until_fully_discharged() {
    let mut cfg = stamped_cfg(&[
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ]);
    cfg.allowed_effects.host_write = true;
    let rig = violating_rig("ic-override-partial", IC_TWO_VIOLATIONS, false, &cfg);
    authorize_push(&rig.store);
    pause_on_violation(&rig);

    let d = resume_answer(
        &rig,
        "ic-partial-answer-1",
        Some("no-todo".into()),
        Some("the TODOs predate the work".into()),
    );
    let CommandDecision::Accepted {
        effect:
            CommandEffect::InvariantOverridden {
                uncovered_remaining,
                ..
            },
        ..
    } = d
    else {
        panic!("the partial discharge records its remainder: {d:?}");
    };
    assert_eq!(uncovered_remaining, vec!["tests-pass".to_string()]);
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "a standing uncovered violation keeps the hold: {e:?}"
    );

    // Gate passes never re-drive while uncovered items stand.
    for _ in 0..5 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    assert_eq!(
        execution(&rig.store, &rig.execution_id).state,
        ExecutionState::Paused,
        "the uncovered item holds the pause"
    );

    let d = resume_answer(
        &rig,
        "ic-partial-answer-2",
        Some("tests-pass".into()),
        Some("the failing suite is unrelated to this diff".into()),
    );
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    assert_eq!(
        execution(&rig.store, &rig.execution_id).state,
        ExecutionState::Waiting,
        "fully discharged, the lane re-evaluates"
    );
}

/// The override disposition's refusal matrix — every ineligible or
/// malformed shape is a typed refusal, never a silent no-op: missing
/// or unpaired flags, unknown and unviolated ids, a pause that is
/// not the violation hold, a bound safety invariant, and a repeat
/// discharge of the same item.
#[test]
fn an_override_answer_refuses_ineligible_and_malformed_shapes() {
    // The stamped set is what makes approved-set membership decidable
    // at command time — under it an unknown id refuses before the
    // standing-violation check is even reached. Two standing
    // violations keep the lane paused after one discharge, so the
    // repeat-override refusal reaches the discharge check rather than
    // the generic "not paused" one.
    let mut cfg = stamped_cfg(&[
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
        InvariantItem::Id("lint-clean".into()),
    ]);
    cfg.allowed_effects.host_write = true;
    let rig = assess_rig_full(
        "ic-override-refuse",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "success",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]},{"id":"tests-pass","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]},{"id":"lint-clean","verdict":"conforms"}]"#,
            ],
        ),
        false,
        &cfg,
        vec![
            InvariantItem::Id("no-todo".into()),
            InvariantItem::Id("tests-pass".into()),
            InvariantItem::Id("lint-clean".into()),
        ],
    );
    authorize_push(&rig.store);
    pause_on_violation(&rig);

    let rejected = |d: CommandDecision, needle: &str| {
        let CommandDecision::Rejected {
            reason, evidence, ..
        } = d
        else {
            panic!("expected a typed refusal: {d:?}");
        };
        let evidence = evidence.join("\n");
        assert!(
            evidence.contains(needle),
            "the refusal names {needle:?}: {evidence}"
        );
        reason
    };

    assert_eq!(
        rejected(
            resume_answer(&rig, "ic-ref-1", Some("no-todo".into()), None),
            "requires a rationale"
        ),
        RejectionCode::InvalidRequest
    );
    assert_eq!(
        rejected(
            resume_answer(&rig, "ic-ref-2", None, Some("orphan rationale".into())),
            "without an invariant"
        ),
        RejectionCode::InvalidRequest
    );
    // A non-member id is unvalidated operator input: the durable
    // refusal names its length and digest, never the value itself —
    // the same never-echo treatment the oversized refusal applies.
    let CommandDecision::Rejected {
        reason, evidence, ..
    } = resume_answer(&rig, "ic-ref-3", Some("bogus".into()), Some("r".into()))
    else {
        panic!("a non-member invariant id is a typed refusal");
    };
    assert_eq!(reason, RejectionCode::InvalidRequest);
    let evidence = evidence.join("\n");
    assert!(
        evidence.contains("not in the approved invariant set")
            && evidence.contains("5 bytes")
            && evidence.contains("sha256:"),
        "the refusal names the class, length, and digest: {evidence}"
    );
    assert!(
        !evidence.contains("bogus"),
        "the refusal never echoes the refused value: {evidence}"
    );
    assert_eq!(
        rejected(
            resume_answer(
                &rig,
                "ic-ref-4",
                Some("lint-clean".into()),
                Some("r".into())
            ),
            "not among the standing violated items"
        ),
        RejectionCode::InvalidRequest
    );

    // The id itself is bounded like every audit field: blank is
    // malformed, and an oversized value refuses with its length and
    // digest — never the value itself.
    assert_eq!(
        rejected(
            resume_answer(&rig, "ic-ref-4a", Some("  ".into()), Some("r".into())),
            "override invariant id is blank"
        ),
        RejectionCode::InvalidRequest
    );
    let oversized = "x".repeat(2049);
    let CommandDecision::Rejected {
        reason, evidence, ..
    } = resume_answer(&rig, "ic-ref-4b", Some(oversized.clone()), Some("r".into()))
    else {
        panic!("an oversized invariant id is a typed refusal");
    };
    assert_eq!(reason, RejectionCode::InvalidRequest);
    let evidence = evidence.join("\n");
    assert!(
        evidence.contains("exceeds 2048 bytes") && evidence.contains("sha256:"),
        "the refusal names the bound and the digest: {evidence}"
    );
    assert!(
        !evidence.contains(&oversized),
        "the refusal never echoes the refused value"
    );

    // A pause that is not the violation hold refuses the override
    // entirely — the disposition answers that pause alone.
    let store = SqliteStore::in_memory(1).unwrap();
    let (w2, e2, _r) = admit(&store, "ic-override-nonviol", vec![]);
    store
        .transact(|tx| {
            let mut e = tx.execution(&e2)?.expect("execution exists");
            let from = e.state.clone();
            e.state = ExecutionState::Paused;
            e.paused_since_unix_seconds = Some(NOW);
            e.pause_reason = Some("operator hold".into());
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: from,
            })
        })
        .unwrap();
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "ic-ref-nonviol".into(),
            body: CommandBody::Resume {
                override_invariant: Some("no-todo".into()),
                rationale: Some("r".into()),
                note: None,
                work_id: w2,
                expected_work_version: 1,
                execution_id: e2,
            },
        },
        NOW,
    )
    .unwrap();
    assert_eq!(
        rejected(d, "not paused on an invariant violation"),
        RejectionCode::Ineligible
    );

    // A repeat discharge of the same item refuses — the recorded
    // override already covers it.
    let d = resume_answer(
        &rig,
        "ic-ref-5",
        Some("no-todo".into()),
        Some("pre-existing TODOs".into()),
    );
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    assert_eq!(
        rejected(
            resume_answer(
                &rig,
                "ic-ref-6",
                Some("no-todo".into()),
                Some("again".into())
            ),
            "already discharged"
        ),
        RejectionCode::InvalidRequest
    );
}

/// A `proof:`-bound item is machine-verified safety evidence — the
/// operator-override disposition refuses it by name, whatever the
/// check's member verdict claimed.
#[test]
fn a_proof_bound_invariant_refuses_the_override() {
    // Only a stamped spec carries machine-proof authority — under an
    // unstamped one `proof:` degrades to a semantic item the approval
    // never granted (#602 Stage C), so this shape is the only place
    // the refusal exists.
    let items = mixed_set("verification_argv[0]");
    let mut cfg = stamped_cfg(&items);
    cfg.allowed_effects.host_write = true;
    let rig = assess_rig_full(
        "ic-override-bound",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "success",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]}]"#,
            ],
        ),
        false,
        &cfg,
        items,
    );
    // The bound item's machine evidence must resolve before the
    // checker's semantic verdict can settle the lane — a pending
    // `proof:` requirement holds every check mint.
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    authorize_push(&rig.store);
    // The lane mints and dispatches its own check — `run_once`
    // consumes the pending request the pass minted — so the loop
    // simply waits out the violation pause.
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the semantic violation paused: {e:?}"
    );

    let d = resume_answer(
        &rig,
        "ic-bound-answer",
        Some("tests-pass".into()),
        Some("the suite is flaky".into()),
    );
    let CommandDecision::Rejected {
        reason, evidence, ..
    } = d
    else {
        panic!("a bound invariant refuses the override: {d:?}");
    };
    assert_eq!(reason, RejectionCode::InvalidRequest);
    let evidence = evidence.join("\n");
    assert!(
        evidence.contains("proof-bound"),
        "the refusal names why no operator call discharges it: {evidence}"
    );
}

/// Fail-closed by construction (#772): an `invariant_violation`
/// pause whose judged evidence is unenumerable — a check report
/// recorded before `violated_ids` existed, or pruned since — can
/// never be discharged: the standing set is empty and the override
/// refuses instead of releasing on nothing.
#[test]
fn a_violation_without_item_evidence_stays_paused() {
    let items = mixed_set("verification_argv[0]");
    let mut cfg = stamped_cfg(&items);
    cfg.allowed_effects.host_write = true;
    let rig = assess_rig_cfg(
        "ic-override-unenumerable",
        v2_argv("clean-exit", &["--report-mode", "success"]),
        false,
        &cfg,
    );
    // The pause as a legacy hold reads: the recorded decision names
    // the violation class but no enumerable item evidence stands —
    // discharge can never be derived from nothing.
    rig.store
        .transact(|tx| {
            let mut e = tx.execution(&rig.execution_id)?.expect("execution exists");
            let from = e.state.clone();
            e.state = ExecutionState::Paused;
            e.paused_since_unix_seconds = Some(NOW);
            e.pause_reason = Some("invariant check report classified negative".into());
            e.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: from,
            })?;
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRecoveryDecision {
                decision: RecoveryDecision {
                    id: new_id("rd"),
                    work_id: rig.work_id.clone(),
                    execution_id: Some(rig.execution_id.clone()),
                    classification: "invariant_violation".into(),
                    signature: None,
                    prerequisites: vec![RepairPrerequisite::OperatorDecision],
                    detail: "invariant check report classified negative".into(),
                    usage_after: serde_json::json!({}),
                    seq,
                },
            })
        })
        .unwrap();

    let d = resume_answer(
        &rig,
        "ic-legacy-answer",
        Some("no-todo".into()),
        Some("accept the TODOs".into()),
    );
    let CommandDecision::Rejected {
        reason, evidence, ..
    } = d
    else {
        panic!("an unenumerable violation refuses the override: {d:?}");
    };
    assert_eq!(reason, RejectionCode::Ineligible);
    let evidence = evidence.join("\n");
    assert!(
        evidence.contains("no standing invariant violation"),
        "the refusal names the unenumerable evidence: {evidence}"
    );
    assert_eq!(
        execution(&rig.store, &rig.execution_id).state,
        ExecutionState::Paused,
        "the unenumerable violation keeps the hold"
    );
}

/// Repair end-to-end (#772 review): a report-judged violation records
/// no failed `VerificationResult` row and no review judgment, so
/// unless the settled negative items themselves bind as origin
/// evidence the re-driven Fix request refuses
/// `request.evidence_missing` and the repair lane stalls on the
/// dispatch floor instead of running.
#[test]
fn a_repair_fix_binds_the_judged_violations_as_origin_evidence() {
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    let rig = violating_rig("ic-repair-evidence", IC_ONE_VIOLATION, false, &cfg);
    authorize_push(&rig.store);
    pause_on_violation(&rig);

    let d = resume_answer(&rig, "ic-repair-evidence-answer", None, None);
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    rig.store
        .transact(|tx| admit_queued(tx, &cfg, &rig.execution_id, NOW + 1))
        .unwrap()
        .expect("the resumed execution re-admits");
    let fix_request = rig
        .store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.role == InvocationRole::Fix)
        .expect("the repair answer mints a Fix request");

    rig.sup.run_once(&rig.store, NOW + 2).unwrap();

    let refusals = dispatch_refusals(&rig.store, &rig.work_id);
    assert!(
        !refusals
            .iter()
            .any(|(code, _)| code == "request.evidence_missing"),
        "the repair fix binds the judged violation, never refuses evidence_missing: {refusals:?}"
    );
    let wire =
        WorkerRequestV2::parse(&request_body(&rig.store, &fix_request.request_id).canonical_body)
            .unwrap();
    let TaskBody::Fix { origin, .. } = &wire.task else {
        panic!("the repair request is a fix: {:?}", wire.task);
    };
    let FixOrigin::Prepublication { failed_evidence } = origin.as_ref() else {
        panic!("the repair origin is bound evidence: {origin:?}");
    };
    assert!(
        failed_evidence
            .iter()
            .any(|e| e.kind == "invariant" && e.evidence_id.contains("no-todo")),
        "the judged violation binds as invariant evidence: {failed_evidence:?}"
    );
}

/// A `violates` + `inconclusive` mixed report (#772 review):
/// discharging the violated item must not authorize the pending
/// publish — the sibling `inconclusive` is settled "could not prove"
/// evidence on the same revision, so the lane settles under the same
/// `invariant_unproven` terminal every unproven pending revision takes
/// rather than publishing or parking at `waiting` forever.
#[test]
fn an_override_with_a_sibling_inconclusive_settles_the_pending_revision_unproven() {
    let mut cfg = stamped_cfg(&[
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ]);
    cfg.allowed_effects.host_write = true;
    let rig = violating_rig(
        "ic-override-mixed",
        IC_VIOLATION_AND_INCONCLUSIVE,
        false,
        &cfg,
    );
    authorize_push(&rig.store);
    pause_on_violation(&rig);

    let d = resume_answer(
        &rig,
        "ic-mixed-answer",
        Some("no-todo".into()),
        Some("the TODOs predate the work".into()),
    );
    assert!(
        matches!(
            d,
            CommandDecision::Accepted {
                effect: CommandEffect::InvariantOverridden { .. },
                ..
            }
        ),
        "{d:?}"
    );

    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state.is_terminal() {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Failed, "{e:?}");
    assert_eq!(
        e.terminal_code.as_deref(),
        Some("invariant_unproven"),
        "the settled inconclusive item settles the lane unproven: {e:?}"
    );
}

/// The same mixed verdicts on the bound head: the discharged
/// `Negative` stops pausing the lane, and the remaining
/// `Inconclusive` item — invisible to `complete` because a settled
/// violation sealed it false — must still reach the unproven
/// terminal instead of wedging between the incomplete and satisfied
/// shapes (#772 review).
#[test]
fn an_override_with_a_sibling_inconclusive_settles_the_bound_head_unproven() {
    let mut cfg = stamped_cfg(&[
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ]);
    cfg.allowed_effects.host_write = true;
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = violating_rig(
        "ic-override-mixed-head",
        IC_VIOLATION_AND_INCONCLUSIVE,
        true,
        &cfg,
    );
    authorize_push(&rig.store);
    pause_on_violation(&rig);

    let d = resume_answer(
        &rig,
        "ic-mixed-head-answer",
        Some("no-todo".into()),
        Some("accepted on the ticket".into()),
    );
    assert!(
        matches!(
            d,
            CommandDecision::Accepted {
                effect: CommandEffect::InvariantOverridden { .. },
                ..
            }
        ),
        "{d:?}"
    );

    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        let e = execution(&rig.store, &rig.execution_id);
        if e.state.is_terminal() {
            break;
        }
        assert_ne!(
            e.state,
            ExecutionState::Paused,
            "the discharged judgment never re-pauses the lane: {e:?}"
        );
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Failed, "{e:?}");
    assert_eq!(
        e.terminal_code.as_deref(),
        Some("invariant_unproven"),
        "{e:?}"
    );
}

/// A refs-empty `violates` claim left standing after its substantiated
/// sibling is discharged is still an unfalsifiable, unsettled judgment
/// (#793 review): it can never settle the `invariant_unproven`
/// terminal a genuine `inconclusive` member earns — the lane owes the
/// pending revision the same bounded recheck an all-unsubstantiated
/// report takes.
#[test]
fn a_discharged_violation_with_an_unsubstantiated_claim_redrives_the_pending_revision() {
    let mut cfg = stamped_cfg(&[
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ]);
    cfg.allowed_effects.host_write = true;
    let rig = violating_rig(
        "ic-override-noref",
        IC_VIOLATION_AND_UNSUBSTANTIATED,
        false,
        &cfg,
    );
    authorize_push(&rig.store);
    pause_on_violation(&rig);
    let (violated_ids, inconclusive_ids) = negative_report_sets(&rig);
    assert_eq!(violated_ids.as_slice(), ["no-todo", "tests-pass"]);
    assert_eq!(
        inconclusive_ids.as_slice(),
        ["tests-pass"],
        "the refs-empty claim adjudicates inconclusive"
    );

    let d = resume_answer(
        &rig,
        "ic-noref-answer",
        Some("no-todo".into()),
        Some("the TODOs predate the work".into()),
    );
    assert!(
        matches!(
            d,
            CommandDecision::Accepted {
                effect: CommandEffect::InvariantOverridden { .. },
                ..
            }
        ),
        "{d:?}"
    );

    for _ in 0..10 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state != ExecutionState::Waiting {
            break;
        }
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the unsubstantiated claim re-drives the lane: {e:?}"
    );
    assert!(
        e.terminal_code.is_none(),
        "an unfalsifiable claim never settles a terminal: {e:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the lane bound"
    );
}

/// The same discharge on the bound head: the remaining refs-empty
/// claim is unsettled evidence — the lane re-drives the bounded
/// recheck instead of settling `invariant_unproven` on a claim that
/// was never judged, or parking `waiting` between the incomplete and
/// satisfied shapes (#793 review).
#[test]
fn a_discharged_violation_with_an_unsubstantiated_claim_redrives_the_bound_head() {
    let mut cfg = stamped_cfg(&[
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ]);
    cfg.allowed_effects.host_write = true;
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = violating_rig(
        "ic-override-noref-head",
        IC_VIOLATION_AND_UNSUBSTANTIATED,
        true,
        &cfg,
    );
    authorize_push(&rig.store);
    pause_on_violation(&rig);

    let d = resume_answer(
        &rig,
        "ic-noref-head-answer",
        Some("no-todo".into()),
        Some("accepted on the ticket".into()),
    );
    assert!(
        matches!(
            d,
            CommandDecision::Accepted {
                effect: CommandEffect::InvariantOverridden { .. },
                ..
            }
        ),
        "{d:?}"
    );

    for _ in 0..10 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        let e = execution(&rig.store, &rig.execution_id);
        if e.state != ExecutionState::Waiting {
            break;
        }
        assert_ne!(
            e.state,
            ExecutionState::Paused,
            "the discharged judgment never re-pauses the lane: {e:?}"
        );
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the unsubstantiated claim re-drives the lane: {e:?}"
    );
    assert!(
        e.terminal_code.is_none(),
        "an unfalsifiable claim never settles a terminal: {e:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the lane bound"
    );
}

/// An unstamped (set-less) approved spec carries no approved member an
/// override could name — the degraded semantic-only set is mint-side
/// derivation, not operator-approved authority. The disposition
/// refuses fail-closed instead of waiving evidence nobody approved
/// (#772 review).
#[test]
fn a_set_less_lane_refuses_the_override() {
    let mut cfg = config();
    cfg.allowed_effects.host_write = true;
    let rig = violating_rig("ic-override-setless", IC_ONE_VIOLATION, false, &cfg);
    authorize_push(&rig.store);
    pause_on_violation(&rig);

    let d = resume_answer(
        &rig,
        "ic-setless-answer",
        Some("no-todo".into()),
        Some("the TODOs predate the work".into()),
    );
    let CommandDecision::Rejected {
        reason, evidence, ..
    } = d
    else {
        panic!("a set-less lane refuses the override: {d:?}");
    };
    assert_eq!(reason, RejectionCode::InvalidRequest);
    let evidence = evidence.join("\n");
    assert!(
        evidence.contains("no invariant set"),
        "the refusal names the missing approved set: {evidence}"
    );
    assert_eq!(
        execution(&rig.store, &rig.execution_id).state,
        ExecutionState::Paused,
        "the refused override keeps the hold"
    );
    assert!(
        !rig.store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap()
            .iter()
            .any(|d| d.classification == "invariant_override"),
        "a refused override records no discharge"
    );
}

/// An `invariant_violation` pause whose budget bound is already spent
/// has no live lane an override could discharge: accepting would
/// settle the Execution terminally while silently dropping the
/// recorded disposition and its rationale. The answer is a typed
/// refusal naming the spent bound — the terminal settlement itself
/// belongs to recovery-intent firing, which carries no operator
/// answer (#772 review).
#[test]
fn an_override_on_a_spent_pause_refuses_instead_of_silently_settling() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.allowed_effects.host_write = true;
    let rig = violating_rig("ic-override-spent", IC_ONE_VIOLATION, false, &cfg);
    authorize_push(&rig.store);
    pause_on_violation(&rig);

    rig.store
        .transact(|tx| {
            let mut e = tx.execution(&rig.execution_id)?.expect("execution exists");
            let from = e.state.clone();
            e.invocations_used = e.budget.max_invocations;
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: from,
            })
        })
        .unwrap();

    let d = resume_answer(
        &rig,
        "ic-spent-answer",
        Some("no-todo".into()),
        Some("the TODOs predate the work".into()),
    );
    let CommandDecision::Rejected {
        reason, evidence, ..
    } = d
    else {
        panic!("a spent pause refuses the override: {d:?}");
    };
    assert_eq!(reason, RejectionCode::Ineligible);
    let evidence = evidence.join("\n");
    assert!(
        evidence.contains("bound is already spent"),
        "the refusal names the spent bound: {evidence}"
    );
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the refused answer leaves the spent pause to its terminal settlement: {e:?}"
    );
    assert!(
        !rig.store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap()
            .iter()
            .any(|d| d.classification == "invariant_override"),
        "no discharge lands on a lane the override never reached"
    );
}

/// The CLI names no produced revision, so one override answer
/// discharges the id on every produced scope it currently stands on —
/// waiving only the newest would leave a scope no later answer could
/// reach and the pause permanently wedged (#772 review). Each covered
/// scope gets its own recorded `invariant_override` decision.
#[test]
fn an_override_discharges_the_id_on_every_produced_it_stands() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.allowed_effects.host_write = true;
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = violating_rig("ic-override-scopes", IC_ONE_VIOLATION, true, &cfg);
    authorize_push(&rig.store);
    pause_on_violation(&rig);
    let check_id = rig
        .store
        .transact(|tx| {
            Ok::<_, StoreError>(
                tx.invocations_for_execution(&rig.execution_id)?
                    .into_iter()
                    .find(|i| i.role == InvocationRole::InvariantCheck)
                    .expect("the violation check ran")
                    .id,
            )
        })
        .unwrap();

    // The head moves to a second produced revision and the producing
    // writer's acknowledged produced moves with it — the new head is
    // the live subject (`pending == head`), and its bound assessment
    // judges the same id `Negative`. The first produced's report is
    // then stale evidence the next gate pass rechecks, never a
    // discharge price (INV-021): the discharge covers every produced
    // the id *still* stands on — exactly the live second scope.
    let produced2 = "f".repeat(40);
    let head2 = CommitRevision::new(repo(), produced2.clone()).unwrap();
    handle_observation(
        &rig.store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: rig.change.clone(),
                head: head2,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    rehandoff_produced(&rig, "inv-prev/artifact.json", &produced2);
    let target2 = rig
        .store
        .transact(|tx| workloop_core::work::current_target(tx, &rig.work_id))
        .unwrap()
        .expect("the second head is the current target");
    assert_eq!(target2.head.object, produced2);
    let set_digest = InvariantSetBody::new("invariants-1", 1, items).wire_digest();
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::Assessment {
                        target: target2,
                        set_digest,
                        complete: false,
                        items: vec![workloop_core::observation::AssessmentItem {
                            id: "no-todo".into(),
                            verdict: AssessmentVerdict::Negative,
                            refs: vec![],
                        }],
                        invocation_id: Some(check_id),
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();

    let d = resume_answer(
        &rig,
        "ic-scopes-answer",
        Some("no-todo".into()),
        Some("the TODOs predate both revisions".into()),
    );
    let CommandDecision::Accepted {
        effect:
            CommandEffect::InvariantOverridden {
                uncovered_remaining,
                ..
            },
        ..
    } = d
    else {
        panic!("the multi-scope discharge records its effect: {d:?}");
    };
    assert!(
        uncovered_remaining.is_empty(),
        "one answer discharges every produced the id stands on: {uncovered_remaining:?}"
    );

    let overrides: Vec<_> = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap()
        .into_iter()
        .filter(|d| d.classification == "invariant_override")
        .collect();
    assert_eq!(
        overrides.len(),
        1,
        "each live produced scope the id stands on gets its own recorded decision: {overrides:?}"
    );
    assert!(
        overrides.iter().any(|d| d
            .signature
            .as_deref()
            .is_some_and(|s| s.contains(produced2.as_str()))),
        "the live produced scope is discharged: {overrides:?}"
    );
    assert!(
        !overrides.iter().any(|d| d
            .signature
            .as_deref()
            .is_some_and(|s| s.contains(rig.produced.as_str()))),
        "a stale judgment is never part of the discharge price: {overrides:?}"
    );
    assert_eq!(
        execution(&rig.store, &rig.execution_id).state,
        ExecutionState::Waiting,
        "fully discharged on every live scope, the lane re-evaluates"
    );
}

/// A standing mechanical `Negative` — a `proof:`-bound item whose
/// newest bound verification row is `Fail` — keeps a discharged lane
/// paused the same way a judged one does: the uncovered set is what
/// the next gate pass would pause on, never only the items the
/// checker's report named (#772 review).
#[test]
fn a_standing_mechanical_negative_keeps_the_discharged_lane_paused() {
    let items = mixed_set("verification_argv[0]");
    let mut cfg = stamped_cfg(&items);
    cfg.allowed_effects.host_write = true;
    let rig = assess_rig_full(
        "ic-override-mechneg",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "success",
                "--invariant-items",
                r#"[{"id":"no-todo","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]}]"#,
            ],
        ),
        false,
        &cfg,
        items,
    );
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    authorize_push(&rig.store);
    for _ in 0..15 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    assert_eq!(
        execution(&rig.store, &rig.execution_id).state,
        ExecutionState::Paused,
        "the semantic violation paused"
    );

    // The bound item's machine evidence turns conclusively negative:
    // the newest row for `verification_argv[0]` on the produced
    // revision is `Fail` — a standing mechanical violation the
    // override's uncovered set must name.
    rig.store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id: "vr-mechneg".into(),
                    artifact_id: rig.artifact_id.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: vec!["cargo".to_string(), "test".to_string()],
                    produced: rig.produced.clone(),
                    environment_digest: "env-1".into(),
                    result: VerificationOutcome::Fail,
                    output: "test result: FAILED. 1 failed".into(),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();

    let d = resume_answer(
        &rig,
        "ic-mechneg-answer",
        Some("no-todo".into()),
        Some("the TODOs predate the work".into()),
    );
    let CommandDecision::Accepted {
        effect:
            CommandEffect::InvariantOverridden {
                uncovered_remaining,
                ..
            },
        ..
    } = d
    else {
        panic!("the discharge records the machine-judged remainder: {d:?}");
    };
    assert_eq!(
        uncovered_remaining,
        vec!["tests-pass".to_string()],
        "the standing mechanical negative is the uncovered remainder"
    );
    assert_eq!(
        execution(&rig.store, &rig.execution_id).state,
        ExecutionState::Paused,
        "the lane stays paused on the evidence the next gate pass would hold"
    );
}

/// #772 review: a check report whose judged subject the lane has
/// already left — produced moved on and the accepted head moved with
/// it, so the subject is stale — is evidence the next gate pass
/// rechecks, never evidence a pause holds. `standing_violations` must
/// apply the same `check_subject` rule the gate does: counting the
/// stale report would let an override discharge a violation that is
/// no longer the release price, or bind `invariant`-kind repair
/// evidence for a revision nothing is settling.
#[test]
fn a_negative_report_on_a_stale_subject_never_stands_for_the_discharge() {
    let mut cfg = stamped_cfg(&[
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ]);
    cfg.allowed_effects.host_write = true;
    let rig = violating_rig("ic-stale-standing", IC_ONE_VIOLATION, true, &cfg);
    authorize_push(&rig.store);
    pause_on_violation(&rig);

    // Both live revisions move past the judged one: the accepted head
    // advances and the producing writer's acknowledged produced moves
    // with it — the check's bound subject is now `Stale`.
    let produced2 = "f".repeat(40);
    let head2 = CommitRevision::new(repo(), produced2).unwrap();
    handle_observation(
        &rig.store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: rig.change.clone(),
                head: head2,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    rehandoff_produced(&rig, "inv-prev/artifact.json", &rig.base);

    let scopes = rig
        .store
        .transact(|tx| {
            let work = tx.work(&rig.work_id)?.expect("work exists");
            let execution = tx.execution(&rig.execution_id)?.expect("execution exists");
            workloop_core::work::standing_violated_invariant_scopes(tx, &work, &execution)
        })
        .unwrap();
    assert!(
        scopes.is_empty(),
        "a judgment on a subject the lane left is not standing evidence: {scopes:?}"
    );

    let d = resume_answer(
        &rig,
        "ic-stale-answer",
        Some("no-todo".into()),
        Some("the TODOs predate the work".into()),
    );
    let CommandDecision::Rejected { evidence, .. } = d else {
        panic!("a stale judgment leaves nothing to discharge: {d:?}");
    };
    assert!(
        evidence
            .join("\n")
            .contains("no standing invariant violation"),
        "the refusal names the empty standing set: {evidence:?}"
    );
    assert_eq!(
        execution(&rig.store, &rig.execution_id).state,
        ExecutionState::Paused,
        "the refusal keeps the hold rather than releasing on stale evidence"
    );
}

/// #772 review: an `invariant`-kind failed-evidence body stamps the
/// durable artifact that produced the judged revision — never a bare
/// predecessor id laid over a different `produced`. The binding is
/// resolved per scope through `lane_artifact_id_for_produced`: here the
/// live scope is a bound assessment on the accepted head, and the body
/// it mints names the artifact owning `rig.produced` — the same id a
/// divergent scope would resolve to, verified per produced below.
#[test]
fn an_invariant_evidence_body_stamps_the_artifact_owning_its_produced() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.allowed_effects.host_write = true;
    let rig = violating_rig("ic-evidence-owner", IC_ONE_VIOLATION, true, &cfg);
    authorize_push(&rig.store);
    pause_on_violation(&rig);

    // A bound `Negative` assessment on the accepted head is the
    // standing scope the repair evidence binds.
    let check_id = rig
        .store
        .transact(|tx| {
            Ok::<_, StoreError>(
                tx.invocations_for_execution(&rig.execution_id)?
                    .into_iter()
                    .find(|i| i.role == InvocationRole::InvariantCheck)
                    .expect("the violation check ran")
                    .id,
            )
        })
        .unwrap();
    let target = rig
        .store
        .transact(|tx| workloop_core::work::current_target(tx, &rig.work_id))
        .unwrap()
        .expect("the accepted head is the current target");
    assert_eq!(target.head.object, rig.produced);
    let set_digest = InvariantSetBody::new("invariants-1", 1, items).wire_digest();
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::Assessment {
                        target: target.clone(),
                        set_digest,
                        complete: false,
                        items: vec![workloop_core::observation::AssessmentItem {
                            id: "no-todo".into(),
                            verdict: AssessmentVerdict::Negative,
                            refs: vec![],
                        }],
                        invocation_id: Some(check_id),
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();

    let d = resume_answer(&rig, "ic-owner-answer", None, None);
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    rig.store
        .transact(|tx| admit_queued(tx, &cfg, &rig.execution_id, NOW + 1))
        .unwrap()
        .expect("the resumed execution re-admits");
    let fix_request = rig
        .store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.role == InvocationRole::Fix)
        .expect("the repair answer mints a Fix request");
    rig.sup.run_once(&rig.store, NOW + 2).unwrap();

    let wire =
        WorkerRequestV2::parse(&request_body(&rig.store, &fix_request.request_id).canonical_body)
            .unwrap();
    let TaskBody::Fix {
        predecessor,
        origin,
        ..
    } = &wire.task
    else {
        panic!("the repair request is a fix: {:?}", wire.task);
    };
    assert_eq!(
        predecessor.artifact_id, rig.artifact_id,
        "the single producing writer is the predecessor"
    );
    let FixOrigin::Prepublication { failed_evidence } = origin.as_ref() else {
        panic!("the repair origin is bound evidence: {origin:?}");
    };
    let entry = failed_evidence
        .iter()
        .find(|e| e.kind == "invariant")
        .expect("the judged head violation binds as invariant evidence");
    assert_eq!(
        entry.evidence_id,
        format!("invariant:{}:no-todo", rig.produced),
        "the evidence names the head revision it judged"
    );
    let resolved = BodyStore::new(rig.state_root.clone())
        .resolve_at(
            rig.store.body_catalog(),
            CAS_CATEGORY,
            &format!("bodies/failed-evidence/{}", entry.digest),
        )
        .unwrap()
        .expect("the failed-evidence body is retained");
    let body: serde_json::Value = serde_json::from_slice(&resolved.bytes).unwrap();
    assert_eq!(
        body["artifact_id"].as_str(),
        Some(rig.artifact_id.as_str()),
        "the body stamps the artifact that produced its judged revision, \
         not the predecessor's: {body}"
    );
    assert_eq!(
        body["produced"].as_str(),
        Some(rig.produced.as_str()),
        "the body's produced agrees with its artifact id: {body}"
    );
}

/// The produced→artifact resolution the evidence binding uses (#772
/// review): each produced revision names the durable artifact that
/// owns it — the newest acknowledged handoff claiming it — and an
/// unowned produced resolves to `None` rather than borrowing any
/// artifact's identity.
#[test]
fn a_produced_scope_resolves_to_the_artifact_that_owns_it() {
    let rig = assess_rig("ic-artifact-resolve", ic_argv(IC_CONFORMS), false);
    let produced2 = "f".repeat(40);
    let second = done_writer_named_with_handoff(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        "inv-next",
        "req-next",
        &rig.base,
        &produced2,
    );
    let resolve = |produced: &str| {
        rig.store
            .transact(|tx| {
                let work = tx.work(&rig.work_id)?.expect("work exists");
                workloop_core::work::lane_artifact_id_for_produced(tx, &work, produced)
            })
            .unwrap()
    };
    assert_eq!(
        resolve(&rig.produced),
        Some(rig.artifact_id.clone()),
        "the first produced resolves to its producing artifact"
    );
    assert_eq!(
        resolve(&produced2),
        Some(second),
        "the second produced resolves to its own writer's artifact"
    );
    assert_eq!(
        resolve(&"e".repeat(40)),
        None,
        "an unowned produced resolves to nothing rather than borrowing an id"
    );
}

/// #772 review: a bound `Negative` assessment on the accepted head is
/// standing evidence only while the head is the subject the lane
/// settles. A newer pending produced supersedes it for publication —
/// once the pending scope's own violations are discharged the pending
/// gate releases the publish — so the superseded head's items leave
/// the standing set an override discharge prices.
#[test]
fn a_superseded_head_assessment_is_not_standing_discharge_evidence() {
    let mut cfg = stamped_cfg(&[
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ]);
    cfg.allowed_effects.host_write = true;
    let rig = violating_rig("ic-superseded-standing", IC_ONE_VIOLATION, true, &cfg);
    authorize_push(&rig.store);
    pause_on_violation(&rig);
    // The pending produced moves past the judged head — the bound
    // head assessment stays durable, but the release is priced on the
    // pending subject alone.
    rehandoff_produced(&rig, "inv-prev/artifact.json", &rig.base);
    let scopes = rig
        .store
        .transact(|tx| {
            let work = tx.work(&rig.work_id)?.expect("work exists");
            let execution = tx.execution(&rig.execution_id)?.expect("execution exists");
            workloop_core::work::standing_violated_invariant_scopes(tx, &work, &execution)
        })
        .unwrap();
    assert!(
        scopes.is_empty(),
        "a superseded head judgment is not part of the discharge price: {scopes:?}"
    );
}

/// #772 review: an `invariant_override` waiver binds the invariant-set
/// generation it was granted under — the recorded scope carries the
/// approved set's digest. Re-approving a different set digest re-arms
/// the discharged item: the stale waiver can never silently discharge
/// a member the new set now proof-binds or re-judges.
#[test]
fn an_override_discharge_expires_with_the_invariant_set_generation() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.allowed_effects.host_write = true;
    let rig = violating_rig("ic-waiver-gen", IC_ONE_VIOLATION, true, &cfg);
    authorize_push(&rig.store);
    pause_on_violation(&rig);

    let d = resume_answer(
        &rig,
        "ic-gen-answer",
        Some("no-todo".into()),
        Some("the TODOs predate the work".into()),
    );
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    let scopes = |rig: &AssessRig| {
        rig.store
            .transact(|tx| {
                let work = tx.work(&rig.work_id)?.expect("work exists");
                let execution = tx.execution(&rig.execution_id)?.expect("execution exists");
                workloop_core::work::standing_violated_invariant_scopes(tx, &work, &execution)
            })
            .unwrap()
    };
    assert!(
        scopes(&rig).is_empty(),
        "the discharge covers the standing scope"
    );

    // Re-approve the spec carrying a new set generation — same items,
    // new set revision/digest. The waiver was scoped to the old
    // generation and must not discharge the new one.
    rig.store
        .transact(|tx| {
            let work = tx.work(&rig.work_id)?.expect("work exists");
            let old = tx
                .spec(&rig.work_id, Some(work.approved_spec))?
                .expect("approved spec exists");
            let mut payload = old.payload.clone();
            let set = payload.invariant_set.as_mut().expect("stamped set");
            set.revision = 2;
            set.digest = InvariantSetBody::new("invariants-1", 2, set.items.clone()).wire_digest();
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertSpec {
                spec: SpecSnapshot {
                    work_id: rig.work_id.clone(),
                    revision: old.revision + 1,
                    digest: "cc".repeat(32),
                    payload,
                    approved_by: actor(),
                    recorded_seq: seq,
                },
            })?;
            let mut next = work.clone();
            next.approved_spec = old.revision + 1;
            next.version = work.version + 1;
            tx.apply(&Effect::UpdateWork {
                work: next,
                expected: work.version,
            })
        })
        .unwrap();
    assert_eq!(
        scopes(&rig),
        vec![(rig.produced.clone(), "no-todo".to_string())],
        "the waiver expired with its set generation — the item stands again"
    );
}

/// #772 review: a violation pause whose judged evidence is
/// unenumerable — a pre-item-level Negative `WorkerReport` — cannot
/// bind a repair Fix (`evidence_missing`) nor an override (empty
/// standing set): the bare `resume` routes the lane's own recovery
/// for missing evidence, a recheck that re-judges the live subject
/// and re-pauses with enumerable ids, or clears the hold.
#[test]
fn an_unenumerable_violation_pause_resume_rechecks_the_check() {
    let mut cfg = stamped_cfg(&[
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ]);
    cfg.allowed_effects.host_write = true;
    let rig = assess_rig_cfg(
        "ic-legacy-violation",
        v2_argv("clean-exit", &["--report-mode", "success"]),
        false,
        &cfg,
    );
    authorize_push(&rig.store);
    // The legacy hold as a pre-#772 fact left it: the recorded
    // decision names the violation class, and nothing enumerable
    // stands — the durable report predates `violated_ids`.
    rig.store
        .transact(|tx| {
            let mut e = tx.execution(&rig.execution_id)?.expect("execution exists");
            let from = e.state.clone();
            e.state = ExecutionState::Paused;
            e.paused_since_unix_seconds = Some(NOW);
            e.pause_reason = Some("invariant check report classified negative".into());
            e.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: from,
            })?;
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRecoveryDecision {
                decision: RecoveryDecision {
                    id: new_id("rd"),
                    work_id: rig.work_id.clone(),
                    execution_id: Some(rig.execution_id.clone()),
                    classification: "invariant_violation".into(),
                    signature: None,
                    prerequisites: vec![RepairPrerequisite::OperatorDecision],
                    detail: "invariant check report classified negative".into(),
                    usage_after: serde_json::json!({}),
                    seq,
                },
            })
        })
        .unwrap();

    let d = resume_answer(&rig, "ic-legacy-answer", None, None);
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.next_role,
        Some(InvocationRole::InvariantCheck),
        "unenumerable evidence re-judges the lane, never a Fix that refuses evidence_missing: {e:?}"
    );
}

// ------------------------------------------------------------------
// #871 — invariant evidence refs are resolved per evidence type:
// existence, canonical digest, and binding to the reviewed revision.
// A fabricated, missing, stale, or faulted reference never
// substantiates a violation and never conforms; a genuinely bound
// violation still pauses.
// ------------------------------------------------------------------

/// The single `negative` report fact's `(violated_ids, inconclusive_ids)`.
fn started_rig_with_items_file(tag: &str, items_path: &Path, with_target: bool) -> AssessRig {
    assess_rig_cfg(
        tag,
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "success",
                "--invariant-items-file",
                items_path.to_str().unwrap(),
            ],
        ),
        with_target,
        &config(),
    )
}

/// Insert one `VerificationResult` row with the given produced
/// revision and return the stored row (its `recorded_seq` is part of
/// the canonical evidence digest).
fn insert_verification_row(
    rig: &AssessRig,
    id: &str,
    produced: &str,
    outcome: VerificationOutcome,
) -> VerificationResult {
    rig.store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let row = VerificationResult {
                id: id.into(),
                artifact_id: rig.artifact_id.clone(),
                requirement: "verification_argv[0]".into(),
                argv: vec!["cargo".into(), "test".into()],
                produced: produced.into(),
                environment_digest: "env-1".into(),
                result: outcome,
                output: "recorded evidence".into(),
                recorded_seq: seq,
            };
            tx.apply(&Effect::InsertVerificationResult {
                result: row.clone(),
            })?;
            Ok::<_, StoreError>(row)
        })
        .unwrap()
}

fn verification_result_ref(row: &VerificationResult) -> String {
    let digest = sha256_hex(
        "verification-result-v1",
        &canonical_json(&serde_json::to_value(row).unwrap()),
    );
    format!(
        r#"{{"id":"verification_result:{}","digest":"{digest}"}}"#,
        row.id
    )
}

/// Dispatch one InvariantCheck request and let the caller write the
/// claimed members before the launch consumes the request.
fn run_invariant_check_with_items(
    rig: &AssessRig,
    seq: u64,
    items_path: &Path,
    prepare: impl FnOnce(&AssessRig, &str) -> String,
) -> String {
    std::fs::create_dir_all(rig.sup.workspace_of(&rig.work_id)).unwrap();
    let rid = format!("{}:inv:{seq}", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    let items = prepare(rig, &rid);
    std::fs::write(items_path, items).unwrap();
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    drive_to_done(&rig.sup, &rig.store, &rid);
    rid
}

/// Preview the request body the pending InvariantCheck request will
/// carry, before the launch consumes it — the evidence digest a
/// worker cites is the retained request binding.
fn preview_wire_request(rig: &AssessRig, rid: &str) -> WorkerRequestV2 {
    let request = rig
        .store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.request_id == rid)
        .expect("pending invariant check request");
    let body = build_request_body(
        &rig.store,
        &dispatch_profile(&rig.state_root, Path::new("unused-source")),
        &request,
        "inv-preview",
        NOW,
    )
    .expect("invariant check request body preview");
    WorkerRequestV2::parse(&body.canonical_body).unwrap()
}

/// Drive the pending lane until it leaves `Waiting`, then assert the
/// unsubstantiated claim took the bounded recheck — never the
/// operator-decision `invariant_violation` pause.
fn assert_unsubstantiated_recheck(rig: &AssessRig) {
    let (violated_ids, inconclusive_ids) = negative_report_sets(rig);
    assert_eq!(violated_ids.as_slice(), ["no-todo"]);
    assert_eq!(
        inconclusive_ids.as_slice(),
        ["no-todo"],
        "an unresolved reference is unsubstantiated"
    );
    for _ in 0..12 {
        if execution(&rig.store, &rig.execution_id).state != ExecutionState::Waiting {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    assert_eq!(
        execution(&rig.store, &rig.execution_id).state,
        ExecutionState::Ready,
        "the unsubstantiated negative re-drives the bounded check"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "unsubstantiated evidence never pauses as a violation: {decisions:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the bounded recheck"
    );
}

/// A fabricated digest — the exact production shape `sha256("abc")`
/// — is not authority: the claim lands under both `violated_ids` and
/// `inconclusive_ids`, binds no Negative assessment, and takes the
/// bounded recheck rather than pausing `invariant_violation`.
#[test]
fn a_fabricated_evidence_digest_does_not_substantiate_a_violation() {
    let fabricated = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    let rig = assess_rig(
        "ic-871-fab",
        ic_argv(&format!(
            r#"[{{"id":"no-todo","verdict":"violates","refs":[{{"id":"artifact:inv-prev/artifact.json","digest":"{fabricated}"}}]}},{{"id":"tests-pass","verdict":"conforms"}}]"#
        )),
        false,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    assert_unsubstantiated_recheck(&rig);
}

/// Missing evidence — a cited record the reviewed artifact has no
/// row for — is unsubstantiated and rechecks, never pauses.
#[test]
fn a_missing_evidence_record_does_not_substantiate_a_violation() {
    let rig = assess_rig(
        "ic-871-missing",
        ic_argv(
            r#"[{"id":"no-todo","verdict":"violates","refs":[{"id":"verification_result:vr-missing","digest":"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"}]},{"id":"tests-pass","verdict":"conforms"}]"#,
        ),
        false,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    assert_unsubstantiated_recheck(&rig);
}

/// Wrong revision — the cited verification row exists on the same
/// artifact id but was recorded for a different produced commit —
/// does not bind the reviewed revision and rechecks.
#[test]
fn a_wrong_revision_evidence_record_does_not_substantiate_a_violation() {
    let dir = tmp_root("ic-871-stale-items");
    let items_path = dir.join("items.json");
    let rig = started_rig_with_items_file("ic-871-stale", &items_path, false);
    let stale =
        insert_verification_row(&rig, "vr-stale", &"1".repeat(40), VerificationOutcome::Fail);
    let evidence = verification_result_ref(&stale);
    run_invariant_check_with_items(&rig, 1, &items_path, move |_, _| {
        format!(
            r#"[{{"id":"no-todo","verdict":"violates","refs":[{evidence}]}},{{"id":"tests-pass","verdict":"conforms"}}]"#
        )
    });
    assert_unsubstantiated_recheck(&rig);
}

/// A coordinator-authored cited `verification_result` (the full durable
/// row whose digest covers environment digest, recorded_seq, and full
/// output — Workers cite staged `verification_evidence:` instead)
/// resolves its canonical bytes and recomputed digest on the reviewed
/// artifact revision: the genuine violation still binds Negative and
/// pauses the lane.
#[test]
fn a_bound_verification_result_substantiates_a_genuine_violation() {
    let dir = tmp_root("ic-871-result-items");
    let items_path = dir.join("items.json");
    let rig = started_rig_with_items_file("ic-871-result", &items_path, true);
    let result =
        insert_verification_row(&rig, "vr-genuine", &rig.produced, VerificationOutcome::Fail);
    let evidence = verification_result_ref(&result);
    run_invariant_check_with_items(&rig, 1, &items_path, move |_, _| {
        format!(
            r#"[{{"id":"no-todo","verdict":"violates","refs":[{evidence}]}},{{"id":"tests-pass","verdict":"conforms"}}]"#
        )
    });
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert!(
        facts.iter().any(|(_, items)| items
            .iter()
            .any(|(id, v)| id == "no-todo" && *v == AssessmentVerdict::Negative)),
        "the bound verification result substantiates the violation: {facts:?}"
    );
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    assert_eq!(
        execution(&rig.store, &rig.execution_id).state,
        ExecutionState::Paused
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "the genuine violation still pauses: {decisions:?}"
    );
}

/// A cited `verification_evidence` body resolves from the CAS at its
/// retained path and recomputes to the declared request digest: the
/// genuine violation still pauses.
#[test]
fn a_bound_verification_evidence_body_substantiates_a_genuine_violation() {
    let dir = tmp_root("ic-871-evidence-items");
    let items_path = dir.join("items.json");
    let rig = started_rig_with_items_file("ic-871-evidence", &items_path, false);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    run_invariant_check_with_items(&rig, 1, &items_path, |rig, rid| {
        let wire = preview_wire_request(rig, rid);
        let TaskBody::InvariantCheck {
            verification_evidence,
            ..
        } = &wire.task
        else {
            unreachable!("invariant check request")
        };
        let entry = verification_evidence
            .iter()
            .find(|e| e.evidence_id == "vr-b")
            .expect("bound verification evidence");
        format!(
            r#"[{{"id":"no-todo","verdict":"violates","refs":[{{"id":"verification_evidence:vr-b","digest":"{}"}}]}},{{"id":"tests-pass","verdict":"conforms"}}]"#,
            entry.digest
        )
    });
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    assert_eq!(
        execution(&rig.store, &rig.execution_id).state,
        ExecutionState::Paused
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "the genuine violation still pauses: {decisions:?}"
    );
}

/// An evidence body fault (a retained CAS body whose bytes no longer
/// verify) degrades its claim to unsubstantiated and rechecks — never
/// a wedge, never a pause.
#[test]
fn a_faulted_evidence_body_does_not_substantiate_a_violation() {
    let dir = tmp_root("ic-871-fault-items");
    let items_path = dir.join("items.json");
    let rig = started_rig_with_items_file("ic-871-fault", &items_path, false);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    std::fs::create_dir_all(rig.sup.workspace_of(&rig.work_id)).unwrap();
    let rid = format!("{}:inv:1", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    let wire = preview_wire_request(&rig, &rid);
    let TaskBody::InvariantCheck {
        verification_evidence,
        ..
    } = &wire.task
    else {
        unreachable!("invariant check request")
    };
    let entry = verification_evidence
        .iter()
        .find(|e| e.evidence_id == "vr-b")
        .expect("bound verification evidence");
    let digest = entry.digest.clone();
    std::fs::write(
        &items_path,
        format!(
            r#"[{{"id":"no-todo","verdict":"violates","refs":[{{"id":"verification_evidence:vr-b","digest":"{digest}"}}]}},{{"id":"tests-pass","verdict":"conforms"}}]"#
        ),
    )
    .unwrap();
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    // Simulate a corrupt retained body after the request launched: the
    // catalogue row still points at bytes that no longer recompute to
    // the identity.
    let path = rig
        .state_root
        .join(format!("bodies/verification-evidence/{digest}"));
    std::fs::write(&path, b"corrupt evidence bytes").unwrap();
    drive_to_done(&rig.sup, &rig.store, &rid);
    assert_unsubstantiated_recheck(&rig);
}

/// The approved invariant-set body resolves from its CAS path and
/// verifies id/revision/wire digest; the genuine violation still
/// pauses.
#[test]
fn a_bound_invariant_set_ref_substantiates_a_genuine_violation() {
    let set = InvariantSetBody::new(
        "invariants-1",
        1,
        vec![
            InvariantItem::Id("no-todo".into()),
            InvariantItem::Id("tests-pass".into()),
        ],
    );
    let rig = assess_rig(
        "ic-871-set",
        ic_argv(&format!(
            r#"[{{"id":"no-todo","verdict":"violates","refs":[{{"id":"invariant_set:invariants-1@1","digest":"{}"}}]}},{{"id":"tests-pass","verdict":"conforms"}}]"#,
            set.wire_digest()
        )),
        false,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    assert_eq!(
        execution(&rig.store, &rig.execution_id).state,
        ExecutionState::Paused
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "the genuine violation still pauses: {decisions:?}"
    );
}

/// Invalid evidence on a `conforms` claim never certifies a passing
/// invariant check: the report is unverifiable and no positive
/// Assessment binds.
#[test]
fn invalid_conforming_evidence_never_binds_a_positive_assessment() {
    let fabricated = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    let rig = assess_rig(
        "ic-871-invalid-conforms",
        ic_argv(&format!(
            r#"[{{"id":"no-todo","verdict":"conforms","refs":[{{"id":"artifact:inv-prev/artifact.json","digest":"{fabricated}"}}]}},{{"id":"tests-pass","verdict":"conforms"}}]"#
        )),
        true,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let reports = report_facts(&rig.store, &rig.execution_id);
    let ObservationFact::WorkerReport { classification, .. } = the_report_fact(&reports) else {
        unreachable!()
    };
    let ReportClassification::Invalid { reasons } = classification else {
        panic!("invalid evidence on conforms must be unverifiable, got {classification:?}")
    };
    assert!(
        reasons.iter().any(|r| r.starts_with("report.unverifiable")),
        "reason names the unverifiable report: {reasons:?}"
    );
    assert!(
        assessment_facts(&rig.store, &rig.work_id).is_empty(),
        "an unverifiable conforms report binds no positive assessment"
    );
}

/// Shadow review #874: a `Negative` report whose `conforms` member
/// cites invalid evidence must not leak that id into
/// `inconclusive_ids` as an honest unproven item. The report is
/// unverifiable and takes the bounded recheck instead of settling
/// `invariant_unproven` or pausing `invariant_violation`.
#[test]
fn invalid_conforming_evidence_in_a_negative_report_rechecks_not_unproven() {
    let fabricated = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    let items = format!(
        r#"[{{"id":"no-todo","verdict":"violates","refs":[{{"id":"artifact:inv-prev/artifact.json","digest":"{fabricated}"}}]}},{{"id":"tests-pass","verdict":"conforms","refs":[{{"id":"artifact:inv-prev/artifact.json","digest":"{fabricated}"}}]}}]"#
    );
    let rig = assess_rig(
        "ic-871-neg-invalid-conforms",
        v2_argv(
            "clean-exit",
            &["--report-mode", "violated", "--invariant-items", &items],
        ),
        false,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let reports = report_facts(&rig.store, &rig.execution_id);
    let ObservationFact::WorkerReport { classification, .. } = the_report_fact(&reports) else {
        unreachable!()
    };
    let ReportClassification::Invalid { reasons } = classification else {
        panic!("invalid conforms in a negative report must be unverifiable, got {classification:?}")
    };
    assert!(
        reasons.iter().any(|r| r.starts_with("report.unverifiable")),
        "reason names the unverifiable report: {reasons:?}"
    );
    for _ in 0..12 {
        if execution(&rig.store, &rig.execution_id).state != ExecutionState::Waiting {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "invalid conforms evidence re-drives the bounded check: {e:?}"
    );
    assert_ne!(
        e.terminal_code.as_deref(),
        Some("invariant_unproven"),
        "invalid evidence is not settled unproven"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "invalid evidence never pauses as a violation: {decisions:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the bounded recheck"
    );
}

/// Shadow review round 2: a report mixing a substantiated violation
/// (valid evidence) with an invalid `conforms` sibling is unverifiable
/// as a whole — it must recheck rather than pause `invariant_violation`
/// on evidence whose sibling does not resolve, and must not mint
/// claim id sets from the downgraded report.
#[test]
fn a_substantiated_violation_with_invalid_conforms_rechecks_not_pause() {
    let valid = r#"{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}"#;
    let fabricated = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    let items = format!(
        r#"[{{"id":"no-todo","verdict":"violates","refs":[{valid}]}},{{"id":"tests-pass","verdict":"conforms","refs":[{{"id":"artifact:inv-prev/artifact.json","digest":"{fabricated}"}}]}}]"#
    );
    let rig = assess_rig(
        "ic-871-mixed-invalid-conforms",
        v2_argv(
            "clean-exit",
            &["--report-mode", "violated", "--invariant-items", &items],
        ),
        false,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    let reports = report_facts(&rig.store, &rig.execution_id);
    let ObservationFact::WorkerReport {
        classification,
        violated_ids,
        inconclusive_ids,
        ..
    } = the_report_fact(&reports)
    else {
        unreachable!()
    };
    let ReportClassification::Invalid { reasons } = classification else {
        panic!("mixed report with invalid conforms must be unverifiable, got {classification:?}")
    };
    assert!(
        reasons.iter().any(|r| r.starts_with("report.unverifiable")),
        "reason names the unverifiable report: {reasons:?}"
    );
    assert!(
        violated_ids.is_empty() && inconclusive_ids.is_empty(),
        "a downgraded report adopts no claim id sets: {violated_ids:?} {inconclusive_ids:?}"
    );
    for _ in 0..12 {
        if execution(&rig.store, &rig.execution_id).state != ExecutionState::Waiting {
            break;
        }
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the mixed unverifiable report re-drives the bounded check: {e:?}"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "the unverifiable report never pauses as a violation: {decisions:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the bounded recheck"
    );
}

/// Shadow review round 2 (#871): bind-time validation mirrors
/// collection-time invalidation. A Negative report with a substantiated
/// violation and a `conforms` sibling whose evidence becomes unavailable
/// between collection and the deferred bind never leaks the conforms id
/// as honest unproven evidence nor pauses `invariant_violation`: the
/// unverifiable report binds the incomplete empty Assessment and takes
/// the bounded recheck.
#[test]
fn bind_time_invalid_conforms_evidence_invalidates_the_report() {
    let dir = tmp_root("ic-871-bind-neg-items");
    let items_path = dir.join("items.json");
    let rig = assess_rig_cfg(
        "ic-871-bind-neg",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "violated",
                "--invariant-items-file",
                items_path.to_str().unwrap(),
            ],
        ),
        true,
        &config(),
    );
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    std::fs::create_dir_all(rig.sup.workspace_of(&rig.work_id)).unwrap();
    let rid = format!("{}:inv:1", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    let wire = preview_wire_request(&rig, &rid);
    let TaskBody::InvariantCheck {
        verification_evidence,
        ..
    } = &wire.task
    else {
        unreachable!("invariant check request")
    };
    let entry = verification_evidence
        .iter()
        .find(|e| e.evidence_id == "vr-b")
        .expect("bound verification evidence");
    let digest = entry.digest.clone();
    let valid = r#"{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}"#;
    std::fs::write(
        &items_path,
        format!(
            r#"[{{"id":"no-todo","verdict":"violates","refs":[{valid}]}},{{"id":"tests-pass","verdict":"conforms","refs":[{{"id":"verification_evidence:vr-b","digest":"{digest}"}}]}}]"#
        ),
    )
    .unwrap();
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    // Poll only: the report collects with both refs valid, while the
    // deferred bind has not run yet.
    for _ in 0..100 {
        rig.sup.poll_invocations(&rig.store, NOW).unwrap();
        if invocation_state(&rig.store, &rid) == Some(InvocationState::Done) {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        invocation_state(&rig.store, &rid),
        Some(InvocationState::Done),
        "the check finished"
    );
    let reports = report_facts(&rig.store, &rig.execution_id);
    let ObservationFact::WorkerReport { classification, .. } = the_report_fact(&reports) else {
        unreachable!()
    };
    assert_eq!(
        *classification,
        ReportClassification::Negative,
        "the report collects negative while both refs resolve"
    );
    assert!(
        assessment_facts(&rig.store, &rig.work_id).is_empty(),
        "the deferred bind has not run yet"
    );
    // The conforms sibling's evidence becomes unavailable before bind.
    std::fs::remove_file(
        rig.state_root
            .join(format!("bodies/verification-evidence/{digest}")),
    )
    .unwrap();
    // Bind only: driving a full supervisor pass would consume any minted
    // recheck check in the same pass, masking the deferred-bind result.
    rig.sup.bind_v2_assessments(&rig.store).unwrap();
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert_eq!(facts.len(), 1, "{facts:?}");
    let (complete, items) = &facts[0];
    assert!(
        !*complete,
        "an unverifiable conforms report is never complete"
    );
    assert!(
        items.is_empty(),
        "an unverifiable report binds no verdict items — no leaked conforms id and no violation pause: {facts:?}"
    );
    let standing = rig
        .store
        .transact(|tx| {
            let work = tx.work(&rig.work_id)?.expect("work exists");
            let execution = tx.execution(&rig.execution_id)?.expect("execution exists");
            workloop_core::work::standing_violated_invariant_scopes(tx, &work, &execution)
        })
        .unwrap();
    assert!(
        standing.is_empty(),
        "an invalidated report leaves no standing violation for override eligibility: {standing:?}"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "the unverifiable report never pauses as a violation: {decisions:?}"
    );
    assert_ne!(
        execution(&rig.store, &rig.execution_id)
            .terminal_code
            .as_deref(),
        Some("invariant_unproven"),
        "the unverifiable report never settles unproven"
    );
}

/// Shadow review round 11 (#871): a previously bound accepted-head
/// Negative Assessment must not keep standing after the cited evidence
/// becomes invalid — decision-time re-adjudication drops the standing
/// violation for override eligibility and Fix scope.
#[test]
fn a_later_invalidated_evidence_drops_current_head_standing_violation() {
    let dir = tmp_root("ic-871-stale-standing-items");
    let items_path = dir.join("items.json");
    let rig = assess_rig_cfg(
        "ic-871-stale-standing",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "violated",
                "--invariant-items-file",
                items_path.to_str().unwrap(),
            ],
        ),
        true,
        &config(),
    );
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    let mut digest = String::new();
    run_invariant_check_with_items(&rig, 1, &items_path, |rig, rid| {
        let wire = preview_wire_request(rig, rid);
        let TaskBody::InvariantCheck {
            verification_evidence,
            ..
        } = &wire.task
        else {
            unreachable!("invariant check request")
        };
        let entry = verification_evidence
            .iter()
            .find(|e| e.evidence_id == "vr-b")
            .expect("bound verification evidence");
        digest = entry.digest.clone();
        format!(
            r#"[{{"id":"no-todo","verdict":"violates","refs":[{{"id":"verification_evidence:vr-b","digest":"{digest}"}}]}},{{"id":"tests-pass","verdict":"conforms"}}]"#
        )
    });
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert!(
        facts.iter().any(|(_, items)| items
            .iter()
            .any(|(id, v)| id == "no-todo" && *v == AssessmentVerdict::Negative)),
        "the valid report binds a Negative assessment first: {facts:?}"
    );
    let before = rig
        .store
        .transact(|tx| {
            let work = tx.work(&rig.work_id)?.expect("work exists");
            let execution = tx.execution(&rig.execution_id)?.expect("execution exists");
            workloop_core::work::standing_violated_invariant_scopes(tx, &work, &execution)
        })
        .unwrap();
    assert!(
        !before.is_empty(),
        "the valid binding stands before the evidence changes: {before:?}"
    );
    std::fs::remove_file(
        rig.state_root
            .join(format!("bodies/verification-evidence/{digest}")),
    )
    .unwrap();
    let after = rig
        .store
        .transact(|tx| {
            let work = tx.work(&rig.work_id)?.expect("work exists");
            let execution = tx.execution(&rig.execution_id)?.expect("execution exists");
            workloop_core::work::standing_violated_invariant_scopes(tx, &work, &execution)
        })
        .unwrap();
    assert!(
        after.is_empty(),
        "invalidated evidence drops the stale standing violation: {after:?}"
    );
}

/// Shadow review round 12 (#871): a previously bound accepted-head
/// Negative Assessment whose `violates` evidence later becomes invalid
/// re-drives the bounded check instead of pausing `invariant_violation`.
#[test]
fn a_later_invalid_violation_evidence_rechecks_the_current_head() {
    let dir = tmp_root("ic-871-stale-head-check-items");
    let items_path = dir.join("items.json");
    let rig = assess_rig_cfg(
        "ic-871-stale-head-check",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "violated",
                "--invariant-items-file",
                items_path.to_str().unwrap(),
            ],
        ),
        true,
        &config(),
    );
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    let mut digest = String::new();
    run_invariant_check_with_items(&rig, 1, &items_path, |rig, rid| {
        let wire = preview_wire_request(rig, rid);
        let TaskBody::InvariantCheck {
            verification_evidence,
            ..
        } = &wire.task
        else {
            unreachable!("invariant check request")
        };
        let entry = verification_evidence
            .iter()
            .find(|e| e.evidence_id == "vr-b")
            .expect("bound verification evidence");
        digest = entry.digest.clone();
        format!(
            r#"[{{"id":"no-todo","verdict":"violates","refs":[{{"id":"verification_evidence:vr-b","digest":"{digest}"}}]}},{{"id":"tests-pass","verdict":"conforms"}}]"#
        )
    });
    let facts = assessment_facts(&rig.store, &rig.work_id);
    assert!(
        facts.iter().any(|(_, items)| items
            .iter()
            .any(|(id, v)| id == "no-todo" && *v == AssessmentVerdict::Negative)),
        "the valid evidence binds a Negative assessment first: {facts:?}"
    );
    std::fs::remove_file(
        rig.state_root
            .join(format!("bodies/verification-evidence/{digest}")),
    )
    .unwrap();
    park_waiting(&rig.store, &rig.execution_id);
    sweep(&rig.store, &config(), NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "invalidated violation evidence re-drives the current-head check: {e:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the bounded recheck"
    );
}

/// Shadow review round 8 (#871): a bound-marker Failed row is a
/// placeholder, never repair evidence — a Fix request cannot bind it and
/// must fail closed `evidence_missing`.
#[test]
fn a_bound_marker_failed_row_is_not_fix_repair_evidence() {
    let root = tmp_root("fix-marker");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, base, produced) = git_source(&root);
    let (w, e, rid0) = admit(&store, "v2-fix-marker", vec![]);
    let sup = supervisor_v2(&root, &state_root, &src, "clean-exit", true);
    let lo = layout(&root);
    let artifact_id = done_writer_with_handoff(&store, &w, &e, &rid0, &base, &produced);
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id: "vr-marker-fail".into(),
                    artifact_id: artifact_id.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: vec!["true".into()],
                    produced: produced.clone(),
                    environment_digest: deadline_bound_marker(),
                    result: VerificationOutcome::Fail,
                    output: "deadline marker".into(),
                    recorded_seq: seq,
                },
            })?;
            Ok::<_, StoreError>(())
        })
        .unwrap();
    publish_predecessor(&lo, &src, &artifact_id, &produced);
    let rid1 = format!("{}:inv:1", e.0);
    insert_request(
        &store,
        &w,
        &e,
        &rid1,
        InvocationRole::Fix,
        serde_json::json!({}),
    );
    sup.consume_requests(&store, NOW).unwrap();
    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, "request.evidence_missing", "{refusals:?}");
    assert!(invocation_for(&store, &rid1).is_none());
}

/// Shadow review round 4 (#871): a bound-marker verification row is a
/// placeholder, never run evidence — the InvariantCheck request never
/// stages its body as `verification_evidence`.
#[test]
fn bound_marker_verification_rows_are_not_staged_as_evidence() {
    let dir = tmp_root("ic-871-marker-stage-items");
    let items_path = dir.join("items.json");
    let rig = started_rig_with_items_file("ic-871-marker-stage", &items_path, false);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    rig.store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id: "vr-marker".into(),
                    artifact_id: rig.artifact_id.clone(),
                    requirement: "verification_argv[2]".into(),
                    argv: vec!["cargo".into(), "doc".into()],
                    produced: rig.produced.clone(),
                    environment_digest: deadline_bound_marker(),
                    result: VerificationOutcome::Inconclusive,
                    output: "deadline bound marker".into(),
                    recorded_seq: seq,
                },
            })?;
            Ok::<_, StoreError>(())
        })
        .unwrap();
    std::fs::create_dir_all(rig.sup.workspace_of(&rig.work_id)).unwrap();
    let rid = format!("{}:inv:1", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    let wire = preview_wire_request(&rig, &rid);
    let TaskBody::InvariantCheck {
        verification_evidence,
        ..
    } = &wire.task
    else {
        unreachable!("invariant check request")
    };
    assert!(
        verification_evidence
            .iter()
            .all(|e| e.evidence_id != "vr-marker"),
        "a bound-marker row is never staged as check evidence: {verification_evidence:?}"
    );
    assert_eq!(
        verification_evidence
            .iter()
            .filter(|e| e.evidence_id == "vr-b" || e.evidence_id == "vr-a")
            .count(),
        2,
        "the real recorded rows still stage: {verification_evidence:?}"
    );
}

/// Shadow review round 4 (#871): a `verification_evidence:` reference
/// whose backing `VerificationResult` row became a bound marker before
/// collection is unsubstantiated — it never substantiates a violation
/// or conforms claim, and the lane rechecks.
#[test]
fn a_bound_marker_verification_evidence_ref_does_not_substantiate_a_violation() {
    let dir = tmp_root("ic-871-marker-ref-items");
    let items_path = dir.join("items.json");
    let rig = started_rig_with_items_file("ic-871-marker-ref", &items_path, false);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    std::fs::create_dir_all(rig.sup.workspace_of(&rig.work_id)).unwrap();
    let rid = format!("{}:inv:1", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    let wire = preview_wire_request(&rig, &rid);
    let TaskBody::InvariantCheck {
        verification_evidence,
        ..
    } = &wire.task
    else {
        unreachable!("invariant check request")
    };
    let entry = verification_evidence
        .iter()
        .find(|e| e.evidence_id == "vr-b")
        .expect("bound verification evidence");
    let digest = entry.digest.clone();
    std::fs::write(
        &items_path,
        format!(
            r#"[{{"id":"no-todo","verdict":"violates","refs":[{{"id":"verification_evidence:vr-b","digest":"{digest}"}}]}},{{"id":"tests-pass","verdict":"conforms"}}]"#
        ),
    )
    .unwrap();
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    // The request was built while vr-b was a real run; the backing row
    // becomes a deadline bound marker before report collection.
    rig.store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id: "vr-b".into(),
                    artifact_id: rig.artifact_id.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: vec!["cargo".into(), "test".into()],
                    produced: rig.produced.clone(),
                    environment_digest: deadline_bound_marker(),
                    result: VerificationOutcome::Pass,
                    output: "test result: ok. 4 passed".into(),
                    recorded_seq: seq,
                },
            })?;
            Ok::<_, StoreError>(())
        })
        .unwrap();
    drive_to_done(&rig.sup, &rig.store, &rid);
    assert_unsubstantiated_recheck(&rig);
}

/// Shadow review round 4 (#871): a pre-publication report whose
/// retained report CAS body is unavailable must fail closed to the
/// bounded recheck instead of waiting for an adjudication fact that
/// can never be emitted.
#[test]
fn pre_publication_unavailable_report_body_rechecks_not_wait() {
    let dir = tmp_root("ic-871-pre-report-gone");
    let items_path = dir.join("items.json");
    let rig = assess_rig_cfg(
        "ic-871-pre-report-gone",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "violated",
                "--invariant-items-file",
                items_path.to_str().unwrap(),
            ],
        ),
        false,
        &config(),
    );
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    std::fs::create_dir_all(rig.sup.workspace_of(&rig.work_id)).unwrap();
    let rid = format!("{}:inv:1", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    let wire = preview_wire_request(&rig, &rid);
    let TaskBody::InvariantCheck {
        verification_evidence,
        ..
    } = &wire.task
    else {
        unreachable!("invariant check request")
    };
    let entry = verification_evidence
        .iter()
        .find(|e| e.evidence_id == "vr-b")
        .expect("bound verification evidence");
    let digest = entry.digest.clone();
    let valid = r#"{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}"#;
    std::fs::write(
        &items_path,
        format!(
            r#"[{{"id":"no-todo","verdict":"violates","refs":[{valid}]}},{{"id":"tests-pass","verdict":"conforms","refs":[{{"id":"verification_evidence:vr-b","digest":"{digest}"}}]}}]"#
        ),
    )
    .unwrap();
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    let invocation = invocation_for(&rig.store, &rid).expect("check invocation");
    let ws_root = rig
        .state_root
        .parent()
        .expect("state root parent")
        .join("ws");
    let report_path = invocation_io_root(&ws_root)
        .join(workloop_exec::isolation::sanitize_key(&invocation.id.0))
        .join("out")
        .join("report.json");
    wait_for(|| report_path.is_file(), "report.json on disk");
    record_required_process_observations(&rig.store, &rig.work_id, &rig.execution_id, &invocation);
    let request = rig
        .store
        .transact(|tx| tx.request(&rid))
        .unwrap()
        .expect("request recorded");
    let bodies = BodyStore::new(rig.state_root.clone());
    let fact = workloop_exec::report_v2::collect(
        &rig.store,
        Some(&bodies),
        &ws_root,
        &invocation,
        &request,
        NOW,
    )
    .unwrap()
    .expect("report collected");
    let ObservationFact::WorkerReport {
        classification,
        report: Some(evidence),
        ..
    } = &fact
    else {
        panic!("expected WorkerReport with evidence, got {fact:?}")
    };
    assert_eq!(*classification, ReportClassification::Negative);
    std::fs::remove_file(rig.state_root.join(format!("bodies/{}", evidence.body_id))).unwrap();
    handle_observation(
        &rig.store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: Some(rig.execution_id.clone()),
            fact,
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "an unavailable report body re-drives the bounded check: {e:?}"
    );
    assert_ne!(
        e.terminal_code.as_deref(),
        Some("invariant_unproven"),
        "an unavailable report is never settled unproven"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "an unavailable report never pauses as a violation: {decisions:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the bounded recheck"
    );
}

/// Shadow review round 3 (#871): the pre-publication lane gate must
/// re-adjudicate a retained report's evidence references against
/// current durable evidence instead of trusting the stored claim id
/// sets. A pending Negative report whose conforms sibling becomes
/// unavailable after collection rechecks rather than pausing
/// `invariant_violation` or settling `invariant_unproven`.
#[test]
fn pre_publication_invalid_conforms_evidence_rechecks_not_pause() {
    let dir = tmp_root("ic-871-pre-invalid-items");
    let items_path = dir.join("items.json");
    let rig = assess_rig_cfg(
        "ic-871-pre-invalid",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "violated",
                "--invariant-items-file",
                items_path.to_str().unwrap(),
            ],
        ),
        false,
        &config(),
    );
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    std::fs::create_dir_all(rig.sup.workspace_of(&rig.work_id)).unwrap();
    let rid = format!("{}:inv:1", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    let wire = preview_wire_request(&rig, &rid);
    let TaskBody::InvariantCheck {
        verification_evidence,
        ..
    } = &wire.task
    else {
        unreachable!("invariant check request")
    };
    let entry = verification_evidence
        .iter()
        .find(|e| e.evidence_id == "vr-b")
        .expect("bound verification evidence");
    let digest = entry.digest.clone();
    let valid = r#"{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}"#;
    std::fs::write(
        &items_path,
        format!(
            r#"[{{"id":"no-todo","verdict":"violates","refs":[{valid}]}},{{"id":"tests-pass","verdict":"conforms","refs":[{{"id":"verification_evidence:vr-b","digest":"{digest}"}}]}}]"#
        ),
    )
    .unwrap();
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    let invocation = invocation_for(&rig.store, &rid).expect("check invocation");
    let ws_root = rig
        .state_root
        .parent()
        .expect("state root parent")
        .join("ws");
    let report_path = invocation_io_root(&ws_root)
        .join(workloop_exec::isolation::sanitize_key(&invocation.id.0))
        .join("out")
        .join("report.json");
    wait_for(|| report_path.is_file(), "report.json on disk");
    record_required_process_observations(&rig.store, &rig.work_id, &rig.execution_id, &invocation);
    let request = rig
        .store
        .transact(|tx| tx.request(&rid))
        .unwrap()
        .expect("request recorded");
    let bodies = BodyStore::new(rig.state_root.clone());
    let fact = workloop_exec::report_v2::collect(
        &rig.store,
        Some(&bodies),
        &ws_root,
        &invocation,
        &request,
        NOW,
    )
    .unwrap()
    .expect("report collected");
    let ObservationFact::WorkerReport { classification, .. } = &fact else {
        panic!("expected WorkerReport, got {fact:?}")
    };
    assert_eq!(*classification, ReportClassification::Negative);
    // The conforms sibling's evidence becomes unavailable after
    // collection but before the decision re-adjudicates it.
    std::fs::remove_file(
        rig.state_root
            .join(format!("bodies/verification-evidence/{digest}")),
    )
    .unwrap();
    handle_observation(
        &rig.store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: Some(rig.execution_id.clone()),
            fact,
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    assert!(
        assessment_facts(&rig.store, &rig.work_id).is_empty(),
        "pre-publication validation binds no accepted-head Assessment"
    );
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the unverifiable pending report re-drives the bounded check: {e:?}"
    );
    assert_ne!(
        e.terminal_code.as_deref(),
        Some("invariant_unproven"),
        "invalid evidence is never settled unproven"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification == "invariant_violation"),
        "the unverifiable pending report never pauses as a violation: {decisions:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the bounded recheck"
    );
}

/// Shadow-review verdict `4b516397375a` (#871): completion reached on
/// an observation path that never runs `maybe_publish`'s CurrentHead
/// recheck still re-adjudicates the retained report evidence refs, so
/// evidence invalidated after bind cannot settle the Execution as
/// Succeeded.
#[test]
fn a_later_invalidated_evidence_never_settles_completion() {
    let dir = tmp_root("ic-871-completion-rejudge-items");
    let items_path = dir.join("items.json");
    let mut cfg = stamped_cfg(&["no-todo".into(), "tests-pass".into()]);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_cfg(
        "ic-871-completion-rejudge",
        v2_argv(
            "clean-exit",
            &[
                "--report-mode",
                "success",
                "--invariant-items-file",
                items_path.to_str().unwrap(),
            ],
        ),
        true,
        &cfg,
    );
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    let mut digest = String::new();
    let rid = run_invariant_check_with_items(&rig, 1, &items_path, |rig, rid| {
        let wire = preview_wire_request(rig, rid);
        let TaskBody::InvariantCheck {
            verification_evidence,
            ..
        } = &wire.task
        else {
            unreachable!("invariant check request")
        };
        let entry = verification_evidence
            .iter()
            .find(|e| e.evidence_id == "vr-b")
            .expect("bound verification evidence");
        digest = entry.digest.clone();
        format!(
            r#"[{{"id":"no-todo","verdict":"conforms"}},{{"id":"tests-pass","verdict":"conforms","refs":[{{"id":"verification_evidence:vr-b","digest":"{digest}"}}]}}]"#
        )
    });
    // Bind the complete positive Assessment to the check before any
    // evidence changes.
    for _ in 0..10 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        if newest_assessment(&rig.store, &rig.work_id).is_some() {
            break;
        }
    }
    let check_invocation_id = invocation_for(&rig.store, &rid)
        .expect("check invocation")
        .id;
    let (complete, bound, items) =
        newest_assessment(&rig.store, &rig.work_id).expect("the check binds an Assessment");
    assert!(
        complete,
        "the valid conforms report binds complete: {items:?}"
    );
    assert_eq!(bound, Some(check_invocation_id));
    assert!(
        items
            .iter()
            .all(|(_, verdict)| *verdict == AssessmentVerdict::Positive),
        "the valid report binds positive items: {items:?}"
    );
    let report_facts = report_facts(&rig.store, &rig.execution_id);
    assert!(
        report_facts.iter().any(|fact| matches!(
            fact,
            ObservationFact::WorkerReport {
                classification: ReportClassification::Success,
                ..
            }
        )),
        "the check accepted a success report: {report_facts:?}"
    );
    // The stage effects are already satisfied, so without the decision-
    // time re-adjudication an awaiting observation would settle Succeeded.
    rig.store
        .transact(|tx| {
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-push-completion-rejudge".into(),
                    work_id: rig.work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: config().host.actors[0].actor.clone(),
                    action: HostAction::PushRef {
                        branch: format!("work/{}", rig.work_id.0),
                        produced: rig.head.clone(),
                        expected_prior: None,
                    },
                    payload_digest: "digest".into(),
                    status: HostActionStatus::Applied,
                    authenticated_actor: None,
                    effects: vec![NormalizedEffectFact::RefPublished {
                        repository: repo(),
                        branch: format!("work/{}", rig.work_id.0),
                        produced: rig.head.clone(),
                        observed: rig.head.clone(),
                        relation: RefRelation::Equal,
                    }],
                    created_seq,
                },
            })?;
            Ok::<_, StoreError>(())
        })
        .unwrap();
    std::fs::remove_file(
        rig.state_root
            .join(format!("bodies/verification-evidence/{digest}")),
    )
    .unwrap();
    park_waiting(&rig.store, &rig.execution_id);
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: Some(rig.execution_id.clone()),
            fact: ObservationFact::Check {
                change: rig.change.clone(),
                head: rig.head.clone(),
                check_id: "probe".into(),
                producer: config().host.actors[0].actor.clone(),
                conclusion: CheckConclusion::Success,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "invalidated evidence never settles completion: {e:?}"
    );
    assert_ne!(
        e.terminal_code.as_deref(),
        Some("succeeded"),
        "the stale success classification never completes the lane"
    );
    // The level-triggered sweep takes the bounded recheck instead.
    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the invalidated completion evidence re-drives the bounded check: {e:?}"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the bounded recheck"
    );
}

/// Shadow-review verdict `f05e5334a56b` (#871): `standing_violations`
/// only lets a check report suppress a genuine bound accepted-head
/// Assessment violation when that check's stored classification is a
/// valid judgment class; an `invalid` report whose retained bytes parse
/// as an unresolvable `violates` item never erases the standing
/// violation.
#[test]
fn an_invalid_report_classification_never_suppresses_a_bound_violation() {
    let mut cfg = stamped_cfg(&["no-todo".into(), "tests-pass".into()]);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_cfg(
        "ic-871-standing-invalid-class",
        ic_argv(IC_CONFORMS),
        true,
        &cfg,
    );
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    std::fs::create_dir_all(rig.sup.workspace_of(&rig.work_id)).unwrap();
    let rid = format!("{}:inv:1", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    let request = rig
        .store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.request_id == rid)
        .expect("pending invariant check request");
    let request_body = build_request_body(
        &rig.store,
        &dispatch_profile(&rig.state_root, Path::new("unused-source")),
        &request,
        "inv-check-latest",
        NOW,
    )
    .expect("invariant check request body");
    let check_inv = "inv-check-latest".to_string();
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertWorkerRequestBody { body: request_body })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(check_inv.clone()),
                    request_id: rid.clone(),
                    execution_id: rig.execution_id.clone(),
                    role: InvocationRole::InvariantCheck,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: rid.clone(),
            })?;
            Ok::<_, StoreError>(())
        })
        .unwrap();
    let report_json = serde_json::json!({
        "claimed_checks": [],
        "claimed_head": null,
        "continuation": {"report_refs": [], "workspace_commit": null},
        "findings": [],
        "format_version": "taisan.worker.report/2",
        "invariant_items": [{"id": "no-todo", "verdict": "violates"}],
        "invocation_id": check_inv,
        "reason": {"code": "completed"},
        "report_digest": "d".repeat(64),
        "request_digest": "d".repeat(64),
        "request_id": rid.clone(),
        "role": "invariant_check",
        "status": "success",
        "runtime_usage": null,
        "log": null
    });
    let report_bytes = serde_json::to_vec(&report_json).unwrap();
    let bodies = BodyStore::new(rig.state_root.clone());
    let body_id = bodies
        .retain(
            rig.store.body_catalog(),
            CAS_CATEGORY,
            &report_bytes,
            NOW,
            None,
        )
        .unwrap();
    let target = rig
        .store
        .transact(|tx| workloop_core::work::current_target(tx, &rig.work_id))
        .unwrap()
        .expect("accepted target");
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::WorkerReport {
                        invocation_id: InvocationId(check_inv.clone()),
                        request_id: rid.clone(),
                        classification: ReportClassification::Invalid {
                            reasons: vec!["report.malformed".into()],
                        },
                        reason_code: None,
                        detail: None,
                        report: Some(WorkerReportEvidence {
                            body_id,
                            bytes: report_bytes.len() as u64,
                            truncated: false,
                        }),
                        log: None,
                        violated_ids: vec![],
                        inconclusive_ids: vec![],
                    },
                    observed_unix_seconds: NOW,
                },
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::Assessment {
                        target,
                        set_digest: "d".repeat(64),
                        complete: false,
                        items: vec![workloop_core::observation::AssessmentItem {
                            id: "no-todo".into(),
                            verdict: AssessmentVerdict::Negative,
                            refs: vec![],
                        }],
                        invocation_id: Some(InvocationId(check_inv.clone())),
                    },
                    observed_unix_seconds: NOW,
                },
            })?;
            Ok::<_, StoreError>(())
        })
        .unwrap();
    let standing = rig
        .store
        .transact(|tx| {
            let work = tx.work(&rig.work_id)?.expect("work exists");
            let execution = tx.execution(&rig.execution_id)?.expect("execution exists");
            workloop_core::work::standing_violated_invariant_scopes(tx, &work, &execution)
        })
        .unwrap();
    assert_eq!(
        standing,
        vec![(rig.produced.clone(), "no-todo".to_string())],
        "an invalid stored classification never suppresses the genuine bound violation"
    );
}

/// Shadow-review verdict `11646179ffd5` (#871): decision-time report
/// adjudication re-resolves the request's approved invariant-set body.
/// Once that body is reclaimed, a previously accepted `conforms` report
/// never authorizes publication of the pending revision.
#[test]
fn a_missing_invariant_set_body_never_publishes_a_pending_revision() {
    let mut cfg = stamped_cfg(&["no-todo".into(), "tests-pass".into()]);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.allowed_effects.host_write = true;
    let rig = assess_rig_cfg(
        "ic-871-missing-set-pending",
        ic_argv(IC_CONFORMS),
        false,
        &cfg,
    );
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    authorize_push(&rig.store);
    std::fs::create_dir_all(rig.sup.workspace_of(&rig.work_id)).unwrap();
    let rid = format!("{}:inv:1", rig.execution_id.0);
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &rid,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    rig.sup.consume_requests(&rig.store, NOW).unwrap();
    let invocation = invocation_for(&rig.store, &rid).expect("check invocation");
    let ws_root = rig
        .state_root
        .parent()
        .expect("state root parent")
        .join("ws");
    let report_path = invocation_io_root(&ws_root)
        .join(workloop_exec::isolation::sanitize_key(&invocation.id.0))
        .join("out")
        .join("report.json");
    wait_for(|| report_path.is_file(), "report.json on disk");
    record_required_process_observations(&rig.store, &rig.work_id, &rig.execution_id, &invocation);
    let request = rig
        .store
        .transact(|tx| tx.request(&rid))
        .unwrap()
        .expect("request recorded");
    let bodies = BodyStore::new(rig.state_root.clone());
    let fact = workloop_exec::report_v2::collect(
        &rig.store,
        Some(&bodies),
        &ws_root,
        &invocation,
        &request,
        NOW,
    )
    .unwrap()
    .expect("report collected");
    let ObservationFact::WorkerReport { classification, .. } = &fact else {
        panic!("expected WorkerReport, got {fact:?}")
    };
    assert_eq!(*classification, ReportClassification::Success);
    let set_digest = cfg
        .invariant_set
        .as_ref()
        .expect("approved invariant set")
        .digest
        .clone();
    std::fs::remove_file(
        rig.state_root
            .join(format!("bodies/invariant-set/{set_digest}")),
    )
    .unwrap();
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: Some(rig.execution_id.clone()),
            fact,
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "an unavailable approved set body re-drives the bounded check: {e:?}"
    );
    assert!(
        work_intents(&rig)
            .iter()
            .all(|intent| !matches!(intent.action, HostAction::PushRef { .. })),
        "a missing invariant-set body never authorizes publication"
    );
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted under the bounded recheck"
    );
}

/// Shadow-review verdict `11646179ffd5` (#871): completion re-adjudicates
/// the approved invariant-set body as well, so an accepted `conforms`
/// report and previously bound positive Assessment cannot settle
/// Succeeded after that body becomes unavailable.
#[test]
fn a_missing_invariant_set_body_never_settles_completion() {
    let mut cfg = stamped_cfg(&["no-todo".into(), "tests-pass".into()]);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_cfg(
        "ic-871-missing-set-completion",
        ic_argv(IC_CONFORMS),
        true,
        &cfg,
    );
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    for _ in 0..10 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        if newest_assessment(&rig.store, &rig.work_id).is_some() {
            break;
        }
    }
    let (complete, _, items) =
        newest_assessment(&rig.store, &rig.work_id).expect("the check binds an Assessment");
    assert!(
        complete,
        "the valid conforms report binds complete: {items:?}"
    );
    assert!(
        items
            .iter()
            .all(|(_, verdict)| *verdict == AssessmentVerdict::Positive),
        "the valid report binds positive items: {items:?}"
    );
    rig.store
        .transact(|tx| {
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-push-missing-set-completion".into(),
                    work_id: rig.work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: config().host.actors[0].actor.clone(),
                    action: HostAction::PushRef {
                        branch: format!("work/{}", rig.work_id.0),
                        produced: rig.head.clone(),
                        expected_prior: None,
                    },
                    payload_digest: "digest".into(),
                    status: HostActionStatus::Applied,
                    authenticated_actor: None,
                    effects: vec![NormalizedEffectFact::RefPublished {
                        repository: repo(),
                        branch: format!("work/{}", rig.work_id.0),
                        produced: rig.head.clone(),
                        observed: rig.head.clone(),
                        relation: RefRelation::Equal,
                    }],
                    created_seq,
                },
            })?;
            Ok::<_, StoreError>(())
        })
        .unwrap();
    let set_digest = cfg
        .invariant_set
        .as_ref()
        .expect("approved invariant set")
        .digest
        .clone();
    std::fs::remove_file(
        rig.state_root
            .join(format!("bodies/invariant-set/{set_digest}")),
    )
    .unwrap();
    park_waiting(&rig.store, &rig.execution_id);
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: Some(rig.execution_id.clone()),
            fact: ObservationFact::Check {
                change: rig.change.clone(),
                head: rig.head.clone(),
                check_id: "probe".into(),
                producer: config().host.actors[0].actor.clone(),
                conclusion: CheckConclusion::Success,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "an unavailable approved set body never settles completion: {e:?}"
    );
    assert_ne!(
        e.terminal_code.as_deref(),
        Some("succeeded"),
        "the stale success classification never completes the lane"
    );
    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the unavailable set body re-drives the bounded check: {e:?}"
    );
}
