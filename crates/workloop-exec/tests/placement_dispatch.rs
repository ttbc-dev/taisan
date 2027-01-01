//! Executor-placement dispatch contracts (#379, `docs/remote-executor.md`
//! §2.2): the recorded binding — never the current configuration —
//! decides where a request runs. A remote-bound request never crosses
//! the local launch path: without a wired driver it refuses as
//! `request.placement_unavailable` (the bound verdict — a named
//! Attention, never a Fault-retry and never a silent local launch),
//! and with one it crosses `RemoteDispatch` exactly once per request.
//! A fault inside the driver leaves the request pending for a later
//! pass; a remote-bound request that already produced an Invocation
//! defers to remote reconcile (#378) untouched.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::executor::{
    EXECUTOR_PROTOCOL_V1, ExecutorBinding, ExecutorBindingFields, ExecutorCommandV1,
    ExecutorIdentity, ExecutorLimits, ExecutorOperation, ExecutorReceiptV1, ExecutorReconcile,
    OperationKind, VerificationRunRecord,
};
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::placement::{BoundEndpoint, PlacementPolicy, PlacementTarget};
use workloop_core::store::{Effect, Store, StoreError, TxView};
use workloop_core::work::{
    HostTemplate, WorkloopConfig, admit_queued, dispatch_once, handle_command,
};
use workloop_core::worker_v2::WorkerRequestBody;
use workloop_exec::bodies::BodyStore;
use workloop_exec::remote_dispatch::{
    RemoteDispatch, RemoteDispatchError, RemoteDispatchOutcome, RemoteLaunch,
};
use workloop_exec::remote_driver::{RemoteSweepEnv, drive_remote};
use workloop_exec::remote_reconcile::RemoteTransport;
use workloop_exec::request_v2::{InvariantSetConfig, V2BudgetBounds, V2Dispatch};
use workloop_exec::supervisor::{PosixProcessControl, Supervisor};
use workloop_exec::workspace::RepositorySource;
use workloop_store::sqlite::SqliteStore;

const NOW: i64 = 1_700_000_000;

fn tmp_root(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "workloop-placement-{}-{}-{}",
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

fn host() -> HostInstanceId {
    HostInstanceId::trusted("fixture")
}

fn repo() -> RepositoryRef {
    RepositoryRef {
        host: host(),
        repository: RepositoryId::trusted("repo"),
    }
}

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
        allowed_protocols: vec!["taisan.executor/1".into()],
        limits: workloop_core::executor::ExecutorLimits::default(),
        max_concurrent_invocations: 1,
    }
}

/// A policy whose Coding target is remote on the one static endpoint;
/// the digest is computed exactly as `executor_placement` does so the
/// admission-stamped binding carries the same anchor.
fn remote_coding_policy() -> PlacementPolicy {
    let mut policy = PlacementPolicy {
        endpoint: Some(bound_endpoint()),
        coding: PlacementTarget::Remote,
        ..PlacementPolicy::default()
    };
    policy.config_digest = policy.digest();
    policy
}

/// The same policy with the endpoint's `max_concurrent_invocations`
/// raised — the bound admission stamps onto every request's placement
/// binding, so the probe enforces the sealed descriptor (#696).
fn remote_coding_policy_bounded(max_concurrent_invocations: u32) -> PlacementPolicy {
    let mut policy = remote_coding_policy();
    policy.endpoint.as_mut().unwrap().max_concurrent_invocations = max_concurrent_invocations;
    policy.config_digest = policy.digest();
    policy
}

fn config(placement: PlacementPolicy) -> WorkloopConfig {
    WorkloopConfig {
        placement: Ok(placement),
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
        reviewer: workloop_core::stage::Reviewer::Both,
        review_arm_revisit_seconds: 3600,
        review_arm_debounce_seconds: 300,
    }
}

fn fixture_bin() -> String {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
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

/// Admit an unsourced Work — its source gate settles `NotApplicable`
/// — under `cfg`, returning the first request id the admission minted.
/// The request's placement binding is the policy's stamp for the
/// Coding role, recorded on the durable row at admission.
fn submit_queued(store: &SqliteStore, cfg: &WorkloopConfig, key: &str) -> (WorkId, ExecutionId) {
    let d = handle_command(
        store,
        cfg,
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: key.into(),
            body: CommandBody::Submit {
                intent: format!("intent-{key}"),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
            },
        },
        NOW,
    )
    .unwrap();
    match d {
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
    }
}

fn admit(store: &SqliteStore, key: &str, cfg: &WorkloopConfig) -> (WorkId, ExecutionId, String) {
    let (work_id, eid) = submit_queued(store, cfg, key);
    let admitted = store
        .transact(|tx| admit_queued(tx, cfg, &eid, NOW))
        .unwrap();
    assert!(admitted.is_some(), "execution admitted");
    let request_id = format!("{}:inv:0", eid.0);
    (work_id, eid, request_id)
}

fn dispatch_profile(state_root: &Path, src: &Path) -> V2Dispatch {
    V2Dispatch {
        workspace_root: None,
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

/// A v2 supervisor over the fixture wire; the remote driver is wired
/// by the test when the scenario needs one.
fn supervisor_v2(
    root: &Path,
    state_root: &Path,
    src: &Path,
    cfg: WorkloopConfig,
) -> Supervisor<PosixProcessControl> {
    let workspace_root = root.join("ws");
    std::fs::create_dir_all(&workspace_root).unwrap();
    let mut sup = Supervisor::new(
        PosixProcessControl,
        workspace_root,
        vec![
            fixture_bin(),
            "clean-exit".to_string(),
            "--wire".into(),
            "v2".into(),
        ],
        cfg,
    )
    .with_isolation_profile(
        workloop_core::worker::isolation_profile(
            workloop_core::worker::FIXTURE_ISOLATION_PROFILE_ID,
        )
        .unwrap(),
    )
    .with_v2_dispatch(dispatch_profile(state_root, src));
    let handoff_repo = root.join("handoff.git");
    git(root, &["init", "--bare", handoff_repo.to_str().unwrap()]);
    sup = sup.with_handoff(workloop_exec::handoff::HandoffLayout {
        repository: handoff_repo,
        workspace_root: root.join("ws"),
        out_root: root.join("out"),
        state_root: None,
        verification: None,
        verification_placement: PlacementTarget::Local,
        remote_verification_executor: None,
        remote_verify: None,
    });
    sup
}

fn pending_ids(store: &SqliteStore) -> Vec<String> {
    store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .map(|r| r.request_id)
        .collect()
}

fn request_of(store: &SqliteStore, request_id: &str) -> InvocationRequest {
    store
        .transact(|tx| tx.request(request_id))
        .unwrap()
        .expect("request row")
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

fn process_facts(store: &SqliteStore, work_id: &WorkId) -> Vec<(InvocationId, ProcessStateFact)> {
    store
        .transact(|tx| tx.observations_for_work(work_id))
        .unwrap()
        .iter()
        .filter_map(|o| match &o.fact {
            ObservationFact::ProcessState {
                invocation_id,
                state,
                ..
            } => Some((invocation_id.clone(), state.clone())),
            _ => None,
        })
        .collect()
}

/// The scripted remote driver: each `dispatch` consumes one scripted
/// outcome; `Commit` records the Invocation and consumed mark through
/// the erased `RemoteStore` transaction, exactly as the real driver
/// commits inside its own transact.
enum Scripted {
    Commit,
    Unavailable(&'static str),
    Busy(&'static str),
    Drift(&'static str),
    Fault(&'static str),
}

struct ScriptedRemoteDispatch {
    calls: AtomicUsize,
    last_body: Mutex<Option<String>>,
    outcome: Mutex<Scripted>,
}

impl RemoteDispatch for ScriptedRemoteDispatch {
    fn dispatch(
        &self,
        store: &dyn workloop_exec::remote_dispatch::RemoteStore,
        request: &InvocationRequest,
        invocation_id: &InvocationId,
        body: &WorkerRequestBody,
        _launch: &RemoteLaunch<'_>,
    ) -> Result<RemoteDispatchOutcome, RemoteDispatchError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.last_body.lock().unwrap() =
            Some(String::from_utf8_lossy(&body.canonical_body).into_owned());
        let outcome = self.outcome.lock().unwrap();
        match &*outcome {
            Scripted::Commit => {
                store
                    .transact(&mut |tx: &mut dyn TxView| {
                        tx.apply(&Effect::InsertInvocation {
                            invocation: Invocation {
                                id: invocation_id.clone(),
                                request_id: request.request_id.clone(),
                                execution_id: request.execution_id.clone(),
                                role: request.role.clone(),
                                state: InvocationState::Running,
                                process_identity: None,
                                required_artifacts: vec![],
                                evidence_refs: vec![],
                                descendants: vec![],
                            },
                        })?;
                        tx.apply(&Effect::MarkRequestConsumed {
                            request_id: request.request_id.clone(),
                        })?;
                        Ok(())
                    })
                    .map_err(|e: StoreError| RemoteDispatchError::Fault(e.to_string()))?;
                Ok(RemoteDispatchOutcome {
                    invocation_id: invocation_id.clone(),
                    process_identity: "remote:pid-42".into(),
                    bound_incarnation_id: "inc-7".into(),
                })
            }
            Scripted::Unavailable(detail) => Err(RemoteDispatchError::Unavailable {
                detail: detail.to_string(),
            }),
            Scripted::Busy(detail) => Err(RemoteDispatchError::Busy {
                detail: detail.to_string(),
            }),
            Scripted::Drift(detail) => Err(RemoteDispatchError::IncarnationDrift {
                detail: detail.to_string(),
            }),
            Scripted::Fault(detail) => Err(RemoteDispatchError::Fault(detail.to_string())),
        }
    }

    fn session(
        &self,
        _endpoint: &BoundEndpoint,
        _now_unix_ms: i64,
    ) -> Result<Box<dyn RemoteTransport>, RemoteDispatchError> {
        Err(RemoteDispatchError::Unavailable {
            detail: "the scripted dispatch driver opens no sessions".into(),
        })
    }
}

/// The admission stamp is the contract's root: a remote Coding
/// policy records the binding on the durable row — executor identity,
/// target, the self-contained endpoint descriptor, and the
/// schema-version/digest anchor — before any dispatch decision.
#[test]
fn admission_stamps_the_remote_binding_on_the_durable_request() {
    let store = SqliteStore::in_memory(1).unwrap();
    let policy = remote_coding_policy();
    let cfg = config(policy.clone());
    let (_w, _e, rid) = admit(&store, "bind", &cfg);

    let request = request_of(&store, &rid);
    let binding = request.placement.expect("placement binding recorded");
    assert_eq!(binding.target, PlacementTarget::Remote);
    assert_eq!(binding.executor, "edge-1");
    let endpoint = binding
        .endpoint
        .expect("remote binding carries the endpoint");
    assert_eq!(endpoint.endpoint_id, "edge-1");
    assert_eq!(endpoint.host, "edge-1.internal");
    assert_eq!(endpoint.port, 2222);
    assert_eq!(binding.schema_version, policy.schema_version);
    assert_eq!(binding.config_digest, policy.config_digest);
}

/// No driver wired is the bound verdict, not a Fault and never a
/// local launch: the refusal is typed `request.placement_unavailable`,
/// the request is consumed once, and no Invocation ever exists.
#[test]
fn remote_bound_request_without_driver_refuses_placement_unavailable() {
    let root = tmp_root("no-driver");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (w, _e, rid) = admit(&store, "no-driver", &cfg);
    let sup = supervisor_v2(&root, &state_root, &src, cfg);

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1);
    assert_eq!(refusals[0].0, "request.placement_unavailable");
    assert!(
        refusals[0].1.contains("no remote dispatch driver"),
        "unexpected refusal detail: {}",
        refusals[0].1
    );
    assert!(
        !pending_ids(&store).contains(&rid),
        "the refused request stays out of the pending set"
    );
    assert!(
        store
            .transact(|tx| tx.invocation_for_request(&rid))
            .unwrap()
            .is_none(),
        "a refused request never produced an Invocation"
    );
    // A second pass replays nothing — the consumed request is terminal.
    sup.consume_requests(&store, NOW + 1).unwrap();
    assert_eq!(dispatch_refusals(&store, &w).len(), 1);
}

/// Insert a pending request row directly — the shape a synthetic
/// scenario needs that admission cannot produce (e.g. a remote
/// binding whose endpoint descriptor is absent).
fn insert_request(
    store: &SqliteStore,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    request_id: &str,
    role: InvocationRole,
    placement: Option<workloop_core::placement::PlacementBinding>,
) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    request_id: request_id.into(),
                    work_id: work_id.clone(),
                    execution_id: execution_id.clone(),
                    role: role.clone(),
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                    placement,
                },
            })?;
            let exec = tx.execution(execution_id)?.expect("execution exists");
            let mut next = exec.clone();
            next.invocations_used += 1;
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: exec.state.clone(),
            })?;
            Ok(())
        })
        .unwrap();
}

/// A remote-bound row whose endpoint descriptor is absent is a
/// corrupt record — it refuses with the same bound verdict, never a
/// local fallback.
#[test]
fn remote_bound_request_missing_endpoint_refuses() {
    let root = tmp_root("no-endpoint");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());

    // The corrupt row must scan while the Execution is still `ready` —
    // insert it before admission so its lower rowid orders it ahead of
    // the request admission mints. A remote-bound request scanned once
    // the Execution left `ready` is consumed under the same gate the
    // local paths share, without a verdict.
    let d = handle_command(
        &store,
        &cfg,
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "no-endpoint".into(),
            body: CommandBody::Submit {
                intent: "intent-no-endpoint".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
            },
        },
        NOW,
    )
    .unwrap();
    let (w, e) = match d {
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
    let binding = workloop_core::placement::PlacementBinding {
        executor: "edge-1".into(),
        target: PlacementTarget::Remote,
        endpoint: None,
        schema_version: 1,
        config_digest: "cd".repeat(16),
    };
    insert_request(
        &store,
        &w,
        &e,
        "corrupt-remote",
        InvocationRole::Coding,
        Some(binding),
    );
    let admitted = store
        .transact(|tx| admit_queued(tx, &cfg, &e, NOW))
        .unwrap();
    assert!(admitted.is_some(), "execution admitted");

    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());
    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert!(
        refusals
            .iter()
            .any(|(code, detail)| code == "request.placement_unavailable"
                && detail.contains("no endpoint descriptor")),
        "expected the corrupt-row refusal, got {refusals:?}"
    );
}

/// The driver crosses the port exactly once per request: the
/// committed Invocation and the proven remote start report as
/// process evidence the same way a local spawn's does.
#[test]
fn remote_bound_request_dispatches_through_the_port_once() {
    let root = tmp_root("dispatch");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (w, _e, rid) = admit(&store, "dispatch", &cfg);
    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    sup.consume_requests(&store, NOW).unwrap();

    assert_eq!(port.calls.load(Ordering::SeqCst), 1);
    assert!(
        port.last_body.lock().unwrap().is_some(),
        "the port received the materialized bound-request body"
    );
    let invocation = store
        .transact(|tx| tx.invocation_for_request(&rid))
        .unwrap()
        .expect("the port's commit recorded the Invocation");
    let facts = process_facts(&store, &w);
    assert!(
        facts
            .iter()
            .any(|(id, state)| *id == invocation.id && *state == ProcessStateFact::Running),
        "the proven remote start reported as process evidence"
    );
    assert!(!pending_ids(&store).contains(&rid));
    assert!(dispatch_refusals(&store, &w).is_empty());

    // A second pass finds the recorded Invocation and defers to
    // remote reconcile — the port is never re-entered for a
    // consumed request.
    sup.consume_requests(&store, NOW + 1).unwrap();
    assert_eq!(port.calls.load(Ordering::SeqCst), 1);
}

/// `Unavailable` from the driver is the same terminal bound verdict
/// as an absent driver — the refusal names the endpoint's own detail.
#[test]
fn remote_unavailable_inside_the_driver_is_the_bound_refusal() {
    let root = tmp_root("unavailable");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (w, _e, rid) = admit(&store, "unavailable", &cfg);
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(
        std::sync::Arc::new(ScriptedRemoteDispatch {
            calls: AtomicUsize::new(0),
            last_body: Mutex::new(None),
            outcome: Mutex::new(Scripted::Unavailable(
                "session refused: endpoint unreachable",
            )),
        }),
    );

    sup.consume_requests(&store, NOW).unwrap();

    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1);
    assert_eq!(refusals[0].0, "request.placement_unavailable");
    assert!(refusals[0].1.contains("endpoint unreachable"));
    assert!(!pending_ids(&store).contains(&rid));
    assert!(
        store
            .transact(|tx| tx.invocation_for_request(&rid))
            .unwrap()
            .is_none()
    );
    // The bound-request body was already durable when the verdict
    // landed — the refused request's immutable record stays readable.
    assert!(
        store
            .transact(|tx| tx.worker_request_body(&rid))
            .unwrap()
            .is_some()
    );
}

/// A coordinator-side `Fault` inside the driver is not a verdict: the
/// pass fails and the request stays pending so a later pass resumes
/// it under the same binding.
#[test]
fn remote_fault_leaves_the_request_pending() {
    let root = tmp_root("fault");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (w, _e, rid) = admit(&store, "fault", &cfg);
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(
        std::sync::Arc::new(ScriptedRemoteDispatch {
            calls: AtomicUsize::new(0),
            last_body: Mutex::new(None),
            outcome: Mutex::new(Scripted::Fault("store write lost")),
        }),
    );

    let result = sup.consume_requests(&store, NOW);
    assert!(result.is_err(), "a fault fails the pass");

    assert!(
        pending_ids(&store).contains(&rid),
        "a faulted dispatch leaves the request pending for the next pass"
    );
    assert!(dispatch_refusals(&store, &w).is_empty());
    assert!(
        store
            .transact(|tx| tx.invocation_for_request(&rid))
            .unwrap()
            .is_none()
    );
}

/// Capacity admission stays coordinator-side (`docs/remote-executor.md`
/// §2.3): while another request may still hold the endpoint's single
/// execution slot — here a remote verification run in `started`, the
/// case the GitHub-hosted smoke replay hit — the dispatch defers
/// instead of racing a start it cannot admit (`executor_operations`
/// admits exactly one start record per request; a busy answer spends
/// it on a question the reconcile pass must re-drive). The pass does
/// not fail, no refusal is recorded, the port is never entered, and
/// the freed slot admits the same request on a later pass.
#[test]
fn a_held_remote_slot_defers_the_dispatch_without_a_refusal() {
    let root = tmp_root("busy");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (w, e, rid) = admit(&store, "busy", &cfg);
    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    // A remote verification run mid-flight on the same endpoint holds
    // the slot the start would race. The run's artifact row wants a
    // producing Invocation behind it — the verify drive's own record.
    let artifact_id = "inv-prev/artifact.json".to_string();
    let verification_id = format!("verify/{artifact_id}");
    let run = |phase: &str, seq: i64| VerificationRunRecord {
        verification_id: verification_id.clone(),
        artifact_id: artifact_id.clone(),
        endpoint_id: "edge-1".into(),
        bound_incarnation_id: "inc-1".into(),
        endpoint_identity_digest: "e".repeat(64),
        protocol_version: EXECUTOR_PROTOCOL_V1.into(),
        capabilities_digest: "0".repeat(64),
        launch_config_digest: "0".repeat(64),
        request_digest: "0".repeat(64),
        deadline_unix_seconds: NOW + 3600,
        phase: phase.into(),
        stop_intent: false,
        collection_body: None,
        collection_digest: None,
        detail: None,
        updated_seq: seq,
    };
    let held_seq = store
        .transact(|tx| {
            let prev_request = format!("{}:inv:prev", e.0);
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    placement: None,
                    request_id: prev_request.clone(),
                    work_id: w.clone(),
                    execution_id: e.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                },
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-prev".into()),
                    request_id: prev_request.clone(),
                    execution_id: e.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            let handoff_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: artifact_id.clone(),
                    invocation_id: InvocationId("inv-prev".into()),
                    request_id: prev_request,
                    work_id: w.clone(),
                    execution_id: e.clone(),
                    base: "b".repeat(40),
                    produced: Some("p".repeat(40)),
                    manifest_digest: Some("ab".repeat(32)),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: handoff_seq,
                },
                expected_seq: 0,
            })?;
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: run("started", seq),
                expected_seq: 0,
            })?;
            Ok(seq)
        })
        .unwrap();

    sup.consume_requests(&store, NOW).unwrap();

    assert!(
        pending_ids(&store).contains(&rid),
        "a held slot leaves the request pending for the next pass"
    );
    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        0,
        "a held slot never reaches the dispatch port"
    );
    assert!(
        dispatch_refusals(&store, &w).is_empty(),
        "a transient slot occupation records no terminal dispatch refusal"
    );
    assert!(
        store
            .transact(|tx| tx.invocation_for_request(&rid))
            .unwrap()
            .is_none()
    );
    // The stall is explicable: the deferred request's Execution
    // carries a `remote_slot_busy` Deferral — the capacity surface
    // can name why it waits instead of reading as unevaluated.
    let deferrals = store.transact(|tx| tx.deferrals()).unwrap();
    assert!(
        deferrals
            .iter()
            .any(|d| d.execution_id == e && d.reason == "remote_slot_busy"),
        "a held remote slot records a Deferral: {deferrals:?}"
    );

    // The run's terminal row frees the slot: the next pass dispatches
    // the same request through the port.
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: run("acknowledged", seq),
                expected_seq: held_seq,
            })
        })
        .unwrap();
    sup.consume_requests(&store, NOW + 1).unwrap();
    assert_eq!(port.calls.load(Ordering::SeqCst), 1);
    assert!(
        store
            .transact(|tx| tx.invocation_for_request(&rid))
            .unwrap()
            .is_some(),
        "the freed slot admits the deferred dispatch"
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .all(|d| d.execution_id != e),
        "a committed dispatch clears the recorded deferral"
    );
}

/// Bounded concurrent invocations (#696): the slot probe is a count
/// against the bound endpoint's sealed `max_concurrent_invocations`,
/// not a binary sensor — one possibly-live peer holding one of two
/// slots leaves the second slot free, and the queued request reaches
/// the driver instead of deferring. The limit the probe enforces is
/// the descriptor admission stamped, never live config.
#[test]
fn a_second_live_invocation_admits_under_the_configured_bound() {
    let root = tmp_root("bound-admit");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy_bounded(2));
    let (w, e, rid) = admit(&store, "bound-admit", &cfg);
    // One possibly-live peer on the same endpoint: a bound start
    // answered `started` under the live incarnation — it holds one of
    // the two slots.
    seed_slot_holder(&store, &w, &e, "held-peer", "inc-live");

    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    sup.consume_requests(&store, NOW).unwrap();

    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        1,
        "one held slot under a bound of two still admits the dispatch"
    );
    assert!(
        !pending_ids(&store).contains(&rid),
        "the scripted commit consumes the request"
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .all(|d| d.execution_id != e),
        "a free slot records no remote_slot_busy deferral"
    );
}

/// The same probe still defers once every slot the bound admits is
/// held: two possibly-live peers saturate a
/// `max_concurrent_invocations = 2` endpoint, and the queued request
/// keeps its recoverable `remote_slot_busy` wait. Releasing one slot —
/// a settled reconcile cursor is the durable proof a binding can no
/// longer hold a writer — admits the same request on the next pass
/// (#696).
#[test]
fn a_saturated_bounded_endpoint_still_defers_the_queued_request() {
    let root = tmp_root("bound-sat");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(2).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy_bounded(2));
    let (w, e, rid) = admit(&store, "bound-sat", &cfg);
    for holder in ["held-a", "held-b"] {
        seed_slot_holder(&store, &w, &e, holder, "inc-live");
    }

    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    sup.consume_requests(&store, NOW).unwrap();

    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        0,
        "every slot the bound admits is held — the start never races"
    );
    assert!(
        pending_ids(&store).contains(&rid),
        "the saturated endpoint leaves the request pending"
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == e && d.reason == "remote_slot_busy"),
        "the pass visited the request — the deferral is recorded"
    );

    // One holder's settled cursor frees its slot: the next pass
    // dispatches the queued request through the port.
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: "held-a".to_string(),
                    consecutive_faults: 0,
                    fenced_class: None,
                    next_attempt_unix_ms: 0,
                    updated_seq: 1,
                    settled: true,
                },
                expected_seq: 0,
            })
        })
        .unwrap();
    sup.consume_requests(&store, NOW + 1).unwrap();
    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        1,
        "a freed slot under the bound admits the deferred dispatch"
    );
}

/// The bounded pool is shared across dispatch kinds (#696): a live
/// verification run and a possibly-live bound request each hold one
/// slot, so both saturate a `max_concurrent_invocations = 2` endpoint
/// exactly as two worker writers would — the queued request defers on
/// `remote_slot_busy`.
#[test]
fn a_verify_run_and_a_bound_request_share_the_bounded_pool() {
    let root = tmp_root("bound-mixed");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(2).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy_bounded(2));
    let (w, e, rid) = admit(&store, "bound-mixed", &cfg);
    // One possibly-live bound request holds the first slot.
    seed_slot_holder(&store, &w, &e, "held-peer", "inc-live");
    // A remote verification run in `started` holds the second — the
    // same durable shape `a_held_remote_slot_...` seeds.
    let artifact_id = "inv-prev/artifact.json".to_string();
    let verification_id = format!("verify/{artifact_id}");
    store
        .transact(|tx| {
            let prev_request = format!("{}:inv:prev", e.0);
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    placement: None,
                    request_id: prev_request.clone(),
                    work_id: w.clone(),
                    execution_id: e.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                },
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-prev".into()),
                    request_id: prev_request.clone(),
                    execution_id: e.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            let handoff_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: artifact_id.clone(),
                    invocation_id: InvocationId("inv-prev".into()),
                    request_id: prev_request,
                    work_id: w.clone(),
                    execution_id: e.clone(),
                    base: "b".repeat(40),
                    produced: Some("p".repeat(40)),
                    manifest_digest: Some("ab".repeat(32)),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: handoff_seq,
                },
                expected_seq: 0,
            })?;
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: VerificationRunRecord {
                    verification_id: verification_id.clone(),
                    artifact_id: artifact_id.clone(),
                    endpoint_id: "edge-1".into(),
                    bound_incarnation_id: "inc-1".into(),
                    endpoint_identity_digest: "e".repeat(64),
                    protocol_version: EXECUTOR_PROTOCOL_V1.into(),
                    capabilities_digest: "0".repeat(64),
                    launch_config_digest: "0".repeat(64),
                    request_digest: "0".repeat(64),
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

    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    sup.consume_requests(&store, NOW).unwrap();

    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        0,
        "a verify run and a bound request saturate the bound of two"
    );
    assert!(
        pending_ids(&store).contains(&rid),
        "the saturated endpoint leaves the request pending"
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == e && d.reason == "remote_slot_busy"),
        "the shared pool's saturation records the same deferral"
    );
}

/// The coordinator-side slot probe is conservative over recorded
/// state, so the endpoint can still answer a start
/// `refused:limit_exceeded` — transient backpressure, never a verdict:
/// the request stays pending, no terminal refusal is recorded, and the
/// next pass re-enters the port to replay the same start identity.
#[test]
fn a_busy_endpoint_start_defers_the_dispatch_without_a_refusal() {
    let root = tmp_root("busyanswer");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (w, e, rid) = admit(&store, "busyanswer", &cfg);
    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Busy("endpoint execution slot is occupied")),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    sup.consume_requests(&store, NOW).unwrap();
    assert_eq!(port.calls.load(Ordering::SeqCst), 1);
    assert!(
        pending_ids(&store).contains(&rid),
        "a busy start leaves the request pending for the next pass"
    );
    assert!(
        dispatch_refusals(&store, &w).is_empty(),
        "a busy start records no terminal dispatch refusal"
    );
    assert!(
        store
            .transact(|tx| tx.invocation_for_request(&rid))
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == e && d.reason == "remote_slot_busy"),
        "a busy start records the stall as a Deferral"
    );

    // The slot frees: the next pass re-enters the port and the same
    // request dispatches.
    *port.outcome.lock().unwrap() = Scripted::Commit;
    sup.consume_requests(&store, NOW + 1).unwrap();
    assert_eq!(port.calls.load(Ordering::SeqCst), 2);
    assert!(
        store
            .transact(|tx| tx.invocation_for_request(&rid))
            .unwrap()
            .is_some(),
        "the freed endpoint admits the deferred dispatch"
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .all(|d| d.execution_id != e),
        "a committed dispatch clears the recorded deferral"
    );
}

/// A `remote_slot_busy` deferral explains a transient stall — once a
/// later pass lands a terminal refusal and the Execution pauses, the
/// pause reason is the capacity surface's answer: the deferred
/// explanation must not linger on the paused execution.
#[test]
fn a_refused_dispatch_clears_the_slot_busy_deferral() {
    let root = tmp_root("busyclear");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (w, e, _rid) = admit(&store, "busyclear", &cfg);
    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Busy("endpoint execution slot is occupied")),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    sup.consume_requests(&store, NOW).unwrap();
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == e && d.reason == "remote_slot_busy"),
        "a busy start records the stall as a Deferral"
    );

    // The endpoint answers a terminal refusal on the next pass: the
    // Execution pauses and the deferred busy explanation goes with it.
    *port.outcome.lock().unwrap() = Scripted::Unavailable("session refused: endpoint unreachable");
    sup.consume_requests(&store, NOW + 1).unwrap();
    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1);
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .all(|d| d.execution_id != e),
        "the terminal refusal retires the slot-busy deferral"
    );
}

/// The endpoint-scoped slot probe fails closed on a peer it cannot
/// attribute: a bound request whose recorded placement cannot resolve
/// an executor — here a request row written before placement existed,
/// carrying none — is a same-endpoint candidate, and its unreceipted
/// start is a possibly-live writer that holds the slot. The pending
/// dispatch defers; it never refuses, and the port is never entered.
#[test]
fn an_unattributable_bound_request_holds_the_slot() {
    let root = tmp_root("unattrib");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (w, e, rid) = admit(&store, "unattrib", &cfg);

    // The peer: a pre-placement request row (no placement binding —
    // the probe cannot attribute it to any endpoint) plus the durable
    // executor rows a crashed dispatch left behind: the binding for
    // the same endpoint and its recorded-but-unanswered start.
    let peer = format!("{}:inv:peer", e.0);
    let fields = ExecutorBindingFields {
        installation_id: "inst-fixture".into(),
        endpoint_id: "edge-1".into(),
        endpoint_identity_digest: "e".repeat(64),
        bound_incarnation_id: "inc-peer".into(),
        protocol_version: EXECUTOR_PROTOCOL_V1.into(),
        capabilities_digest: "c".repeat(64),
        launch_config_digest: "d".repeat(64),
        request_id: peer.clone(),
        invocation_id: "inv-peer".into(),
        request_digest: "f".repeat(64),
        deadline_unix_ms: (NOW + 3600) * 1000,
        limits: ExecutorLimits::default(),
    };
    let start = ExecutorCommandV1::new(
        ExecutorIdentity {
            installation_id: fields.installation_id.clone(),
            endpoint_id: fields.endpoint_id.clone(),
            endpoint_identity_digest: fields.endpoint_identity_digest.clone(),
            bound_incarnation_id: fields.bound_incarnation_id.clone(),
            request_id: peer.clone(),
            invocation_id: fields.invocation_id.clone(),
            request_digest: fields.request_digest.clone(),
        },
        format!("{peer}:start:1"),
        OperationKind::Start,
        serde_json::json!({}),
    )
    .unwrap();
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    request_id: peer.clone(),
                    work_id: w.clone(),
                    execution_id: e.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                    placement: None,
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

    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    sup.consume_requests(&store, NOW).unwrap();

    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        0,
        "an unattributable peer's possibly-live writer holds the slot"
    );
    assert!(
        pending_ids(&store).contains(&rid),
        "the deferred dispatch stays pending for the next pass"
    );
    assert!(
        dispatch_refusals(&store, &w).is_empty(),
        "fail-closed busy records no terminal refusal"
    );
}

/// The durable rows a stale dispatch leaves a peer with: a request
/// row the probe cannot attribute by placement, the executor binding
/// for `edge-1`, and one recorded `start` op — its receipt attached
/// only when `answer` names one.
fn seed_peer_start(
    store: &SqliteStore,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    peer: &str,
    answer: Option<serde_json::Value>,
) {
    let peer_request = format!("{}:inv:{peer}", execution_id.0);
    let fields = ExecutorBindingFields {
        installation_id: "inst-fixture".into(),
        endpoint_id: "edge-1".into(),
        endpoint_identity_digest: "e".repeat(64),
        bound_incarnation_id: "inc-peer".into(),
        protocol_version: EXECUTOR_PROTOCOL_V1.into(),
        capabilities_digest: "c".repeat(64),
        launch_config_digest: "d".repeat(64),
        request_id: peer_request.clone(),
        invocation_id: format!("inv-{peer}"),
        request_digest: "f".repeat(64),
        deadline_unix_ms: (NOW + 3600) * 1000,
        limits: ExecutorLimits::default(),
    };
    let start = ExecutorCommandV1::new(
        ExecutorIdentity {
            installation_id: fields.installation_id.clone(),
            endpoint_id: fields.endpoint_id.clone(),
            endpoint_identity_digest: fields.endpoint_identity_digest.clone(),
            bound_incarnation_id: fields.bound_incarnation_id.clone(),
            request_id: peer_request.clone(),
            invocation_id: fields.invocation_id.clone(),
            request_digest: fields.request_digest.clone(),
        },
        format!("{peer_request}:start:1"),
        OperationKind::Start,
        serde_json::json!({}),
    )
    .unwrap();
    let receipt = answer.map(|result| {
        ExecutorReceiptV1::new(
            ExecutorIdentity {
                installation_id: start.installation_id.clone(),
                endpoint_id: start.endpoint_id.clone(),
                endpoint_identity_digest: start.endpoint_identity_digest.clone(),
                bound_incarnation_id: start.bound_incarnation_id.clone(),
                request_id: start.request_id.clone(),
                invocation_id: start.invocation_id.clone(),
                request_digest: start.request_digest.clone(),
            },
            "inc-peer",
            start.operation_id.clone(),
            start.operation_kind,
            start.payload_digest.clone(),
            start.command_digest.clone(),
            result,
        )
        .unwrap()
    });
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    request_id: peer_request.clone(),
                    work_id: work_id.clone(),
                    execution_id: execution_id.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                    placement: None,
                },
            })?;
            tx.apply(&Effect::InsertExecutorBinding {
                binding: ExecutorBinding::new(fields).unwrap(),
            })?;
            tx.apply(&Effect::RecordExecutorCommand {
                operation: ExecutorOperation::new(&start).unwrap(),
            })?;
            if let Some(receipt) = &receipt {
                tx.apply(&Effect::RecordExecutorReceipt {
                    request_id: peer_request.clone(),
                    operation_id: start.operation_id.clone(),
                    receipt_body: receipt.to_canonical_bytes().unwrap(),
                })?;
            }
            Ok(())
        })
        .unwrap();
}

/// Regression (#781 review): a corrupt executor binding for the bound
/// endpoint cannot abort the dispatch scan — the slot probe fails
/// closed to `remote_slot_busy`, deferring only this endpoint's queued
/// items, and the scan keeps visiting what comes after them.
#[test]
fn a_corrupt_endpoint_binding_defers_without_aborting_the_dispatch_scan() {
    let root = tmp_root("corrupt-binding");
    let db = root.join("store.db");
    let cfg = config(remote_coding_policy());
    let store = SqliteStore::open(&db, 2).unwrap();
    let (w1, e1) = submit_queued(&store, &cfg, "corrupt-a");
    let (_w2, e2) = submit_queued(&store, &cfg, "corrupt-b");

    // A valid request row first (FK), then corruption lands past the
    // write gate the same way real corruption does: straight on the
    // table — the digest no longer matches the body, `verifies()` fails
    // on read.
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    request_id: "corrupt-req".into(),
                    work_id: w1.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                    placement: None,
                },
            })
        })
        .unwrap();
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute(
            "INSERT INTO executor_bindings (request_id, binding_body, binding_digest) \
             VALUES ('corrupt-req', X'7B7D', \
             'ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff')",
            [],
        )
        .unwrap();

    let admitted = store
        .transact(|tx| dispatch_once(tx, &cfg, NOW))
        .expect("a corrupt binding defers its item, never aborts the scan");
    assert!(admitted.is_empty(), "the busy answer admits nothing");
    let deferrals = store.transact(|tx| tx.deferrals()).unwrap();
    for e in [&e1, &e2] {
        assert!(
            deferrals
                .iter()
                .any(|d| d.execution_id == *e && d.reason == "remote_slot_busy"),
            "the scan reached {e:?} — the corrupt row defers only its endpoint's items"
        );
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// The durable rows a settled dead-incarnation pending start leaves
fn seed_request_start_verdict(
    store: &SqliteStore,
    request_id: &str,
    bound_incarnation: &str,
    answer: serde_json::Value,
) {
    let fields = ExecutorBindingFields {
        installation_id: "inst-fixture".into(),
        endpoint_id: "edge-1".into(),
        endpoint_identity_digest: "e".repeat(64),
        bound_incarnation_id: bound_incarnation.into(),
        protocol_version: EXECUTOR_PROTOCOL_V1.into(),
        capabilities_digest: "c".repeat(64),
        launch_config_digest: "d".repeat(64),
        request_id: request_id.to_string(),
        invocation_id: format!("inv-{request_id}"),
        request_digest: "f".repeat(64),
        deadline_unix_ms: (NOW + 3600) * 1000,
        limits: ExecutorLimits::default(),
    };
    let start = ExecutorCommandV1::new(
        ExecutorIdentity {
            installation_id: fields.installation_id.clone(),
            endpoint_id: fields.endpoint_id.clone(),
            endpoint_identity_digest: fields.endpoint_identity_digest.clone(),
            bound_incarnation_id: fields.bound_incarnation_id.clone(),
            request_id: request_id.to_string(),
            invocation_id: fields.invocation_id.clone(),
            request_digest: fields.request_digest.clone(),
        },
        format!("{request_id}:start:1"),
        OperationKind::Start,
        serde_json::json!({}),
    )
    .unwrap();
    let receipt = ExecutorReceiptV1::new(
        ExecutorIdentity {
            installation_id: start.installation_id.clone(),
            endpoint_id: start.endpoint_id.clone(),
            endpoint_identity_digest: start.endpoint_identity_digest.clone(),
            bound_incarnation_id: start.bound_incarnation_id.clone(),
            request_id: start.request_id.clone(),
            invocation_id: start.invocation_id.clone(),
            request_digest: start.request_digest.clone(),
        },
        bound_incarnation,
        start.operation_id.clone(),
        start.operation_kind,
        start.payload_digest.clone(),
        start.command_digest.clone(),
        answer,
    )
    .unwrap();
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertExecutorBinding {
                binding: ExecutorBinding::new(fields).unwrap(),
            })?;
            tx.apply(&Effect::RecordExecutorCommand {
                operation: ExecutorOperation::new(&start).unwrap(),
            })?;
            tx.apply(&Effect::RecordExecutorReceipt {
                request_id: request_id.to_string(),
                operation_id: start.operation_id.clone(),
                receipt_body: receipt.to_canonical_bytes().unwrap(),
            })?;
            Ok(())
        })
        .unwrap();
}

/// The bound terminal receipt reconcile's dead-binding probe adopts
/// (#758): an `observe` answer `stopped` whose proof names the
/// recorded incarnation and the settlement manner (`swept`/`exit` —
/// the writer may have run).
fn seed_terminal_observe(
    store: &SqliteStore,
    request_id: &str,
    bound_incarnation: &str,
    manner: &str,
) {
    let observe = ExecutorCommandV1::new(
        ExecutorIdentity {
            installation_id: "inst-fixture".into(),
            endpoint_id: "edge-1".into(),
            endpoint_identity_digest: "e".repeat(64),
            bound_incarnation_id: bound_incarnation.into(),
            request_id: request_id.to_string(),
            invocation_id: format!("inv-{request_id}"),
            request_digest: "f".repeat(64),
        },
        format!("{request_id}:observe:1"),
        OperationKind::Observe,
        serde_json::json!({}),
    )
    .unwrap();
    let receipt = ExecutorReceiptV1::new(
        ExecutorIdentity {
            installation_id: observe.installation_id.clone(),
            endpoint_id: observe.endpoint_id.clone(),
            endpoint_identity_digest: observe.endpoint_identity_digest.clone(),
            bound_incarnation_id: observe.bound_incarnation_id.clone(),
            request_id: observe.request_id.clone(),
            invocation_id: observe.invocation_id.clone(),
            request_digest: observe.request_digest.clone(),
        },
        bound_incarnation,
        observe.operation_id.clone(),
        observe.operation_kind,
        observe.payload_digest.clone(),
        observe.command_digest.clone(),
        serde_json::json!({
            "status": "stopped",
            "sequence": 1,
            "proof": {"incarnation_id": bound_incarnation, "manner": manner},
        }),
    )
    .unwrap();
    store
        .transact(|tx| {
            tx.apply(&Effect::RecordExecutorCommand {
                operation: ExecutorOperation::new(&observe).unwrap(),
            })?;
            tx.apply(&Effect::RecordExecutorReceipt {
                request_id: request_id.to_string(),
                operation_id: observe.operation_id.clone(),
                receipt_body: receipt.to_canonical_bytes().unwrap(),
            })?;
            Ok(())
        })
        .unwrap();
}

/// A slot-holder under a bound endpoint (#696): a non-pending peer —
/// its own request row plus a `Done` Invocation so the consume pass
/// never re-dispatches it — whose recorded start answered `started`
/// under the bound incarnation. The probe counts it one held slot.
fn seed_slot_holder(
    store: &SqliteStore,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    request_id: &str,
    incarnation: &str,
) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    placement: None,
                    request_id: request_id.to_string(),
                    work_id: work_id.clone(),
                    execution_id: execution_id.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                },
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(format!("inv-{request_id}")),
                    request_id: request_id.to_string(),
                    execution_id: execution_id.clone(),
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
    seed_request_start_verdict(
        store,
        request_id,
        incarnation,
        serde_json::json!({
            "status": "started",
            "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)}
        }),
    );
}

/// A binding whose bound request carries no placement and no recorded
/// operations — the empty-reservation shape the orphaned-binding
/// close settles.
fn seed_orphan_binding(
    store: &SqliteStore,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    request_id: &str,
) {
    let fields = ExecutorBindingFields {
        installation_id: "inst-fixture".into(),
        endpoint_id: "edge-1".into(),
        endpoint_identity_digest: "e".repeat(64),
        bound_incarnation_id: "inc-dead".into(),
        protocol_version: EXECUTOR_PROTOCOL_V1.into(),
        capabilities_digest: "c".repeat(64),
        launch_config_digest: "d".repeat(64),
        request_id: request_id.to_string(),
        invocation_id: format!("inv-{request_id}"),
        request_digest: "f".repeat(64),
        deadline_unix_ms: (NOW + 3600) * 1000,
        limits: ExecutorLimits::default(),
    };
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    request_id: request_id.to_string(),
                    work_id: work_id.clone(),
                    execution_id: execution_id.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                    placement: None,
                },
            })?;
            tx.apply(&Effect::InsertExecutorBinding {
                binding: ExecutorBinding::new(fields).unwrap(),
            })
        })
        .unwrap();
}

/// Write a request's reconcile cursor with the recorded fence class —
/// the parked state a dead-incarnation ambiguous verdict leaves.
fn fence_request(store: &SqliteStore, request_id: &str, class: &str) {
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: request_id.to_string(),
                    consecutive_faults: 0,
                    fenced_class: Some(class.to_string()),
                    next_attempt_unix_ms: 0,
                    updated_seq: 1,
                    settled: false,
                },
                expected_seq: 0,
            })
        })
        .unwrap();
}

/// A pending remote-bound request whose recorded start carries the
/// sealed never-started verdict — `refused:incarnation_mismatch`, the
/// dead-incarnation resend's honest answer — is consumed as the
/// placement refusal the verdict proves: the recorded-start
/// incarnation gate would otherwise fault the consume pass for the
/// request — and every request queued behind it — on every pass
/// (#756 review).
#[test]
fn a_pending_remote_request_with_a_never_started_verdict_is_consumed() {
    let root = tmp_root("verdict-refused");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (w, _e, rid) = admit(&store, "verdict-refused", &cfg);
    seed_request_start_verdict(
        &store,
        &rid,
        "inc-dead",
        serde_json::json!({"status": "refused", "reason": "incarnation_mismatch"}),
    );

    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    sup.consume_requests(&store, NOW).unwrap();

    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        0,
        "a sealed never-started verdict never reaches the driver"
    );
    assert!(
        !pending_ids(&store).contains(&rid),
        "the request is consumed, not left to fault the next pass"
    );
    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "the consumption lands the refusal fact");
    assert_eq!(refusals[0].0, "request.placement_unavailable");
}

/// The `swept`/`exit` half of the settled dead-incarnation verdict
/// (#758): the resend seals `unknown:incarnation_mismatch` —
/// possibly-ran — and reconcile's dead-binding probe adopts the
/// bound `stopped` proof. The recorded binding can never dispatch
/// the request again, so the consume pass records the placement
/// refusal the adopted proof licenses — without it the request
/// parks on the incarnation gate forever. The refusal's detail
/// names the adopted manner — `swept` proves the writer gone,
/// never that it never ran.
#[test]
fn a_pending_remote_request_with_an_adopted_terminal_proof_is_consumed() {
    let root = tmp_root("verdict-swept");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (w, _e, rid) = admit(&store, "verdict-swept", &cfg);
    seed_request_start_verdict(
        &store,
        &rid,
        "inc-dead",
        serde_json::json!({"status": "unknown", "reason": "incarnation_mismatch"}),
    );
    seed_terminal_observe(&store, &rid, "inc-dead", "swept");

    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    sup.consume_requests(&store, NOW).unwrap();

    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        0,
        "a settled binding never reaches the driver"
    );
    assert!(
        !pending_ids(&store).contains(&rid),
        "the request is consumed, not parked on the drift gate forever"
    );
    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "the consumption lands the refusal fact");
    assert_eq!(refusals[0].0, "request.placement_unavailable");
    assert!(
        refusals[0].1.contains("swept"),
        "the detail names the adopted proof manner — possibly ran, never 'never ran'"
    );
    assert!(
        refusals[0].1.contains("may have run"),
        "the detail admits the writer possibly ran"
    );
    assert!(
        !refusals[0].1.contains("never ran"),
        "the detail never claims the never-started wording"
    );
}

/// The same consume on a `never_started`-manner proof: the binding
/// still consumes — any bound terminal proof spends the start slot —
/// but the detail reports the never-started terminal class, never
/// "may have run" over evidence the endpoint proved did not run.
#[test]
fn a_pending_remote_request_with_a_never_started_proof_reports_never_ran() {
    let root = tmp_root("verdict-never-started");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (w, _e, rid) = admit(&store, "verdict-never-started", &cfg);
    seed_request_start_verdict(
        &store,
        &rid,
        "inc-dead",
        serde_json::json!({"status": "unknown", "reason": "incarnation_mismatch"}),
    );
    seed_terminal_observe(&store, &rid, "inc-dead", "never_started");

    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    sup.consume_requests(&store, NOW).unwrap();

    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        0,
        "a settled binding never reaches the driver"
    );
    assert!(
        !pending_ids(&store).contains(&rid),
        "the request is consumed, not parked on the drift gate forever"
    );
    let refusals = dispatch_refusals(&store, &w);
    assert_eq!(refusals.len(), 1, "the consumption lands the refusal fact");
    assert_eq!(refusals[0].0, "request.placement_unavailable");
    assert!(
        refusals[0].1.contains("never_started") && refusals[0].1.contains("never ran"),
        "a never-started proof reports the never-started terminal class"
    );
    assert!(
        !refusals[0].1.contains("may have run"),
        "never-started evidence is never reported possibly-ran"
    );
}

/// A pending remote-bound request whose binding reconcile fenced —
/// the ambiguous dead-incarnation verdict's outcome — parks pending
/// without faulting the consume pass: the named Attention owns the
/// resolution. The fenced residue is still possibly-live, so it holds
/// the endpoint slot the probe reads: the request queued behind
/// *defers* on `remote_slot_busy` rather than being consumed into a
/// slot a masked writer may still hold — the pass visits it, never
/// faults on it (#756 review).
#[test]
fn a_fenced_pending_remote_request_parks_without_faulting_the_pass() {
    let root = tmp_root("fenced-park");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(2).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (_w1, _e1, rid1) = admit(&store, "fenced-park-a", &cfg);
    let (_w2, _e2, rid2) = admit(&store, "fenced-park-b", &cfg);
    // The fenced residue: binding + a sealed ambiguous refusal — not a
    // never-started proof, so nothing the probe reads as occupied.
    seed_request_start_verdict(
        &store,
        &rid1,
        "inc-dead",
        serde_json::json!({"status": "refused", "reason": "request_identity_mismatch"}),
    );
    fence_request(&store, &rid1, "incarnation_changed");

    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    sup.consume_requests(&store, NOW).unwrap();

    assert!(
        pending_ids(&store).contains(&rid1),
        "the fenced request parks pending on its Attention"
    );
    assert!(
        pending_ids(&store).contains(&rid2),
        "the request queued behind the held slot defers, never consumed"
    );
    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        0,
        "the possibly-live fenced residue still holds the endpoint slot"
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == _e2 && d.reason == "remote_slot_busy"),
        "the pass visited the queued request — the deferral is recorded"
    );
}

/// Two pending remote-bound requests on one endpoint each carry a
/// recorded start answered by a stored `refused:limit_exceeded` — the
/// legacy pre-strip shape the probe must read possibly-live. Neither
/// may defer on the other's residue: deferring costs no start record
/// but deadlocks the endpoint, while resending the same operation id
/// re-runs admission and produces the fresh verdict that clears the
/// probe — the endpoint's own admission serializes the contenders
/// (#756 review).
#[test]
fn pending_peers_with_stored_busy_answers_still_reach_the_driver() {
    let root = tmp_root("busy-peers");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(2).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (_w1, _e1, rid1) = admit(&store, "busy-peer-a", &cfg);
    let (_w2, _e2, rid2) = admit(&store, "busy-peer-b", &cfg);
    let busy = serde_json::json!({"status": "refused", "reason": "limit_exceeded"});
    seed_request_start_verdict(&store, &rid1, "inc-7", busy.clone());
    seed_request_start_verdict(&store, &rid2, "inc-7", busy);

    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    sup.consume_requests(&store, NOW)
        .expect("stored busy answers must not deadlock the consume pass");

    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        2,
        "both pending peers resend their recorded starts instead of \
         deferring on each other forever"
    );
    assert!(
        !pending_ids(&store).contains(&rid1) && !pending_ids(&store).contains(&rid2),
        "the scripted commit consumes both requests"
    );
}

/// A pending remote-bound request whose recorded start is bound to a
/// dead incarnation reaches the driver before reconcile has fenced or
/// settled it — `run_once` consumes requests before the remote drive —
/// and the session answers drift: the request parks pending, never
/// consumed and never a pass-aborting Fault. The item loop still
/// visits the request queued behind it — but the drifted residue is
/// possibly-live under the sealed ambiguous verdict, so it holds the
/// endpoint slot and the queued request defers on `remote_slot_busy`
/// until the reconcile drive resends the verdict (#756 review).
#[test]
fn a_drifting_pending_remote_request_parks_and_the_pass_continues() {
    let root = tmp_root("drift-park");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(2).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (w1, _e1, rid1) = admit(&store, "drift-park-a", &cfg);
    let (_w2, _e2, rid2) = admit(&store, "drift-park-b", &cfg);
    // A recorded start under a dead incarnation whose sealed verdict
    // does not prove never-started: nothing local can close the
    // writer question — only the resend reconcile owns can.
    seed_request_start_verdict(
        &store,
        &rid1,
        "inc-dead",
        serde_json::json!({"status": "refused", "reason": "request_identity_mismatch"}),
    );

    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Drift(
            "responder incarnation inc-live differs from recorded binding incarnation inc-dead",
        )),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    sup.consume_requests(&store, NOW)
        .expect("drift parks the request; the consume pass does not fault");

    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        1,
        "the pass reached the drifted request; the one queued behind \
         deferred on the possibly-live residue's held slot"
    );
    assert!(
        pending_ids(&store).contains(&rid1),
        "the drifted request parks pending on reconcile's verdict"
    );
    assert!(
        pending_ids(&store).contains(&rid2),
        "the queued request defers on remote_slot_busy, never consumed"
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == _e2 && d.reason == "remote_slot_busy"),
        "the pass visited the queued request — the deferral is recorded"
    );
    assert!(
        dispatch_refusals(&store, &w1).is_empty(),
        "a parked request records no refusal"
    );
}

/// #324: the endpoint pool is probed inside the admission transaction
/// — the same ledger snapshot the global claim decides on. A
/// remote-bound Execution queued behind a busy endpoint stays
/// `queued`, records the `remote_slot_busy` deferral, and claims no
/// global slot, so a saturated endpoint stalls only its own pool's
/// work. Once the recorded writer settles, the same admission claims
/// its slot and mints the request.
#[test]
fn a_busy_endpoint_defers_the_remote_admission_while_queued() {
    let root = tmp_root("pool-defer");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(2).unwrap();
    let cfg = config(remote_coding_policy());
    let (w1, e1, _rid1) = admit(&store, "pool-a", &cfg);
    // The endpoint's single slot is occupied: a bound peer request
    // whose recorded start is still unanswered — a possibly-live
    // writer under `possibly_live`.
    seed_peer_start(&store, &w1, &e1, "peer", None);

    // A second remote-bound Execution submits but cannot admit: the
    // endpoint probe defers it while `queued`, before any claim.
    let (_w2, e2) = match handle_command(
        &store,
        &cfg,
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "pool-b".into(),
            body: CommandBody::Submit {
                intent: "intent-pool-b".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
            },
        },
        NOW,
    )
    .unwrap()
    {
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
        .transact(|tx| admit_queued(tx, &cfg, &e2, NOW))
        .unwrap();
    assert!(
        admitted.is_none(),
        "the busy endpoint defers the remote-bound admission"
    );
    assert_eq!(
        store
            .transact(|tx| tx.execution(&e2))
            .unwrap()
            .unwrap()
            .state,
        ExecutionState::Queued,
        "the deferred Execution never left the queue"
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == e2 && d.reason == "remote_slot_busy"),
        "the admission records the endpoint-pool deferral"
    );
    // The deferred admission claimed no global slot — a full endpoint
    // pool stalls only its own work; other capacity stays claimable.
    let holders = store.transact(|tx| tx.slot_holders()).unwrap();
    assert_eq!(
        holders.len(),
        1,
        "only the already-running Execution holds a slot: {holders:?}"
    );
    assert_eq!(holders[0].0, e1);

    // Once the recorded writer's reconcile cursor settles — the
    // durable record proving the writer question closed — the same
    // admission claims its slot.
    let peer_request = format!("{}:inv:peer", e1.0);
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: peer_request,
                    consecutive_faults: 0,
                    fenced_class: None,
                    next_attempt_unix_ms: 0,
                    updated_seq: 1,
                    settled: true,
                },
                expected_seq: 0,
            })
        })
        .unwrap();
    let admitted = store
        .transact(|tx| admit_queued(tx, &cfg, &e2, NOW))
        .unwrap();
    assert!(admitted.is_some(), "the freed endpoint admits the queue");
    assert_eq!(
        store.transact(|tx| tx.slot_holders()).unwrap().len(),
        2,
        "the admitted Execution claims the second slot"
    );
}

/// A binding whose bound request never carried an endpoint — a
/// `drive_remote` pass can never open a session for it — still reads
/// as a same-endpoint candidate to the slot probe:
/// `executor_bindings_for_endpoint` fails closed on an unresolvable
/// placement, so skipping it wedged the endpoint slot on residue no
/// pass could ever drive (#756 review). The orphaned-residue close
/// runs instead: a possibly-live orphan fences `unanswerable` and an
/// empty reservation settles, releasing the slot it held.
#[test]
fn an_orphaned_binding_is_closed_never_skipped() {
    let root = tmp_root("orphan");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(4).unwrap();
    let (_src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (w, e, _rid) = admit(&store, "orphan", &cfg);

    // Possibly-live orphan: bound request without placement, sealed
    // ambiguous refusal — nothing can ever drive it to a verdict.
    seed_peer_start(
        &store,
        &w,
        &e,
        "no-placement",
        Some(serde_json::json!({"status": "refused", "reason": "request_identity_mismatch"})),
    );
    let possibly_live_orphan = format!("{}:inv:no-placement", e.0);
    // Ledger-conflict orphan: `conflicting_replay` is the endpoint's
    // replay fence, never a never-started proof — it keeps its own
    // class instead of settling.
    seed_peer_start(
        &store,
        &w,
        &e,
        "conflict",
        Some(serde_json::json!({"status": "refused", "reason": "conflicting_replay"})),
    );
    let conflict_orphan = format!("{}:inv:conflict", e.0);
    // Empty orphan: request and binding, no operations recorded.
    let empty_orphan = format!("{}:inv:empty", e.0);
    seed_orphan_binding(&store, &w, &e, &empty_orphan);
    // Terminal orphan: a bound stop proof the close adopts before
    // it settles — adoption is never skipped.
    seed_peer_terminal(&store, &w, &e, "terminal");
    let terminal_orphan = format!("{}:inv:terminal", e.0);
    // Already-fenced orphan: settling over the cursor would drop the
    // RemoteFence fact's at-least-once repair duty — the fence stands.
    seed_peer_start(
        &store,
        &w,
        &e,
        "fenced",
        Some(serde_json::json!({"status": "refused", "reason": "capability_missing"})),
    );
    let fenced_orphan = format!("{}:inv:fenced", e.0);
    fence_peer(&store, &e, "fenced", "unanswerable");
    // Fenced orphan carrying a bound terminal proof: the adoption
    // arm must not strand the fence — the `RemoteFence` fact's
    // re-report still runs, and the cursor is never settled over
    // (#763 shadow review).
    seed_peer_terminal(&store, &w, &e, "fenced-terminal");
    let fenced_terminal_orphan = format!("{}:inv:fenced-terminal", e.0);
    fence_peer(&store, &e, "fenced-terminal", "unanswerable");

    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let env = RemoteSweepEnv {
        bodies: None,
        repository: &root,
        scratch_root: &state_root,
        verification_placement: PlacementTarget::Local,
        remote_verification_executor: None,
    };
    let report = drive_remote(&store, &cfg, port.as_ref(), &env, None, NOW).unwrap();

    let mut fenced = report.reconcile.fenced.clone();
    fenced.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        fenced,
        vec![
            (
                conflict_orphan,
                workloop_core::observation::RemoteFenceClass::ConflictingReplay
            ),
            (
                fenced_orphan.clone(),
                workloop_core::observation::RemoteFenceClass::Unanswerable
            ),
            (
                fenced_terminal_orphan.clone(),
                workloop_core::observation::RemoteFenceClass::Unanswerable
            ),
            (
                possibly_live_orphan,
                workloop_core::observation::RemoteFenceClass::Unanswerable
            ),
        ],
        "each orphan keeps its honest class — unanswerable for the \
         undrivable residue, conflicting_replay for ledger disagreement"
    );
    assert!(
        store
            .transact(|tx| tx.executor_reconcile(&empty_orphan))
            .unwrap()
            .is_some_and(|c| c.settled),
        "the empty orphan settles and releases the slot"
    );
    assert!(
        report.reconcile.proven.contains(&terminal_orphan)
            && store
                .transact(|tx| tx.executor_reconcile(&terminal_orphan))
                .unwrap()
                .is_some_and(|c| c.settled),
        "the terminal orphan's bound proof is adopted, then settled"
    );
    let fenced_cursor = store
        .transact(|tx| tx.executor_reconcile(&fenced_orphan))
        .unwrap()
        .expect("the seeded fence cursor");
    assert!(
        fenced_cursor.fenced_class.as_deref() == Some("unanswerable") && !fenced_cursor.settled,
        "an already-fenced orphan is re-reported, never settled over"
    );
    assert!(
        report.reconcile.proven.contains(&fenced_terminal_orphan),
        "the fenced terminal orphan's bound proof is still adopted"
    );
    let fenced_terminal_cursor = store
        .transact(|tx| tx.executor_reconcile(&fenced_terminal_orphan))
        .unwrap()
        .expect("the seeded fence cursor");
    assert!(
        fenced_terminal_cursor.fenced_class.as_deref() == Some("unanswerable")
            && !fenced_terminal_cursor.settled,
        "adoption never settles the fence away"
    );
    assert!(
        store
            .transact(|tx| tx.observations_for_work(&w))
            .unwrap()
            .iter()
            .any(|o| matches!(
                &o.fact,
                ObservationFact::RemoteFence { request_id, .. }
                    if request_id == &fenced_terminal_orphan
            )),
        "the fence fact's at-least-once repair survived the terminal adoption"
    );
}

/// The durable rows a peer whose writer already ran and stopped
/// leaves: request, binding, a `started` start receipt, and an
/// `observe` receipt carrying the `stopped` proof bound to the
/// peer's dead incarnation — the terminal-adoption shape the probe
/// must never read as occupied.
fn seed_peer_terminal(
    store: &SqliteStore,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    peer: &str,
) {
    let peer_request = format!("{}:inv:{peer}", execution_id.0);
    let fields = ExecutorBindingFields {
        installation_id: "inst-fixture".into(),
        endpoint_id: "edge-1".into(),
        endpoint_identity_digest: "e".repeat(64),
        bound_incarnation_id: "inc-peer".into(),
        protocol_version: EXECUTOR_PROTOCOL_V1.into(),
        capabilities_digest: "c".repeat(64),
        launch_config_digest: "d".repeat(64),
        request_id: peer_request.clone(),
        invocation_id: format!("inv-{peer}"),
        request_digest: "f".repeat(64),
        deadline_unix_ms: (NOW + 3600) * 1000,
        limits: ExecutorLimits::default(),
    };
    let identity = ExecutorIdentity {
        installation_id: fields.installation_id.clone(),
        endpoint_id: fields.endpoint_id.clone(),
        endpoint_identity_digest: fields.endpoint_identity_digest.clone(),
        bound_incarnation_id: fields.bound_incarnation_id.clone(),
        request_id: peer_request.clone(),
        invocation_id: fields.invocation_id.clone(),
        request_digest: fields.request_digest.clone(),
    };
    let start = ExecutorCommandV1::new(
        identity.clone(),
        format!("{peer_request}:start:1"),
        OperationKind::Start,
        serde_json::json!({}),
    )
    .unwrap();
    let observe = ExecutorCommandV1::new(
        identity,
        format!("{peer_request}:observe:1"),
        OperationKind::Observe,
        serde_json::json!({}),
    )
    .unwrap();
    let receipt_for = |command: &ExecutorCommandV1, result: serde_json::Value| {
        ExecutorReceiptV1::new(
            ExecutorIdentity {
                installation_id: command.installation_id.clone(),
                endpoint_id: command.endpoint_id.clone(),
                endpoint_identity_digest: command.endpoint_identity_digest.clone(),
                bound_incarnation_id: command.bound_incarnation_id.clone(),
                request_id: command.request_id.clone(),
                invocation_id: command.invocation_id.clone(),
                request_digest: command.request_digest.clone(),
            },
            "inc-peer",
            command.operation_id.clone(),
            command.operation_kind,
            command.payload_digest.clone(),
            command.command_digest.clone(),
            result,
        )
        .unwrap()
        .to_canonical_bytes()
        .unwrap()
    };
    let started = receipt_for(
        &start,
        serde_json::json!({
            "status": "started",
            "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)}
        }),
    );
    let stopped = receipt_for(
        &observe,
        serde_json::json!({
            "status": "stopped",
            "sequence": 1,
            "proof": {
                "incarnation_id": "inc-peer",
                "manner": "signal",
                "proof_digest": "p".repeat(64),
                "snapshot_digest": "s".repeat(64),
                "proven_at_unix_seconds": NOW,
            }
        }),
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    request_id: peer_request.clone(),
                    work_id: work_id.clone(),
                    execution_id: execution_id.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                    placement: None,
                },
            })?;
            tx.apply(&Effect::InsertExecutorBinding {
                binding: ExecutorBinding::new(fields).unwrap(),
            })?;
            tx.apply(&Effect::RecordExecutorCommand {
                operation: ExecutorOperation::new(&start).unwrap(),
            })?;
            tx.apply(&Effect::RecordExecutorReceipt {
                request_id: peer_request.clone(),
                operation_id: start.operation_id.clone(),
                receipt_body: started,
            })?;
            tx.apply(&Effect::RecordExecutorCommand {
                operation: ExecutorOperation::new(&observe).unwrap(),
            })?;
            tx.apply(&Effect::RecordExecutorReceipt {
                request_id: peer_request.clone(),
                operation_id: observe.operation_id.clone(),
                receipt_body: stopped,
            })?;
            Ok(())
        })
        .unwrap();
}

/// Write a peer's reconcile cursor with `settled` as given — the
/// probe's skip filter then isolates exactly one unskipped peer per
/// phase.
fn settle_peer(store: &SqliteStore, execution_id: &ExecutionId, peer: &str, settled: bool) {
    let peer_request = format!("{}:inv:{peer}", execution_id.0);
    let expected = store
        .transact(|tx| tx.executor_reconcile(&peer_request))
        .unwrap()
        .map_or(0, |c| c.updated_seq);
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: peer_request.clone(),
                    consecutive_faults: 0,
                    fenced_class: None,
                    next_attempt_unix_ms: 0,
                    updated_seq: expected + 1,
                    settled,
                },
                expected_seq: expected,
            })
        })
        .unwrap();
}

/// Write a peer's reconcile cursor as fenced — the durable
/// `RemoteFence` residue the close must never settle over.
fn fence_peer(store: &SqliteStore, execution_id: &ExecutionId, peer: &str, class: &str) {
    let peer_request = format!("{}:inv:{peer}", execution_id.0);
    let expected = store
        .transact(|tx| tx.executor_reconcile(&peer_request))
        .unwrap()
        .map_or(0, |c| c.updated_seq);
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: peer_request.clone(),
                    consecutive_faults: 0,
                    fenced_class: Some(class.to_string()),
                    next_attempt_unix_ms: 0,
                    updated_seq: expected + 1,
                    settled: false,
                },
                expected_seq: expected,
            })
        })
        .unwrap();
}

/// Peer bindings whose only recorded start answer is a sealed
/// `refused:limit_exceeded` receipt — the legacy shape rows sealed
/// before the transient-admission skip can hold — cannot prove a peer
/// spawned nothing: a resend under a build predating
/// unanswer-before-resend may have spawned and lost its `started`
/// answer beneath the stale refusal (#756 review). The probe reads
/// them possibly-live — the production residue holds the slot until a
/// fresh sealed verdict lands (the dispatch or reconcile resend), and
/// a settled cursor is what frees it. A peer whose writer provably
/// ran and stopped under a bound terminal proof never holds at all.
/// The probe stays fail-closed on every recorded state that still
/// admits a possibly-live writer: a genuinely unreceipted start, an
/// `unknown` start answer, and a `started` record each hold the slot
/// alone — a settled cursor keeps each already-proven peer skipped so
/// each phase isolates one shape.
#[test]
fn a_peer_refused_start_answer_holds_until_a_fresh_verdict() {
    let root = tmp_root("peerrefused");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    // Two capacity slots: the first admitted Execution's live writer
    // holds one while the deferred second Execution probes.
    let store = SqliteStore::in_memory(2).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (w, e, rid) = admit(&store, "peerrefused", &cfg);

    // The production residue: several stale sealed
    // `refused:limit_exceeded` rows — possibly-live until re-verified —
    // plus a peer whose writer provably ran and stopped.
    for peer in ["refused", "refused-b", "refused-c"] {
        seed_peer_start(
            &store,
            &w,
            &e,
            peer,
            Some(serde_json::json!({"status": "refused", "reason": "limit_exceeded"})),
        );
    }
    seed_peer_terminal(&store, &w, &e, "terminal");

    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup =
        supervisor_v2(&root, &state_root, &src, cfg.clone()).with_remote_dispatch(port.clone());

    // The stale busy receipts mask whatever a pre-strip resend may
    // have committed: the dispatch defers while they stand.
    sup.consume_requests(&store, NOW).unwrap();
    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        0,
        "a stored busy receipt cannot prove the peer spawned nothing"
    );
    assert!(pending_ids(&store).contains(&rid));

    // Re-verification — the resend a dispatch or the reconcile sweep
    // runs — seals a fresh verdict and settles each row; with every
    // holder proven the slot frees.
    for peer in ["refused", "refused-b", "refused-c"] {
        settle_peer(&store, &e, peer, true);
    }
    sup.consume_requests(&store, NOW + 1).unwrap();
    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        1,
        "the re-verified residue frees the slot"
    );
    assert!(
        store
            .transact(|tx| tx.invocation_for_request(&rid))
            .unwrap()
            .is_some(),
        "the freed slot admits the dispatch"
    );

    // A second pending request; the deferred phases below probe for
    // it — each introduced peer is the only unskipped holder.
    let (_w2, e2, rid2) = admit(&store, "peerrefused-2", &cfg);
    let deferral_on = |execution_id: &ExecutionId| {
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == *execution_id && d.reason == "remote_slot_busy")
    };

    // A genuinely unreceipted start still holds the slot.
    seed_peer_start(&store, &w, &e, "unreceipted", None);
    sup.consume_requests(&store, NOW + 1).unwrap();
    assert_eq!(port.calls.load(Ordering::SeqCst), 1);
    assert!(pending_ids(&store).contains(&rid2));
    assert!(deferral_on(&e2), "an unanswered start still holds");

    // An `unknown` start answer still holds.
    settle_peer(&store, &e, "unreceipted", true);
    seed_peer_start(
        &store,
        &w,
        &e,
        "unknown",
        Some(serde_json::json!({"status": "unknown", "reason": "unknown"})),
    );
    sup.consume_requests(&store, NOW + 2).unwrap();
    assert_eq!(port.calls.load(Ordering::SeqCst), 1);
    assert!(deferral_on(&e2), "an unproven start answer still holds");

    // Ledger disagreement still holds: a `refused:conflicting_replay`
    // start is the endpoint's replay fence, never proof the writer
    // never ran — the writer question is unanswerable while the
    // ledgers disagree (#756 review).
    settle_peer(&store, &e, "unknown", true);
    seed_peer_start(
        &store,
        &w,
        &e,
        "conflict",
        Some(serde_json::json!({"status": "refused", "reason": "conflicting_replay"})),
    );
    sup.consume_requests(&store, NOW + 3).unwrap();
    assert_eq!(port.calls.load(Ordering::SeqCst), 1);
    assert!(
        deferral_on(&e2),
        "a conflicting_replay residue still holds the slot"
    );

    // A `started` record — a live writer — still holds.
    settle_peer(&store, &e, "conflict", true);
    seed_peer_start(
        &store,
        &w,
        &e,
        "live",
        Some(serde_json::json!({
            "status": "started",
            "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)}
        })),
    );
    sup.consume_requests(&store, NOW + 4).unwrap();
    assert_eq!(port.calls.load(Ordering::SeqCst), 1);
    assert!(deferral_on(&e2), "a recorded live writer still holds");

    // With every holder settled the slot frees. Rebuild the
    // supervisor over the same store — the durable rows re-derive the
    // same judgment across a coordinator restart — and the deferred
    // dispatch commits on the fresh pass.
    settle_peer(&store, &e, "live", true);
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());
    sup.consume_requests(&store, NOW + 5).unwrap();
    assert_eq!(port.calls.load(Ordering::SeqCst), 2);
    assert!(
        store
            .transact(|tx| tx.invocation_for_request(&rid2))
            .unwrap()
            .is_some(),
        "the freed slot admits the deferred dispatch"
    );
}

/// A remote-bound request that already produced an Invocation is
/// #378's reconcile territory: the pass consumes the row, enters no
/// port, and reports nothing new.
#[test]
fn remote_bound_request_with_an_invocation_defers_to_reconcile() {
    let root = tmp_root("reconcile");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (w, e, rid) = admit(&store, "reconcile", &cfg);

    // The recorded remote run: an Invocation row answering to the
    // request, exactly what the port's commit leaves behind.
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-remote-1".into()),
                    request_id: rid.clone(),
                    execution_id: e.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Running,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            Ok(())
        })
        .unwrap();

    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());
    sup.consume_requests(&store, NOW).unwrap();

    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        0,
        "a consumed request never re-enters the port"
    );
    assert!(!pending_ids(&store).contains(&rid));
    assert!(dispatch_refusals(&store, &w).is_empty());
    assert!(process_facts(&store, &w).is_empty());
}

/// A local-bound request never crosses the remote seam: the port is
/// not entered even when a driver is wired.
#[test]
fn local_bound_request_never_enters_the_remote_port() {
    let root = tmp_root("local");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    // An all-remote-capable endpoint is configured but Coding stays
    // local — the local launch path is what the binding names.
    let mut policy = remote_coding_policy();
    policy.coding = PlacementTarget::Local;
    policy.config_digest = policy.digest();
    let cfg = config(policy);
    let (_w, _e, rid) = admit(&store, "local", &cfg);

    let request = request_of(&store, &rid);
    let binding = request.placement.as_ref().expect("binding");
    assert_eq!(binding.target, PlacementTarget::Local);
    assert_eq!(binding.executor, "local");

    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());
    sup.consume_requests(&store, NOW).unwrap();

    assert_eq!(
        port.calls.load(Ordering::SeqCst),
        0,
        "a local-bound request never enters the remote port"
    );
}

/// The binding is immutable against reload: a request admitted under
/// a remote policy stays remote-bound after the policy is swapped to
/// local-only — the durable row, not the current config, decides.
#[test]
fn a_recorded_binding_is_never_retargeted_by_reload() {
    let store = SqliteStore::in_memory(4).unwrap();
    let remote_cfg = config(remote_coding_policy());
    let (_w, _e, rid) = admit(&store, "reload", &remote_cfg);
    let before = request_of(&store, &rid).placement.expect("binding");

    // A later admission under a different policy writes only its own
    // row — the recorded binding is untouched.
    let local_cfg = config(PlacementPolicy::default());
    let (_w2, _e2, _rid2) = admit(&store, "reload-2", &local_cfg);
    let after = request_of(&store, &rid).placement.expect("binding");
    assert_eq!(before, after);
    assert_eq!(after.target, PlacementTarget::Remote);
}

/// The inspect contract (#379): `work detail` explains each durable
/// request's executor, role, liveness class, and refusal — and the
/// serialized view carries the endpoint's public descriptor only,
/// never a credential reference.
#[test]
fn work_detail_explains_executor_role_liveness_and_refusal() {
    let root = tmp_root("inspect");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(4).unwrap();
    let (src, _b, _n) = git_source(&root);
    let policy = remote_coding_policy();
    let cfg = config(policy.clone());
    let (w, _e, rid) = admit(&store, "inspect-refused", &cfg);

    // Refused: remote-bound with no driver wired.
    let sup = supervisor_v2(&root, &state_root, &src, cfg.clone());
    sup.consume_requests(&store, NOW).unwrap();

    // Launched: a second Work's remote-bound request commits through
    // the scripted port.
    let (w2, _e2, rid2) = admit(&store, "inspect-launched", &cfg);
    let sup2 = supervisor_v2(&root, &state_root, &src, cfg.clone()).with_remote_dispatch(
        std::sync::Arc::new(ScriptedRemoteDispatch {
            calls: AtomicUsize::new(0),
            last_body: Mutex::new(None),
            outcome: Mutex::new(Scripted::Commit),
        }),
    );
    sup2.consume_requests(&store, NOW).unwrap();

    // Pending: a third Work admitted but never scanned.
    let local_cfg = config(PlacementPolicy::default());
    let (w3, _e3, rid3) = admit(&store, "inspect-pending", &local_cfg);

    let view = |work_id: &WorkId| match store
        .transact(|tx| workloop_core::projection::work_detail(tx, work_id, NOW))
        .unwrap()
    {
        workloop_core::projection::QueryResult::Found { value, .. } => value,
        other => panic!("work detail not found: {other:?}"),
    };

    // Refused: executor identity, role, the endpoint descriptor, and
    // the closed refusal code — the named verdict an operator reads.
    let detail = view(&w);
    let refused = detail.executions[0]
        .requests
        .iter()
        .find(|r| r.request_id == rid)
        .expect("request view");
    assert_eq!(refused.role, InvocationRole::Coding);
    assert_eq!(refused.executor, "edge-1");
    let endpoint = refused.endpoint.as_ref().expect("endpoint view");
    assert_eq!(endpoint.endpoint_id, "edge-1");
    assert_eq!(endpoint.kind, "ssh");
    assert_eq!(endpoint.host, "edge-1.internal");
    assert_eq!(endpoint.port, 2222);
    assert_eq!(refused.liveness, "refused");
    assert_eq!(
        refused.refusal.as_deref(),
        Some("request.placement_unavailable")
    );
    assert_eq!(
        refused.placement_schema_version,
        Some(policy.schema_version)
    );
    assert_eq!(
        refused.placement_config_digest.as_deref(),
        Some(policy.config_digest.as_str())
    );

    // Launched: the recorded Invocation's identity rides the row.
    let detail2 = view(&w2);
    let launched = detail2.executions[0]
        .requests
        .iter()
        .find(|r| r.request_id == rid2)
        .expect("request view");
    assert_eq!(launched.liveness, "launched");
    assert!(launched.invocation_id.is_some());
    assert!(launched.invocation_state.is_some());
    assert!(launched.refusal.is_none());

    // Pending: the local binding under the implicit policy — `local`
    // executor, schema version 0, no endpoint descriptor.
    let detail3 = view(&w3);
    let pending = detail3.executions[0]
        .requests
        .iter()
        .find(|r| r.request_id == rid3)
        .expect("request view");
    assert_eq!(pending.liveness, "pending");
    assert_eq!(pending.executor, "local");
    assert!(pending.endpoint.is_none());
    assert_eq!(pending.placement_schema_version, Some(0));

    // Consumed-by-gate: `mark_consumed` with neither an Invocation nor
    // a dispatch-refusal fact still leaves the durable request visible
    // as `consumed`, never silently absent from the detail view.
    let (w4, _e4, rid4) = admit(&store, "inspect-consumed", &local_cfg);
    store
        .transact(|tx| {
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: rid4.clone(),
            })
        })
        .unwrap();
    let detail4 = view(&w4);
    let consumed = detail4.executions[0]
        .requests
        .iter()
        .find(|r| r.request_id == rid4)
        .expect("request view");
    assert_eq!(consumed.liveness, "consumed");
    assert!(consumed.invocation_id.is_none());
    assert!(consumed.refusal.is_none());

    // One durable row renders once: never pending + refused (or any
    // other double union) for a single request_id.
    for (detail, id) in [
        (&detail, &rid),
        (&detail2, &rid2),
        (&detail3, &rid3),
        (&detail4, &rid4),
    ] {
        assert_eq!(
            detail.executions[0]
                .requests
                .iter()
                .filter(|r| &r.request_id == id)
                .count(),
            1,
            "{id} renders exactly once"
        );
    }

    // Redaction: the serialized view names no credential reference —
    // an opaque provider ref is still configuration the inspect
    // surface never echoes.
    let serialized = serde_json::to_string(&detail).unwrap();
    assert!(!serialized.contains("TAISAN_ENDPOINT_KEY"));
    assert!(!serialized.contains("TAISAN_COORDINATOR_KEY"));
    assert!(!serialized.contains("endpoint_credential_ref"));
    assert!(!serialized.contains("coordinator_credential_ref"));
}

/// The validation outcome rides `WorkloopConfig.placement` as a
/// `Result` (#379): a malformed section fails only the dispatch
/// boundary — submit resolves the same config fine and admission
/// holds the Execution for operator repair instead of minting a
/// request under an unvalidated policy.
#[test]
fn an_invalid_placement_resolution_pauses_admission_for_repair() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config(remote_coding_policy());
    cfg.placement =
        Err("installation placement.schema_version: unsupported 9 — this build reads 1".into());

    // Submit — a store-backed command that never dispatches —
    // resolves the same config and accepts the Work.
    let d = handle_command(
        &store,
        &cfg,
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "bad-placement".into(),
            body: CommandBody::Submit {
                intent: "intent-bad-placement".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
            },
        },
        NOW,
    )
    .unwrap();
    let (w, e) = match d {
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

    // The dispatch boundary fails closed: no request binds, and the
    // Execution pauses for operator repair under the bounded error.
    let admitted = store
        .transact(|tx| admit_queued(tx, &cfg, &e, NOW))
        .unwrap();
    assert!(
        admitted.is_none(),
        "nothing binds under an unvalidated policy"
    );
    assert!(pending_ids(&store).is_empty());
    let execution = store
        .transact(|tx| tx.execution(&e))
        .unwrap()
        .expect("execution");
    assert_eq!(execution.state, ExecutionState::Paused);
    assert!(
        execution
            .pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("placement")),
        "the pause names the bounded error: {:?}",
        execution.pause_reason
    );
    assert_eq!(
        execution.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );

    // The repaired policy admits the same Execution — the hold was
    // scoped to the invalid resolution, never the Work.
    cfg.placement = Ok(remote_coding_policy());
    let version = store
        .transact(|tx| tx.work(&w))
        .unwrap()
        .map(|w| w.version)
        .expect("work exists");
    let d = handle_command(
        &store,
        &cfg,
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "resume-bad-placement".into(),
            body: CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: e.clone(),
            },
        },
        NOW + 1,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "resume: {d:?}"
    );
    let admitted = store
        .transact(|tx| admit_queued(tx, &cfg, &e, NOW + 1))
        .unwrap();
    assert!(admitted.is_some(), "the repaired policy admits");
    let binding = request_of(&store, &format!("{}:inv:0", e.0))
        .placement
        .expect("binding");
    assert_eq!(binding.target, PlacementTarget::Remote);
}

/// The remote run's bound-request body is durable before the port is
/// crossed (#379): `worker_request_body` decides v2-ness for report
/// and assessment reads, so the remote path carries the same durable
/// body row the local consume commit writes.
#[test]
fn remote_dispatch_persists_the_worker_request_body() {
    let root = tmp_root("body-row");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (_w, _e, rid) = admit(&store, "body-row", &cfg);
    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Commit),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    sup.consume_requests(&store, NOW).unwrap();

    let body = store
        .transact(|tx| tx.worker_request_body(&rid))
        .unwrap()
        .expect("the remote dispatch recorded the bound-request body");
    assert!(body.verifies());
    assert_eq!(
        String::from_utf8_lossy(&body.canonical_body),
        port.last_body
            .lock()
            .unwrap()
            .clone()
            .expect("the port saw a body"),
        "the durable row is exactly what the port received"
    );
}

/// A faulted remote dispatch resumes under the recorded body: the
/// durable row supplies both the bytes and the Invocation identity,
/// so a later pass never rebuilds under a second identity.
#[test]
fn a_faulted_remote_dispatch_resumes_under_the_recorded_body() {
    let root = tmp_root("body-resume");
    let state_root = root.join("state");
    std::fs::create_dir_all(&state_root).unwrap();
    let store = SqliteStore::in_memory(1).unwrap();
    let (src, _b, _n) = git_source(&root);
    let cfg = config(remote_coding_policy());
    let (_w, _e, rid) = admit(&store, "body-resume", &cfg);
    let port = std::sync::Arc::new(ScriptedRemoteDispatch {
        calls: AtomicUsize::new(0),
        last_body: Mutex::new(None),
        outcome: Mutex::new(Scripted::Fault("store write lost")),
    });
    let sup = supervisor_v2(&root, &state_root, &src, cfg).with_remote_dispatch(port.clone());

    assert!(sup.consume_requests(&store, NOW).is_err());
    let recorded = store
        .transact(|tx| tx.worker_request_body(&rid))
        .unwrap()
        .expect("the body row is durable across the fault");
    assert!(
        pending_ids(&store).contains(&rid),
        "a faulted dispatch leaves the request pending"
    );

    *port.outcome.lock().unwrap() = Scripted::Commit;
    sup.consume_requests(&store, NOW + 60).unwrap();

    assert_eq!(port.calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        port.last_body
            .lock()
            .unwrap()
            .clone()
            .expect("replayed body"),
        String::from_utf8_lossy(&recorded.canonical_body),
        "the resume replayed the recorded bytes"
    );
    let invocation = store
        .transact(|tx| tx.invocation_for_request(&rid))
        .unwrap()
        .expect("the resumed commit recorded the Invocation");
    let wire = workloop_core::worker_v2::WorkerRequestV2::parse(&recorded.canonical_body)
        .expect("recorded body parses");
    assert_eq!(
        invocation.id.0, wire.invocation_id,
        "the resume bound the Invocation identity the body was built under"
    );
    assert!(!pending_ids(&store).contains(&rid));
}

/// #670 D1/D8 — a bound change plus a formal `retry` seals the new
/// limits into the successor's request binding: admission resolves
/// `placement.endpoint.limits` from the *current* policy, while the
/// retained request keeps the bound it sealed under — durable
/// bindings never mutate in place, and the sealed-limits rule is the
/// same for the verify drive's resolution.
#[test]
fn a_retry_after_a_bound_change_seals_the_new_endpoint_limits() {
    use workloop_core::executor::ExecutorLimits;

    let store = SqliteStore::in_memory(1).unwrap();
    let limits_a = ExecutorLimits {
        max_output_bytes: 8 * 1024 * 1024,
        ..ExecutorLimits::default()
    };
    let limits_b = ExecutorLimits {
        max_output_bytes: 64 * 1024 * 1024,
        ..ExecutorLimits::default()
    };
    let policy_with = |limits: &ExecutorLimits| {
        let mut endpoint = bound_endpoint();
        endpoint.limits = limits.clone();
        let mut policy = PlacementPolicy {
            endpoint: Some(endpoint),
            coding: PlacementTarget::Remote,
            ..PlacementPolicy::default()
        };
        policy.config_digest = policy.digest();
        policy
    };

    let (w, e, rid) = admit(&store, "limits-retry", &config(policy_with(&limits_a)));

    // The producing attempt fails terminal — the #670 settlement
    // class a permanent collection refusal now records — releasing
    // the reservations `fail_terminal` would have.
    store
        .transact(|tx| {
            let exec = tx.execution(&e)?.expect("execution");
            let mut next = exec.clone();
            next.state = ExecutionState::Failed;
            next.terminal_code = Some("collection_limit_exceeded".into());
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: exec.state.clone(),
            })?;
            let keys: Vec<String> = tx
                .reservations()?
                .iter()
                .filter(|r| {
                    matches!(
                        &r.holder,
                        ReservationHolder::Execution { execution_id } if execution_id == &e
                    )
                })
                .map(|r| r.resource_key.clone())
                .collect();
            tx.apply(&Effect::DeleteReservations {
                resource_keys: keys,
                holder: ReservationHolder::Execution {
                    execution_id: e.clone(),
                },
            })
        })
        .unwrap();

    // The operator raises the bound and retries — the successor
    // admits under the new policy.
    let version = store.transact(|tx| tx.work(&w)).unwrap().unwrap().version;
    let d = handle_command(
        &store,
        &config(policy_with(&limits_b)),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "limits-retry-1".into(),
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
    let admitted = store
        .transact(|tx| admit_queued(tx, &config(policy_with(&limits_b)), &e2, NOW))
        .unwrap();
    assert!(admitted.is_some(), "the successor admits");

    let old = request_of(&store, &rid)
        .placement
        .and_then(|p| p.endpoint)
        .expect("retained binding endpoint");
    assert_eq!(
        old.limits, limits_a,
        "the retained request keeps the limits it sealed under"
    );
    let new_rid = format!("{}:inv:0", e2.0);
    let new = request_of(&store, &new_rid)
        .placement
        .and_then(|p| p.endpoint)
        .expect("successor binding endpoint");
    assert_eq!(
        new.limits, limits_b,
        "the retry mints a new binding under the raised bound"
    );
}
