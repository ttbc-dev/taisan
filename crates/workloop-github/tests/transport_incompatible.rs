//! #422 contract coverage over a stub `gh` binary: a CLI usage error
//! (`unknown flag: --slurp`) is a definite local transport refusal,
//! never an opaque `read_indeterminate`; a pending `open_change_request`
//! stays pending with a distinct `transport_incompatible` outbox hold
//! whose durable record names the defect, an `unknown` intent's
//! reconcile receipt carries the transport reason, and no write is ever
//! issued through the broken transport.

use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::store::*;
use workloop_core::work::{HostTemplate, WorkloopConfig, handle_command};
use workloop_github::adapter::GitHubAdapter;
use workloop_github::fixture::OutboxReport;
use workloop_github::gh_cli::GhCliApi;
use workloop_store::sqlite::SqliteStore;

const NOW: i64 = 1_700_000_000;

fn host() -> HostInstanceId {
    HostInstanceId::trusted("github.com")
}

fn repo() -> RepositoryRef {
    RepositoryRef::new(host(), RepositoryId::trusted("owner/repo"))
}

fn rev(object: &str) -> CommitRevision {
    CommitRevision::new(repo(), object).unwrap()
}

fn publisher() -> HostActorRef {
    HostActorRef {
        host: host(),
        actor: HostActorId::trusted("pub-agent"),
    }
}

fn config() -> WorkloopConfig {
    WorkloopConfig {
        placement: Ok(workloop_core::placement::PlacementPolicy::default()),
        reviewer: workloop_core::stage::Reviewer::Both,
        review_arm_revisit_seconds: 3600,
        review_arm_debounce_seconds: 300,
        host: HostTemplate {
            adapter: AdapterId::trusted("github"),
            repository: repo(),
            contract_version: 1,
            actors: vec![RoleBinding {
                role: ActorRole::Publication,
                actor: publisher(),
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
        required_checks: vec!["ci".into()],
        invariant_set: None,
        invariant_sets: vec![],
        invariant_set_error: None,
        allowed_effects: AllowedEffects {
            workspace_write: true,
            host_write: true,
            network: false,
        },
        budget: ExecutionBudget::default(),
        policy: WorkPolicy::default(),
    }
}

fn tempdir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "gh-transport-incompatible-{tag}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

/// A stub `gh` whose ordered list read rejects `--slurp` the way
/// apt-default `gh` 2.45.0 does, while local identity and other reads
/// answer normally.
fn stub_gh(dir: &Path) -> PathBuf {
    let path = dir.join("gh");
    let log = dir.join("calls.log");
    let script = format!(
        r#"#!/bin/sh
echo "$@" >> "{}"
case "$2" in
  user)
    echo '{{"login":"pub-agent"}}'
    exit 0
    ;;
  repos/owner/repo/pulls)
    case "$*" in
      *--slurp*)
        echo "unknown flag: --slurp" >&2
        exit 1
        ;;
      *)
        echo '[]'
        exit 0
        ;;
    esac
    ;;
  graphql)
    echo '{{"data":{{"viewer":{{"login":"pub-agent"}}}}}}'
    exit 0
    ;;
  *)
    echo "unexpected gh invocation: $@" >&2
    exit 1
    ;;
esac
"#,
        log.display()
    );
    let tmp = dir.join("gh.tmp");
    fs::write(&tmp, script).unwrap();
    let mut perms = fs::metadata(&tmp).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&tmp, perms).unwrap();
    fs::rename(&tmp, &path).unwrap();
    path
}

fn calls(dir: &Path) -> String {
    fs::read_to_string(dir.join("calls.log")).unwrap_or_default()
}

fn submit(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
    let d = handle_command(
        store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: key.into(),
            body: CommandBody::Submit {
                intent: "do the thing".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
            },
        },
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted {
        work_id,
        effect: CommandEffect::WorkCreated { execution_id },
        ..
    } = d
    else {
        panic!("submit: {d:?}")
    };
    (work_id.unwrap(), execution_id)
}

fn insert_intent(
    store: &SqliteStore,
    work_id: &WorkId,
    action: HostAction,
    status: HostActionStatus,
) -> String {
    store
        .transact(|tx| {
            let action_id = tx.alloc_id("act")?;
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: action_id.clone(),
                    work_id: work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action,
                    payload_digest: "test".into(),
                    status,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq,
                },
            })?;
            Ok(action_id)
        })
        .unwrap()
}

fn intent_status(store: &SqliteStore, action_id: &str) -> HostActionStatus {
    store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == action_id)
                .map(|i| i.status))
        })
        .unwrap()
        .unwrap()
}

fn open_intent(branch: &str) -> HostAction {
    HostAction::OpenChangeRequest {
        source_branch: branch.into(),
        target_branch: "main".into(),
        title: "t".into(),
        body: "b".into(),
    }
}

/// Seed the applied push the open intent's reconciliation binds to.
fn seed_applied_push(store: &SqliteStore, work_id: &WorkId, branch: &str) -> String {
    insert_intent(
        store,
        work_id,
        HostAction::PushRef {
            branch: branch.into(),
            produced: rev("head-1"),
            expected_prior: None,
        },
        HostActionStatus::Applied,
    )
}

#[test]
fn pending_open_holds_transport_incompatible_without_settling_or_writing() {
    let dir = tempdir("pending-open");
    let gh = stub_gh(&dir);
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config();
    let (work_id, _eid) = submit(&store, "pending-open");
    let branch = format!("work/{}", work_id.0);
    seed_applied_push(&store, &work_id, &branch);
    let open_id = insert_intent(
        &store,
        &work_id,
        open_intent(&branch),
        HostActionStatus::Pending,
    );
    let mut adapter = GitHubAdapter::new(GhCliApi::with_gh(gh));

    let report: OutboxReport = adapter
        .apply_outbox_bounded(&store, &cfg, &mut || NOW, None, None, 10)
        .unwrap();
    let skipped = report
        .skipped
        .iter()
        .find(|s| s.action_id == open_id)
        .unwrap_or_else(|| panic!("open intent must be reported skipped: {report:?}"));
    assert_eq!(skipped.reason, "transport_incompatible");
    assert_ne!(skipped.reason, "read_indeterminate");
    assert_eq!(
        intent_status(&store, &open_id),
        HostActionStatus::Pending,
        "a transport defect never settles a pending intent failed or unknown"
    );
    let holds = store.transact(|tx| tx.outbox_holds()).unwrap();
    let hold = holds
        .iter()
        .find(|h| h.action_id == open_id)
        .expect("durable outbox hold recorded for the skipped open");
    assert_eq!(hold.kind, OutboxHoldKind::Skipped);
    assert!(
        hold.reason
            .starts_with("transport_incompatible: transport.unsupported:"),
        "durable hold carries the distinct class and the defect reason: {}",
        hold.reason
    );
    assert!(
        hold.reason.contains("--slurp"),
        "durable hold names the missing capability: {}",
        hold.reason
    );
    let log = calls(&dir);
    assert!(
        !log.contains("POST") && !log.contains("PATCH"),
        "no write may be issued through the broken transport: {log}"
    );
}

#[test]
fn unknown_open_reconcile_receipt_carries_transport_reason_not_failed() {
    let dir = tempdir("unknown-reconcile");
    let gh = stub_gh(&dir);
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config();
    let (work_id, _eid) = submit(&store, "unknown-open");
    let branch = format!("work/{}", work_id.0);
    seed_applied_push(&store, &work_id, &branch);
    let open_id = insert_intent(
        &store,
        &work_id,
        open_intent(&branch),
        HostActionStatus::Unknown {
            reason: "response lost".into(),
        },
    );
    let mut adapter = GitHubAdapter::new(GhCliApi::with_gh(gh));

    let report = adapter
        .reconcile_outbox_bounded(&store, &cfg, &mut || NOW + 5, None, None, 10)
        .unwrap();
    assert_eq!(report.failed, 0, "transport defect never settles failed");
    match intent_status(&store, &open_id) {
        HostActionStatus::Unknown { reason } => {
            assert!(
                reason.contains("transport.unsupported:") && reason.contains("--slurp"),
                "unknown reconcile receipt carries the transport defect: {reason}"
            );
        }
        other => panic!("unknown intent must stay unknown, got {other:?}"),
    }
    let log = calls(&dir);
    assert!(
        !log.contains("POST") && !log.contains("PATCH"),
        "reconcile reads never issue a blind write: {log}"
    );
}

#[test]
fn bounded_reconcile_receipt_records_transport_reason_for_unknown_open() {
    // Same contract through the unbounded public reconcile API.
    let dir = tempdir("unknown-outstanding");
    let gh = stub_gh(&dir);
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config();
    let (work_id, _eid) = submit(&store, "unknown-outstanding");
    let branch = format!("work/{}", work_id.0);
    seed_applied_push(&store, &work_id, &branch);
    let open_id = insert_intent(
        &store,
        &work_id,
        open_intent(&branch),
        HostActionStatus::Unknown {
            reason: "response lost".into(),
        },
    );
    let mut adapter = GitHubAdapter::new(GhCliApi::with_gh(gh));
    let resolved = adapter
        .reconcile_outstanding(&store, &cfg, NOW + 5)
        .unwrap();
    assert!(
        !resolved.contains(&open_id),
        "a transport defect leaves the unknown intent outstanding"
    );
    match intent_status(&store, &open_id) {
        HostActionStatus::Unknown { reason } => {
            assert!(
                reason.contains("transport.unsupported:") && reason.contains("--slurp"),
                "reconcile receipt carries the transport defect: {reason}"
            );
        }
        other => panic!("unknown intent must stay unknown, got {other:?}"),
    }
    let log = calls(&dir);
    assert!(
        !log.contains("POST") && !log.contains("PATCH"),
        "no blind write from reconcile: {log}"
    );
}
