//! Scoped observation reads (#733): the change-, kind-, and
//! delivery-scoped reads must return exactly the rows the equivalent
//! full-log filter returns — including facts persisted under
//! pre-unification host spellings, where the serialized `$.change`
//! host is raw endpoint text the SQL key deliberately does not bound.

use std::collections::BTreeSet;

use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::mergeability::MergeabilityState;
use workloop_core::observation::*;
use workloop_core::store::*;
use workloop_core::work::{HostTemplate, WorkloopConfig, handle_command};
use workloop_store::sqlite::SqliteStore;

const NOW: i64 = 1_700_000_000;

fn host() -> HostInstanceId {
    HostInstanceId::trusted("test-host")
}

fn repo() -> RepositoryRef {
    RepositoryRef::new(host(), RepositoryId::trusted("local-repo"))
}

fn rev(object: &str) -> CommitRevision {
    CommitRevision::new(repo(), object).unwrap()
}

fn change() -> ChangeRequestRef {
    ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    }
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
            adapter: AdapterId::trusted("fixture"),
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
            HostCapability::ReviewFindingsRead,
            HostCapability::ChecksRead,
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

fn submit(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
    let d = handle_command(
        store,
        &config(),
        &CommandRequest {
            actor: actor(),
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
    let CommandDecision::Accepted {
        work_id,
        effect: CommandEffect::WorkCreated { execution_id },
        ..
    } = d
    else {
        panic!("submit {key}: {d:?}")
    };
    (work_id.unwrap(), execution_id)
}

fn insert(store: &SqliteStore, observation: Observation) {
    store
        .transact(|tx| tx.apply(&Effect::InsertObservation { observation }))
        .unwrap();
}

fn insert_at(store: &SqliteStore, work_id: &WorkId, fact: ObservationFact, at: i64) {
    insert(
        store,
        Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact,
            observed_unix_seconds: at,
        },
    );
}

/// Identity facts the scoped reads agree on, for ordering assertions.
fn fact_key(o: &Observation) -> (String, String) {
    (
        o.fact.kind_tag().to_string(),
        serde_json::to_string(&o.fact).unwrap(),
    )
}

#[test]
fn scoped_observation_reads_match_the_full_scan_filter() {
    let store = SqliteStore::in_memory(2).unwrap();
    let (w1, _e1) = submit(&store, "sc-1");
    let (w2, _e2) = submit(&store, "sc-2");
    let change = change();
    let other_change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-2"),
        display_number: Some(2),
    };
    // Same change-request id in a second repository — the scoped read
    // must not fold the two identities together.
    let foreign_repo_change = ChangeRequestRef {
        repository: RepositoryRef::new(host(), RepositoryId::trusted("other-repo")),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    };

    // Change-carrying facts for `change` across the three recorded
    // slots ($.change, $.subject.change, $.target.change).
    insert_at(
        &store,
        &w1,
        ObservationFact::ChangeHead {
            change: change.clone(),
            head: rev("h-1"),
        },
        NOW,
    );
    insert_at(
        &store,
        &w1,
        ObservationFact::Check {
            change: change.clone(),
            head: rev("h-1"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        },
        NOW + 1,
    );
    insert_at(
        &store,
        &w1,
        ObservationFact::Mergeability {
            target: DiffTarget {
                change: change.clone(),
                head: rev("h-1"),
                base: None,
                target_revision: None,
            },
            state: MergeabilityState::Mergeable,
            conflicting_paths: vec![],
            reason: None,
        },
        NOW + 2,
    );
    insert_at(
        &store,
        &w1,
        ObservationFact::HostRead {
            subject: ReadSubject::Pr {
                change: change.clone(),
            },
            revision: None,
            subject_version: 1,
            actor: publisher(),
            completeness: Completeness::Complete,
        },
        NOW + 3,
    );
    // A row persisted with a pre-unification host spelling: the
    // serialized `$.change.repository.host` is raw endpoint text —
    // the SQL key bounds only (repository, change_request), so this
    // row must still surface (#733 / INV-005).
    let raw_host_change = ChangeRequestRef {
        repository: RepositoryRef::new(
            HostInstanceId::trusted("https://test-host:8443/extra"),
            RepositoryId::trusted("local-repo"),
        ),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    };
    insert_at(
        &store,
        &w2,
        ObservationFact::ChangeHead {
            change: raw_host_change,
            head: rev("h-2"),
        },
        NOW + 4,
    );
    // Facts the scoped read must NOT return: other changes, and kinds
    // carrying no change slot.
    insert_at(
        &store,
        &w1,
        ObservationFact::ChangeHead {
            change: other_change.clone(),
            head: rev("o-1"),
        },
        NOW + 5,
    );
    insert_at(
        &store,
        &w1,
        ObservationFact::ChangeHead {
            change: foreign_repo_change.clone(),
            head: rev("o-2"),
        },
        NOW + 6,
    );
    insert_at(
        &store,
        &w1,
        ObservationFact::BranchState {
            repository: repo(),
            branch: "main".into(),
            state: BranchState::At {
                revision: rev("base-1"),
            },
        },
        NOW + 7,
    );
    insert_at(
        &store,
        &w1,
        ObservationFact::CapabilityReport {
            host: host(),
            capabilities: vec![CapabilityEntry {
                capability: HostCapability::RepositoryRead,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            }],
        },
        NOW + 8,
    );

    // observations_for_change == the full scan filtered on the same
    // (repository, change_request) key the SQL bounds — host excluded
    // by design.
    let scoped = store
        .transact(|tx| tx.observations_for_change(&change))
        .unwrap();
    let expected: Vec<Observation> = store
        .transact(|tx| tx.all_observations())
        .unwrap()
        .into_iter()
        .filter(|o| {
            o.fact.change().is_some_and(|c| {
                c.change_request == change.change_request
                    && c.repository.repository == change.repository.repository
            })
        })
        .collect();
    assert_eq!(
        scoped.iter().map(fact_key).collect::<Vec<_>>(),
        expected.iter().map(fact_key).collect::<Vec<_>>(),
        "change-scoped read must equal the full-scan key filter"
    );
    // The pre-unification host spelling row is inside the scoped set —
    // the parsed fact's canonicalized comparison is what callers apply.
    assert_eq!(scoped.len(), 5);

    // observations_of_kind == the full scan filtered on the kind tag.
    for kind in ["capability_report", "branch_state", "host_read", "review"] {
        let scoped = store.transact(|tx| tx.observations_of_kind(kind)).unwrap();
        let expected: Vec<Observation> = store
            .transact(|tx| tx.all_observations())
            .unwrap()
            .into_iter()
            .filter(|o| o.fact.kind_tag() == kind)
            .collect();
        assert_eq!(
            scoped.iter().map(fact_key).collect::<Vec<_>>(),
            expected.iter().map(fact_key).collect::<Vec<_>>(),
            "kind-scoped read for {kind} must equal the full-scan filter"
        );
    }

    // observation_for_delivery resolves the recorded row for a
    // delivery identity, host- and local-scoped alike, and reports
    // absence.
    let delivery_host = DeliveryId {
        scope: DeliveryScope::Host { host: host() },
        source: "test".into(),
        event_id: "ev-1".into(),
    };
    let delivery_local = DeliveryId {
        scope: DeliveryScope::Local,
        source: "test".into(),
        event_id: "ev-2".into(),
    };
    insert(
        &store,
        Observation {
            delivery: Some(delivery_host.clone()),
            subject_work_id: Some(w1.clone()),
            subject_execution_id: None,
            fact: ObservationFact::BranchState {
                repository: repo(),
                branch: "main".into(),
                state: BranchState::At {
                    revision: rev("base-2"),
                },
            },
            observed_unix_seconds: NOW + 9,
        },
    );
    insert(
        &store,
        Observation {
            delivery: Some(delivery_local.clone()),
            subject_work_id: Some(w1.clone()),
            subject_execution_id: None,
            fact: ObservationFact::BranchState {
                repository: repo(),
                branch: "dev".into(),
                state: BranchState::At {
                    revision: rev("base-3"),
                },
            },
            observed_unix_seconds: NOW + 10,
        },
    );
    for delivery in [&delivery_host, &delivery_local] {
        let found = store
            .transact(|tx| tx.observation_for_delivery(delivery))
            .unwrap()
            .expect("recorded delivery resolves");
        assert_eq!(found.delivery.as_ref(), Some(delivery));
    }
    let absent = DeliveryId {
        scope: DeliveryScope::Host { host: host() },
        source: "test".into(),
        event_id: "ev-missing".into(),
    };
    assert!(
        store
            .transact(|tx| tx.observation_for_delivery(&absent))
            .unwrap()
            .is_none()
    );
}

/// The timed sweep honors the pass deadline between items: an
/// execution it has not reached when the deadline expires is reported
/// as deferred — never silently dropped — and waits for the next pass.
#[test]
fn sweep_scoped_defers_unreached_items_at_the_deadline() {
    let store = SqliteStore::in_memory(2).unwrap();
    let (_w1, e1) = submit(&store, "dl-1");
    let (_w2, e2) = submit(&store, "dl-2");
    // The first in-phase check reads a clock still inside the budget;
    // every later check reads a clock past it.
    let mut calls = 0u32;
    let mut clock = move || {
        calls += 1;
        if calls <= 1 { NOW } else { NOW + 3600 }
    };
    let report =
        workloop_core::work::sweep_scoped(&store, &config(), NOW, &mut clock, Some(NOW + 60), None)
            .unwrap();
    assert_eq!(
        report.examined, 1,
        "one execution is swept before the deadline"
    );
    assert_eq!(
        report.deferred,
        vec![e2.clone()],
        "the unreached execution is reported, not dropped"
    );
    // The deferred execution is untouched — still nonterminal and
    // still the item the next pass picks up.
    assert_eq!(
        store
            .transact(|tx| tx.execution(&e1))
            .unwrap()
            .unwrap()
            .state,
        ExecutionState::Queued
    );
    assert_eq!(
        store
            .transact(|tx| tx.execution(&e2))
            .unwrap()
            .unwrap()
            .state,
        ExecutionState::Queued
    );
    // No deadline means the whole set is swept — the diagnostic and
    // test callers' unbudgeted shape is unchanged.
    let report =
        workloop_core::work::sweep_scoped(&store, &config(), NOW, &mut clock, None, None).unwrap();
    assert_eq!(report.examined, 2);
    assert!(report.deferred.is_empty());
}
