//! The executor-placement configuration contract (#379,
//! `docs/remote-executor.md` §2.2): the section is owned by
//! `workloop-config`, carries an explicit `schema_version`, and is
//! fail-closed at the `executor_placement` boundary — an unknown
//! version, unknown key, or malformed endpoint is a hard configuration
//! error, never a silent default. An absent section is the only
//! exception: it resolves to the implicit all-local v0.3 policy, so a
//! local-only installation needs zero new fields. The block rides the
//! installation record as raw JSON and its validation outcome rides
//! `WorkloopConfig.placement` as a `Result`, so a malformed section
//! fails the run path only — never `load`, `submit`, or any other
//! command.

use workloop_config::Installation;
use workloop_core::domain::InvocationRole;
use workloop_core::executor::ExecutorLimits;
use workloop_core::placement::{BoundEndpoint, PLACEMENT_SCHEMA_VERSION, PlacementTarget};

/// The minimal installation record every scenario builds from —
/// required identity fields plus the declarations `workloop_config`
/// refuses without (capabilities, a bound actor, the contract
/// version); the rest default.
fn installation(extra: serde_json::Value) -> Installation {
    let mut value = serde_json::json!({
        "actor_id": "actor-1",
        "actor_kind": "human",
        "contract_version": 1,
        "capabilities": ["repository_read"],
        "host_actors": { "publication": "pub-agent" },
        "worker_argv": ["worker", "run"],
    });
    let base = value.as_object_mut().unwrap();
    if let serde_json::Value::Object(map) = extra {
        for (k, v) in map {
            base.insert(k, v);
        }
    }
    serde_json::from_value(value).expect("installation parses")
}

/// The one static endpoint descriptor a valid remote policy names.
fn endpoint_json() -> serde_json::Value {
    serde_json::json!({
        "installation_id": "inst-1",
        "endpoint_id": "edge-1",
        "kind": "ssh",
        "host": "edge-1.internal",
        "port": 2222,
        "expected_identity_digest": "ab".repeat(32),
        "endpoint_credential_ref": "env:TAISAN_ENDPOINT_KEY",
        "coordinator_credential_ref": "env:TAISAN_COORDINATOR_KEY",
    })
}

/// A `worker_dispatch` section — a remote target requires the
/// complete bound-request transport.
fn worker_dispatch_json() -> serde_json::Value {
    serde_json::json!({
        "source_path": "/srv/checkout",
        "budget": {
            "max_turns": 8,
            "max_report_bytes": 1048576,
            "max_log_bytes": 33554432,
            "max_verification_commands": 4,
            "max_continuation_refs": 4
        },
        "capabilities": ["artifact_json", "process_control"]
    })
}

/// Absent means the implicit all-local policy — the v0.3 behavior
/// with no new mandatory configuration.
#[test]
fn absent_placement_resolves_the_all_local_policy() {
    let inst = installation(serde_json::json!({}));
    let policy = inst.executor_placement().unwrap();
    assert_eq!(policy.schema_version, 0);
    for role in [
        InvocationRole::Coding,
        InvocationRole::Fix,
        InvocationRole::InvariantCheck,
        InvocationRole::Review,
    ] {
        let binding = policy.binding_for(&role);
        assert_eq!(binding.target, PlacementTarget::Local);
        assert_eq!(binding.executor, "local");
        assert!(binding.endpoint.is_none());
    }
    assert_eq!(policy.verification, PlacementTarget::Local);
}

/// The block is raw JSON on the record: a structurally malformed
/// section still loads — `load`/`submit` and every other command are
/// unaffected — and fails only at the run-path boundary.
#[test]
fn malformed_placement_fails_at_the_boundary_not_at_load() {
    let inst = installation(serde_json::json!({ "placement": "garbage" }));
    let err = inst.executor_placement().unwrap_err();
    assert!(
        err.contains("installation placement"),
        "unexpected error: {err}"
    );
}

/// `schema_version` is explicit and required — serde refuses the
/// whole section when it is absent.
#[test]
fn missing_schema_version_is_a_hard_error() {
    let inst = installation(serde_json::json!({
        "placement": { "roles": {} }
    }));
    let err = inst.executor_placement().unwrap_err();
    assert!(err.contains("schema_version"), "unexpected error: {err}");
}

/// An unknown version refuses closed — never a silent default.
#[test]
fn unknown_schema_version_refuses() {
    let inst = installation(serde_json::json!({
        "placement": { "schema_version": PLACEMENT_SCHEMA_VERSION + 9 }
    }));
    let err = inst.executor_placement().unwrap_err();
    assert!(err.contains("unsupported"), "unexpected error: {err}");
}

/// Unknown keys are refused: a misspelled role or endpoint field can
/// never silently bind nothing.
#[test]
fn unknown_keys_refuse() {
    let inst = installation(serde_json::json!({
        "placement": {
            "schema_version": PLACEMENT_SCHEMA_VERSION,
            "roles": { "reivew": "remote" }
        }
    }));
    assert!(inst.executor_placement().is_err());

    let inst = installation(serde_json::json!({
        "placement": {
            "schema_version": PLACEMENT_SCHEMA_VERSION,
            "endpoint": {
                "installation_id": "inst-1",
                "endpoint_id": "edge-1",
                "kind": "ssh",
                "host": "edge-1.internal",
                "port": 2222,
                "expected_identity_digest": "ab".repeat(32),
                "endpoint_credential_ref": "env:K",
                "coordinator_credential_ref": "env:C",
                "typosquat": true
            }
        }
    }));
    assert!(inst.executor_placement().is_err());
}

/// A remote target without the endpoint descriptor is a
/// configuration error — the one static endpoint is all the policy
/// may name.
#[test]
fn remote_target_requires_the_endpoint() {
    let inst = installation(serde_json::json!({
        "placement": {
            "schema_version": PLACEMENT_SCHEMA_VERSION,
            "roles": { "review": "remote" }
        },
        "worker_dispatch": worker_dispatch_json()
    }));
    let err = inst.executor_placement().unwrap_err();
    assert!(err.contains("endpoint"), "unexpected error: {err}");
}

/// A remote target without `worker_dispatch` refuses: the complete
/// bound-request transport is the only remote dispatch path.
#[test]
fn remote_target_requires_worker_dispatch() {
    let inst = installation(serde_json::json!({
        "placement": {
            "schema_version": PLACEMENT_SCHEMA_VERSION,
            "endpoint": endpoint_json(),
            "roles": { "review": "remote" }
        }
    }));
    let err = inst.executor_placement().unwrap_err();
    assert!(err.contains("worker_dispatch"), "unexpected error: {err}");
}

/// Every endpoint field is checked at the boundary: a malformed value
/// is a hard error, never a partially bound endpoint.
#[test]
fn endpoint_fields_validate() {
    let cases: Vec<(serde_json::Value, &'static str)> = vec![
        (serde_json::json!({ "kind": "https" }), "unknown transport"),
        (
            serde_json::json!({ "host": "edge-1.internal/path" }),
            "bare host name",
        ),
        (serde_json::json!({ "host": "::1" }), "bare host name"),
        (serde_json::json!({ "port": 0 }), "not a port"),
        (
            serde_json::json!({ "expected_identity_digest": "AB".repeat(32) }),
            "lowercase hex",
        ),
        (
            serde_json::json!({ "expected_identity_digest": "ab" }),
            "lowercase hex",
        ),
        (
            serde_json::json!({ "endpoint_credential_ref": "literal-secret-value" }),
            "credential_ref",
        ),
        (
            serde_json::json!({ "coordinator_credential_ref": "file:relative/path" }),
            "credential_ref",
        ),
        (
            serde_json::json!({ "allowed_protocols": [] }),
            "at least one",
        ),
    ];
    for (patch, needle) in cases {
        let mut endpoint = endpoint_json();
        let map = endpoint.as_object_mut().unwrap();
        for (k, v) in patch.as_object().unwrap() {
            map.insert(k.clone(), v.clone());
        }
        let inst = installation(serde_json::json!({
            "placement": {
                "schema_version": PLACEMENT_SCHEMA_VERSION,
                "endpoint": endpoint,
                "roles": { "review": "remote" }
            },
            "worker_dispatch": worker_dispatch_json()
        }));
        let err = inst.executor_placement().unwrap_err();
        assert!(
            err.contains(needle),
            "patch {patch:?}: expected '{needle}' in error: {err}"
        );
    }
}

/// Review-first mixed mode: Review + InvariantCheck remote, Coding +
/// Fix local — config-driven, no role mapping hardcoded.
#[test]
fn review_first_mixed_mode_binds_per_role() {
    let inst = installation(serde_json::json!({
        "placement": {
            "schema_version": PLACEMENT_SCHEMA_VERSION,
            "endpoint": endpoint_json(),
            "roles": {
                "review": "remote",
                "invariant_check": "remote"
            }
        },
        "worker_dispatch": worker_dispatch_json()
    }));
    let policy = inst.executor_placement().unwrap();
    assert_eq!(policy.schema_version, PLACEMENT_SCHEMA_VERSION);
    assert!(!policy.config_digest.is_empty());
    assert_eq!(policy.review, PlacementTarget::Remote);
    assert_eq!(policy.invariant_check, PlacementTarget::Remote);
    assert_eq!(policy.coding, PlacementTarget::Local);
    assert_eq!(policy.fix, PlacementTarget::Local);
    assert_eq!(policy.verification, PlacementTarget::Local);
    assert!(policy.uses_remote());

    let review = policy.binding_for(&InvocationRole::Review);
    assert_eq!(review.target, PlacementTarget::Remote);
    assert_eq!(review.executor, "edge-1");
    assert_eq!(review.endpoint.as_ref().unwrap().host, "edge-1.internal");
    assert_eq!(review.schema_version, PLACEMENT_SCHEMA_VERSION);
    assert_eq!(review.config_digest, policy.config_digest);

    let coding = policy.binding_for(&InvocationRole::Coding);
    assert_eq!(coding.target, PlacementTarget::Local);
    assert_eq!(coding.executor, "local");
    assert!(coding.endpoint.is_none());
}

/// One all-remote endpoint: every role target plus verification bind
/// to the same descriptor.
#[test]
fn all_remote_binds_every_role_to_the_one_endpoint() {
    let inst = installation(serde_json::json!({
        "placement": {
            "schema_version": PLACEMENT_SCHEMA_VERSION,
            "endpoint": endpoint_json(),
            "roles": {
                "coding": "remote",
                "fix": "remote",
                "invariant_check": "remote",
                "review": "remote"
            },
            "verification": "remote"
        },
        "worker_dispatch": worker_dispatch_json()
    }));
    let policy = inst.executor_placement().unwrap();
    assert_eq!(policy.verification, PlacementTarget::Remote);
    for role in [
        InvocationRole::Coding,
        InvocationRole::Fix,
        InvocationRole::InvariantCheck,
        InvocationRole::Review,
    ] {
        let binding = policy.binding_for(&role);
        assert_eq!(binding.target, PlacementTarget::Remote);
        assert_eq!(binding.executor, "edge-1");
        assert_eq!(binding.endpoint.as_ref().unwrap().endpoint_id, "edge-1");
    }
}

/// `workloop_config` carries the validation outcome — the same
/// surface admission stamps bindings from.
#[test]
fn workloop_config_wires_the_validated_policy() {
    let inst = installation(serde_json::json!({
        "placement": {
            "schema_version": PLACEMENT_SCHEMA_VERSION,
            "endpoint": endpoint_json(),
            "roles": { "review": "remote" }
        },
        "worker_dispatch": worker_dispatch_json()
    }));
    let policy = inst.executor_placement().unwrap();
    let config = inst.workloop_config().unwrap();
    assert_eq!(config.placement, Ok(policy));
}

/// The malformed section's bounded error rides the config instead of
/// failing it: `workloop_config` resolves for submit/status/inspect
/// and every other command, and only the dispatch paths that consume
/// `config.placement` fail closed.
#[test]
fn malformed_placement_defers_to_the_dispatch_boundary() {
    let bad = installation(serde_json::json!({
        "placement": { "schema_version": PLACEMENT_SCHEMA_VERSION + 5 }
    }));
    let config = bad.workloop_config().unwrap();
    let err = config
        .placement
        .expect_err("the section's bounded error rides the config");
    assert!(err.contains("unsupported"), "unexpected error: {err}");
}

// ---------------------------------------------------------------------
// `placement.endpoint.limits` — the per-endpoint request bound (#670)
// ---------------------------------------------------------------------

fn remote_review_installation(endpoint: serde_json::Value) -> Installation {
    installation(serde_json::json!({
        "placement": {
            "schema_version": PLACEMENT_SCHEMA_VERSION,
            "endpoint": endpoint,
            "roles": { "review": "remote" }
        },
        "worker_dispatch": worker_dispatch_json()
    }))
}

/// An endpoint without a `limits` table binds the documented
/// `ExecutorLimits` defaults — an existing configuration's bound
/// never changes implicitly (D2).
#[test]
fn absent_endpoint_limits_bind_the_documented_defaults() {
    let inst = remote_review_installation(endpoint_json());
    let policy = inst.executor_placement().unwrap();
    let endpoint = policy
        .binding_for(&InvocationRole::Review)
        .endpoint
        .expect("remote endpoint");
    assert_eq!(endpoint.limits, ExecutorLimits::default());
}

/// Supplied fields bind; absent siblings keep their defaults.
#[test]
fn explicit_endpoint_limits_bind_fieldwise() {
    let mut endpoint = endpoint_json();
    endpoint["limits"] = serde_json::json!({ "max_output_bytes": 67108864 });
    let inst = remote_review_installation(endpoint);
    let policy = inst.executor_placement().unwrap();
    let limits = policy
        .binding_for(&InvocationRole::Review)
        .endpoint
        .expect("remote endpoint")
        .limits;
    assert_eq!(limits.max_output_bytes, 64 * 1024 * 1024);
    assert_eq!(
        limits.max_input_bytes,
        ExecutorLimits::default().max_input_bytes
    );
    assert_eq!(
        limits.operation_timeout_ms,
        ExecutorLimits::default().operation_timeout_ms
    );
}

/// A zero bound could never be honored: every `limits` field refuses
/// `0` at the boundary rather than sealing an impossible launch
/// configuration into a durable binding.
#[test]
fn zero_endpoint_limits_refuse_named() {
    for field in [
        "max_input_bytes",
        "max_output_bytes",
        "max_item_count",
        "operation_timeout_ms",
    ] {
        let mut endpoint = endpoint_json();
        endpoint["limits"] = serde_json::json!({ field: 0 });
        let inst = remote_review_installation(endpoint);
        let err = inst.executor_placement().unwrap_err();
        assert!(
            err.contains(&format!("limits.{field}")),
            "{field}: expected the field named in: {err}"
        );
    }
}

/// A misspelled limit key is refused, never silently absent —
/// `limits` is `deny_unknown_fields` like the rest of the section.
#[test]
fn unknown_endpoint_limit_keys_refuse() {
    let mut endpoint = endpoint_json();
    endpoint["limits"] = serde_json::json!({ "max_output_byte": 1024 });
    let inst = remote_review_installation(endpoint);
    assert!(inst.executor_placement().is_err());
}

/// An absurdly large bound is admitted deliberately: the endpoint's
/// own storage bound refuses impossible capacity at prepare, and an
/// inflated bound is the operator's explicit choice — never an
/// implicit one (D2).
#[test]
fn an_absurdly_large_endpoint_limit_is_admitted() {
    let mut endpoint = endpoint_json();
    endpoint["limits"] = serde_json::json!({ "max_output_bytes": u64::MAX });
    let inst = remote_review_installation(endpoint);
    let policy = inst.executor_placement().unwrap();
    assert_eq!(
        policy
            .binding_for(&InvocationRole::Review)
            .endpoint
            .expect("remote endpoint")
            .limits
            .max_output_bytes,
        u64::MAX
    );
}

/// A durable `BoundEndpoint` recorded before the `limits` field
/// existed deserializes with the documented defaults — retained
/// requests and bindings stay valid across the schema change (D1/D8).
#[test]
fn a_legacy_bound_endpoint_without_limits_deserializes_with_defaults() {
    let record = serde_json::json!({
        "installation_id": "inst-1",
        "endpoint_id": "edge-1",
        "kind": "ssh",
        "host": "edge-1.internal",
        "port": 2222,
        "expected_identity_digest": "ab".repeat(32),
        "endpoint_credential_ref": "env:TAISAN_ENDPOINT_KEY",
        "coordinator_credential_ref": "env:TAISAN_COORDINATOR_KEY",
        "allowed_protocols": ["taisan.executor/1"]
    });
    let endpoint: BoundEndpoint = serde_json::from_value(record).expect("legacy record parses");
    assert_eq!(endpoint.limits, ExecutorLimits::default());
}

// ---------------------------------------------------------------------
// `placement.endpoint.max_concurrent_invocations` — the bounded
// execution slots one endpoint admits (#696)
// ---------------------------------------------------------------------

/// An endpoint without the member binds the documented single-slot
/// default — the pre-#696 semantics an existing configuration already
/// ran under.
#[test]
fn an_absent_concurrency_bound_binds_the_single_slot_default() {
    let inst = remote_review_installation(endpoint_json());
    let policy = inst.executor_placement().unwrap();
    let endpoint = policy
        .binding_for(&InvocationRole::Review)
        .endpoint
        .expect("remote endpoint");
    assert_eq!(endpoint.max_concurrent_invocations, 1);
}

/// A configured bound seals into the durable binding — the probe
/// reads it from the caller's sealed descriptor, never live config.
#[test]
fn a_configured_concurrency_bound_seals_into_the_binding() {
    let mut endpoint = endpoint_json();
    endpoint["max_concurrent_invocations"] = serde_json::json!(3);
    let inst = remote_review_installation(endpoint);
    let policy = inst.executor_placement().unwrap();
    assert_eq!(
        policy
            .binding_for(&InvocationRole::Review)
            .endpoint
            .expect("remote endpoint")
            .max_concurrent_invocations,
        3
    );
}

/// A zero bound could never be honored — it refuses at the boundary
/// with the member named, the same shape the `limits` fields follow.
#[test]
fn a_zero_concurrency_bound_refuses_named() {
    let mut endpoint = endpoint_json();
    endpoint["max_concurrent_invocations"] = serde_json::json!(0);
    let inst = remote_review_installation(endpoint);
    let err = inst.executor_placement().unwrap_err();
    assert!(
        err.contains("max_concurrent_invocations"),
        "expected the member named in: {err}"
    );
}

/// A durable `BoundEndpoint` recorded before the member existed
/// deserializes with the single-slot bound those requests already
/// ran under — retained bindings stay valid across the schema change.
#[test]
fn a_legacy_bound_endpoint_without_the_concurrency_bound_deserializes() {
    let record = serde_json::json!({
        "installation_id": "inst-1",
        "endpoint_id": "edge-1",
        "kind": "ssh",
        "host": "edge-1.internal",
        "port": 2222,
        "expected_identity_digest": "ab".repeat(32),
        "endpoint_credential_ref": "env:TAISAN_ENDPOINT_KEY",
        "coordinator_credential_ref": "env:TAISAN_COORDINATOR_KEY",
        "allowed_protocols": ["taisan.executor/1"],
        "limits": {
            "max_input_bytes": 1024,
            "max_output_bytes": 2048,
            "max_item_count": 8,
            "operation_timeout_ms": 60000
        }
    });
    let endpoint: BoundEndpoint = serde_json::from_value(record).expect("legacy record parses");
    assert_eq!(endpoint.max_concurrent_invocations, 1);
}
