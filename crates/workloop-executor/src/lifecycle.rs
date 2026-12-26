//! Endpoint-side durable Invocation lifecycle evidence (#888).
//!
//! Every update is an atomic sealed write to `lifecycle.json` under the
//! request directory, retained as metadata for the installation's life.
//! The record is written incrementally at meaningful milestones so a
//! worker crash, timeout, report-write interruption, collection failure,
//! or executor restart leaves the last settled facts behind instead of
//! only a missing final report.

use std::path::Path;

use workloop_core::domain::InvocationRole;
use workloop_core::lifecycle_evidence::{
    ArtifactCustodyEvidence, ArtifactCustodyState, CollectionEvidence, ExitStatusEvidence,
    InterruptionEvidence, InvocationLifecycle, LifecycleMilestoneKind, LifecycleObserver,
    LifecyclePhase, LifecycleProcess, OutputEvidence, TerminationEvidence, TimeoutStatusEvidence,
    bounded_detail,
};

use crate::state::{EndpointState, ProcessRecord, RequestRecord, StateError};

/// Derive the worker role and execution identity from a staged request
/// body when the body carries them; a fixture placeholder that does not
/// parse simply leaves them absent rather than fabricating claims.
pub fn request_identity(body: Option<&[u8]>) -> (Option<InvocationRole>, Option<String>) {
    let Some(body) = body else {
        return (None, None);
    };
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(body) else {
        return (None, None);
    };
    let role = value
        .get("role")
        .cloned()
        .and_then(|v| serde_json::from_value::<InvocationRole>(v).ok());
    let execution_id = value
        .get("execution_id")
        .and_then(|v| v.as_str())
        .map(workloop_core::lifecycle_evidence::bounded_token)
        .filter(|s| !s.is_empty());
    (role, execution_id)
}

pub fn producing(record: &RequestRecord) -> bool {
    record.task_kind == "worker" && record.workspace_grant == "writable"
}

pub fn observer_for(record: &RequestRecord, incarnation_id: &str) -> LifecycleObserver {
    LifecycleObserver::Executor {
        endpoint_id: record.endpoint_id.clone(),
        incarnation_id: incarnation_id.to_string(),
    }
}

/// Create and persist the initial Prepared lifecycle record at prepare.
pub fn initial(
    state: &EndpointState,
    record: &RequestRecord,
    request_body: Option<&[u8]>,
    incarnation_id: &str,
    now_unix_seconds: i64,
) -> Result<InvocationLifecycle, StateError> {
    let (role, execution_id) = request_identity(request_body);
    let lifecycle = InvocationLifecycle::prepared(
        observer_for(record, incarnation_id),
        record.request_id.clone(),
        record.invocation_id.clone(),
        execution_id,
        Some(record.work_id.clone()),
        role,
        record.task_kind.clone(),
        Some(record.bound_incarnation_id.clone()),
        producing(record),
        now_unix_seconds,
    );
    state.put_lifecycle(&record.request_id, &lifecycle)?;
    Ok(lifecycle)
}

fn fallback(record: &RequestRecord, now_unix_seconds: i64) -> InvocationLifecycle {
    InvocationLifecycle::prepared(
        LifecycleObserver::Executor {
            endpoint_id: record.endpoint_id.clone(),
            incarnation_id: record.bound_incarnation_id.clone(),
        },
        record.request_id.clone(),
        record.invocation_id.clone(),
        None,
        Some(record.work_id.clone()),
        None,
        record.task_kind.clone(),
        Some(record.bound_incarnation_id.clone()),
        producing(record),
        now_unix_seconds,
    )
}

/// Load, mutate, and persist the lifecycle record when the mutation
/// changes it. The revision advances exactly once per changed write, so
/// an idempotent replay never grows the evidence log.
pub fn update<F>(
    state: &EndpointState,
    record: &RequestRecord,
    now_unix_seconds: i64,
    mutate: F,
) -> Result<InvocationLifecycle, StateError>
where
    F: FnOnce(&mut InvocationLifecycle),
{
    let mut lifecycle = match state.lifecycle(&record.request_id)? {
        Some(existing) => existing,
        None => fallback(record, now_unix_seconds),
    };
    let before = serde_json::to_value(&lifecycle).unwrap_or(serde_json::Value::Null);
    mutate(&mut lifecycle);
    lifecycle.enforce_bounds();
    let after = serde_json::to_value(&lifecycle).unwrap_or(serde_json::Value::Null);
    if before != after {
        lifecycle.revision = lifecycle.revision.saturating_add(1);
        lifecycle.updated_at_unix_seconds = lifecycle.updated_at_unix_seconds.max(now_unix_seconds);
        state.put_lifecycle(&record.request_id, &lifecycle)?;
    }
    Ok(lifecycle)
}

pub fn process_identity(record: &ProcessRecord) -> LifecycleProcess {
    LifecycleProcess {
        evidence_ref: Some(record.evidence_ref.clone()),
        leader_pid: Some(record.leader.pid),
        leader_started_at: Some(record.leader.started_at.clone()),
        leader_pgid: record.leader.pgid,
        identity_digest: Some(record.identity_digest.clone()),
        descendant_count: record.descendants.len(),
    }
}

/// Inspect an output member as metadata only: no worker content ever
/// enters lifecycle evidence, and a symlink/non-file is refused as
/// unsafe without following it.
pub fn inspect_member(path: &Path) -> OutputEvidence {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => OutputEvidence::Unsafe {
            reason: "symlink".into(),
        },
        Ok(meta) if !meta.is_file() => OutputEvidence::Unsafe {
            reason: "not_a_regular_file".into(),
        },
        Ok(meta) => OutputEvidence::Present { bytes: meta.len() },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => OutputEvidence::Absent,
        Err(_) => OutputEvidence::Unreadable {
            reason: "metadata_unreadable".into(),
        },
    }
}

fn note_output(
    lifecycle: &mut InvocationLifecycle,
    now: i64,
    final_exit: bool,
    field: OutputField,
    observed: OutputEvidence,
) {
    let current = match field {
        OutputField::Report => &lifecycle.report,
        OutputField::Log => &lifecycle.log,
        OutputField::Handoff => &lifecycle.artifact.handoff,
        OutputField::ArtifactMember => &lifecycle.artifact.artifact_member,
    };
    if !final_exit && matches!(observed, OutputEvidence::Absent) {
        // Absence while the writer still runs is not a fact yet.
        return;
    }
    if *current == observed {
        if final_exit {
            if matches!(current, OutputEvidence::NotObserved) {
                // fall through to assign final absence
            } else {
                return;
            }
        } else {
            return;
        }
    }
    let was_present = matches!(current, OutputEvidence::Present { .. });
    let now_present = matches!(observed, OutputEvidence::Present { .. });
    match field {
        OutputField::Report => {
            if final_exit && matches!(observed, OutputEvidence::Absent) {
                lifecycle.record_milestone(LifecycleMilestoneKind::ReportAbsentAtExit, now, None);
            } else if !was_present && now_present {
                lifecycle.record_milestone(LifecycleMilestoneKind::ReportObserved, now, None);
            }
            lifecycle.report = observed;
        }
        OutputField::Log => {
            if !was_present && now_present {
                lifecycle.record_milestone(LifecycleMilestoneKind::LogObserved, now, None);
            }
            lifecycle.log = observed;
        }
        OutputField::Handoff => {
            if !was_present && now_present {
                lifecycle.record_milestone(LifecycleMilestoneKind::HandoffObserved, now, None);
            }
            lifecycle.artifact.handoff = observed;
        }
        OutputField::ArtifactMember => {
            if !was_present && now_present {
                lifecycle.record_milestone(
                    LifecycleMilestoneKind::ArtifactMemberObserved,
                    now,
                    None,
                );
            }
            lifecycle.artifact.artifact_member = observed;
        }
    }
}

enum OutputField {
    Report,
    Log,
    Handoff,
    ArtifactMember,
}

/// Update the output inventory for an out directory. During a run only
/// observed presence/unsafe transitions are recorded; at exit absence
/// becomes durable too.
pub fn observe_out_inventory(
    lifecycle: &mut InvocationLifecycle,
    out_dir: &Path,
    now_unix_seconds: i64,
    final_exit: bool,
) {
    note_output(
        lifecycle,
        now_unix_seconds,
        final_exit,
        OutputField::Report,
        inspect_member(&out_dir.join("report.json")),
    );
    note_output(
        lifecycle,
        now_unix_seconds,
        final_exit,
        OutputField::Log,
        inspect_member(&out_dir.join("runtime.log")),
    );
    note_output(
        lifecycle,
        now_unix_seconds,
        final_exit,
        OutputField::Handoff,
        inspect_member(&out_dir.join("handoff.json")),
    );
    note_output(
        lifecycle,
        now_unix_seconds,
        final_exit,
        OutputField::ArtifactMember,
        inspect_member(&out_dir.join("artifact.json")),
    );
    let required = !matches!(lifecycle.artifact.state, ArtifactCustodyState::NotRequired);
    if !required {
        return;
    }
    let member_present = matches!(lifecycle.artifact.handoff, OutputEvidence::Present { .. })
        || matches!(
            lifecycle.artifact.artifact_member,
            OutputEvidence::Present { .. }
        );
    match lifecycle.artifact.state.clone() {
        ArtifactCustodyState::AwaitingWorker | ArtifactCustodyState::HandoffObserved => {
            if member_present {
                lifecycle.artifact.state = ArtifactCustodyState::HandoffObserved;
            } else if final_exit {
                lifecycle.artifact.state = ArtifactCustodyState::Missing {
                    reason: "handoff.json and artifact.json absent at exit".into(),
                };
                if matches!(
                    lifecycle.artifact.state,
                    ArtifactCustodyState::Missing { .. }
                ) && !lifecycle
                    .milestones
                    .last()
                    .is_some_and(|m| m.kind == LifecycleMilestoneKind::HandoffAbsentAtExit)
                {
                    lifecycle.record_milestone(
                        LifecycleMilestoneKind::HandoffAbsentAtExit,
                        now_unix_seconds,
                        None,
                    );
                }
            }
        }
        ArtifactCustodyState::Produced | ArtifactCustodyState::Collected => {}
        _ => {}
    }
}

/// Observed leader exit: record the proven code or explicit unknown and
/// finalize the output inventory.
pub fn note_exit(
    lifecycle: &mut InvocationLifecycle,
    out_dir: &Path,
    exit_code: Option<i32>,
    now_unix_seconds: i64,
) {
    let phase_before = lifecycle.phase;
    let exit_before = lifecycle.termination.exit_status.clone();
    if !matches!(
        lifecycle.termination.exit_status,
        ExitStatusEvidence::Exited { .. }
    ) {
        lifecycle.termination.exit_status = match exit_code {
            Some(code) => ExitStatusEvidence::Exited { code },
            None => ExitStatusEvidence::Unknown {
                reason: "exit status unavailable (signal or unproven)".into(),
            },
        };
    }
    if !matches!(
        lifecycle.termination.timeout,
        TimeoutStatusEvidence::TimedOut { .. } | TimeoutStatusEvidence::Unknown { .. }
    ) {
        lifecycle.termination.timeout = TimeoutStatusEvidence::NotTimedOut;
    }
    if lifecycle.termination.observed_at_unix_seconds.is_none()
        || phase_before != LifecyclePhase::Exited
        || exit_before != lifecycle.termination.exit_status
    {
        lifecycle.termination.observed_at_unix_seconds = Some(now_unix_seconds);
        lifecycle.set_phase(LifecyclePhase::Exited);
        lifecycle.record_milestone(
            LifecycleMilestoneKind::ProcessExited,
            now_unix_seconds,
            None,
        );
    }
    observe_out_inventory(lifecycle, out_dir, now_unix_seconds, true);
}

/// Record stop proof and finalize termination evidence.
pub fn note_stopped(
    lifecycle: &mut InvocationLifecycle,
    out_dir: &Path,
    manner: &str,
    exit_code: Option<i32>,
    now_unix_seconds: i64,
) {
    let already = lifecycle.phase == LifecyclePhase::Stopped
        && lifecycle
            .milestones
            .last()
            .is_some_and(|m| m.kind == LifecycleMilestoneKind::StopProofCommitted);
    match &lifecycle.interruption {
        InterruptionEvidence::StopRequested { .. } => {
            lifecycle.interruption = InterruptionEvidence::StopProven {
                at_unix_seconds: now_unix_seconds,
                manner: manner.to_string(),
            };
        }
        InterruptionEvidence::None => {
            lifecycle.interruption = InterruptionEvidence::StopProven {
                at_unix_seconds: now_unix_seconds,
                manner: manner.to_string(),
            };
        }
        // DeadlineEnforced and ExecutorRestart stay distinct: the
        // timeout/restart class is why the stop happened, never erased
        // by the proof that it completed.
        _ => {}
    }
    if manner == "never_started" {
        lifecycle.termination.exit_status = ExitStatusEvidence::NotApplicable {
            reason: "no process was started".into(),
        };
        if matches!(
            lifecycle.termination.timeout,
            TimeoutStatusEvidence::NotObserved
        ) {
            lifecycle.termination.timeout = TimeoutStatusEvidence::NotTimedOut;
        }
    } else {
        if !matches!(
            lifecycle.termination.exit_status,
            ExitStatusEvidence::Exited { .. }
        ) {
            lifecycle.termination.exit_status = match exit_code {
                Some(code) => ExitStatusEvidence::Exited { code },
                None => ExitStatusEvidence::Unknown {
                    reason: "exit status unavailable (signal or unproven)".into(),
                },
            };
        }
        if !matches!(
            lifecycle.termination.timeout,
            TimeoutStatusEvidence::TimedOut { .. } | TimeoutStatusEvidence::Unknown { .. }
        ) {
            lifecycle.termination.timeout = TimeoutStatusEvidence::NotTimedOut;
        }
    }
    if already {
        observe_out_inventory(lifecycle, out_dir, now_unix_seconds, true);
        return;
    }
    lifecycle.termination.observed_at_unix_seconds = Some(now_unix_seconds);
    lifecycle.termination.detail = if manner == "swept" {
        Some(bounded_detail(
            "process exited under a dead incarnation; no exit status was provable",
        ))
    } else {
        None
    };
    lifecycle.set_phase(LifecyclePhase::Stopped);
    lifecycle.record_milestone(
        LifecycleMilestoneKind::StopProofCommitted,
        now_unix_seconds,
        None,
    );
    observe_out_inventory(lifecycle, out_dir, now_unix_seconds, true);
}

/// Mark a deadline-enforced interruption and timeout before any signal
/// is sent; the durable record precedes the stop escalation.
pub fn note_deadline_enforced(
    lifecycle: &mut InvocationLifecycle,
    now_unix_seconds: i64,
    local_deadline_unix_ms: i64,
) {
    lifecycle.interruption = InterruptionEvidence::DeadlineEnforced {
        at_unix_seconds: now_unix_seconds,
        local_deadline_unix_ms: Some(local_deadline_unix_ms),
    };
    lifecycle.termination.timeout = TimeoutStatusEvidence::TimedOut {
        at_unix_seconds: now_unix_seconds,
        local_deadline_unix_ms: Some(local_deadline_unix_ms),
    };
    lifecycle.set_phase(LifecyclePhase::Stopping);
    lifecycle.record_milestone(
        LifecycleMilestoneKind::DeadlineEnforced,
        now_unix_seconds,
        None,
    );
}

pub fn note_stop_requested(
    lifecycle: &mut InvocationLifecycle,
    now_unix_seconds: i64,
    operation_id: Option<&str>,
) {
    // A deadline interruption already owns the cause — never overwrite
    // timeout with a generic stop request.
    if matches!(
        lifecycle.interruption,
        InterruptionEvidence::DeadlineEnforced { .. }
            | InterruptionEvidence::ExecutorRestart { .. }
    ) {
        lifecycle.set_phase(LifecyclePhase::Stopping);
        return;
    }
    lifecycle.interruption = InterruptionEvidence::StopRequested {
        at_unix_seconds: now_unix_seconds,
        operation_id: operation_id.map(bounded_detail),
    };
    lifecycle.set_phase(LifecyclePhase::Stopping);
    lifecycle.record_milestone(
        LifecycleMilestoneKind::StopRequested,
        now_unix_seconds,
        None,
    );
}

/// Record that a different endpoint incarnation resumed service over a
/// record bound to the previous incarnation while the invocation was
/// still unresolved. The prior milestones survive; the restart class is
/// durable even after the settlement sweep settles the record.
pub fn note_executor_restart(
    lifecycle: &mut InvocationLifecycle,
    previous_incarnation_id: &str,
    observer_incarnation_id: &str,
    now_unix_seconds: i64,
) {
    let changed = !matches!(
        &lifecycle.interruption,
        InterruptionEvidence::ExecutorRestart {
            previous_incarnation_id: previous,
            observer_incarnation_id: observer,
            ..
        } if previous == previous_incarnation_id && observer == observer_incarnation_id
    );
    if let LifecycleObserver::Executor { incarnation_id, .. } = &mut lifecycle.observer {
        *incarnation_id = observer_incarnation_id.to_string();
    }
    lifecycle.interruption = InterruptionEvidence::ExecutorRestart {
        previous_incarnation_id: previous_incarnation_id.to_string(),
        observer_incarnation_id: observer_incarnation_id.to_string(),
        at_unix_seconds: now_unix_seconds,
    };
    if matches!(
        lifecycle.phase,
        LifecyclePhase::Prepared
            | LifecyclePhase::Starting
            | LifecyclePhase::Running
            | LifecyclePhase::Stopping
            | LifecyclePhase::Exited
    ) {
        lifecycle.set_phase(LifecyclePhase::Interrupted);
    }
    if changed {
        lifecycle.record_milestone(
            LifecycleMilestoneKind::ExecutorRestartObserved,
            now_unix_seconds,
            None,
        );
    }
}

pub fn note_start_intent(lifecycle: &mut InvocationLifecycle, now_unix_seconds: i64) {
    lifecycle.set_phase(LifecyclePhase::Starting);
    lifecycle.record_milestone(
        LifecycleMilestoneKind::StartIntentRecorded,
        now_unix_seconds,
        None,
    );
}

pub fn note_spawned(
    lifecycle: &mut InvocationLifecycle,
    process: &ProcessRecord,
    now_unix_seconds: i64,
) {
    lifecycle.process = Some(process_identity(process));
    lifecycle.started_at_unix_seconds = Some(now_unix_seconds);
    lifecycle.phase = LifecyclePhase::Running;
    lifecycle.record_milestone(
        LifecycleMilestoneKind::ProcessSpawned,
        now_unix_seconds,
        None,
    );
}

pub fn note_launch_refused(
    lifecycle: &mut InvocationLifecycle,
    now_unix_seconds: i64,
    detail: Option<&str>,
) {
    lifecycle.set_phase(LifecyclePhase::Prepared);
    lifecycle.record_milestone(
        LifecycleMilestoneKind::LaunchRefused,
        now_unix_seconds,
        detail.map(bounded_detail),
    );
}

pub fn note_start_unknown(lifecycle: &mut InvocationLifecycle, now_unix_seconds: i64) {
    lifecycle.set_phase(LifecyclePhase::Unknown);
    lifecycle.termination.exit_status = ExitStatusEvidence::Unknown {
        reason: "spawn outcome unproven".into(),
    };
    lifecycle.termination.timeout = TimeoutStatusEvidence::Unknown {
        reason: "start outcome unproven".into(),
    };
    lifecycle.record_milestone(
        LifecycleMilestoneKind::StartOutcomeUnknown,
        now_unix_seconds,
        None,
    );
}

pub fn note_running(
    lifecycle: &mut InvocationLifecycle,
    process: Option<LifecycleProcess>,
    out_dir: &Path,
    now_unix_seconds: i64,
) {
    let phase_before = lifecycle.phase;
    let process_before = lifecycle.process.clone();
    if let Some(process) = process {
        lifecycle.process = Some(process);
    }
    lifecycle.set_phase(LifecyclePhase::Running);
    if !matches!(
        lifecycle.termination.exit_status,
        ExitStatusEvidence::NotObserved
    ) {
        lifecycle.termination.exit_status = ExitStatusEvidence::NotObserved;
        lifecycle.termination.observed_at_unix_seconds = None;
    }
    observe_out_inventory(lifecycle, out_dir, now_unix_seconds, false);
    if (phase_before != LifecyclePhase::Running || process_before != lifecycle.process)
        && !lifecycle
            .milestones
            .last()
            .is_some_and(|m| m.kind == LifecycleMilestoneKind::RunningObserved)
    {
        lifecycle.record_milestone(
            LifecycleMilestoneKind::RunningObserved,
            now_unix_seconds,
            None,
        );
    }
}

pub fn note_inspection_unknown(
    lifecycle: &mut InvocationLifecycle,
    now_unix_seconds: i64,
    final_exit: bool,
) {
    let mut changed = false;
    if !matches!(
        lifecycle.termination.exit_status,
        ExitStatusEvidence::Exited { .. }
    ) {
        let next = ExitStatusEvidence::Unknown {
            reason: "process inspection inconclusive".into(),
        };
        if lifecycle.termination.exit_status != next {
            lifecycle.termination.exit_status = next;
            changed = true;
        }
    }
    if final_exit && lifecycle.phase != LifecyclePhase::Unknown {
        lifecycle.set_phase(LifecyclePhase::Unknown);
        changed = true;
    }
    if detail_changed(
        &lifecycle.termination.detail,
        Some("process inspection inconclusive"),
    ) {
        lifecycle.termination.detail = Some("process inspection inconclusive".into());
        lifecycle.record_milestone(
            LifecycleMilestoneKind::InspectionInconclusive,
            now_unix_seconds,
            None,
        );
        changed = true;
    }
    if changed || lifecycle.termination.observed_at_unix_seconds.is_none() {
        lifecycle.termination.observed_at_unix_seconds = Some(now_unix_seconds);
    }
}

fn detail_changed(current: &Option<String>, next: Option<&str>) -> bool {
    current.as_deref() != next
}

pub fn note_collection_collected(
    lifecycle: &mut InvocationLifecycle,
    collection_id: &str,
    collection_digest: &str,
    item_count: u64,
    out_dir: &Path,
    item_names: &[String],
    now_unix_seconds: i64,
) {
    let same = matches!(
        &lifecycle.collection,
        CollectionEvidence::Collected {
            collection_id: prior_id,
            collection_digest: prior_digest,
            item_count: prior_count,
        } if prior_id == collection_id && prior_digest == collection_digest && *prior_count == item_count
    ) || matches!(
        &lifecycle.collection,
        CollectionEvidence::Acknowledged {
            collection_id: prior_id,
            collection_digest: prior_digest,
        } if prior_id == collection_id && prior_digest == collection_digest
    );
    lifecycle.collection = match &lifecycle.collection {
        CollectionEvidence::Acknowledged { .. } => lifecycle.collection.clone(),
        _ => CollectionEvidence::Collected {
            collection_id: collection_id.to_string(),
            collection_digest: collection_digest.to_string(),
            item_count,
        },
    };
    if lifecycle.phase != LifecyclePhase::Acknowledged {
        lifecycle.set_phase(LifecyclePhase::Collected);
    }
    // Collection bytes re-confirm the members that were actually
    // collected; presence in `items` never rewrites an already settled
    // unsafe/unreadable verdict.
    let member = |names: &[&str]| -> Option<OutputEvidence> {
        for name in names {
            let observed = inspect_member(&out_dir.join(name));
            if matches!(observed, OutputEvidence::Present { .. }) {
                return Some(observed);
            }
        }
        None
    };
    if let Some(observed) = member(&["report.json"]) {
        lifecycle.report = observed;
    }
    if let Some(observed) = member(&["runtime.log"]) {
        lifecycle.log = observed;
    }
    if let Some(observed) = member(&["handoff.json"]) {
        lifecycle.artifact.handoff = observed;
    }
    if let Some(observed) = member(&["artifact.json"]) {
        lifecycle.artifact.artifact_member = observed;
    }
    if let Some(observed) = member(&["objects.bundle"]) {
        lifecycle.artifact.objects_bundle = observed;
    }
    let _ = item_names;
    if !matches!(lifecycle.artifact.state, ArtifactCustodyState::NotRequired)
        && lifecycle.phase != LifecyclePhase::Acknowledged
    {
        let custody_member = matches!(lifecycle.artifact.handoff, OutputEvidence::Present { .. })
            || matches!(
                lifecycle.artifact.artifact_member,
                OutputEvidence::Present { .. }
            )
            || matches!(
                lifecycle.artifact.objects_bundle,
                OutputEvidence::Present { .. }
            );
        lifecycle.artifact.state = if custody_member {
            ArtifactCustodyState::Collected
        } else {
            ArtifactCustodyState::Missing {
                reason: "collection carried no artifact custody members".into(),
            }
        };
    }
    if !same {
        lifecycle.record_milestone(
            LifecycleMilestoneKind::CollectionCollected,
            now_unix_seconds,
            None,
        );
    }
}

pub fn note_collection_failure(
    lifecycle: &mut InvocationLifecycle,
    out_dir: &Path,
    incomplete: bool,
    reason: &str,
    now_unix_seconds: i64,
) {
    let reason = bounded_detail(reason);
    observe_out_inventory(lifecycle, out_dir, now_unix_seconds, true);
    let next = if incomplete {
        CollectionEvidence::Incomplete {
            reason: reason.clone(),
        }
    } else {
        CollectionEvidence::Invalid {
            reason: reason.clone(),
        }
    };
    let same = lifecycle.collection == next;
    lifecycle.collection = next;
    if !matches!(lifecycle.artifact.state, ArtifactCustodyState::NotRequired)
        && !incomplete
        && !matches!(
            lifecycle.artifact.state,
            ArtifactCustodyState::Missing { .. }
        )
    {
        lifecycle.artifact.state = ArtifactCustodyState::Invalid {
            reason: reason.clone(),
        };
    }
    if !same {
        lifecycle.record_milestone(
            if incomplete {
                LifecycleMilestoneKind::CollectionIncomplete
            } else {
                LifecycleMilestoneKind::CollectionInvalid
            },
            now_unix_seconds,
            Some(reason),
        );
    }
}

pub fn note_collection_unknown(
    lifecycle: &mut InvocationLifecycle,
    reason: &str,
    now_unix_seconds: i64,
) {
    let next = CollectionEvidence::Unknown {
        reason: bounded_detail(reason),
    };
    let same = lifecycle.collection == next;
    lifecycle.collection = next;
    if !same {
        lifecycle.record_milestone(
            LifecycleMilestoneKind::CollectionIncomplete,
            now_unix_seconds,
            Some(bounded_detail(reason)),
        );
    }
}

pub fn note_acknowledged(lifecycle: &mut InvocationLifecycle, now_unix_seconds: i64) {
    if lifecycle.phase == LifecyclePhase::Acknowledged {
        return;
    }
    let (collection_id, collection_digest) = match &lifecycle.collection {
        CollectionEvidence::Collected {
            collection_id,
            collection_digest,
            ..
        } => (collection_id.clone(), collection_digest.clone()),
        _ => (String::new(), String::new()),
    };
    if !collection_id.is_empty() || !collection_digest.is_empty() {
        lifecycle.collection = CollectionEvidence::Acknowledged {
            collection_id,
            collection_digest,
        };
    }
    lifecycle.set_phase(LifecyclePhase::Acknowledged);
    lifecycle.record_milestone(
        LifecycleMilestoneKind::CollectionAcknowledged,
        now_unix_seconds,
        None,
    );
}

pub fn note_reclaimed(
    lifecycle: &mut InvocationLifecycle,
    collection_id: Option<String>,
    reason: &str,
    now_unix_seconds: i64,
) {
    lifecycle.collection = CollectionEvidence::Reclaimed {
        collection_id,
        reason: bounded_detail(reason),
    };
    lifecycle.updated_at_unix_seconds = lifecycle.updated_at_unix_seconds.max(now_unix_seconds);
}

/// Empty artifact custody for non-producing roles/records.
pub fn no_artifact() -> ArtifactCustodyEvidence {
    ArtifactCustodyEvidence {
        state: ArtifactCustodyState::NotRequired,
        handoff: OutputEvidence::NotObserved,
        artifact_member: OutputEvidence::NotObserved,
        objects_bundle: OutputEvidence::NotObserved,
        detail: None,
    }
}

/// A fresh termination evidence value, exposed for local-supervisor
/// callers building the same bounded shape.
pub fn pending_termination() -> TerminationEvidence {
    TerminationEvidence::pending()
}
