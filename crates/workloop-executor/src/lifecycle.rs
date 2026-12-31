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

/// Stamp the serving incarnation on a snapshot this endpoint writes or
/// emits. The coordinator binds `observer.incarnation_id` to the
/// receipt's `responder_incarnation_id`, so a new incarnation that
/// repairs or serves a record created by a dead one must advance the
/// observer: the record's `bound_incarnation_id` and any
/// `ExecutorRestart` interruption preserve the replaced incarnation.
pub fn stamp_observer(
    lifecycle: &mut InvocationLifecycle,
    record: &RequestRecord,
    incarnation_id: &str,
) {
    lifecycle.observer = observer_for(record, incarnation_id);
}

/// Load, mutate, and persist the lifecycle record when the mutation
/// or the observer advance changes it. The revision advances exactly
/// once per changed write, so an idempotent replay never grows the
/// evidence log, while a new incarnation's repair always stamps itself
/// as observer even when the semantic mutation is a no-op.
pub fn update<F>(
    state: &EndpointState,
    record: &RequestRecord,
    incarnation_id: &str,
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
    stamp_observer(&mut lifecycle, record, incarnation_id);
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

/// Restore durable process identity when an earlier diagnostic
/// lifecycle write missed it; an already-recorded identity is never
/// overwritten and no unrelated lifecycle field changes.
pub fn restore_process_identity(lifecycle: &mut InvocationLifecycle, process: &ProcessRecord) {
    if lifecycle.process.is_none() {
        lifecycle.process = Some(process_identity(process));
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

/// Inspect a worker-owned output member only after proving `out_dir`
/// itself is a real directory (not a symlink): a worker-planted
/// symlink at `out` must never re-root member metadata onto host paths.
fn inspect_out_member(out_dir: &Path, name: &str) -> OutputEvidence {
    match std::fs::symlink_metadata(out_dir) {
        Ok(meta) if meta.is_dir() && !meta.file_type().is_symlink() => {
            inspect_member(&out_dir.join(name))
        }
        Ok(meta) if meta.file_type().is_symlink() => OutputEvidence::Unsafe {
            reason: "out_dir_symlink".into(),
        },
        Ok(_) => OutputEvidence::Unsafe {
            reason: "out_dir_not_directory".into(),
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => OutputEvidence::Absent,
        Err(_) => OutputEvidence::Unreadable {
            reason: "out_dir_unreadable".into(),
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
    let repairs_absent = matches!(current, OutputEvidence::Absent)
        && matches!(observed, OutputEvidence::Present { .. });
    if !final_exit && !matches!(current, OutputEvidence::NotObserved) && !repairs_absent {
        // A running worker controls its out files: record only the first
        // observed state per member. Byte growth or file-type toggling
        // after that is not a meaningful lifecycle transition and must
        // not rewrite the durable snapshot; final exit settles inventory.
        // The one repair exception is a present member replacing an
        // earlier absence claim once (bounded: the next poll sees Present).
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
        inspect_out_member(out_dir, "report.json"),
    );
    note_output(
        lifecycle,
        now_unix_seconds,
        final_exit,
        OutputField::Log,
        inspect_out_member(out_dir, "runtime.log"),
    );
    note_output(
        lifecycle,
        now_unix_seconds,
        final_exit,
        OutputField::Handoff,
        inspect_out_member(out_dir, "handoff.json"),
    );
    note_output(
        lifecycle,
        now_unix_seconds,
        final_exit,
        OutputField::ArtifactMember,
        inspect_out_member(out_dir, "artifact.json"),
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
        ArtifactCustodyState::Missing { .. } => {
            if member_present {
                lifecycle.artifact.state = ArtifactCustodyState::HandoffObserved;
            }
        }
        ArtifactCustodyState::Produced | ArtifactCustodyState::Collected => {}
        _ => {}
    }
}

/// Observed leader exit: record the proven code or explicit unknown
/// and settle the output inventory according to whether all recorded
/// identities are stopped. A leader exit with surviving descendants
/// is not a final exit — absence and artifact custody stay open.
pub fn note_leader_exit(
    lifecycle: &mut InvocationLifecycle,
    out_dir: &Path,
    exit_code: Option<i32>,
    now_unix_seconds: i64,
) {
    record_exit(lifecycle, out_dir, exit_code, now_unix_seconds, false);
}

/// Observed final exit: every recorded identity is stopped; record
/// the proven code or explicit unknown and finalize output inventory.
pub fn note_exit(
    lifecycle: &mut InvocationLifecycle,
    out_dir: &Path,
    exit_code: Option<i32>,
    now_unix_seconds: i64,
) {
    record_exit(lifecycle, out_dir, exit_code, now_unix_seconds, true);
}

fn record_exit(
    lifecycle: &mut InvocationLifecycle,
    out_dir: &Path,
    exit_code: Option<i32>,
    now_unix_seconds: i64,
    final_exit: bool,
) {
    if lifecycle.is_terminal() {
        return;
    }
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
    observe_out_inventory(lifecycle, out_dir, now_unix_seconds, final_exit);
}

/// Record stop proof and finalize termination evidence.
pub fn note_stopped(
    lifecycle: &mut InvocationLifecycle,
    out_dir: &Path,
    manner: &str,
    exit_code: Option<i32>,
    now_unix_seconds: i64,
) {
    if matches!(
        lifecycle.phase,
        LifecyclePhase::Collected | LifecyclePhase::Acknowledged | LifecyclePhase::Refused
    ) {
        return;
    }
    let already = lifecycle.phase == LifecyclePhase::Stopped
        || lifecycle
            .milestones
            .iter()
            .any(|m| m.kind == LifecycleMilestoneKind::StopProofCommitted);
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
    if lifecycle.is_terminal() {
        return;
    }
    let timeout_already = matches!(
        &lifecycle.termination.timeout,
        TimeoutStatusEvidence::TimedOut {
            local_deadline_unix_ms: Some(prior),
            ..
        } if *prior == local_deadline_unix_ms
    );
    let interruption_already = matches!(
        &lifecycle.interruption,
        InterruptionEvidence::DeadlineEnforced {
            local_deadline_unix_ms: Some(prior),
            ..
        } if *prior == local_deadline_unix_ms
    ) || matches!(
        &lifecycle.interruption,
        InterruptionEvidence::ExecutorRestart { .. }
    );
    if timeout_already && interruption_already {
        return;
    }
    // An executor restart stays the durable interruption class even
    // when the surviving writer later expires under the deadline:
    // the timeout evidence records the deadline cause beside it.
    if !matches!(
        lifecycle.interruption,
        InterruptionEvidence::ExecutorRestart { .. }
    ) {
        lifecycle.interruption = InterruptionEvidence::DeadlineEnforced {
            at_unix_seconds: now_unix_seconds,
            local_deadline_unix_ms: Some(local_deadline_unix_ms),
        };
    }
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
    // Settled terminal evidence is monotonic: a late/replayed stop
    // request after stop proof, collection, or acknowledgement never
    // regresses the phase back to Stopping.
    if lifecycle.is_terminal() {
        return;
    }
    // A deadline/restart interruption already owns the cause — never
    // overwrite timeout or restart evidence with a generic stop request.
    if matches!(
        lifecycle.interruption,
        InterruptionEvidence::DeadlineEnforced { .. }
            | InterruptionEvidence::ExecutorRestart { .. }
            | InterruptionEvidence::StopRequested { .. }
            | InterruptionEvidence::StopProven { .. }
    ) {
        if lifecycle.phase != LifecyclePhase::Stopping {
            lifecycle.set_phase(LifecyclePhase::Stopping);
        }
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
    process: Option<&ProcessRecord>,
    now_unix_seconds: i64,
) {
    // A terminal phase is monotonic for restart observation, but a
    // durable ProcessRecord may still repair a process identity a
    // failed diagnostic write left missing.
    if let Some(process) = process {
        restore_process_identity(lifecycle, process);
    }
    if lifecycle.is_terminal() {
        return;
    }
    let changed = !matches!(
        &lifecycle.interruption,
        InterruptionEvidence::ExecutorRestart {
            previous_incarnation_id: previous,
            observer_incarnation_id: observer,
            ..
        } if previous == previous_incarnation_id && observer == observer_incarnation_id
    );
    if !changed {
        return;
    }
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
    lifecycle.record_milestone(
        LifecycleMilestoneKind::ExecutorRestartObserved,
        now_unix_seconds,
        None,
    );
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
    // A retried launch after a prior refusal starts fresh termination
    // evidence; the refusal milestone remains in bounded history.
    lifecycle.termination = TerminationEvidence::pending();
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
    lifecycle.set_phase(LifecyclePhase::Refused);
    lifecycle.termination.exit_status = ExitStatusEvidence::NotApplicable {
        reason: "launch refused before process creation".into(),
    };
    lifecycle.termination.timeout = TimeoutStatusEvidence::NotTimedOut;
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
    // A stop escalation or settled terminal state dominates any live
    // inspection: a late observe must never regress Stopping/terminal
    // evidence back to Running, clear exit evidence, or append a
    // RunningObserved milestone after StopRequested.
    if lifecycle.is_terminal() || lifecycle.phase == LifecyclePhase::Stopping {
        return;
    }
    let phase_before = lifecycle.phase;
    let process_before = lifecycle.process.clone();
    if let Some(process) = process
        && (lifecycle.process.is_none() || phase_before != LifecyclePhase::Running)
    {
        lifecycle.process = Some(process);
    }
    lifecycle.set_phase(LifecyclePhase::Running);
    // A Running record carries no start-outcome or prior-exit
    // termination evidence: an invocation re-bound from an unproven
    // spawn (StartOutcomeUnknown) must not keep stale Unknown
    // exit/timeout fields.
    if lifecycle.termination != TerminationEvidence::pending() {
        lifecycle.termination = TerminationEvidence::pending();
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
    if lifecycle.is_terminal() {
        return;
    }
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

#[allow(clippy::too_many_arguments)]
pub fn note_collection_collected(
    lifecycle: &mut InvocationLifecycle,
    collection_id: &str,
    collection_digest: &str,
    item_count: u64,
    request_dir: &Path,
    item_names: &[String],
    now_unix_seconds: i64,
) {
    if collection_evidence_settled(lifecycle) {
        return;
    }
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
    // Only members the actual collection carries are inspected: a
    // worker-planted out/objects.bundle is not in the executor
    // whitelist and must never be reported as the collected object
    // bundle. The real bundle lives at request_dir/objects.bundle.
    let out_dir = request_dir.join("out");
    let carries =
        |names: &[&str]| -> bool { item_names.iter().any(|item| names.contains(&item.as_str())) };
    let out_member = |names: &[&str], file: &str| -> Option<OutputEvidence> {
        if !carries(names) {
            return None;
        }
        let observed = inspect_out_member(&out_dir, file);
        matches!(observed, OutputEvidence::Present { .. }).then_some(observed)
    };
    if let Some(observed) = out_member(&["report.json", "report"], "report.json") {
        lifecycle.report = observed;
    }
    if let Some(observed) = out_member(&["runtime.log", "log"], "runtime.log") {
        lifecycle.log = observed;
    }
    if let Some(observed) = out_member(&["handoff.json", "handoff"], "handoff.json") {
        lifecycle.artifact.handoff = observed;
    }
    if let Some(observed) = out_member(&["artifact.json", "artifact"], "artifact.json") {
        lifecycle.artifact.artifact_member = observed;
    }
    if carries(&["objects.bundle", "export-bundle"]) {
        let observed = inspect_member(&request_dir.join("objects.bundle"));
        if matches!(observed, OutputEvidence::Present { .. }) {
            lifecycle.artifact.objects_bundle = observed;
        }
    }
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

fn collection_evidence_settled(lifecycle: &InvocationLifecycle) -> bool {
    matches!(
        lifecycle.phase,
        LifecyclePhase::Refused | LifecyclePhase::Collected | LifecyclePhase::Acknowledged
    ) || matches!(
        lifecycle.collection,
        CollectionEvidence::Collected { .. }
            | CollectionEvidence::Acknowledged { .. }
            | CollectionEvidence::Reclaimed { .. }
    )
}

pub fn note_collection_failure(
    lifecycle: &mut InvocationLifecycle,
    out_dir: &Path,
    incomplete: bool,
    reason: &str,
    now_unix_seconds: i64,
) {
    if collection_evidence_settled(lifecycle) {
        return;
    }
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
    if collection_evidence_settled(lifecycle) {
        return;
    }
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
    // Refused is terminal evidence and never becomes an acknowledged
    // collection; a duplicate acknowledgement stays idempotent.
    if matches!(
        lifecycle.phase,
        LifecyclePhase::Refused | LifecyclePhase::Acknowledged
    ) {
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
    _now_unix_seconds: i64,
) {
    // Terminal launch refusal and acknowledged collection evidence are
    // settled: a late retention sweep over a torn acknowledgement tail
    // must never downgrade Acknowledged collection identity/digest to
    // Reclaimed, and an already-reclaimed outcome stays idempotent.
    if matches!(
        lifecycle.phase,
        LifecyclePhase::Refused | LifecyclePhase::Acknowledged
    ) || matches!(
        lifecycle.collection,
        CollectionEvidence::Acknowledged { .. } | CollectionEvidence::Reclaimed { .. }
    ) {
        return;
    }
    // The caller advances updated_at/revision only when this assignment
    // changes the durable record; a repeated retention sweep over the
    // same reclaimed state must not rewrite lifecycle.json forever.
    lifecycle.collection = CollectionEvidence::Reclaimed {
        collection_id,
        reason: bounded_detail(reason),
    };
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_identity_extracts_v2_role_and_execution_id() {
        let body = br#"{
            "format_version":"taisan.worker.request/2",
            "role":"coding",
            "execution_id":"e-7",
            "invocation_id":"inv-41"
        }"#;
        let (role, execution_id) = request_identity(Some(body));
        assert_eq!(role, Some(InvocationRole::Coding));
        assert_eq!(execution_id.as_deref(), Some("e-7"));
        // A placeholder or malformed body yields explicit absence, never
        // a fabricated identity; production v2 bodies always carry both.
        assert_eq!(request_identity(Some(b"not-json")), (None, None));
        assert_eq!(request_identity(None), (None, None));
    }

    #[test]
    fn settled_terminal_lifecycle_is_never_regressed_by_late_updates() {
        use workloop_core::domain::ProcessIdentity;
        let process = ProcessRecord {
            evidence_ref: "ev".into(),
            identity_digest: "d".repeat(64),
            leader: ProcessIdentity {
                pid: 41,
                started_at: "start".into(),
                pgid: Some(41),
            },
            descendants: vec![],
            snapshot_digest: "s".repeat(64),
            leader_exit_code: Some(Some(0)),
            local_deadline_unix_ms: 1,
        };
        let dir = std::env::temp_dir().join(format!("lifecycle-guard-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut lc = InvocationLifecycle::prepared(
            LifecycleObserver::Executor {
                endpoint_id: "ep".into(),
                incarnation_id: "inc-1".into(),
            },
            "e-1:inv:0",
            "inv-1",
            Some("e-1".into()),
            Some("w-1".into()),
            Some(InvocationRole::Coding),
            "worker",
            Some("inc-1".into()),
            true,
            100,
        );
        note_spawned(&mut lc, &process, 101);
        note_stopped(&mut lc, &dir, "exit", Some(0), 102);
        assert_eq!(lc.phase, LifecyclePhase::Stopped);
        let settled = lc.clone();
        note_stop_requested(&mut lc, 103, None);
        note_exit(&mut lc, &dir, Some(9), 104);
        note_inspection_unknown(&mut lc, 105, true);
        note_deadline_enforced(&mut lc, 106, 123);
        note_executor_restart(&mut lc, "inc-1", "inc-2", None, 107);
        assert_eq!(lc, settled, "terminal Stopped evidence is monotonic");
        lc.collection = CollectionEvidence::Collected {
            collection_id: "col".into(),
            collection_digest: "d".repeat(64),
            item_count: 1,
        };
        lc.set_phase(LifecyclePhase::Collected);
        note_acknowledged(&mut lc, 108);
        assert_eq!(lc.phase, LifecyclePhase::Acknowledged);
        let acked = lc.clone();
        note_stopped(&mut lc, &dir, "swept", None, 109);
        note_stop_requested(&mut lc, 110, None);
        note_exit(&mut lc, &dir, Some(1), 111);
        note_deadline_enforced(&mut lc, 112, 1);
        note_executor_restart(&mut lc, "inc-1", "inc-2", None, 113);
        assert_eq!(lc, acked, "acknowledged evidence is monotonic");
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn lifecycle_for_collection() -> InvocationLifecycle {
        InvocationLifecycle::prepared(
            LifecycleObserver::Executor {
                endpoint_id: "ep".into(),
                incarnation_id: "inc-1".into(),
            },
            "e-1:inv:0",
            "inv-1",
            Some("e-1".into()),
            Some("w-1".into()),
            Some(InvocationRole::Coding),
            "worker",
            Some("inc-1".into()),
            true,
            100,
        )
    }

    #[test]
    fn late_collection_outcomes_never_regress_settled_collection_evidence() {
        let dir = std::env::temp_dir().join(format!(
            "lifecycle-collection-terminal-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let out_dir = dir.join("out");

        let mut lc = lifecycle_for_collection();
        note_collection_collected(&mut lc, "col-1", &"d".repeat(64), 0, &dir, &[], 101);
        assert_eq!(lc.phase, LifecyclePhase::Collected);
        let collected = lc.clone();
        note_collection_failure(&mut lc, &out_dir, true, "late", 102);
        note_collection_unknown(&mut lc, "late", 103);
        note_collection_collected(&mut lc, "col-2", &"e".repeat(64), 9, &dir, &[], 104);
        assert_eq!(
            lc, collected,
            "settled collected evidence is not regressed by late collection outcomes"
        );

        note_acknowledged(&mut lc, 105);
        assert_eq!(lc.phase, LifecyclePhase::Acknowledged);
        let acked = lc.clone();
        note_collection_failure(&mut lc, &out_dir, false, "late", 106);
        note_collection_unknown(&mut lc, "late", 107);
        note_collection_collected(&mut lc, "col-3", &"f".repeat(64), 1, &dir, &[], 108);
        assert_eq!(
            lc, acked,
            "acknowledged evidence is not regressed by late collection outcomes"
        );

        // Retention reclamation is settled evidence too, and repeated
        // reclaim sweeps over the same state are idempotent.
        let mut reclaimed = lifecycle_for_collection();
        note_collection_collected(&mut reclaimed, "col-1", &"d".repeat(64), 0, &dir, &[], 200);
        note_reclaimed(
            &mut reclaimed,
            Some("col-1".into()),
            "retention_expired",
            201,
        );
        let settled = reclaimed.clone();
        note_reclaimed(
            &mut reclaimed,
            Some("col-1".into()),
            "retention_expired",
            301,
        );
        assert_eq!(
            reclaimed, settled,
            "repeated retention sweeps do not advance the durable record"
        );
        note_collection_unknown(&mut reclaimed, "late", 302);
        note_collection_failure(&mut reclaimed, &out_dir, true, "late", 303);
        note_collection_collected(&mut reclaimed, "col-2", &"e".repeat(64), 1, &dir, &[], 304);
        assert_eq!(
            reclaimed, settled,
            "reclaimed evidence is not regressed by late collection outcomes"
        );
        note_acknowledged(&mut reclaimed, 305);
        assert_eq!(reclaimed.phase, LifecyclePhase::Acknowledged);
        assert!(matches!(
            reclaimed.collection,
            CollectionEvidence::Reclaimed { .. }
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn unsafe_out_directory_never_reports_host_member_metadata() {
        let base =
            std::env::temp_dir().join(format!("lifecycle-out-symlink-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let outside = base.join("host");
        let request_dir = base.join("request");
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::create_dir_all(&request_dir).unwrap();
        for name in [
            "report.json",
            "runtime.log",
            "handoff.json",
            "artifact.json",
        ] {
            std::fs::write(outside.join(name), b"host-bytes").unwrap();
        }
        let out_dir = request_dir.join("out");
        std::os::unix::fs::symlink(&outside, &out_dir).unwrap();

        let mut lc = lifecycle_for_collection();
        observe_out_inventory(&mut lc, &out_dir, 101, true);
        assert!(matches!(
            lc.report,
            OutputEvidence::Unsafe { ref reason } if reason == "out_dir_symlink"
        ));
        assert!(matches!(lc.log, OutputEvidence::Unsafe { .. }));
        assert!(matches!(lc.artifact.handoff, OutputEvidence::Unsafe { .. }));
        assert!(matches!(
            lc.artifact.artifact_member,
            OutputEvidence::Unsafe { .. }
        ));
        assert!(!matches!(lc.report, OutputEvidence::Present { .. }));

        let mut collected = lifecycle_for_collection();
        let items = vec![
            "report.json".to_string(),
            "handoff.json".to_string(),
            "artifact.json".to_string(),
        ];
        note_collection_collected(
            &mut collected,
            "col-1",
            &"d".repeat(64),
            items.len() as u64,
            &request_dir,
            &items,
            102,
        );
        assert!(matches!(collected.report, OutputEvidence::NotObserved));
        assert!(!matches!(
            collected.artifact.state,
            ArtifactCustodyState::Collected
        ));
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn endpoint_note_stopped_is_idempotent_after_absence_milestone() {
        use workloop_core::domain::ProcessIdentity;
        let process = ProcessRecord {
            evidence_ref: "ev".into(),
            identity_digest: "d".repeat(64),
            leader: ProcessIdentity {
                pid: 41,
                started_at: "start".into(),
                pgid: Some(41),
            },
            descendants: vec![],
            snapshot_digest: "s".repeat(64),
            leader_exit_code: Some(Some(0)),
            local_deadline_unix_ms: 1,
        };
        let dir =
            std::env::temp_dir().join(format!("lifecycle-stop-idempotent-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut lc = lifecycle_for_collection();
        note_spawned(&mut lc, &process, 101);
        note_stopped(&mut lc, &dir, "exit", Some(0), 102);
        assert_eq!(lc.phase, LifecyclePhase::Stopped);
        assert_ne!(
            lc.milestones.last().map(|m| m.kind),
            Some(LifecycleMilestoneKind::StopProofCommitted),
            "exit inventory absence milestone follows StopProofCommitted"
        );
        let settled = lc.clone();
        note_stopped(&mut lc, &dir, "exit", Some(0), 103);
        assert_eq!(
            lc, settled,
            "a repeated stop proof after exit inventory milestones is idempotent"
        );
        assert_eq!(
            lc.milestones
                .iter()
                .filter(|m| m.kind == LifecycleMilestoneKind::StopProofCommitted)
                .count(),
            1,
            "StopProofCommitted is never appended twice"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn repeated_deadline_and_restart_lifecycle_updates_are_idempotent() {
        let mut lc = lifecycle_for_collection();
        note_deadline_enforced(&mut lc, 201, 5000);
        assert_eq!(lc.phase, LifecyclePhase::Stopping);
        assert!(matches!(
            lc.termination.timeout,
            TimeoutStatusEvidence::TimedOut {
                local_deadline_unix_ms: Some(5000),
                ..
            }
        ));
        let settled = lc.clone();
        note_deadline_enforced(&mut lc, 301, 5000);
        assert_eq!(
            lc, settled,
            "repeated deadline enforcement for the same deadline is idempotent"
        );
        assert_eq!(
            lc.milestones
                .iter()
                .filter(|m| m.kind == LifecycleMilestoneKind::DeadlineEnforced)
                .count(),
            1
        );

        let mut restarted = lifecycle_for_collection();
        note_executor_restart(&mut restarted, "inc-1", "inc-2", None, 401);
        assert_eq!(restarted.phase, LifecyclePhase::Interrupted);
        let settled = restarted.clone();
        note_executor_restart(&mut restarted, "inc-1", "inc-2", None, 501);
        assert_eq!(
            restarted, settled,
            "repeated restart observation for the same incarnation pair is idempotent"
        );
        assert_eq!(
            restarted
                .milestones
                .iter()
                .filter(|m| m.kind == LifecycleMilestoneKind::ExecutorRestartObserved)
                .count(),
            1
        );
    }

    #[test]
    fn deadline_enforcement_preserves_executor_restart_interruption() {
        let dir =
            std::env::temp_dir().join(format!("lifecycle-deadline-restart-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut lc = lifecycle_for_collection();
        note_executor_restart(&mut lc, "inc-1", "inc-2", None, 101);
        assert!(matches!(
            lc.interruption,
            InterruptionEvidence::ExecutorRestart { .. }
        ));
        note_deadline_enforced(&mut lc, 102, 5000);
        assert!(
            matches!(
                lc.interruption,
                InterruptionEvidence::ExecutorRestart {
                    previous_incarnation_id: ref previous,
                    observer_incarnation_id: ref observer,
                    ..
                } if previous == "inc-1" && observer == "inc-2"
            ),
            "deadline enforcement must not overwrite durable ExecutorRestart class"
        );
        assert!(matches!(
            lc.termination.timeout,
            TimeoutStatusEvidence::TimedOut {
                local_deadline_unix_ms: Some(5000),
                ..
            }
        ));
        assert_eq!(lc.phase, LifecyclePhase::Stopping);
        assert!(
            lc.milestones
                .iter()
                .any(|m| m.kind == LifecycleMilestoneKind::DeadlineEnforced)
        );
        let settled = lc.clone();
        note_deadline_enforced(&mut lc, 202, 5000);
        assert_eq!(
            lc, settled,
            "repeated deadline enforcement with preserved restart class is idempotent"
        );
        note_stopped(&mut lc, &dir, "signaled", Some(0), 203);
        assert_eq!(lc.phase, LifecyclePhase::Stopped);
        assert!(
            matches!(
                lc.interruption,
                InterruptionEvidence::ExecutorRestart { .. }
            ),
            "stop settlement keeps the restart class durable"
        );
        assert!(matches!(
            lc.termination.timeout,
            TimeoutStatusEvidence::TimedOut {
                local_deadline_unix_ms: Some(5000),
                ..
            }
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn restart_recovery_restores_missing_process_identity() {
        use workloop_core::domain::ProcessIdentity;
        let process = ProcessRecord {
            evidence_ref: "proc-42".into(),
            identity_digest: "i".repeat(64),
            leader: ProcessIdentity {
                pid: 42,
                started_at: "lstart-42".into(),
                pgid: Some(42),
            },
            descendants: vec![],
            snapshot_digest: "s".repeat(64),
            leader_exit_code: None,
            local_deadline_unix_ms: 5000,
        };
        let mut lc = lifecycle_for_collection();
        note_start_intent(&mut lc, 101);
        assert_eq!(lc.phase, LifecyclePhase::Starting);
        assert!(lc.process.is_none());
        note_executor_restart(&mut lc, "inc-1", "inc-2", Some(&process), 102);
        assert_eq!(lc.phase, LifecyclePhase::Interrupted);
        assert_eq!(lc.process, Some(process_identity(&process)));
        let recovered = lc.clone();
        note_executor_restart(&mut lc, "inc-1", "inc-2", Some(&process), 103);
        assert_eq!(
            lc, recovered,
            "repeated restart recovery from the same durable process record is idempotent"
        );
    }

    #[test]
    fn terminal_lifecycle_process_identity_is_repaired_without_phase_regression() {
        use workloop_core::domain::ProcessIdentity;
        let dir = std::env::temp_dir().join(format!(
            "lifecycle-terminal-process-repair-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let process = ProcessRecord {
            evidence_ref: "proc-52".into(),
            identity_digest: "i".repeat(64),
            leader: ProcessIdentity {
                pid: 52,
                started_at: "lstart-52".into(),
                pgid: Some(52),
            },
            descendants: vec![],
            snapshot_digest: "s".repeat(64),
            leader_exit_code: Some(Some(0)),
            local_deadline_unix_ms: 5000,
        };
        let mut lc = lifecycle_for_collection();
        note_stopped(&mut lc, &dir, "exit", Some(0), 102);
        assert_eq!(lc.phase, LifecyclePhase::Stopped);
        assert!(lc.process.is_none());
        let phase = lc.phase;
        let interruption = lc.interruption.clone();
        let milestones = lc.milestones.clone();
        note_executor_restart(&mut lc, "inc-1", "inc-2", Some(&process), 103);
        assert_eq!(lc.process, Some(process_identity(&process)));
        assert_eq!(lc.phase, phase, "terminal phase stays monotonic");
        assert_eq!(lc.interruption, interruption);
        assert_eq!(lc.milestones, milestones);
        let repaired = lc.clone();
        note_executor_restart(&mut lc, "inc-1", "inc-2", Some(&process), 104);
        assert_eq!(lc, repaired, "an existing identity is never rewritten");
        note_executor_restart(&mut lc, "inc-1", "inc-2", None, 105);
        assert_eq!(lc, repaired, "a missing durable process is a no-op");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn endpoint_note_running_never_regresses_stopping_or_terminal_phase() {
        let dir =
            std::env::temp_dir().join(format!("lifecycle-running-guard-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut stopping = lifecycle_for_collection();
        note_stop_requested(&mut stopping, 201, Some("op-stop"));
        let before = stopping.clone();
        note_running(&mut stopping, None, &dir, 202);
        assert_eq!(
            stopping, before,
            "an observe during stop escalation must not regress Stopping to Running"
        );

        let mut deadline_stopping = lifecycle_for_collection();
        note_deadline_enforced(&mut deadline_stopping, 201, 5000);
        let before = deadline_stopping.clone();
        note_running(&mut deadline_stopping, None, &dir, 202);
        assert_eq!(
            deadline_stopping, before,
            "a deadline-enforced Stopping lifecycle must not regress to Running"
        );

        let mut stopped = lifecycle_for_collection();
        note_spawned(
            &mut stopped,
            &ProcessRecord {
                evidence_ref: "ev".into(),
                identity_digest: "d".repeat(64),
                leader: workloop_core::domain::ProcessIdentity {
                    pid: 41,
                    started_at: "start".into(),
                    pgid: Some(41),
                },
                descendants: vec![],
                snapshot_digest: "s".repeat(64),
                leader_exit_code: Some(Some(0)),
                local_deadline_unix_ms: 1,
            },
            101,
        );
        note_stopped(&mut stopped, &dir, "exit", Some(0), 102);
        let before = stopped.clone();
        note_running(&mut stopped, None, &dir, 103);
        assert_eq!(stopped, before, "settled Stopped evidence is monotonic");

        let mut refused = lifecycle_for_collection();
        note_launch_refused(&mut refused, 101, Some("no capacity"));
        let before = refused.clone();
        note_running(&mut refused, None, &dir, 102);
        assert_eq!(refused, before, "settled Refused evidence is monotonic");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn endpoint_note_running_clears_stale_start_unknown_termination() {
        let dir = std::env::temp_dir().join(format!(
            "lifecycle-running-termination-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let out_dir = dir.join("out");
        std::fs::create_dir_all(&out_dir).unwrap();
        let mut lc = lifecycle_for_collection();
        note_start_unknown(&mut lc, 101);
        assert_eq!(lc.phase, LifecyclePhase::Unknown);
        assert_eq!(
            lc.termination.exit_status,
            ExitStatusEvidence::Unknown {
                reason: "spawn outcome unproven".into(),
            }
        );
        note_running(&mut lc, None, &out_dir, 102);
        assert_eq!(lc.phase, LifecyclePhase::Running);
        assert_eq!(lc.termination, TerminationEvidence::pending());
        assert!(
            lc.milestones
                .iter()
                .any(|m| m.kind == LifecycleMilestoneKind::StartOutcomeUnknown),
            "the earlier unproven-start milestone remains in bounded history"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn leader_exit_with_surviving_descendants_keeps_inventory_open_and_missing_repairs() {
        let dir = std::env::temp_dir().join(format!(
            "lifecycle-leader-exit-inventory-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let out_dir = dir.join("out");
        std::fs::create_dir_all(&out_dir).unwrap();

        let mut lc = lifecycle_for_collection();
        note_running(&mut lc, None, &out_dir, 101);
        note_leader_exit(&mut lc, &out_dir, Some(0), 102);
        assert_eq!(lc.phase, LifecyclePhase::Exited);
        assert_eq!(lc.report, OutputEvidence::NotObserved);
        assert!(matches!(
            lc.artifact.state,
            ArtifactCustodyState::AwaitingWorker
        ));
        assert!(!lc.milestones.iter().any(|m| matches!(
            m.kind,
            LifecycleMilestoneKind::ReportAbsentAtExit
                | LifecycleMilestoneKind::HandoffAbsentAtExit
        )));

        std::fs::write(out_dir.join("handoff.json"), b"handoff").unwrap();
        note_leader_exit(&mut lc, &out_dir, Some(0), 103);
        assert!(matches!(
            lc.artifact.handoff,
            OutputEvidence::Present { .. }
        ));
        assert_eq!(lc.artifact.state, ArtifactCustodyState::HandoffObserved);

        note_exit(&mut lc, &out_dir, Some(0), 104);
        assert_eq!(lc.report, OutputEvidence::Absent);
        assert_eq!(lc.artifact.state, ArtifactCustodyState::HandoffObserved);
        assert!(
            lc.milestones
                .iter()
                .any(|m| m.kind == LifecycleMilestoneKind::ReportAbsentAtExit)
        );
        assert!(
            !lc.milestones
                .iter()
                .any(|m| m.kind == LifecycleMilestoneKind::HandoffAbsentAtExit)
        );

        // A prior Missing custody state repairs when the handoff later
        // appears, bounded to the single Absent -> Present transition.
        let repair_dir = dir.join("repair-out");
        std::fs::create_dir_all(&repair_dir).unwrap();
        let mut missing = lifecycle_for_collection();
        note_exit(&mut missing, &repair_dir, Some(0), 201);
        assert!(matches!(
            missing.artifact.state,
            ArtifactCustodyState::Missing { .. }
        ));
        std::fs::write(repair_dir.join("handoff.json"), b"handoff").unwrap();
        note_leader_exit(&mut missing, &repair_dir, Some(0), 202);
        assert_eq!(
            missing.artifact.state,
            ArtifactCustodyState::HandoffObserved,
            "a present handoff repairs a prior Missing custody state"
        );
        assert!(matches!(
            missing.artifact.handoff,
            OutputEvidence::Present { .. }
        ));
        let repaired = missing.clone();
        note_leader_exit(&mut missing, &repair_dir, Some(0), 203);
        assert_eq!(missing, repaired, "the repair is bounded and idempotent");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn endpoint_running_output_inventory_is_bounded_against_worker_churn() {
        let dir =
            std::env::temp_dir().join(format!("lifecycle-running-output-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let out_dir = dir.join("out");
        std::fs::create_dir_all(&out_dir).unwrap();
        std::fs::write(out_dir.join("runtime.log"), b"a").unwrap();

        let mut lc = lifecycle_for_collection();
        note_running(&mut lc, None, &out_dir, 101);
        assert_eq!(lc.log, OutputEvidence::Present { bytes: 1 });
        let before = lc.clone();
        std::fs::write(out_dir.join("runtime.log"), vec![b'x'; 4096]).unwrap();
        note_running(&mut lc, None, &out_dir, 102);
        assert_eq!(
            lc, before,
            "worker log growth during a running poll must not rewrite the snapshot"
        );

        note_exit(&mut lc, &out_dir, Some(0), 103);
        assert_eq!(lc.log, OutputEvidence::Present { bytes: 4096 });
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn refused_launch_is_terminal_against_a_late_stop_proof() {
        let dir =
            std::env::temp_dir().join(format!("lifecycle-refused-stop-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut lc = lifecycle_for_collection();
        note_launch_refused(&mut lc, 101, Some("no capacity"));
        let refused = lc.clone();
        note_stopped(&mut lc, &dir, "never_started", None, 102);
        assert_eq!(
            lc, refused,
            "a late never_started stop proof must not overwrite settled Refused evidence"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn late_retention_reclamation_preserves_acknowledged_collection_evidence() {
        let dir =
            std::env::temp_dir().join(format!("lifecycle-ack-reclaim-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut lc = lifecycle_for_collection();
        note_collection_collected(&mut lc, "col-1", &"d".repeat(64), 0, &dir, &[], 101);
        note_acknowledged(&mut lc, 102);
        assert_eq!(lc.phase, LifecyclePhase::Acknowledged);
        let acked = lc.clone();
        note_reclaimed(&mut lc, Some("col-1".into()), "retention_expired", 103);
        assert_eq!(
            lc, acked,
            "a late retention sweep must not overwrite acknowledged collection identity and digest"
        );

        let mut acknowledged_evidence = lifecycle_for_collection();
        acknowledged_evidence.collection = CollectionEvidence::Acknowledged {
            collection_id: "col-1".into(),
            collection_digest: "d".repeat(64),
        };
        let settled = acknowledged_evidence.clone();
        note_reclaimed(
            &mut acknowledged_evidence,
            Some("col-1".into()),
            "retention_expired",
            104,
        );
        assert_eq!(
            acknowledged_evidence, settled,
            "acknowledged collection evidence is settled regardless of phase"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn refused_launch_is_terminal_against_late_collection_and_ack_outcomes() {
        let dir = std::env::temp_dir().join(format!(
            "lifecycle-refused-collection-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let out_dir = dir.join("out");
        std::fs::create_dir_all(&out_dir).unwrap();
        let mut lc = lifecycle_for_collection();
        note_launch_refused(&mut lc, 101, Some("no capacity"));
        let refused = lc.clone();
        note_collection_failure(&mut lc, &out_dir, true, "late", 102);
        note_collection_failure(&mut lc, &out_dir, false, "late", 103);
        note_collection_unknown(&mut lc, "late", 104);
        note_collection_collected(&mut lc, "col-1", &"d".repeat(64), 0, &dir, &[], 105);
        note_acknowledged(&mut lc, 106);
        note_reclaimed(&mut lc, Some("col-1".into()), "late", 107);
        assert_eq!(
            lc, refused,
            "a terminal Refused record is never mutated by late collection, acknowledgement, or reclamation outcomes"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn collected_evidence_is_settled_even_if_the_phase_changed() {
        let dir = std::env::temp_dir().join(format!(
            "lifecycle-collected-evidence-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let out_dir = dir.join("out");
        let mut lc = lifecycle_for_collection();
        note_collection_collected(&mut lc, "col-1", &"d".repeat(64), 0, &dir, &[], 101);
        lc.set_phase(LifecyclePhase::Stopping);
        let settled = lc.clone();
        note_collection_failure(&mut lc, &out_dir, true, "late", 102);
        note_collection_unknown(&mut lc, "late", 103);
        note_collection_collected(&mut lc, "col-2", &"e".repeat(64), 1, &dir, &[], 104);
        assert_eq!(
            lc, settled,
            "direct CollectionEvidence::Collected is settled regardless of phase"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
