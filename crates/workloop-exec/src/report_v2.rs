//! Bounded collection of `taisan.worker.report/2` evidence
//! (`docs/v0.3.md` §6). Runs only after the Invocation's launch
//! acceptance — a recorded `Running` observation, or the process
//! identity durably persisted when that observation was lost — is
//! followed by a terminal `Exited` fact for that same process, so a
//! report is never read from a writer that could still change it.
//! `finish_invocation` collects inline after committing the terminal
//! fact; the supervisor's deferred-report sweep retries a collection a
//! crash interrupted.
//!
//! The collector reads `report.json` and `runtime.log` from the
//! Invocation-owned out directory under hard bounds taken from the
//! durable request's own budget (never current configuration), retains
//! the exact bytes in the CAS body store, classifies the envelope
//! against the recorded request binding, and returns the observation
//! fact the supervisor delivers. Claims inside the report stay claims:
//! the fact carries the supervisor's classification and body
//! references, never lifecycle authority.
//!
//! Idempotency and conflict: the first accepted `WorkerReport` fact is
//! never overwritten. A repeated collection that observes identical
//! report evidence replays as a store-level duplicate; different bytes
//! under the same Invocation identity are retained as a
//! `WorkerReportConflict` observation — the accepted evidence stands.

use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use workloop_core::domain::{Invocation, InvocationRequest};
use workloop_core::observation::{
    ObservationFact, ReportCollectionGate, WorkerReportEvidence, report_collection_gate,
};
use workloop_core::store::{BodyCatalog, Store, StoreError};
use workloop_core::worker_v2::{
    ReportClassification, ReportItemVerdict, WorkerReportV2, WorkerRequestV2,
    parse_invariant_members,
};
use workloop_store::retention::CategoryLimits;

use crate::bodies::{BodyStore, CAS_CATEGORY};
use crate::isolation;
use crate::request_v2::invocation_io_root;
use crate::supervisor::ExecError;

/// What a bounded read of one worker-output file produced.
enum BoundedRead {
    /// No directory entry exists at the path.
    Absent,
    /// The entry exists but is not a regular file — a symlink, a
    /// directory, or any other non-file type. Never followed, never
    /// read: the worker's out surface is untrusted.
    Unsafe,
    /// A regular file was read. `bytes` holds at most `bound + 1`
    /// bytes so oversize is detectable without an unbounded read;
    /// `retained` is the bounded prefix actually kept as evidence.
    Present {
        bytes: Vec<u8>,
        retained: Vec<u8>,
        truncated: bool,
    },
    /// The path could not be read — a stat, open, or read failure on
    /// the worker-owned surface (an unreadable `out` tree, a
    /// permission-denied `report.json`). Classified like the unsafe
    /// case: the worker's output is invalid, never an infrastructure
    /// fault that would wedge the finish path on every pass.
    Unreadable,
}

/// Read `path` as a regular file capped at `bound + 1` bytes. The
/// metadata check runs on the link itself (`symlink_metadata`) so a
/// symlink is classified unsafe before any open follows it. Read
/// errors on the untrusted surface classify, they do not propagate —
/// a worker that made its report unreadable produced an invalid
/// report, and the Invocation still finishes.
fn read_bounded(path: &Path, bound: u64) -> BoundedRead {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return BoundedRead::Absent,
        Err(_) => return BoundedRead::Unreadable,
    };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return BoundedRead::Unsafe;
    }
    let mut bytes = Vec::new();
    let read = std::fs::File::open(path)
        .and_then(|file| file.take(bound.saturating_add(1)).read_to_end(&mut bytes));
    if read.is_err() {
        return BoundedRead::Unreadable;
    }
    let truncated = bytes.len() as u64 > bound;
    let keep = (bound as usize).min(bytes.len());
    let retained = bytes[..keep].to_vec();
    BoundedRead::Present {
        bytes,
        retained,
        truncated,
    }
}

/// The out directory must itself be a real directory — a symlinked or
/// non-directory `out` would let the worker point collection outside
/// the Invocation-owned tree.
fn out_dir_safe(out_dir: &Path) -> Result<bool, ExecError> {
    match std::fs::symlink_metadata(out_dir) {
        Ok(meta) => Ok(meta.is_dir() && !meta.file_type().is_symlink()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(e) => Err(ExecError::Io(e)),
    }
}

/// The bounded diagnostic a non-clean classification carries into the
/// durable `WorkerReport` fact (#320): the tail of the worker's own
/// `runtime.log`, where a failing adapter/tool writes its provider
/// error — the class record would otherwise hold only the typed
/// `reason_code` while the message itself survived nowhere but CAS.
/// Read at most `DETAIL_TAIL_BYTES` from the end of the regular file
/// (symlink-refused like every worker-out read), UTF-8-lossy, leading
/// partial line dropped; `None` when the tail carries no text.
pub(crate) const DETAIL_TAIL_BYTES: u64 = 512;

pub(crate) fn bounded_detail_text(text: &str) -> Option<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    // The bound is bytes, not chars — a multi-byte tail must not
    // persist more than DETAIL_TAIL_BYTES, and the cut never splits
    // a codepoint.
    let mut bounded = String::new();
    for ch in trimmed.chars() {
        if bounded.len() + ch.len_utf8() > DETAIL_TAIL_BYTES as usize {
            break;
        }
        bounded.push(ch);
    }
    Some(bounded)
}

fn log_tail_detail(path: &Path) -> Option<String> {
    let meta = std::fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return None;
    }
    let mut file = std::fs::File::open(path).ok()?;
    file.seek(SeekFrom::Start(
        meta.len().saturating_sub(DETAIL_TAIL_BYTES),
    ))
    .ok()?;
    let mut bytes = Vec::new();
    file.take(DETAIL_TAIL_BYTES + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    let truncated = meta.len() > DETAIL_TAIL_BYTES;
    let text = String::from_utf8_lossy(&bytes);
    // The tail can open mid-line; drop the leading fragment so the
    // diagnostic starts at a whole line.
    let text = match text.split_once('\n') {
        Some((_, rest)) if truncated => rest,
        _ => text.as_ref(),
    };
    bounded_detail_text(text)
}

/// Whether a classification is a non-clean terminal class whose fact
/// carries the bounded diagnostic — judgment classes are clean reads
/// and never need a log tail.
pub(crate) fn classification_wants_detail(classification: &ReportClassification) -> bool {
    matches!(
        classification,
        ReportClassification::Absent
            | ReportClassification::Unavailable
            | ReportClassification::Failure { .. }
            | ReportClassification::Invalid { .. }
    )
}

/// Retain `bytes` in the CAS and return the evidence reference the
/// fact carries. The catalogue horizon matches the phase-1 snapshot
/// retention rule: the `cas` category's documented max-age from now.
pub(crate) fn retain_evidence(
    bodies: &BodyStore,
    catalog: &dyn BodyCatalog,
    bytes: &[u8],
    truncated: bool,
    now_unix_seconds: i64,
) -> Result<WorkerReportEvidence, ExecError> {
    let horizon = CategoryLimits::documented_default(CAS_CATEGORY)
        .and_then(|limits| limits.max_age)
        .map(|max_age| now_unix_seconds.saturating_add(max_age));
    let body_id = bodies
        .retain(catalog, CAS_CATEGORY, bytes, now_unix_seconds, horizon)
        .map_err(|e| ExecError::Fault(format!("retain worker report body: {e}")))?;
    Ok(WorkerReportEvidence {
        body_id,
        bytes: bytes.len() as u64,
        truncated,
    })
}

/// Collect the v2 report evidence for one finished Invocation and
/// return the observation fact to deliver — `WorkerReport` for the
/// first accepted collection, `WorkerReportConflict` when the bytes
/// under the Invocation's identity changed, `None` when the request
/// carries no v2 body (a v1 invocation), the required process
/// observations are not recorded yet (deferred, never failed), or
/// identical evidence was already accepted (idempotent replay).
///
/// `request` is the durable `InvocationRequest`; the v2-ness of the
/// dispatch is decided by its recorded `worker_request_body` row, so
/// collection follows the recorded binding, never the current
/// dispatch configuration.
pub fn collect(
    store: &impl Store,
    bodies: Option<&BodyStore>,
    workspace_root: &Path,
    invocation: &Invocation,
    request: &InvocationRequest,
    now_unix_seconds: i64,
) -> Result<Option<ObservationFact>, ExecError> {
    let body = store.transact(|tx| tx.worker_request_body(&request.request_id))?;
    let Some(body) = body else {
        // A legacy v1 dispatch has no `taisan.worker.report/2`
        // surface — nothing to collect.
        return Ok(None);
    };
    if !body.verifies() || body.format_version != workloop_core::worker_v2::WORKER_REQUEST_V2_FORMAT
    {
        return Err(ExecError::Store(StoreError::Internal {
            detail: format!(
                "worker request body for {} is corrupt or non-v2",
                request.request_id
            ),
        }));
    }
    let wire = WorkerRequestV2::parse(&body.canonical_body).map_err(|e| {
        ExecError::Store(StoreError::Internal {
            detail: format!("worker request body does not parse: {e}"),
        })
    })?;
    // Evidence retention needs the CAS filesystem root; without it the
    // classification could not be preserved — fail the pass rather
    // than record evidence that cannot resolve.
    let Some(bodies) = bodies else {
        return Err(ExecError::Fault(
            "worker report collection requires the CAS body store".into(),
        ));
    };
    let catalog = store.body_catalog();

    // Collection begins only after the Invocation's launch acceptance
    // is recorded — an observed `Running`, or the durable identity on
    // the Invocation row when a crash lost the observation — followed
    // by a terminal `Exited` fact for that same process. An earlier
    // attempt is deferred — nothing is read from the worker-owned out
    // surface and no evidence is recorded; the pass that commits the
    // terminal fact collects again.
    let observations = store.transact(|tx| tx.observations_for_execution(&request.execution_id))?;
    let recorded_identity = invocation
        .process_identity
        .as_ref()
        .map(|identity| format!("{}@{}", identity.pid, identity.started_at));
    if report_collection_gate(&observations, &invocation.id, recorded_identity.as_deref())
        != ReportCollectionGate::Ready
    {
        return Ok(None);
    }

    let out_dir: PathBuf = invocation_io_root(workspace_root)
        .join(isolation::sanitize_key(&invocation.id.0))
        .join("out");
    // The worker-owned out surface is untrusted: a stat failure on
    // the directory itself is the same invalid-report outcome as a
    // symlinked one — classified, never an abort that wedges the
    // finish path.
    let out_reason = match out_dir_safe(&out_dir) {
        Ok(true) => None,
        Ok(false) => Some("report.unsafe_path"),
        Err(ExecError::Io(_)) => Some("report.unreadable"),
        Err(e) => return Err(e),
    };

    let (classification, report_evidence, reason_code, violated_ids, inconclusive_ids) =
        if let Some(reason) = out_reason {
            (
                ReportClassification::Invalid {
                    reasons: vec![reason.into()],
                },
                None,
                None,
                vec![],
                vec![],
            )
        } else {
            match read_bounded(&out_dir.join("report.json"), wire.budget.max_report_bytes) {
                BoundedRead::Absent => (ReportClassification::Absent, None, None, vec![], vec![]),
                BoundedRead::Unsafe => (
                    ReportClassification::Invalid {
                        reasons: vec!["report.unsafe_path".into()],
                    },
                    None,
                    None,
                    vec![],
                    vec![],
                ),
                BoundedRead::Unreadable => (
                    ReportClassification::Invalid {
                        reasons: vec!["report.unreadable".into()],
                    },
                    None,
                    None,
                    vec![],
                    vec![],
                ),
                BoundedRead::Present {
                    bytes,
                    retained,
                    truncated,
                } => {
                    // The shared collection classify: envelope first, the
                    // approved set only for judgment statuses — a set fault
                    // records `report.unverifiable`, never an abort that
                    // wedges the pass behind one invocation's CAS state.
                    let classified = crate::assessment_v2::classify_collected_report(
                        store,
                        bodies,
                        &wire,
                        &invocation.id.0,
                        &bytes,
                    )?;
                    let evidence =
                        retain_evidence(bodies, catalog, &retained, truncated, now_unix_seconds)?;
                    // The envelope's own reason code rides the fact: the
                    // classification flattens `auth_unavailable` and
                    // `provider_unavailable` into one `Unavailable` class,
                    // and the #320 taxonomy splits them on this code.
                    let reason_code = classified
                        .report
                        .as_ref()
                        .map(|report| report.reason.code.clone());
                    // Member claims persist only on the verdict that
                    // adopts them — a report judged
                    // `unavailable`/`failure`/`invalid` never
                    // contributed a durable claim set (#772 review).
                    let (violated_ids, inconclusive_ids) =
                        match (&classified.classification, &classified.report) {
                            (
                                ReportClassification::Negative | ReportClassification::Unproven,
                                Some(report),
                            ) => (violated_ids_of(report), inconclusive_ids_of(report)),
                            _ => (vec![], vec![]),
                        };
                    (
                        classified.classification,
                        Some(evidence),
                        reason_code,
                        violated_ids,
                        inconclusive_ids,
                    )
                }
            }
        };

    // The log is auxiliary evidence collected under its own bound —
    // an absent, unsafe, or unreadable log never changes the report's
    // class; the measured retention is what the fact records.
    let log_path = out_dir.join("runtime.log");
    let detail = if out_reason.is_none() && classification_wants_detail(&classification) {
        log_tail_detail(&log_path)
    } else {
        None
    };
    let log_evidence = if out_reason.is_none() {
        match read_bounded(&log_path, wire.budget.max_log_bytes) {
            BoundedRead::Present {
                retained,
                truncated,
                ..
            } => Some(retain_evidence(
                bodies,
                catalog,
                &retained,
                truncated,
                now_unix_seconds,
            )?),
            _ => None,
        }
    } else {
        None
    };

    // The first accepted report evidence owns the Invocation's report
    // slot. Identical evidence replays silently; different bytes —
    // including evidence appearing where `absent` was accepted or
    // disappearing after acceptance — are a retained conflict, never
    // an overwrite.
    let prior = store.transact(|tx| {
        Ok::<_, StoreError>(
            tx.observations_for_execution(&request.execution_id)?
                .into_iter()
                .find(|o| {
                    matches!(
                        &o.fact,
                        ObservationFact::WorkerReport { invocation_id, .. }
                            if invocation_id == &invocation.id
                    )
                }),
        )
    })?;
    if let Some(prior) = prior {
        let ObservationFact::WorkerReport {
            report: accepted,
            classification: accepted_classification,
            ..
        } = prior.fact
        else {
            unreachable!("filtered to WorkerReport facts")
        };
        if accepted == report_evidence && accepted_classification == classification {
            // Same report identity and class already accepted —
            // idempotent replay; a differing measured log is not a
            // new report. Equal evidence under a different class —
            // an `absent` first report followed by an unsafe-path
            // read, both evidence-free — is a conflict, not a replay.
            return Ok(None);
        }
        return Ok(Some(ObservationFact::WorkerReportConflict {
            invocation_id: invocation.id.clone(),
            request_id: request.request_id.clone(),
            accepted_report: accepted,
            observed_report: report_evidence,
        }));
    }

    Ok(Some(ObservationFact::WorkerReport {
        invocation_id: invocation.id.clone(),
        request_id: request.request_id.clone(),
        classification,
        reason_code,
        detail,
        report: report_evidence,
        log: log_evidence,
        violated_ids,
        inconclusive_ids,
    }))
}

/// The approved-set ids a parsed report claimed `violates` (#772) —
/// parsed under the same closed member grammar the classifier applies,
/// so the durable fact enumerates exactly the items a negative
/// judgment claims. Malformed member sets enumerate nothing. The ids
/// are claims, not adjudicated verdicts: a `violates` claim citing no
/// `refs` also lands in `inconclusive_ids` (#793) — the intersection
/// marks the unsubstantiated claims, and only
/// `violated_ids − inconclusive_ids` is a violation the lane can
/// pause or discharge on.
pub(crate) fn violated_ids_of(report: &WorkerReportV2) -> Vec<String> {
    parse_invariant_members(&report.invariant_items)
        .map(|items| {
            items
                .iter()
                .filter(|i| i.verdict == ReportItemVerdict::Violates)
                .map(|i| i.id.clone())
                .collect()
        })
        .unwrap_or_default()
}

/// The approved-set ids a parsed report settles as unproven evidence
/// (#772, #793): every `inconclusive` member — the sibling "could not
/// prove" items a discharged violation leaves standing — plus every
/// `violates` member citing no `refs`, an unsubstantiated violation
/// claim the lane adjudicates inconclusive rather than pausing on.
/// The pending-publish gate settles these `unproven` rather than
/// publishing on the discharge alone.
pub(crate) fn inconclusive_ids_of(report: &WorkerReportV2) -> Vec<String> {
    parse_invariant_members(&report.invariant_items)
        .map(|items| {
            items
                .iter()
                .filter(|i| {
                    i.verdict == ReportItemVerdict::Inconclusive
                        || (i.verdict == ReportItemVerdict::Violates && i.refs.is_empty())
                })
                .map(|i| i.id.clone())
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_detail_text_bounds_bytes_not_chars() {
        // 4-byte chars: 512 of them are ~2 KiB as chars but must
        // persist at most DETAIL_TAIL_BYTES.
        let text = "\u{1F600}".repeat(600);
        let bounded = bounded_detail_text(&text).unwrap();
        assert!(bounded.len() <= DETAIL_TAIL_BYTES as usize);
        assert_eq!(bounded.chars().count(), 128);
        // A cut that would split a codepoint lands on the boundary.
        let mixed = format!("{}{}", "a".repeat(511), "\u{1F600}");
        let bounded = bounded_detail_text(&mixed).unwrap();
        assert_eq!(bounded.len(), 511);
        // ASCII still reaches the full bound.
        let ascii = "x".repeat(DETAIL_TAIL_BYTES as usize + 10);
        let bounded = bounded_detail_text(&ascii).unwrap();
        assert_eq!(bounded.len(), DETAIL_TAIL_BYTES as usize);
        assert_eq!(bounded_detail_text("  \n "), None);
    }
}
