//! The coverage reconciler's driver side (`docs/review-arming.md`
//! §6): one bounded pass over the configured repository scope. The
//! enumeration is host-specific — each adapter supplies a closure —
//! while the repository ordering, the per-repository transaction, and
//! the classification/arming decisions all live in Core
//! (`workloop_core::coverage`). The scan is read-only toward the
//! host: it observes open pulls and emits arm requests; nothing
//! writes to the PR or the remote.

use workloop_core::coverage::{
    CoverageReport, ObservedPull, ScanBounds, order_repositories_by_service,
    scan_repository_coverage,
};
use workloop_core::identity::CommitRevision;
use workloop_core::identity::{ChangeRequestId, ChangeRequestRef, RepositoryRef};
use workloop_core::store::{Store, StoreError};
use workloop_core::work::WorkloopConfig;

use crate::api::{PullState, RemotePull};

/// One bounded coverage pass over `repositories`. Repositories are
/// serviced least-recently-serviced first (the durable
/// `review_repository_service` stamp — written inside each scanned
/// repository's own transaction — is the cursor) so a bounded pass
/// rotates through the whole scope. `enumerate` is the adapter's open-pull
/// listing for one repository; an enumeration failure does not fail
/// the pass — the repository is held for a later pass with the
/// recorded reason, its service position untouched. Each scanned
/// repository's classification and arming commits in one transaction.
///
/// The bounds cap *servicing* — repositories visited, pulls
/// classified, and arm rows minted per pass — never the enumeration
/// itself. The listing must stay complete: the least-recently-
/// serviced cursor can only defer and later rotate pulls it can name,
/// so a truncated listing would strand the tail permanently. The
/// enumeration is one bounded read-only listing per repository
/// (paged under the transport's call bound and the pass's read
/// deadline); the per-pull bound and the tick deadline stop
/// classification mid-list and leave the tail named in `deferred`.
#[allow(clippy::too_many_arguments)]
pub fn reconcile_review_coverage(
    store: &impl Store,
    config: &WorkloopConfig,
    repositories: &[RepositoryRef],
    bounds: &ScanBounds,
    clock: &mut dyn FnMut() -> i64,
    deadline: Option<i64>,
    read_deadline: Option<i64>,
    enumerate: &mut dyn FnMut(&RepositoryRef) -> Result<Vec<ObservedPull>, StoreError>,
) -> Result<CoverageReport, StoreError> {
    let ordered = store.transact(|tx| order_repositories_by_service(tx, repositories))?;
    let mut report = CoverageReport::default();
    // The servicing window excludes enumeration time (#329 review):
    // the sub-budget caps servicing, never a remote listing, so each
    // listing's latency is added back to the servicing deadline — a
    // slow-but-finite listing cannot consume the budget and starve
    // classification every pass. The pass's own deadline still caps
    // the shifted end, and which bound fires is reported honestly.
    let mut listing_seconds: i64 = 0;
    for repository in &ordered {
        if report.repositories_scanned >= bounds.max_repositories_per_tick {
            report.deferred.push(format!("repo:{repository}"));
            continue;
        }
        // The servicing end given the listings so far: exempting them
        // shifts the class window later, and the gate slot caps the
        // shift — when the slot, not the shifted window, is the
        // tighter bound, a cut is the tick's own, never a class cut.
        let servicing_end = |elapsed: i64| {
            deadline
                .map(|d| d.saturating_add(elapsed))
                .map(|d| read_deadline.map_or(d, |cap| d.min(cap)))
        };
        let capped_by_slot = |elapsed: i64| {
            matches!(
                (deadline.map(|d| d.saturating_add(elapsed)), read_deadline),
                (Some(shifted), Some(cap)) if shifted > cap
            )
        };
        let list_start = clock();
        if servicing_end(listing_seconds).is_some_and(|d| list_start >= d) {
            if capped_by_slot(listing_seconds) {
                report.gate_cut = true;
            } else {
                report.deadline_cut = true;
            }
            report.deferred.push(format!("repo:{repository}"));
            continue;
        }
        let listed = enumerate(repository);
        // One post-listing read serves the latency measure and the
        // coverage stamp alike; a failed listing consumed the same
        // slot, so it is exempted on the same terms.
        let now = clock();
        listing_seconds += now.saturating_sub(list_start);
        let pulls = match listed {
            Ok(pulls) => pulls,
            Err(reason) => {
                // The listing was unavailable: no coverage is invented
                // and the repository keeps its service position — the
                // hold is recorded so the phase report shows why.
                report.held.push(format!("repo:{repository} ({reason})"));
                continue;
            }
        };
        let scan = store.transact(|tx| {
            scan_repository_coverage(
                tx,
                config,
                repository,
                &pulls,
                bounds,
                now,
                servicing_end(listing_seconds),
                clock,
            )
        })?;
        report.repositories_scanned += 1;
        report.scanned += scan.scanned;
        report.armed += scan.armed;
        report.dropped_bound += scan.dropped_bound;
        if capped_by_slot(listing_seconds) {
            report.gate_cut |= scan.deadline_cut;
        } else {
            report.deadline_cut |= scan.deadline_cut;
        }
        report.deferred.extend(scan.deferred);
    }
    Ok(report)
}

/// One enumerated open pull as the scan consumes it. Pulls that are
/// merged, listed closed, or carry no usable head are excluded — a
/// change whose live head cannot be named cannot be classified.
pub fn observed_pull(repository: &RepositoryRef, pull: &RemotePull) -> Option<ObservedPull> {
    if pull.state != PullState::Open || pull.merged || pull.head_sha.is_empty() {
        return None;
    }
    let head = CommitRevision::new(repository.clone(), pull.head_sha.clone()).ok()?;
    Some(ObservedPull {
        change: ChangeRequestRef {
            repository: repository.clone(),
            change_request: ChangeRequestId::trusted(pull.id.clone()),
            display_number: Some(pull.display_number),
        },
        head,
    })
}
