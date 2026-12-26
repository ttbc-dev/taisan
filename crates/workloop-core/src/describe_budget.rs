//! Single source for the `describe` declaration-probe time bounds.
//!
//! The endpoint bounds one whole `describe` process (the outer bound,
//! enforced by `workloop-exec::adapter`); the worker shims bound the
//! sub-probes inside that process (the inner budget). The two sides used
//! to be sized independently — a 5 s outer bound around 10 s inner
//! sub-probes — so a cold Node start in a delegate probe killed the
//! whole `describe` as an opaque timeout and refused the launch (#862).
//! Both sides now derive from the constants below and the outer bound is
//! proven to cover the inner budget, the retry budget, and the shims'
//! bounded post-deadline teardown.
//!
//! Accounting rule (asserted by
//! `issue_862_outer_bound_covers_inner_budget_and_retry_budget` and
//! `issue_862_outer_bound_covers_post_deadline_teardown`):
//!
//! ```text
//! outer >= inner + teardown_budget + retry_budget + overhead_margin
//! ```
//!
//! A retry is only started while the remainder covers a full worst-case
//! shim attempt (`DESCRIBE_ATTEMPT_WORST_BOUND`) plus the retry delay, so a
//! fresh shim with its own 10 s inner deadline is never launched and then
//! killed as an opaque whole-describe timeout (#862 FIND-004).

use std::time::Duration;

/// The total inner budget one `describe` process may spend on its
/// sub-probes (for example the cloud-review shim's `cwctl --version`
/// plus delegate `describe`, or the reference adapter's runtime
/// `--version` probe). Shims anchor one deadline at this budget and give
/// each sub-probe the remaining time, so the sum of sub-probe waits can
/// never exceed it.
pub const DESCRIBE_INNER_BUDGET_SECONDS: u64 = 10;

/// Total `describe` attempts before the endpoint refuses on an
/// unanswered probe (#580). The bound counts attempts, not retries: `3`
/// is the first probe plus two retries.
pub const DESCRIBE_PROBE_ATTEMPTS: usize = 3;

/// Bounded attempts of the cloud-review shim's delegate `describe`
/// sub-probe inside one shared inner budget (#870). A transient fast
/// failure (non-zero exit, unparseable declaration) is retried with
/// bounded backoff; a timed-out attempt has spent the shared inner
/// deadline and is reported as `adapter.declaration_unavailable`
/// without a retry.
pub const DELEGATE_DESCRIBE_ATTEMPTS: usize = 3;

/// Initial pause before retrying a fast delegate `describe` failure;
/// the pause doubles per retry (200 ms, 400 ms) and stays inside the
/// shared inner budget.
pub const DELEGATE_DESCRIBE_RETRY_DELAY_MILLIS: u64 = 200;

/// Ceiling on the delegate retry backoff.
pub const DELEGATE_DESCRIBE_MAX_RETRY_DELAY_MILLIS: u64 = 800;

/// Minimum remaining inner budget required to start another delegate
/// probe after the backoff pause — a retry that cannot get a real
/// probe window is not started.
pub const DELEGATE_DESCRIBE_MIN_ATTEMPT_MILLIS: u64 = 500;

/// Total pause budget of the bounded delegate retry backoff
/// (200 ms + 400 ms for the default three attempts).
const fn delegate_backoff_total_millis() -> u64 {
    let mut total = 0u64;
    let mut delay = DELEGATE_DESCRIBE_RETRY_DELAY_MILLIS;
    let mut pauses = DELEGATE_DESCRIBE_ATTEMPTS as u64 - 1;
    while pauses > 0 {
        let pause = if delay > DELEGATE_DESCRIBE_MAX_RETRY_DELAY_MILLIS {
            DELEGATE_DESCRIBE_MAX_RETRY_DELAY_MILLIS
        } else {
            delay
        };
        total += pause;
        delay = delay.saturating_mul(2);
        pauses -= 1;
    }
    total
}

/// Total pause budget of the bounded delegate retry backoff
/// (200 ms + 400 ms for the default three attempts).
pub const DELEGATE_DESCRIBE_BACKOFF_TOTAL_MILLIS: u64 = delegate_backoff_total_millis();

/// The fixed pause between describe-probe attempts — the crate's
/// bounded-retry shape (named count, named delay).
pub const DESCRIBE_PROBE_RETRY_DELAY_MILLIS: u64 = 200;

/// Scheduling slack for the bounded retry attempts — timer overshoot
/// and per-attempt overhead so the exact outer-bound accounting is not
/// tripped by a few milliseconds of drift.
pub const DESCRIBE_RETRY_SCHEDULING_SLACK_MILLIS: u64 = 500;

/// The retry budget reserved inside the outer bound: the pauses between
/// the bounded attempts plus the scheduling slack.
pub const DESCRIBE_RETRY_BUDGET_MILLIS: u64 = (DESCRIBE_PROBE_ATTEMPTS as u64 - 1)
    * DESCRIBE_PROBE_RETRY_DELAY_MILLIS
    + DESCRIBE_RETRY_SCHEDULING_SLACK_MILLIS;

/// Grace between SIGTERM and SIGKILL on a shim's child process group —
/// the same grace the shims apply to any child (`procutil` `KILL_GRACE`
/// and the reference adapter's `KILL_GRACE`). Single-sourced so the
/// outer bound accounting stays honest if it changes (#862 FIND-001).
pub const DESCRIBE_SUBPROBE_KILL_GRACE_SECONDS: u64 = 3;

/// The shims' bounded post-exit drain grace after killing a sub-probe
/// child (the reference adapter's version-probe collect window and the
/// cloud-review shim's `procutil` drain).
pub const DESCRIBE_SUBPROBE_DRAIN_GRACE_MILLIS: u64 = 500;

/// The worst-case teardown a shim may spend after its inner deadline
/// elapsed: the SIGTERM→SIGKILL grace plus the post-exit drain.
pub const DESCRIBE_TEARDOWN_BUDGET_MILLIS: u64 =
    DESCRIBE_SUBPROBE_KILL_GRACE_SECONDS * 1000 + DESCRIBE_SUBPROBE_DRAIN_GRACE_MILLIS;

/// The worst-case runtime of one bounded shim `describe` attempt: the
/// inner sub-probe budget plus the bounded post-deadline teardown.
pub const DESCRIBE_ATTEMPT_WORST_BOUND_MILLIS: u64 =
    DESCRIBE_INNER_BUDGET_SECONDS * 1000 + DESCRIBE_TEARDOWN_BUDGET_MILLIS;

/// Margin for endpoint-side work around a shim attempt — process spawn,
/// containment setup, parse — so the outer bound can never cut off a
/// shim that used its full inner budget and bounded teardown.
pub const DESCRIBE_OUTER_MARGIN_MILLIS: u64 = 2000;

/// The endpoint's outer bound for one bounded `describe` attempt
/// sequence: one worst-case shim attempt plus the retry budget plus the
/// overhead margin.
pub const DESCRIBE_PROBE_TIMEOUT_MILLIS: u64 = DESCRIBE_ATTEMPT_WORST_BOUND_MILLIS
    + DESCRIBE_RETRY_BUDGET_MILLIS
    + DESCRIBE_OUTER_MARGIN_MILLIS;

/// The shims' total `describe` sub-probe budget.
pub const DESCRIBE_INNER_BUDGET: Duration = Duration::from_secs(DESCRIBE_INNER_BUDGET_SECONDS);

/// The pause between bounded describe attempts.
pub const DESCRIBE_PROBE_RETRY_DELAY: Duration =
    Duration::from_millis(DESCRIBE_PROBE_RETRY_DELAY_MILLIS);

/// The retry budget inside the outer bound.
pub const DESCRIBE_RETRY_BUDGET: Duration = Duration::from_millis(DESCRIBE_RETRY_BUDGET_MILLIS);

/// The shims' SIGTERM→SIGKILL grace on child process groups.
pub const DESCRIBE_SUBPROBE_KILL_GRACE: Duration =
    Duration::from_secs(DESCRIBE_SUBPROBE_KILL_GRACE_SECONDS);

/// The shims' post-exit drain grace.
pub const DESCRIBE_SUBPROBE_DRAIN_GRACE: Duration =
    Duration::from_millis(DESCRIBE_SUBPROBE_DRAIN_GRACE_MILLIS);

/// The worst-case post-deadline teardown budget.
pub const DESCRIBE_TEARDOWN_BUDGET: Duration =
    Duration::from_millis(DESCRIBE_TEARDOWN_BUDGET_MILLIS);

/// The worst-case runtime of one bounded shim `describe` attempt.
pub const DESCRIBE_ATTEMPT_WORST_BOUND: Duration =
    Duration::from_millis(DESCRIBE_ATTEMPT_WORST_BOUND_MILLIS);

/// Minimum remaining outer budget (after the retry delay) required to
/// start another describe attempt: a full worst-case shim attempt plus
/// the endpoint-side overhead margin.
pub const DESCRIBE_RETRY_MIN_REMAINING: Duration =
    Duration::from_millis(DESCRIBE_ATTEMPT_WORST_BOUND_MILLIS + DESCRIBE_OUTER_MARGIN_MILLIS);

/// The endpoint's outer `describe` probe bound.
pub const DESCRIBE_PROBE_TIMEOUT: Duration = Duration::from_millis(DESCRIBE_PROBE_TIMEOUT_MILLIS);

#[cfg(test)]
mod tests {
    use super::*;

    /// #870: the delegate retry/backoff schedule is bounded and fits
    /// inside the shim's shared inner describe budget — the outer
    /// bound accounting from #862 is unchanged.
    #[test]
    fn issue_870_delegate_retry_backoff_fits_inside_inner_budget() {
        const { assert!(DELEGATE_DESCRIBE_ATTEMPTS >= 2) };
        const { assert!(DELEGATE_DESCRIBE_BACKOFF_TOTAL_MILLIS <= DESCRIBE_INNER_BUDGET_SECONDS * 1000) };
        assert_eq!(DELEGATE_DESCRIBE_BACKOFF_TOTAL_MILLIS, 600);
        const { assert!(DELEGATE_DESCRIBE_MIN_ATTEMPT_MILLIS <= DESCRIBE_INNER_BUDGET_SECONDS * 1000) };
        assert!(
            Duration::from_millis(DELEGATE_DESCRIBE_BACKOFF_TOTAL_MILLIS) <= DESCRIBE_INNER_BUDGET,
            "delegate backoff {} ms must fit inside inner budget {:?}",
            DELEGATE_DESCRIBE_BACKOFF_TOTAL_MILLIS,
            DESCRIBE_INNER_BUDGET
        );
    }

    /// #862: bound accounting is single-sourced — the endpoint's outer
    /// bound covers the shim's declared inner sub-probe budget plus the
    /// retry pauses (and the endpoint-side margin), so a `describe`
    /// that consumes its inner budget can never be cut off as an opaque
    /// whole-describe timeout.
    #[test]
    fn issue_862_outer_bound_covers_inner_budget_and_retry_budget() {
        assert!(
            DESCRIBE_PROBE_TIMEOUT >= DESCRIBE_INNER_BUDGET + DESCRIBE_RETRY_BUDGET,
            "outer {:?} must cover inner {:?} + retry {:?}",
            DESCRIBE_PROBE_TIMEOUT,
            DESCRIBE_INNER_BUDGET,
            DESCRIBE_RETRY_BUDGET
        );
        assert_eq!(
            DESCRIBE_RETRY_BUDGET,
            DESCRIBE_PROBE_RETRY_DELAY * (DESCRIBE_PROBE_ATTEMPTS as u32 - 1)
                + Duration::from_millis(DESCRIBE_RETRY_SCHEDULING_SLACK_MILLIS)
        );
        // The old 5 s outer bound was smaller than the inner budget;
        // the single source keeps both on the same side of that line.
        assert!(DESCRIBE_INNER_BUDGET > Duration::from_secs(5));
        assert!(DESCRIBE_PROBE_TIMEOUT > Duration::from_secs(5));
    }

    /// #862 FIND-001: the outer bound must also cover the shim's
    /// bounded post-deadline teardown (SIGTERM→SIGKILL grace + drain),
    /// or a SIGTERM-resistant sub-probe still overruns the whole
    /// describe and is killed as an opaque timeout.
    #[test]
    fn issue_862_outer_bound_covers_post_deadline_teardown() {
        assert_eq!(
            DESCRIBE_TEARDOWN_BUDGET,
            DESCRIBE_SUBPROBE_KILL_GRACE + DESCRIBE_SUBPROBE_DRAIN_GRACE
        );
        assert_eq!(
            DESCRIBE_ATTEMPT_WORST_BOUND,
            DESCRIBE_INNER_BUDGET + DESCRIBE_TEARDOWN_BUDGET
        );
        assert!(
            DESCRIBE_PROBE_TIMEOUT >= DESCRIBE_ATTEMPT_WORST_BOUND + DESCRIBE_RETRY_BUDGET,
            "outer {:?} must cover worst attempt {:?} + retry {:?}",
            DESCRIBE_PROBE_TIMEOUT,
            DESCRIBE_ATTEMPT_WORST_BOUND,
            DESCRIBE_RETRY_BUDGET
        );
    }
}
