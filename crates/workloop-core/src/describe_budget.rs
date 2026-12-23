//! Single source for the `describe` declaration-probe time bounds.
//!
//! The endpoint bounds one whole `describe` process (the outer bound,
//! enforced by `workloop-exec::adapter`); the worker shims bound the
//! sub-probes inside that process (the inner budget). The two sides used
//! to be sized independently — a 5 s outer bound around 10 s inner
//! sub-probes — so a cold Node start in a delegate probe killed the
//! whole `describe` as an opaque timeout and refused the launch (#862).
//! Both sides now derive from the constants below and the outer bound is
//! proven to cover the inner budget plus the retry budget.
//!
//! Accounting rule (asserted by
//! `issue_862_outer_bound_covers_inner_budget_and_retry_budget`):
//!
//! ```text
//! outer >= inner + retry_budget + overhead_margin
//! ```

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

/// The fixed pause between describe-probe attempts — the crate's
/// bounded-retry shape (named count, named delay).
pub const DESCRIBE_PROBE_RETRY_DELAY_MILLIS: u64 = 200;

/// The retry budget reserved inside the outer bound: the pauses between
/// the bounded attempts.
pub const DESCRIBE_RETRY_BUDGET_MILLIS: u64 =
    (DESCRIBE_PROBE_ATTEMPTS as u64 - 1) * DESCRIBE_PROBE_RETRY_DELAY_MILLIS;

/// Margin for endpoint-side work outside the shim's own sub-probe
/// budget — process spawn, containment setup, teardown, and parse — so
/// the outer bound can never cut off a shim that used its full inner
/// budget.
pub const DESCRIBE_OUTER_MARGIN_MILLIS: u64 = 1000;

/// The endpoint's outer bound for one bounded `describe` attempt
/// sequence: the inner budget plus the retry budget plus the overhead
/// margin.
pub const DESCRIBE_PROBE_TIMEOUT_MILLIS: u64 = DESCRIBE_INNER_BUDGET_SECONDS * 1000
    + DESCRIBE_RETRY_BUDGET_MILLIS
    + DESCRIBE_OUTER_MARGIN_MILLIS;

/// The shims' total `describe` sub-probe budget.
pub const DESCRIBE_INNER_BUDGET: Duration = Duration::from_secs(DESCRIBE_INNER_BUDGET_SECONDS);

/// The pause between bounded describe attempts.
pub const DESCRIBE_PROBE_RETRY_DELAY: Duration =
    Duration::from_millis(DESCRIBE_PROBE_RETRY_DELAY_MILLIS);

/// The retry budget inside the outer bound.
pub const DESCRIBE_RETRY_BUDGET: Duration = Duration::from_millis(DESCRIBE_RETRY_BUDGET_MILLIS);

/// The endpoint's outer `describe` probe bound.
pub const DESCRIBE_PROBE_TIMEOUT: Duration = Duration::from_millis(DESCRIBE_PROBE_TIMEOUT_MILLIS);

#[cfg(test)]
mod tests {
    use super::*;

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
        );
        // The old 5 s outer bound was smaller than the inner budget;
        // the single source keeps both on the same side of that line.
        assert!(DESCRIBE_INNER_BUDGET > Duration::from_secs(5));
        assert!(DESCRIBE_PROBE_TIMEOUT > Duration::from_secs(5));
    }
}
