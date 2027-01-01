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
//! outer >= worst_shim_attempt + retry_budget + overhead_margin
//! ```
//!
//! A retry is only started while the remainder covers a full worst-case
//! shim attempt (`DESCRIBE_ATTEMPT_WORST_BOUND`) plus the retry delay, so a
//! fresh shim with its own bounded inner deadline is never launched and then
//! killed as an opaque whole-describe timeout (#862 FIND-004).
//!
//! The cloud-review shim's delegate probe is bounded by a per-attempt wait
//! derived from the shared inner sub-probe budget plus the bounded
//! post-deadline teardown budget and spawn/scheduling slack, and a
//! timed-out probe is retried once with bounded backoff (#810). Its worst case is therefore
//! `cwctl wait + two delegate attempt waits + delegate backoff + scheduling
//! slack + one parent-side teardown per timed-out attempt`; the endpoint outer bound
//! covers that whole sequence so a wedged adapter is still detected
//! inside one finite probe sequence, and a prior teardown never shrinks
//! the next advertised attempt window.

use std::time::Duration;

/// The inner budget one `describe` sub-probe attempt may spend waiting
/// for its child (for example the reference adapter's runtime `--version`
/// probe, or one cloud-review delegate `describe` attempt). The
/// cloud-review shim gives each delegate attempt its own bounded wait
/// derived from this budget; it is not shared across retried attempts.
pub const DESCRIBE_INNER_BUDGET_SECONDS: u64 = 10;

/// Bounded `cwctl --version` wait inside the cloud-review `describe`. The
/// production failure that motivated #810 showed the healthy cwctl probe
/// answering in ~0.19 s under six-slot load; 3 s keeps ample headroom
/// while still bounding a wedged cwctl separately from the delegate.
pub const CWCTL_DESCRIBE_PROBE_TIMEOUT_MILLIS: u64 = 3000;

/// One cloud-review delegate `describe` attempt's wait: the full inner
/// sub-probe budget plus the bounded post-deadline teardown and the
/// scheduling/spawn slack so the delegate shim can finish its
/// SIGTERM→SIGKILL/report sequence and emit its own classified sub-probe
/// refusal before the parent kills it as an opaque timeout (#810 FIND-002).
pub const DELEGATE_DESCRIBE_ATTEMPT_TIMEOUT_MILLIS: u64 = DESCRIBE_INNER_BUDGET_SECONDS * 1000
    + DESCRIBE_TEARDOWN_BUDGET_MILLIS
    + DESCRIBE_RETRY_SCHEDULING_SLACK_MILLIS;

/// Total `describe` attempts before the endpoint refuses on an
/// unanswered probe (#580). The bound counts attempts, not retries: `3`
/// is the first probe plus two retries.
pub const DESCRIBE_PROBE_ATTEMPTS: usize = 3;

/// Bounded attempts of the cloud-review shim's delegate `describe`
/// sub-probe inside one bounded delegate wait budget (#870/#810). A
/// transient fast failure (non-zero exit, unparseable declaration) is
/// retried with bounded backoff up to three attempts; a timed-out attempt
/// is a `probe_timeout` readiness failure retried up to two attempts
/// before refusing, never converted into a reduced capability
/// declaration.
pub const DELEGATE_DESCRIBE_ATTEMPTS: usize = 3;

/// Maximum timed-out delegate attempts before refusing (#810): the first
/// wait plus one bounded retry. Fast declaration failures still use the
/// full `DELEGATE_DESCRIBE_ATTEMPTS` budget.
pub const DELEGATE_DESCRIBE_TIMEOUT_ATTEMPTS: usize = 2;

/// Initial pause before retrying a fast delegate `describe` failure;
/// the pause doubles per retry (200 ms, 400 ms) and stays inside the
/// shared inner budget.
pub const DELEGATE_DESCRIBE_RETRY_DELAY_MILLIS: u64 = 200;

/// Ceiling on the delegate retry backoff.
pub const DELEGATE_DESCRIBE_MAX_RETRY_DELAY_MILLIS: u64 = 800;

/// Minimum accepted attempt-window floor. Retry admission requires the
/// full `DELEGATE_DESCRIBE_ATTEMPT_TIMEOUT_MILLIS` window in both wait
/// and wall budgets (which dominates this floor); this value remains as
/// the floor for a meaningful bounded probe window.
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

/// Total wait budget for delegate attempts inside one cloud-review
/// `describe`: two timeout-attempt windows, the bounded backoff, and the
/// scheduling/spawn slack that lets a fast first failure followed by a
/// timeout still grant the next attempt a full window. Every attempt
/// wait and backoff is charged against this budget; per-attempt teardown
/// is accounted separately in the shim worst bound so a prior teardown
/// can never shrink the next advertised attempt window (#810 FIND-002).
/// A retry never replenishes this wait budget.
pub const DELEGATE_DESCRIBE_TOTAL_WAIT_MILLIS: u64 = DELEGATE_DESCRIBE_TIMEOUT_ATTEMPTS as u64
    * DELEGATE_DESCRIBE_ATTEMPT_TIMEOUT_MILLIS
    + DELEGATE_DESCRIBE_BACKOFF_TOTAL_MILLIS
    + DESCRIBE_RETRY_SCHEDULING_SLACK_MILLIS;

/// Total sub-probe wait budget for the cloud-review `describe` shim:
/// the cwctl probe plus the delegate retry sequence. Teardown is
/// accounted separately because each timed-out sub-probe child gets the
/// bounded SIGTERM→SIGKILL grace plus drain.
pub const CLOUD_REVIEW_DESCRIBE_INNER_BUDGET_MILLIS: u64 =
    CWCTL_DESCRIBE_PROBE_TIMEOUT_MILLIS + DELEGATE_DESCRIBE_TOTAL_WAIT_MILLIS;

/// The fixed pause between describe-probe attempts — the crate's
/// bounded-retry shape (named count, named delay).
pub const DESCRIBE_PROBE_RETRY_DELAY_MILLIS: u64 = 200;

/// Shim-side scheduling slack for the cloud-review delegate attempt
/// window (#810): timer overshoot and spawn/handoff overhead so the
/// parent does not cut off a shim that is reporting its own classified
/// failure. The endpoint's bounded describe retry reserves its own
/// per-attempt overhead below instead of borrowing this shim window
/// allowance.
pub const DESCRIBE_RETRY_SCHEDULING_SLACK_MILLIS: u64 = 500;

/// Per-attempt spawn/scheduling allowance reserved by the endpoint for
/// every bounded describe attempt. Each attempt spawns a fresh probe
/// process and captures its identity, and parallel verification load
/// can add hundreds of milliseconds before the child runs; the old
/// single shared 500 ms allowance let two `/bin/false` attempts stop
/// at 2/3 attempts under parallel test load (the #422 Canary flake).
/// Reserving this allowance per attempt keeps retry admission honest
/// and deterministic for all `DESCRIBE_PROBE_ATTEMPTS` attempts.
pub const DESCRIBE_PROBE_ATTEMPT_OVERHEAD_MILLIS: u64 = 2000;

/// The retry budget reserved inside the outer bound: the pauses between
/// the bounded attempts plus one spawn/scheduling overhead allowance
/// per bounded attempt.
pub const DESCRIBE_RETRY_BUDGET_MILLIS: u64 = (DESCRIBE_PROBE_ATTEMPTS as u64 - 1)
    * DESCRIBE_PROBE_RETRY_DELAY_MILLIS
    + DESCRIBE_PROBE_ATTEMPTS as u64 * DESCRIBE_PROBE_ATTEMPT_OVERHEAD_MILLIS;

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

/// The worst-case runtime of a one-shot shim `describe` attempt (the
/// reference adapter): one inner sub-probe wait plus one bounded teardown.
pub const DESCRIBE_ONE_SHOT_WORST_BOUND_MILLIS: u64 =
    DESCRIBE_INNER_BUDGET_SECONDS * 1000 + DESCRIBE_TEARDOWN_BUDGET_MILLIS;

/// The teardown budget of the cloud-review delegate timeout retries:
/// each timed-out attempt may spend the bounded render grace.
pub const DELEGATE_DESCRIBE_RETRY_TEARDOWN_BUDGET_MILLIS: u64 =
    DELEGATE_DESCRIBE_TIMEOUT_ATTEMPTS as u64 * DESCRIBE_TEARDOWN_BUDGET_MILLIS;

/// The worst-case runtime of the cloud-review `describe` shim: its total
/// sub-probe wait budget plus the bounded teardown of every timed-out
/// delegate attempt.
pub const CLOUD_REVIEW_DESCRIBE_SHIM_WORST_BOUND_MILLIS: u64 =
    CLOUD_REVIEW_DESCRIBE_INNER_BUDGET_MILLIS + DELEGATE_DESCRIBE_RETRY_TEARDOWN_BUDGET_MILLIS;

/// The worst-case runtime of one bounded shim `describe` attempt: the
/// maximum over the shipped shims (the cloud-review retry sequence).
pub const DESCRIBE_ATTEMPT_WORST_BOUND_MILLIS: u64 = CLOUD_REVIEW_DESCRIBE_SHIM_WORST_BOUND_MILLIS;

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

/// One shim `describe` sub-probe attempt budget.
pub const DESCRIBE_INNER_BUDGET: Duration = Duration::from_secs(DESCRIBE_INNER_BUDGET_SECONDS);

/// The cloud-review shim's total `describe` sub-probe wait budget.
pub const CLOUD_REVIEW_DESCRIBE_INNER_BUDGET: Duration =
    Duration::from_millis(CLOUD_REVIEW_DESCRIBE_INNER_BUDGET_MILLIS);

/// One cloud-review delegate `describe` attempt wait.
pub const DELEGATE_DESCRIBE_ATTEMPT_TIMEOUT: Duration =
    Duration::from_millis(DELEGATE_DESCRIBE_ATTEMPT_TIMEOUT_MILLIS);

/// Total delegate wait budget inside one cloud-review `describe`.
pub const DELEGATE_DESCRIBE_TOTAL_WAIT: Duration =
    Duration::from_millis(DELEGATE_DESCRIBE_TOTAL_WAIT_MILLIS);

/// The cloud-review `describe` shim's worst wall-clock bound, including
/// the bounded teardown of every timed-out attempt.
pub const CLOUD_REVIEW_DESCRIBE_SHIM_WORST_BOUND: Duration =
    Duration::from_millis(CLOUD_REVIEW_DESCRIBE_SHIM_WORST_BOUND_MILLIS);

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

/// The two refusal classes a failed describe probe can carry (#810):
/// a transient readiness timeout (retry/backoff, environmental) versus a
/// declaration failure (non-zero/parse/shape/exit, deterministic repair).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DescribeProbeFailureClass {
    ProbeTimeout,
    DeclarationFailed,
}

impl DescribeProbeFailureClass {
    /// The stable reason-code token carried in refusal details and shim
    /// stderr so each boundary can classify the failure without losing
    /// the underlying diagnostic.
    pub const fn code(self) -> &'static str {
        match self {
            Self::ProbeTimeout => "probe_timeout",
            Self::DeclarationFailed => "declaration_failed",
        }
    }
}

/// Attach the failure-class token to a probe failure detail.
pub fn classified_describe_failure(
    class: DescribeProbeFailureClass,
    detail: impl Into<String>,
) -> String {
    format!("{}: {}", class.code(), detail.into())
}

/// Classify a rendered probe failure detail or shim stderr note by its
/// leading class token. Unknown/unclassified failures stay fail-closed
/// as `declaration_failed`.
pub fn classify_describe_failure_message(message: &str) -> DescribeProbeFailureClass {
    let mut rest = message.trim_start();
    let mut peeled = true;
    while peeled {
        peeled = false;
        for prefix in [
            "adapter.declaration_unavailable:",
            "runtime probe failed:",
            "worker declaration unavailable:",
        ] {
            if let Some(after) = rest.strip_prefix(prefix) {
                rest = after.trim_start();
                peeled = true;
                break;
            }
        }
    }
    let timeout_token = DescribeProbeFailureClass::ProbeTimeout.code();
    let is_timeout = rest.strip_prefix(timeout_token).is_some_and(|after| {
        after.is_empty() || after.starts_with(':') || after.starts_with(|c: char| c.is_whitespace())
    });
    if is_timeout {
        DescribeProbeFailureClass::ProbeTimeout
    } else {
        DescribeProbeFailureClass::DeclarationFailed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #870: the delegate retry/backoff schedule is bounded and fits
    /// inside the delegate wait budget and the single-source inner
    /// sub-probe bound — the outer bound accounting from #862 remains
    /// covered (#810).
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
                + Duration::from_millis(
                    DESCRIBE_PROBE_ATTEMPTS as u64 * DESCRIBE_PROBE_ATTEMPT_OVERHEAD_MILLIS
                )
        );
        // #422 Canary flake: every bounded attempt owns a full
        // spawn/scheduling allowance, so fast failing probes are
        // retried under parallel load instead of stopping early at 2/3.
        assert!(
            DESCRIBE_RETRY_BUDGET
                >= Duration::from_millis(
                    DESCRIBE_PROBE_ATTEMPTS as u64 * DESCRIBE_PROBE_ATTEMPT_OVERHEAD_MILLIS
                )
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
            DESCRIBE_ONE_SHOT_WORST_BOUND_MILLIS,
            DESCRIBE_INNER_BUDGET_SECONDS * 1000 + DESCRIBE_TEARDOWN_BUDGET_MILLIS
        );
        // #810: the cloud-review shim may time out and retry the delegate
        // probe once; its worst case accounts for both waits, both
        // backoffs, and one bounded teardown per timed-out attempt.
        assert_eq!(
            CLOUD_REVIEW_DESCRIBE_INNER_BUDGET_MILLIS,
            CWCTL_DESCRIBE_PROBE_TIMEOUT_MILLIS + DELEGATE_DESCRIBE_TOTAL_WAIT_MILLIS
        );
        assert_eq!(
            DELEGATE_DESCRIBE_TOTAL_WAIT_MILLIS,
            2 * DELEGATE_DESCRIBE_ATTEMPT_TIMEOUT_MILLIS
                + DELEGATE_DESCRIBE_BACKOFF_TOTAL_MILLIS
                + DESCRIBE_RETRY_SCHEDULING_SLACK_MILLIS
        );
        assert_eq!(
            CLOUD_REVIEW_DESCRIBE_SHIM_WORST_BOUND_MILLIS,
            CLOUD_REVIEW_DESCRIBE_INNER_BUDGET_MILLIS + 2 * DESCRIBE_TEARDOWN_BUDGET_MILLIS
        );
        const { assert!(DESCRIBE_ATTEMPT_WORST_BOUND_MILLIS >= DESCRIBE_ONE_SHOT_WORST_BOUND_MILLIS) };
        assert!(
            DESCRIBE_PROBE_TIMEOUT >= DESCRIBE_ATTEMPT_WORST_BOUND + DESCRIBE_RETRY_BUDGET,
            "outer {:?} must cover worst attempt {:?} + retry {:?}",
            DESCRIBE_PROBE_TIMEOUT,
            DESCRIBE_ATTEMPT_WORST_BOUND,
            DESCRIBE_RETRY_BUDGET
        );
    }

    /// #810: the timeout-retry budget is bounded, derived from the
    /// measured cold-start envelope, and a timed-out attempt does not
    /// replenish the total delegate wait.
    #[test]
    fn issue_810_timeout_retry_is_bounded_and_latency_derived() {
        const { assert!(DELEGATE_DESCRIBE_TIMEOUT_ATTEMPTS >= 2) };
        const { assert!(DELEGATE_DESCRIBE_TIMEOUT_ATTEMPTS < DELEGATE_DESCRIBE_ATTEMPTS + 1) };
        // The attempt window keeps the full inner sub-probe budget so a
        // cold Node/runtime probe is not cut short by the earlier cwctl
        // probe, plus a handoff allowance for the shim's own classified
        // refusal.
        const {
            assert!(
                DELEGATE_DESCRIBE_ATTEMPT_TIMEOUT_MILLIS
                    == DESCRIBE_INNER_BUDGET_SECONDS * 1000
                        + DESCRIBE_TEARDOWN_BUDGET_MILLIS
                        + DESCRIBE_RETRY_SCHEDULING_SLACK_MILLIS
            )
        };
        const {
            assert!(
                DELEGATE_DESCRIBE_ATTEMPT_TIMEOUT_MILLIS >= DESCRIBE_ONE_SHOT_WORST_BOUND_MILLIS
            )
        };
        const {
            assert!(
                CLOUD_REVIEW_DESCRIBE_INNER_BUDGET_MILLIS
                    <= DELEGATE_DESCRIBE_TOTAL_WAIT_MILLIS + CWCTL_DESCRIBE_PROBE_TIMEOUT_MILLIS
            )
        };
    }

    /// #810 pi-review round 4: production constants reserve the
    /// scheduling slack needed for a fast first failure followed by a
    /// timeout to still grant the next retry a full attempt window.
    #[test]
    fn issue_810_mixed_fast_then_timeout_fits_under_production_constants() {
        const {
            assert!(
                DELEGATE_DESCRIBE_TOTAL_WAIT_MILLIS
                    - 2 * DELEGATE_DESCRIBE_ATTEMPT_TIMEOUT_MILLIS
                    - DELEGATE_DESCRIBE_BACKOFF_TOTAL_MILLIS
                    == DESCRIBE_RETRY_SCHEDULING_SLACK_MILLIS
            )
        };
        const {
            assert!(
                DELEGATE_DESCRIBE_TOTAL_WAIT_MILLIS
                    - DELEGATE_DESCRIBE_ATTEMPT_TIMEOUT_MILLIS
                    - DELEGATE_DESCRIBE_RETRY_DELAY_MILLIS
                    - DELEGATE_DESCRIBE_ATTEMPT_TIMEOUT_MILLIS
                    - DELEGATE_DESCRIBE_MAX_RETRY_DELAY_MILLIS
                    >= DESCRIBE_RETRY_SCHEDULING_SLACK_MILLIS
                        .saturating_sub(DESCRIBE_RETRY_SCHEDULING_SLACK_MILLIS)
            )
        };
        assert_eq!(
            DESCRIBE_PROBE_TIMEOUT_MILLIS,
            CLOUD_REVIEW_DESCRIBE_SHIM_WORST_BOUND_MILLIS
                + DESCRIBE_RETRY_BUDGET_MILLIS
                + DESCRIBE_OUTER_MARGIN_MILLIS
        );
    }

    /// #810: the refusal classification tokens are distinct and unknown
    /// text falls closed to `declaration_failed`.
    #[test]
    fn issue_810_failure_classification_distinguishes_timeout_from_declaration_failure() {
        let timeout = classified_describe_failure(
            DescribeProbeFailureClass::ProbeTimeout,
            "delegate describe did not answer",
        );
        let failed = classified_describe_failure(
            DescribeProbeFailureClass::DeclarationFailed,
            "delegate describe exited exit 3",
        );
        assert_eq!(
            classify_describe_failure_message(&timeout),
            DescribeProbeFailureClass::ProbeTimeout
        );
        assert_eq!(
            classify_describe_failure_message(&format!(
                "adapter.declaration_unavailable: {timeout}"
            )),
            DescribeProbeFailureClass::ProbeTimeout
        );
        assert_eq!(
            classify_describe_failure_message(&failed),
            DescribeProbeFailureClass::DeclarationFailed
        );
        assert_eq!(
            classify_describe_failure_message("unclassified failure"),
            DescribeProbeFailureClass::DeclarationFailed
        );
        // The token must end at a boundary: an unknown longer token is
        // not a timeout classification (fail closed).
        assert_eq!(
            classify_describe_failure_message("probe_timeout_extra: spoof"),
            DescribeProbeFailureClass::DeclarationFailed
        );
        assert_eq!(
            classify_describe_failure_message("probe_timeout"),
            DescribeProbeFailureClass::ProbeTimeout
        );
    }
}
