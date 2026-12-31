# Per-change security review — issue #810 (describe probe timeout classification and bounded retry)

- **Scope**: `crates/workloop-core/src/describe_budget.rs`,
  `crates/workloop-exec/src/adapter.rs`,
  `crates/taisan-worker-cloud-review/src/main.rs`,
  `crates/taisan-worker-claude/src/main.rs`,
  `docs/worker-protocol.md` (normative describe wording),
  `docs/cloud-review-shim.md`, `docs/reference-adapters.md`,
  `docs/remote-executor-quickstart.md`.
- **Trigger**: `docs/worker-protocol.md` is a normative security-text
  surface; the change also alters bounded-probe accounting and the
  diagnostic path from the shims into durable `launch_refused` records.
- **Verdict**: Approve. No claimed invariant weakens; the probe remains
  fail-closed and no synthetic/reduced declaration is ever compared or
  dispatched on.

## Claims checked at the settling code

- **Fail-closed declaration stays absolute.** Every probe failure —
  timeout, non-zero exit, spawn failure, invalid JSON, invalid/empty
  adapter identity — still returns `Err` and is mapped to
  `adapter.declaration_unavailable`; no retry path fabricates a
  declaration, and timed-out delegate probes are retried only as fresh
  probes. If a retry observes a changed capability, the fresh surface
  is returned verbatim and `select_adapter` still refuses the drift as
  `capability.digest_mismatch` (`adapter.rs`, pinned by
  `issue_810_timeout_retry_capability_change_still_fails_binding_check`).
- **Transient vs deterministic classification is diagnostic, not a
  bypass.** `probe_timeout` vs `declaration_failed` is carried by a
  leading token through shim stderr and refusal details
  (`describe_budget.rs::classify_describe_failure_message`). Shim stderr
  is untrusted worker output; an adversarial token can at most select
  the shorter bounded timeout-attempt count (2) rather than the fast
  attempt count (3), never bypass the fail-closed refusal, the binding
  check, or a bound.
- **Retry bounds are finite and not replenished.** The cloud-review
  shim gives each delegate attempt a 14 s window: the 10 s inner
  sub-probe budget plus the 3.5 s bounded post-deadline teardown budget
  and 0.5 s spawn/scheduling slack, so a timed-out delegate shim can
  report its own classified `probe_timeout` before the parent kills it
  as an opaque timeout. All attempt waits and backoff are charged
  against one total delegate wait budget (`DELEGATE_DESCRIBE_TOTAL_WAIT`);
  per-attempt teardown wall clock is accounted separately and never
  shrinks the next attempt's window. The total wait budget includes
  0.5 s scheduling slack (29.1 s total), so a fast failure followed by a
  timeout still fits a full 14 s window for the next retry. Every retry
  starts only when both remaining wait and wall budgets can grant a full
  14 s attempt window. Timeout attempts stop after two. The endpoint's
  outer bound is 42.0 s: cwctl 3 s + 29.1 s delegate wait + two 3.5 s
  parent teardowns (39.1 s shim worst) + 0.9 s endpoint retry budget +
  2 s margin.
  The cwctl sub-probe has its own dedicated 3 s wait (production healthy
  cwctl measured ~0.19 s under six-slot load) so a slow cwctl cannot
  consume the delegate attempt window; its failure returns before the
  delegate is probed. Pinned by the `describe_budget` accounting tests,
  the cwctl-bound regression
  (`issue_810_cwctl_probe_is_bounded_at_three_seconds`), the
  teardown-window regression
  (`issue_810_teardown_does_not_shrink_the_second_timeout_attempt_window`),
  the full-window retry-gate regression
  (`issue_810_retry_does_not_start_with_less_than_full_attempt_window`),
  and the six-parallel positive/negative load regressions
  (`issue_810_six_parallel_timeout_retries_and_wedges_stay_bounded`).
- **Wedged adapters stay bounded and fail closed.** A wedged delegate
  is killed with its process group on the attempt deadline and refuses
  after the bounded attempts; a wedged describe process remains bounded
  by the endpoint outer deadline. No bound was raised without a retry
  and classification design; the attempt window follows the production
  cold-start envelope (~9.81 s timeout at 6-slot load; healthy cwctl
  ~0.19 s).
- **No credential or unbounded worker output is exposed.** The change
  adds no mount, env passthrough, state file, or file read/write path;
  probe stderr is still bounded and single-line rendered by
  `describe_exit_detail`, and the child stderr classification reads only
  the already-bounded `stderr_tail` buffer without echoing it into the
  new refusal detail.
- **No declaration cache.** Binary-identity-bound declaration reuse was
  considered and rejected: file identity cannot prove a delegate's
  loaded scripts/modules/config still declare the same surface, so
  stale reuse could mask genuine capability drift and weaken the fresh
  probe invariant (#870). Every describe remains a fresh probe, with
  bounded retry for transient timeouts.

## Shadow-verdict findings and dispositions

- **FIND-001 — cwctl spawn/wait failure lacked the class token.**
  Resolved: `probe_cwctl_version` maps the procutil spawn/wait error
  through `classified_describe_failure(DeclarationFailed, ...)` so the
  emitted refusal carries `declaration_failed` on every refusal path,
  pinned by `issue_810_cwctl_spawn_failure_carries_declaration_failed_class`.
- **FIND-002 — 1 s handoff vs 3.5 s teardown and wait-budget shrink.**
  Resolved: the attempt window includes the inner budget, bounded
  teardown, and spawn/scheduling slack (14 s), the delegate wait budget
  charges only attempt waits and
  backoff (teardown is accounted separately in the outer bound), and
  `build_declaration` uses the shim worst wall bound. Pinned by the
  `describe_budget` block assertions and
  `issue_810_teardown_does_not_shrink_the_second_timeout_attempt_window`.
- **FIND-003 — docs claimed two backoffs for timeout retries.**
  Resolved: docs state the per-attempt doubling schedule (200 ms then
  400 ms across up to three total attempts; timeout attempts capped at
  two), explicitly naming that a fast failure followed by a timeout
  uses the next 400 ms slot, while a first-attempt timeout retries after
  200 ms.

## Pi manifest-review findings and dispositions

- **Pi FIND-001 — cwctl dedicated 3 s bound and manifest omission.**
  Resolved: dedicated 3 s bound documented and pinned by
  `issue_810_cwctl_probe_is_bounded_at_three_seconds`; manifest now
  records the behavior change and the `cwctl-bound-reduction` risk.
- **Pi FIND-002 — reference shim classification test coverage and
  manifest omission.** Resolved: `probe_runtime_version_within` lets
  the reference shim test cover spawn, non-zero, empty, and timeout
  classification paths (`issue_810_reference_shim_probe_failure_carries_class_token`);
  manifest records the stderr prefix and endpoint parse-prefix behavior
  changes.
- **Pi FIND-003 — retry gate could start a third attempt with a
  shrunken window after timeout + slow non-timeout failure.** Resolved:
  after any timeout attempt the retry gate requires the full attempt
  window in both wait and wall budgets; pinned by
  `issue_810_retry_does_not_start_with_less_than_full_attempt_window`.
- **Pi FIND-004 — manifest wording "retry at most twice" ambiguous.**
  Resolved: manifest now states at most two timeout attempts (initial
  plus one retry) with one 200 ms backoff.
- **Pi context requests.** `procutil` spawn/parse wall time is covered
  by the added 0.5 s attempt slack; `cmd_describe` emits
  `adapter.declaration_unavailable: <class>: ...`; the reference
  shim's full `probe_runtime_version_within` paths are classified and
  tested; the cwctl 3 s headroom derives from the recorded production
  attempt (`9.810234244 s` remaining out of the 10 s shared budget =
  ~0.19 s cwctl).

## Pi manifest-review round 2 findings and dispositions

- **Pi round-2 FIND-001 — outer-bound inflation not listed as a manifest
  risk and behavior wording omitted cwctl/backoff terms.** Resolved:
  manifest now records `describe-outer-bound-inflation` and the exact
  42.0 s composition (cwctl 3 s + two 14 s delegate waits + 0.6 s
  backoff + two 3.5 s parent teardowns + 0.9 s endpoint retry budget +
  2 s margin). Upstream bounds were checked in-tree: the loop default
  `tick_deadline_seconds` is 120 s (`crates/workloop-config/src/lib.rs`)
  and the executor default `operation_timeout_ms` is 120,000 ms
  (`crates/workloop-core/src/executor.rs`), both above 42.0 s.
- **Pi round-2 FIND-002 — classifier prefix matching accepted longer
  unknown tokens like `probe_timeout_extra`.** Resolved:
  `classify_describe_failure_message` now requires a token boundary
  (end, `:`, or whitespace); pinned in
  `issue_810_failure_classification_distinguishes_timeout_from_declaration_failure`.
- **Pi round-2 FIND-003 — delegate retry comments still described the
  removed shared inner budget.** Resolved: comments now describe
  `DELEGATE_DESCRIBE_TOTAL_WAIT` and the full-window gate after any
  timeout attempt.

## Shadow-verdict round 2 finding and dispositions

- **Shadow round-2 FIND — mixed-attempt exhaustion refusal showed a
  hard-coded `n/3` denominator even when the timeout-attempt cap (2)
  stopped the loop early.** Resolved: `delegate_attempts_exhausted` now
  takes the bound that actually stopped the sequence — when the
  timeout-attempt cap ended the loop before the total attempt cap, the
  refusal reports the attempts spent against that stopping bound
  (`n/n`, e.g. `2/2`; never a denominator smaller than the numerator
  even for a policy with more total attempts than the timeout cap
  allows), budget-gate stops keep the nominal total attempt cap in
  force for the probe policy (`policy.attempts`, not a global constant,
  e.g. `2/3`). The aggregate
  class rule (all-timeout `probe_timeout`, mixed `declaration_failed`)
  is unchanged. Pinned by
  `issue_810_mixed_attempt_exhaustion_reports_reached_attempt_bound`
  (self-reported classified timeout followed by a timed-out attempt,
  stopped at the timeout cap) and by the budget-stop assertion in
  `issue_810_retry_does_not_start_with_less_than_full_attempt_window`.
- **Prior round-1 FIND-001 (cwctl spawn/wait classification) remains
  fixed at this head:** the `run_with_env_deadline` error is mapped
  through `classified_describe_failure(DeclarationFailed, ...)` and
  pinned by
  `issue_810_cwctl_spawn_failure_carries_declaration_failed_class`.
- **Test-fixture portability (no production effect).** Cloud-review
  tests that assert the cwctl probe version previously used host
  `/bin/echo --version`; GNU echo prints `--version` while uutils
  coreutils echo prints its own identity, failing on Ubuntu CI.
  Healthy cwctl fixtures now use the deterministic
  `fake_cwctl(tmp)` script printing `cwctl-test 1.2.3`
  (INV-007).

## Pi manifest-review round 3 findings and dispositions

- **Pi round-3 FIND-001 — mixed fast-then-timeout retry can use the
  next backoff slot (400 ms).** Resolved: docs/security/manifest now
  state the doubling schedule (200 ms then 400 ms across up to three
  total attempts; timeout attempts capped at two) and explicitly name
  the mixed path; pinned by
  `issue_810_mixed_fast_then_timeout_retry_follows_backoff_schedule`.
- **Pi round-3 FIND-002 — endpoint refusal classification behavior
  changes were only partially listed in the manifest.** Resolved:
  manifest records endpoint non-zero/Bounded/spawn refused/unknown
  classification prefixes, stderr timeout-token propagation across the
  process boundary, and aggregate exhaustion classification (all-timeout
  -> `probe_timeout`, mixed -> `declaration_failed`); pinned by
  `issue_810_mixed_attempt_exhaustion_is_declaration_failed`.
- **Pi round-3 context checks.** All in-tree describe probe callers use
  the shared outer bound (`workloop-exec` supervisor/runner, executor
  runner, CLI prebind); upstream default bounds are 120 s tick deadline
  and 120,000 ms executor operation timeout, both exceed 42.0 s.
  `procutil`'s timeout/teardown shape is unchanged and its bounded
  SIGTERM→SIGKILL/drain path is what `DESCRIBE_TEARDOWN_BUDGET_MILLIS`
  models.

No new mount destination, env passthrough name, `out/` whitelist
member, frame format, or Worker-visible/credential-adjacent file path
is introduced.
