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
  shim gives each delegate attempt a window derived from the 10 s inner
  sub-probe budget plus 1 s handoff; all waits and backoff are capped by
  one total delegate wait budget (`DELEGATE_DESCRIBE_TOTAL_WAIT`), and
  timeout attempts stop after two. The endpoint's outer bound is sized
  from the single-source constants to cover the cloud-review retry
  sequence (cwctl wait + two delegate waits + backoff + one bounded
  teardown per timed-out attempt) plus the existing endpoint retry
  budget and spawn margin. Pinned by the `describe_budget` accounting
  tests and the six-parallel positive/negative load regressions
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

## Findings

None. No new mount destination, env passthrough name, `out/` whitelist
member, frame format, or Worker-visible/credential-adjacent file path
is introduced.
