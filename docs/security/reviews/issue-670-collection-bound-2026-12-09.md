# Per-change security review — issue #670 (remote collection bound and settlement)

- **Reviewed head**: `4ea3451278539949408964ce6ff2086ccf5df414`
  (branch `issue-670-agent`) — the record-updating commit itself
  touches only this file. An earlier pass covered `37b979ff`, with
  the sealed-verify-limits follow-up reviewed at `1e309615`.
- **Reviewer**: per-change review pass, 2026-12-09, against
  `docs/security/audit-checklist.md` and the `AGENTS.md` invariants,
  restricted to the surfaces the diff touches.
- **Scope**: per-endpoint transfer limits as operator configuration —
  `crates/workloop-config/src/lib.rs:549`
  (`placement.endpoint.limits`,
  `PlacementEndpointLimitsSection`, resolution at
  `Installation::placement_endpoint`,
  `crates/workloop-config/src/lib.rs:1339`), the sealed path
  `BoundEndpoint.limits` (`crates/workloop-core/src/placement.rs:90`)
  → `PlacementBinding` → `ExecutorBindingFields.limits`
  (`crates/workloop-core/src/executor.rs:1925`) /
  `launch_config_digest`, dispatch consumption in
  `crates/workloop-exec/src/supervisor.rs` and
  `crates/workloop-cli/src/main.rs:2447` (`RemoteVerifyDrive`), the
  verify run's own sealed limits (`RunDetail`,
  `crates/workloop-exec/src/remote_verify.rs:151`, read back through
  `sealed_limits` at `:209` by every in-flight consumption point in
  the same file), the endpoint prepare capacity check and over-bound
  tombstone in `crates/workloop-executor/src/runner.rs:438`
  (`Runner::stage`) and `:2479` (`refuse_collection_over_bound`), the
  `Invalid{limit_exceeded}` → `fail_terminal` settlement in
  `crates/workloop-core/src/work.rs:8430` (`terminal_report_outcome`),
  `:7452` (`invariant_lane_gate`), `:8834` (`assess_completion`) and
  `:9342` (`assess_review_arm_discharge`), and normative text in
  `docs/executor-transport-contract.md` §8 and
  `docs/installation-config.md`.
- **Required tier**: `docs/security/review-policy.md` "Review
  required" — `runner.rs` (staging and lifecycle) and contract §8 /
  `installation-config.md` (normative security text) are named
  surfaces, and the diff changes how worker-visible capacity is
  admitted and how its refusal settles.
- **Verdict**: **approved-with-findings** — findings resolved
  in-change with regression coverage; residual risks are named
  below with their bounds.

## Invariants checked at the settling code

- **Configured limits are trusted input, fail-closed at the
  boundary.** `placement.endpoint.limits` fields are optional and
  each present-but-zero value refuses at
  `Installation::placement_endpoint` naming the field
  (`crates/workloop-config/src/lib.rs:1404-1436`); unknown keys
  refuse under the section's `deny_unknown_fields`
  (`crates/workloop-config/src/lib.rs:548`), and an absent table
  resolves the documented `ExecutorLimits` defaults
  (`crates/workloop-core/src/executor.rs:1884`) — an existing
  installation's bound never changes implicitly (regression coverage
  in `crates/workloop-config/tests/placement_contract.rs`).
- **One sealed limits path, replay-stable.** The resolved limits
  travel `BoundEndpoint` (`crates/workloop-core/src/placement.rs:90`)
  → `PlacementBinding` and are sealed into
  `ExecutorBindingFields.limits`
  (`crates/workloop-core/src/executor.rs:1925`) and
  `launch_config_digest` at request mint; dispatch and collect
  re-derive them from the durable request's own placement, never
  from live config (`crates/workloop-exec/src/remote_driver.rs:698`,
  `:2161`), and the verify drive resolves the same descriptor. A
  bound change therefore applies only to requests minted after it —
  a formal `retry` re-resolves and mints a new binding
  (`crates/workloop-exec/tests/placement_dispatch.rs::a_retry_after_a_bound_change_seals_the_new_endpoint_limits`).
  Pre-change `BoundEndpoint` records deserialize under the defaults
  (`#[serde(default)]`, `placement.rs:90`), so retained bindings
  replay under their sealed values. Remote verification holds the
  same retained-binding rule on its own record: `RunDetail.limits`
  (`crates/workloop-exec/src/remote_verify.rs:197`) seals the minted
  `ExecutorLimits` at `mint_run` (`remote_verify.rs:639`) — the only
  live-config read — and every in-flight consumption point reads the
  sealed value via `sealed_limits` (`remote_verify.rs:209`): the
  bound-phase rebuild (`fields_for` `:908` / `build_material` `:700`,
  launch config and its digest, checked at `drive_run` `:1158`),
  inline and chunked prepare (same rebuild, `drive_run` `:1126`),
  the chunked collect `TransferBound` (`drive_collect_pull` `:1915`),
  and the materialized body's byte/item checks
  (`verified_collect_bodies` `:2172`). The rebuilt launch config's
  digest is checked against the sealed `launch_config_digest` at
  resume (`remote_verify.rs:1158`), so a seal that cannot re-derive
  it marks the run `lost` rather than driving under a repaired or
  default-fallback value; a pre-#670 record (no `limits` member)
  resolves the fixed `ExecutorLimits::default()` the old code read
  off the drive, keeping existing sealed digests consistent
  (regression coverage — all FAIL-before / PASS-after verified:
  `a_verify_run_resumes_under_its_sealed_limits_after_a_bound_change`,
  `a_verify_run_pulls_its_evidence_under_the_sealed_bound_when_live_config_shrinks`,
  `a_faulted_chunked_prepare_resumes_under_the_sealed_limits`,
  `a_legacy_run_record_resumes_under_the_fixed_default_limits`,
  `a_run_with_a_corrupt_limits_seal_fails_closed` in
  `crates/workloop-exec/tests/remote_verify_driver.rs`).
- **Bounds hold before allocation.** The prepare capacity check
  runs at the earliest boundary where the input is final —
  `Runner::stage` (`crates/workloop-executor/src/runner.rs:438`)
  after `stage_and_commit`, before the request record or any spawn —
  and computes
  `staged_input.saturating_add(max_output) > max_state_bytes`, so
  arithmetic overflow cannot invert the comparison. Output reads
  stay `symlink_metadata`-gated before allocation and capped reads
  (`read_bounded_file`), and the chunked pull streams bounded
  slices — the configured `max_output_bytes` is a per-request
  envelope, never an unbounded allocation.
- **Identity before effect on the verdict.** The over-bound
  tombstone commits (`write_atomic`) *before* `out/` reclaim in
  `refuse_collection_over_bound`
  (`crates/workloop-executor/src/runner.rs:2479`); if the write
  fails the gather returns `Err` without reclaiming, so the next
  collect re-derives the verdict instead of reading a stripped tree
  as `collection_incomplete`. The tombstone names request and
  Invocation ids, the over-bound member, measured bytes against the
  applied bound, and the produced/base commits under `claimed_*`
  naming — worker-claimed identity is never presented as verified
  artifact identity.
- **Worker-produced content stays untrusted.** The tombstone is
  written by the endpoint over already-gathered metadata; the
  `claimed_produced_commit`/`claimed_base_commit` fields carry the
  worker manifest's own claims, used for diagnosis only — no
  control flow trusts them, and no body bytes are retained beyond
  the reclaimed `out/`.
- **A durable permanent refusal settles terminal without shortcut.**
  `Invalid{limit_exceeded}` goes through the existing
  `fail_terminal` path — `defer_terminal_while_outstanding`, slot
  and reservation release, and terminal precedence are unchanged;
  an already-terminal Execution structurally ignores the late
  verdict (settlement paths gate on `ExecutionState::Waiting`), so
  a late refusal never rewrites a recorded outcome
  (`crates/workloop-exec/tests/remote_producing_driver.rs::a_terminal_execution_keeps_its_outcome_past_a_late_limit_exceeded`).
  Only the `limit_exceeded`-only Invalid is terminal
  (`crates/workloop-core/src/work.rs:8462-8471`): mixed-reason
  Invalids, transient `incomplete`, and the inline-bound refusals
  the chunked pull rescues are untouched.
- **No secret material, no new Worker-visible surface.** The
  limits are byte counts and a timeout; the tombstone carries ids
  and byte counts only. The prepare check adds no new file read —
  it reuses the staging walk's own byte count.

## Findings and dispositions

| Finding | Disposition | Settling code |
| --- | --- | --- |
| `max_output_bytes` hardcoded at 16 MiB on both drive paths — real producing runs (~20 MiB) permanently refuse, and `RepairPause` parks the Execution until the runtime deadline because no repair can ever admit the collection | Resolved in-change — limits resolve per endpoint from config and seal per request; the durable `Invalid{limit_exceeded}` settles `failed(collection_limit_exceeded)` through `fail_terminal` in the producing, invariant-check, and review lanes | `crates/workloop-config/src/lib.rs:1339`, `crates/workloop-core/src/work.rs:8430` (`terminal_report_outcome`), `:7452` (`invariant_lane_gate`), `:8500`/`:8525` (review arms) |
| Silent clamp at gather: `min(max_output, max_state - staged)` meant a declared bound was quietly tightened at collect | Resolved in-change — the same check moved to the prepare boundary as an explicit `limit_exceeded` refusal on both inline and chunked prepare; the clamp can no longer fire on an admitted request | `crates/workloop-executor/src/runner.rs:438` (`Runner::stage`) |
| Over-bound reclaim dropped all diagnostic identity — operator could not tell which member blew which bound, and the produced-commit claim was lost | Resolved in-change — tombstone carries request/invocation ids, member, measured vs applied bound, and `claimed_*` commits | `crates/workloop-executor/src/runner.rs:2479` (`refuse_collection_over_bound`) |
| Config docs did not name the memory amplification posture for large configured bounds | Resolved in-change — `installation-config.md` states the bounds are the per-request memory envelope, size-checked before allocation, streamed in bounded chunks | `docs/installation-config.md:138` |
| The verify drive read `remote.limits` (live config) at every consumption point — a bound change could move an in-flight run's digests, refuse a collect the minted binding admitted, or silently rebind a corrupted seal (verdict `b0189d08d8f2` F1, `2ae0c18e5fa6`) | Resolved in-change — `RunDetail.limits` seals the minted `ExecutorLimits`; live config is read only at run mint; resume re-derives and re-checks the sealed launch-config digest; corrupt seals mark the run `lost` (fail-closed), and legacy records resolve the documented fixed defaults | `crates/workloop-exec/src/remote_verify.rs:209` (`sealed_limits`), `:639` (`mint_run`), `:700` (`build_material`), `:1126`/`:1158` (`drive_run`), `:1915` (`drive_collect_pull`), `:2172` (`verified_collect_bodies`) |

## Residual risk

- **The prepare check is a per-request admission bound, not a disk
  reservation**: concurrent requests can still overrun real disk —
  declared explicitly in contract §8 and unchanged from the
  pre-existing `max_state_bytes` posture.
- **An absurdly large configured bound is admitted deliberately**:
  the values are operator configuration; the endpoint storage bound
  still refuses impossible capacity at prepare, and no read
  allocates beyond the sealed value.
- **A `waiting`-gated settle means a sealed refusal on a
  non-`Waiting` lane state is skipped**: same precondition the
  pre-change `RepairPause` arm had — the verdict stays durable and
  a late re-drive reads it, never a rewrite of terminal state.
