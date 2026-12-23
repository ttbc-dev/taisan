# Per-change security review — issue #864 (writerless stopping Execution settle)

- **Reviewed head**: `d32893d25ad3ba05af550947e023b344a18f335a` — the
  branch commit containing all reviewed code and regression tests,
  including the terminal `ClearDeferral` fix. The follow-up commit
  carrying this record-form correction changes only this record file.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, restricted to the diff surfaces.
- **Scope**: `crates/workloop-core/src/work.rs` (`settle_writerless_stop`,
  `settle_writerless_stop_in_tx`, `sweep_one` Stopping arm, and the
  terminal `ClearDeferral` in `settle_after_writer_gone`),
  `crates/workloop-exec/src/supervisor.rs` (`drive_stops_scoped` empty
  request/Invocation branch), and the added contract tests in
  `crates/workloop-exec/tests/supervisor_contract.rs` and
  `crates/workloop-store/tests/contract_commands.rs`.
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `crates/workloop-exec/src/supervisor.rs`, a named trust-boundary
  surface. `crates/workloop-core/src/work.rs` is the settling state
  machine.
- **Verdict**: **pass** — no security invariant is weakened, and every
  shadow-review finding on the diff is resolved in-change (record-form
  and citation corrections are this final record-only commit).

## What the change does

A `stopping` Execution with no request row and no Invocation row never
had a writer to signal or inspect, so the stop driver and the timed sweep
now settle it under its recorded desired action through the existing
`settle_after_writer_gone` seam. The empty writer set is the stop proof;
blocking outbox/publication/signal obligations still defer the terminal
commit. A terminal settle now also clears any stale deferral row.

## Invariants checked at the settling code

- **Fail-closed writer proof is preserved.** `settle_writerless_stop_in_tx`
  (`work.rs:9433-9448`) rejects any Execution not in `stopping`
  (`work.rs:9439-9441`), then reads `invocations_for_execution` and
  `requests_for_execution` in the same transaction
  (`work.rs:9442-9446`); it only calls `settle_after_writer_gone` when
  both are empty (`work.rs:9447`). A pending request or any Invocation
  row takes the existing supervisor/sweep paths unchanged.
- **The new path does not weaken the writer-stop proof for existing
  shapes.** `drive_stops_scoped` only reaches the new branch after the
  unresolved-writer, remote-bound, pending-request and remote-live checks
  pass, and only when `settle_report` is `None`; the helper re-checks both
  empty sets inside its own transaction anyway
  (`supervisor.rs:6683-6713`). The sweep's `Stopping` arm calls the same
  in-transaction helper, so it cannot settle a request- or
  Invocation-bearing row (`work.rs:14845-14860`).
- **Outbox/signal obligations still block terminal settlement.**
  `settle_after_writer_gone` keeps its `Cancel`/`Fail` guard on
  `settlement_blocking_actions`, `settle_blocking_publications` and
  `settle_blocking_signals` before any effect is applied
  (`work.rs:9277-9298`); the new path does not bypass or duplicate that
  check.
- **Resource release uses the existing audited seam.** Terminal settles
  still emit `UpdateExecution`, `ReleaseSlot`, `DeleteReservations`,
  `ReleaseIssueClaims`, `retire_pending_intents` and `settle_wait` through
  the same function (`work.rs:9360-9401`); no new effect, row, file
  read/write or external call is introduced.
- **Level-triggered and idempotent.** A settled Execution is terminal and
  absent from `nonterminal_executions`, so the following pass is a no-op;
  a failed terminal settle is counted once in
  `SweepReport.terminal_failures` (`work.rs:14852-14858`). Tests
  `writerless_stopping_execution_settles_on_drive_stops_864`,
  `writerless_stopping_execution_settles_on_sweep_864`,
  `writerless_stopping_with_pending_request_is_not_settled_864`,
  `writerless_stopping_settles_defer_on_blocking_outbox_864` and
  `stopping_with_unresolved_writer_is_not_settled_by_sweep_864` pin the
  behavior.
- **A terminal settle leaves no stale deferral.**
  `settle_after_writer_gone` emits `ClearDeferral` on its terminal branch
  (`work.rs:9376-9382`); paused outcomes stay nonterminal and keep their
  existing deferral treatment. `fail_terminal` and the completion path
  already cleared deferrals, so a Failed/Cancelled Execution settled
  through any path is no longer surfaced as deferred by the capacity
  Query. Pinned by
  `writerless_terminal_settle_clears_stale_deferral_864`.
- **No credential, launch, containment, egress or untrusted-input surface
  changes.** The diff adds no process spawn, mount, environment, frame,
  credential or worker-output read; stop-proof process inspection and
  signalling logic is unchanged.

## Findings and dispositions

- **Shadow-review finding (docs) — missing per-change security review
  record for the trust-boundary `supervisor.rs` diff. Resolved** — this
  record is added in the branch.
- **Shadow-review finding (style) — PR title/description not in English,
  violating AGENTS.md. Resolved** — PR title and body rewritten in English.
- **Shadow-review verdict `d52959ee73cc` (data) — the new writerless
  terminal settle reused `settle_after_writer_gone`, which never emitted
  `ClearDeferral`, so a terminal Failed/Cancelled Execution could retain a
  stale deferral surfaced by the capacity Query. Resolved** —
  `settle_after_writer_gone` now clears the deferral on its terminal
  branch (`work.rs:9376-9382`), with regression test
  `writerless_terminal_settle_clears_stale_deferral_864`; the other
  terminal settle seams (`fail_terminal`, completion) already cleared it.
- **Shadow-review verdict `259a5c3483f9` (docs) — the record pinned an
  earlier head while describing a later code fix and carried no explicit
  Verdict element. Resolved** — the pin is now `d32893d2`, containing all
  reviewed code and tests, with an explicit Verdict line; this correction
  commit changes only this record file.
- **Shadow-review verdict `259a5c3483f9` (docs) — the record cited
  `work.rs:9427` as `settle_writerless_stop_in_tx` and truncated the sweep
  arm citation before its terminal-outcome return. Resolved** — citations
  now point at `work.rs:9433-9448` (guards `9439-9446`, settle call
  `9447`) and the full Stopping arm `work.rs:14845-14860` (terminal
  outcome return `14855-14858`).
- No other security-invariant finding from the self-review pass; no
  residual finding requiring a waiver.
