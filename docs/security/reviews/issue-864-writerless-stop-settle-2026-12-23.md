# Per-change security review — issue #864 (writerless stopping Execution settle)

- **Reviewed head**: `f60e8512a2046f90f6498df111db803ca1642451`; this
  record file itself is the only content not covered by that pin.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, restricted to the diff surfaces.
- **Scope**: `crates/workloop-core/src/work.rs` (`settle_writerless_stop`,
  `settle_writerless_stop_in_tx`, `sweep_one` Stopping arm),
  `crates/workloop-exec/src/supervisor.rs` (`drive_stops_scoped` empty
  request/Invocation branch), and the added contract tests in
  `crates/workloop-exec/tests/supervisor_contract.rs` and
  `crates/workloop-store/tests/contract_commands.rs`.
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `crates/workloop-exec/src/supervisor.rs`, a named trust-boundary
  surface. `crates/workloop-core/src/work.rs` is the settling state
  machine.

## What the change does

A `stopping` Execution with no request row and no Invocation row never
had a writer to signal or inspect, so the stop driver and the timed sweep
now settle it under its recorded desired action through the existing
`settle_after_writer_gone` seam. The empty writer set is the stop proof;
blocking outbox/publication/signal obligations still defer the terminal
commit.

## Invariants checked at the settling code

- **Fail-closed writer proof is preserved.** `settle_writerless_stop_in_tx`
  (`work.rs:9427`) rejects any Execution not in `stopping`, then reads
  `invocations_for_execution` and `requests_for_execution` in the same
  transaction; it only calls `settle_after_writer_gone` when both are
  empty. A pending request or any Invocation row takes the existing
  supervisor/sweep paths unchanged (`work.rs:9436-9443`).
- **The new path does not weaken the writer-stop proof for existing
  shapes.** `drive_stops_scoped` only reaches the new branch after the
  unresolved-writer, remote-bound, pending-request and remote-live checks
  pass, and only when `settle_report` is `None`; the helper re-checks both
  empty sets inside its own transaction anyway
  (`supervisor.rs:6683-6715`). The sweep's `Stopping` arm calls the same
  in-transaction helper, so it cannot settle a request- or
  Invocation-bearing row (`work.rs:14839-14854`).
- **Outbox/signal obligations still block terminal settlement.**
  `settle_after_writer_gone` keeps its `Cancel`/`Fail` guard on
  `settlement_blocking_actions`, `settle_blocking_publications` and
  `settle_blocking_signals` before any effect is applied; the new path
  does not bypass or duplicate that check (`work.rs:9270-9310`).
- **Resource release uses the existing audited seam.** Terminal settles
  still emit `UpdateExecution`, `ReleaseSlot`, `DeleteReservations`,
  `ReleaseIssueClaims`, `retire_pending_intents` and `settle_wait` through
  the same function; no new effect, row, file read/write or external call
  is introduced (`work.rs:9330-9393`).
- **Level-triggered and idempotent.** A settled Execution is terminal and
  absent from `nonterminal_executions`, so the following pass is a no-op;
  a failed terminal settle is counted once in
  `SweepReport.terminal_failures` (`work.rs:14844-14851`). Tests
  `writerless_stopping_execution_settles_on_drive_stops_864`,
  `writerless_stopping_execution_settles_on_sweep_864`,
  `writerless_stopping_with_pending_request_is_not_settled_864`,
  `writerless_stopping_settles_defer_on_blocking_outbox_864` and
  `stopping_with_unresolved_writer_is_not_settled_by_sweep_864` pin the
  behavior.
- **No credential, launch, containment, egress or untrusted-input surface
  changes.** The diff adds no process spawn, mount, environment, frame,
  credential or worker-output read; stop-proof process inspection and
  signalling logic is unchanged.

## Findings and dispositions

- **Shadow-review finding (docs) — missing per-change security review
  record for the trust-boundary `supervisor.rs` diff. Resolved** — this
  record is added in the branch's next commit.
- **Shadow-review finding (style) — PR title/description not in English,
  violating AGENTS.md. Resolved** — PR title and body rewritten in English.
- No security invariant finding from the self-review pass; no residual
  finding requiring a waiver.
