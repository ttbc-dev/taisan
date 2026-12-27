# Per-change security review — issue #891 (verification slot scheduling, recovery and metrics)

- **Reviewed head**: working tree on `issue-891-agent` (base `3144fc73`)
- **Verdict**: **pass** — self-review against
  `docs/security/audit-checklist.md` found no surviving trust-boundary defect.
- **Reviewer**: implementer self-review.
- **Scope**:
  `crates/workloop-core/src/{capacity,projection,store}.rs`,
  `crates/workloop-store/src/sqlite.rs`,
  `crates/workloop-exec/src/{remote_verify,supervisor,handoff}.rs`,
  `crates/workloop-exec/tests/remote_verify_driver.rs`,
  `docs/remote-executor.md`, `docs/capacity-model-decision.md`.
- **Required tier**: `docs/security/review-policy.md` "Review required" —
  the diff touches `crates/workloop-exec/src/supervisor.rs`; the
  `workloop-store` change is recommended tier. A record is kept because
  the required tier applies.

## What the change does

Remote verification requests on the single endpoint execution slot gain a
durable FIFO admission queue keyed by the subject's stable enqueue
sequence, so newer arrivals cannot overtake older prepared waiters
(`remote_verify.rs` queue audit; `projection.rs` queue view). A
`prepared` run that already spent a start ordinal is reconciled instead
of deferring against its own unproven residue; an `unknown` start answer
moves to observation-driven reconciliation in `started`; and a verified
`refused:limit_exceeded` answer is transient backpressure that does not
hold the slot against peers while parked. A live run with no driveable
subject is recovered by `recover_orphan_run` (bound stop proof first for a
possibly-live writer; no-writer phases settle `lost` with bounded markers)
and wired into the supervisor sweep. Recorded terminal results are reused
only when the collected `verify-result/1` evidence re-parses and binds the
same revision, argv, environment declaration, repository and sealed
limits/endpoint identity. Durable queue-wait, service-time, slot
utilization, age and failure-reason fields land in the capacity
projection. No slot count, capacity model or budget-accounting rule is
changed.

## Invariants checked at the settling code

- **Trust boundary and stale evidence.** The only new deserialisation is
  additive members of the existing sealed run-detail JSON and
  `RunSlotDetail` mirror with `#[serde(default)]`; wrong-typed members
  still fail the whole decode and the slot probe fails closed holding the
  slot (`capacity::run_holds_execution_slot`, mirror test). Reuse
  (`evidence_reuse_matches`) re-parses `VerifyResultV1` and requires the
  acknowledged/collected evidence to bind the same verification identity,
  artifact, produced commit, repository, command-set digest, profile,
  egress set, writable paths, enforcement, recorded environment digest,
  endpoint identity and sealed limits; a stale revision or drifted
  environment is history and mints a fresh attempt. A contradicting fresh
  verdict still contests rather than passing.
- **Single writer and duplicate start.** The FIFO gate only defers a
  *first* start mint; a run that already spent a start ordinal re-mints
  under a fresh ordinal and the endpoint's own admission/replay fence
  answers (`started` for an already-recorded process, never a second
  spawn). `start_admission_refused` is set only from a verified
  `refused:limit_exceeded` receipt, is cleared before every fresh start
  mint, and a crash/fault leaves it false so an unreceipted start remains
  fail-closed. The endpoint answers `limit_exceeded` only after checking
  live occupancy and before committing start intent.
- **No release without bound proof.** `started`/`stopping` and
  `prepared`-with-spent-start runs keep the slot until a `stopped` receipt
  whose proof binds the recorded incarnation; `recover_orphan_run` uses the
  same rule, and only `bound` / `prepared`-without-start / already-proven
  phases settle as no-writer `lost`. A foreign serving incarnation loses
  the run without adopting evidence or sending a stop under the dead
  incarnation, matching the existing verification contract.
- **Bounded fairness and capacity accounting.** Queue order is the durable
  subject enqueue sequence (mint sequence fallback), tie-broken by
  verification id; positions and wait/service times are computed from
  recorded timestamps with saturating subtraction. No global capacity slot
  is claimed, no priority lane or pool is added, and budget accounting is
  unchanged. The capacity projection is read-only and derives all queue
  metrics from durable rows; corrupt run rows still error rather than
  fabricating metrics.
- **Recovery cannot wedge the queue or leak reservations.** A live run
  with no driveable seed is classified `wedge_orphaned_subject` on the
  capacity surface and recovered by the unscoped supervisor sweep: a
  possibly-live writer is stopped only via endpoint stop proof, a
  no-writer phase settles without wire effects, and `collected` still
  owes/attempts its acknowledge tombstone before settling. Open
  requirement rows keep bounded executor-bound `Inconclusive` markers,
  never fabricated verdicts.
- **Observability reasons are bounded.** Queue wait reasons are the
  existing transient `slot_busy` deferral class (kept pending by the lane
  classifier) plus a stable queue-head note; failure reasons come from the
  bounded run `note`. No credential or raw wire body enters the new
  metrics.

## Findings and disposition

No surviving findings. Accepted design notes:

- `recover_orphan_run` leaves a `collected` run live when the endpoint
  session is unavailable or answers under a foreign incarnation, preserving
  fail-closed acknowledgement rather than releasing the staged collection.
- `verification_metrics.slot_utilization` is an aggregate over recorded
  run timestamps; the current single-endpoint model keeps it within one
  slot, and any future multi-endpoint slot pool would need per-endpoint
  denominators (no such pool is authorized by this change).
