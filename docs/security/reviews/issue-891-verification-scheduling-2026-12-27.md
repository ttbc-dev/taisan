# Per-change security review — issue #891 (verification slot scheduling, recovery and metrics)

- **Reviewed head**: current `issue-891-agent` working tree (base `3144fc73`,
  PR commits through `fe07d900` plus the shadow-verdict `bca6aa4b` fixes
  in this working tree).
- **Verdict**: **pass** — self-review against
  `docs/security/audit-checklist.md` found no surviving trust-boundary
  defect. Shadow verdicts `593dae52`, `4f0afda9`, `bca6aa4b`, and pi invariants review
  findings are dispositioned below with regression tests.
- **Reviewer**: implementer self-review plus independent pi review.
- **Scope**:
  `crates/workloop-core/src/{capacity,projection,store}.rs`,
  `crates/workloop-store/src/sqlite.rs`,
  `crates/workloop-exec/src/{remote_verify,supervisor,handoff}.rs`,
  `crates/workloop-exec/tests/remote_verify_driver.rs`,
  `docs/remote-executor.md`, `docs/capacity-model-decision.md`.
- **Required tier**: `docs/security/review-policy.md:33-45` ("Review
  required" — the diff touches `crates/workloop-exec/src/supervisor.rs`);
  the `workloop-store` change is recommended tier. A record is kept
  because the required tier applies (`docs/security/review-policy.md:126-131`).

## What the change does

Remote verification requests on the single endpoint execution slot gain a
durable FIFO admission queue keyed by the subject's stable enqueue
sequence (`crates/workloop-exec/src/remote_verify.rs:1076-1085`,
`:1702-1740`), so newer arrivals cannot overtake older prepared waiters.
`queue_ahead` and the projection waiter positions share the fail-closed
slot predicate and the shared driveability predicate
(`crates/workloop-core/src/capacity.rs:303-359`,
`crates/workloop-core/src/projection.rs:1908-1944`,
`crates/workloop-exec/src/remote_verify.rs:1722-1730`), so an orphaned
non-driveable subject is a capacity wedge rather than a queue head. A
`prepared` run that already spent a start ordinal is reconciled instead of
deferring against its own unproven residue
(`crates/workloop-exec/src/remote_verify.rs:2082-2218`); an `unknown` start
receipt moves to observation-driven reconciliation in `started` bounded by
the sealed deadline (`:2223-2270`), and once proven live (`running`/`exited`)
the unproven-start flag clears (`:2334-2350`). A verified
`refused:limit_exceeded` answer is transient backpressure and does not hold
the slot against peers while parked
(`:2208-2215`, `crates/workloop-core/src/capacity.rs:373-390`). The
stop-reconcile fence applies only after a `request_stop` operation was
attempted (`:2278-2306`, `:3858-3889`), so a run first observed after
downtime still asks a healthy endpoint to stop and adopts the bound proof;
a fenced run keeps the slot held fail-closed. A live run with no driveable
subject is recovered by `recover_orphan_run`
(`:3724-3931`, `crates/workloop-exec/src/supervisor.rs:2462-2504`) using
the fail-closed `run_holds_execution_slot` predicate
(`crates/workloop-core/src/capacity.rs:363-391`); adopted-head runs are
skipped by the handoff orphan path
(`crates/workloop-exec/src/supervisor.rs:2464-2469`). Recorded terminal
results are reused only when collected `verify-result/1` evidence re-parses
and binds the same revision, argv, environment declaration, repository,
endpoint identity and sealed limits (`crates/workloop-exec/src/remote_verify.rs:1148-1218`);
unparseable detail fails closed on the limits seal (`:1182-1190`). Durable
queue-wait, service-time, slot utilization, age, failure-reason and
stop-fenced fields land in the capacity projection
(`crates/workloop-core/src/capacity.rs:244-289`,
`crates/workloop-core/src/projection.rs:1898-2090`). No slot count,
capacity model or budget-accounting rule is changed
(`docs/capacity-model-decision.md:15-21`).

## Invariants checked at the settling code

- **Trust boundary and stale evidence.** Additive run-detail members
  (`crates/workloop-exec/src/remote_verify.rs:363-441`) mirror into
  `RunSlotDetail` with `#[serde(default)]`
  (`crates/workloop-core/src/capacity.rs:205-235`); wrong-typed members
  fail the whole decode and the slot probe fails closed holding the slot
  (`crates/workloop-core/src/capacity.rs:363-391`, mirror test
  `crates/workloop-exec/src/remote_verify.rs:3995-4194`). Reuse
  (`crates/workloop-exec/src/remote_verify.rs:1148-1218`) re-parses
  `VerifyResultV1` and requires the collected evidence to bind the same
  verification identity, artifact, produced commit, repository, command-set
  digest, profile, egress set, writable paths, enforcement, recorded
  environment digest, endpoint identity and sealed limits; a stale revision
  or drifted environment is history and mints a fresh attempt, and a
  contradicting verdict contests rather than passing.
- **Single writer and duplicate start.** The FIFO gate only defers a
  *first* start mint (`crates/workloop-exec/src/remote_verify.rs:2063-2218`);
  a run that already spent a start ordinal re-mints under a fresh ordinal
  and the endpoint's own admission/replay fence answers (`:2145-2218`).
  `start_admission_refused` is set only from a verified
  `refused:limit_exceeded` receipt (`:2208-2215`), clears before every fresh
  start mint (`:2156-2160`), and a crash/fault leaves it false so a
  possibly-live start fails closed; `mint_and_issue` persists detail before
  sending (`:1659-1683`). The endpoint answers `limit_exceeded` only after
  checking live occupancy and before committing start intent
  (`crates/workloop-executor/src/service.rs:1660-1684`).
- **No release without bound proof.** `started`/`stopping` and
  `prepared`-with-spent-start runs keep the slot until a `stopped` receipt
  whose proof binds the recorded incarnation
  (`crates/workloop-core/src/capacity.rs:368-390`); `recover_orphan_run`
  uses the same fail-closed predicate (`crates/workloop-core/src/capacity.rs:363-391`,
  `crates/workloop-exec/src/remote_verify.rs:3761-3766`), and only
  no-writer phases settle `lost`. The stop-fenced state mints no further
  stop/observe operations and never fabricates a stopped receipt
  (`:2278-2306`, `:3858-3889`), and it only fires after a stop attempt
  (`:2285-2306`, `:3861-3889`). A foreign serving incarnation loses the run
  without adopting evidence or sending a stop under the dead incarnation
  (`:3841-3856`).
- **Bounded fairness and capacity accounting.** Queue order is the durable
  subject enqueue sequence (mint sequence fallback), tie-broken by
  verification id (`crates/workloop-exec/src/remote_verify.rs:1694-1740`),
  and both `queue_ahead` and projection waiters exclude slot holders and
  non-driveable orphan subjects
  (`crates/workloop-exec/src/remote_verify.rs:1710-1735`,
  `crates/workloop-core/src/projection.rs:1925-1944`,
  `crates/workloop-core/src/capacity.rs:303-359`). A head waiter persists
  position 1 (`crates/workloop-exec/src/remote_verify.rs:2129-2145`).
  Positions and wait/service times use recorded timestamps with saturating
  subtraction (`:444-530`). No global capacity slot is claimed, no priority
  lane or pool is added, and the read-only projection derives queue metrics
  from durable rows (`crates/workloop-core/src/projection.rs:1898-2090`;
  corrupt run rows still error in `crates/workloop-store/src/sqlite.rs:5020-5058`).
- **Orphan/wedge classification matches driveability.** The shared
  `verification_subject_orphan_reason` predicate mirrors `handoff_seed`'s
  handoff/invocation/execution/Work/request/spec gates and adopted-work
  approved-spec/prefix gates (`crates/workloop-core/src/capacity.rs:303-359`,
  `crates/workloop-exec/src/supervisor.rs:2947-2968`,
  `crates/workloop-exec/src/supervisor.rs:2598-2675`), and adopted live
  runs are skipped by handoff orphan recovery
  (`crates/workloop-exec/src/supervisor.rs:2462-2469`).
- **Observability reasons are bounded and fail-closed.** Queue wait reasons
  are the transient `slot_busy` deferral class plus a stable queue-head note
  (`crates/workloop-exec/src/remote_verify.rs:2063-2196`); failure reasons
  come from bounded `note`/`wait_reason` and orphan classification
  (`crates/workloop-core/src/projection.rs:1980-2030`). No credential or raw
  wire body enters the new metrics
  (`crates/workloop-core/src/capacity.rs:244-289`).
- **Orphan marker writes are binding-scoped.** Orphan recovery writes a
  bound `Inconclusive` marker only over bound-marker rows matching the
  orphan run's recorded `subject_produced` and requirement argv digest;
  resolved typed non-verdict/verdict/contested rows and rows for another
  revision/argv are preserved, and a legacy run without recorded binding
  writes nothing (`crates/workloop-exec/src/remote_verify.rs:3936-3992`,
  `:1076-1085`).
- **Orphan collected acknowledge is bounded.** The orphan collected arm
  applies the same `deadline + VERIFY_ACKNOWLEDGE_BOUND_SECONDS` settlement
  as the driven collected path
  (`crates/workloop-exec/src/remote_verify.rs:3767-3791`, `:2548-2575`)
  and writes bounded markers on `lost`.

## Shadow verdict 593dae52 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-001 projection queue position excludes `refused:limit_exceeded` waiters | fixed: waiter filter aligns with slot/queue predicates (`crates/workloop-core/src/projection.rs:1925-1944`, `crates/workloop-exec/src/remote_verify.rs:1710-1735`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5208` |
| FIND-002 wedge classification misses execution/Work/request/spec driveability | fixed: shared predicate (`crates/workloop-core/src/capacity.rs:303-359`); adopted runs excluded from handoff orphan recovery (`crates/workloop-exec/src/supervisor.rs:2464-2469`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5280`, `:5955` |
| FIND-003 unknown start / stopping branch unbounded Observe past deadline | fixed: unproven-start settles terminal at deadline (`crates/workloop-exec/src/remote_verify.rs:2253-2270`); unproven stop fenced after attempt past bound (`:2278-2306`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5408`, `:5455` |
| FIND-004 orphan collected ack has no bound | fixed: shares `VERIFY_ACKNOWLEDGE_BOUND_SECONDS` (`crates/workloop-exec/src/remote_verify.rs:3767-3791`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5552` |
| FIND-005 orphan marker overwrites unbound/newer rows | fixed: marker write binding-scoped (`crates/workloop-exec/src/remote_verify.rs:3936-3992`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5653` |
| FIND-006 review record lacks file:line citations | fixed: this record cites real `file:line` claims at current revision (`docs/security/review-policy.md:126-131`) | static citation check (`invariants.json` INV-007) |

## Shadow verdict 4f0afda9 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-013 non-driveable orphan stays queue head and blocks later waiters | fixed: shared core driveability predicate excludes orphaned prepared subjects from both `queue_ahead` and projection positions (`crates/workloop-core/src/capacity.rs:303-359`, `crates/workloop-exec/src/remote_verify.rs:1722-1730`, `crates/workloop-core/src/projection.rs:1925-1944`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6261` |
| FIND-014 clock-only stop fence fires before any stop attempt | fixed: fence requires `request_stop` op count > 0 in driven and orphan-recovery paths (`crates/workloop-exec/src/remote_verify.rs:2285-2306`, `:3861-3889`); first encounter past bound mints RequestStop and adopts bound proof | `crates/workloop-exec/tests/remote_verify_driver.rs:6379` |

## Shadow verdict bca6aa4b disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-015 fresh evidence under drifted environment could not replace stale terminal row (same verdict/typed non-verdict), looping attempts | fixed: `record_evidence` detects stale terminal rows via `evidence_reuse_matches` and replaces with fresh self-sealed evidence (`crates/workloop-exec/src/remote_verify.rs:3520-3543`, `:3345-3357`), preserving conflicting-terminal contest and valid-binding finality | `crates/workloop-exec/tests/remote_verify_driver.rs:6485`, `:6586` |
| FIND-016 orphan recovery omitted driven unknown-start deadline settlement, permanently fenced slot | fixed: `recover_orphan_run` applies the same stop-receipt-free/unproven-start/no-slot deadline terminal refusal with bounded marker (`crates/workloop-exec/src/remote_verify.rs:3738-3759`; driven parity `:2249-2269`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6669` |

## Pi invariants review disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-007 high: proven-live unknown-start terminal shortcut released slot without stop proof | fixed: clear unproven flag on proven live and require `slot_acquired_unix_seconds.is_none()` (`crates/workloop-exec/src/remote_verify.rs:2334-2350`, `:2245-2260`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5839` |
| FIND-008 medium: adopted driveability branches untested | fixed: adopted/non-adopted/spec/prefix/supervisor skip regression (`crates/workloop-core/src/projection.rs:1898-2090`, `crates/workloop-exec/src/supervisor.rs:2464-2469`); manifest unknowns records adopted wedge hold | `crates/workloop-exec/tests/remote_verify_driver.rs:5955` |
| FIND-009 low: head waiter persisted later-waiter count+1 | fixed: head fallback is position 1 (`crates/workloop-exec/src/remote_verify.rs:2129-2145`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5888` |
| FIND-010 high: corrupt prepared orphan released slot without proof | fixed: `recover_orphan_run` uses `run_holds_execution_slot` fail-closed predicate (`crates/workloop-exec/src/remote_verify.rs:3761-3766`, `crates/workloop-core/src/capacity.rs:363-391`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6144` |
| FIND-011 medium: limit_exceeded prepared orphan stop-fenced slot wedge | fixed: same predicate treats it as no-writer and settles lost without stop ops (`crates/workloop-core/src/capacity.rs:373-390`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6187` |
| FIND-012 low: manifest omitted tests/behavior | fixed: manifest lists all added/changed tests and limit_exceeded slot behavior; `check-manifest.py --findings --require-findings` passed | manifest check |

Pi context checks resolved: `mint_and_issue` persists before send
(`crates/workloop-exec/src/remote_verify.rs:1659-1683`); `handoff_seed`
gates match the shared predicate (`crates/workloop-exec/src/supervisor.rs:2947-2968`);
unparseable run detail fails closed on reuse limits
(`crates/workloop-exec/src/remote_verify.rs:1182-1190`); scoped `--work`
passes skip orphan recovery by design
(`crates/workloop-exec/src/supervisor.rs:2494-2496`) and the unscoped sweep
owns it; cited diff-out lines checked
(`docs/security/review-policy.md:33-45`, `:126-131`).

## Findings and disposition

No surviving trust-boundary findings. Accepted design notes:

- A stop-fenced verification run keeps the endpoint slot held fail-closed
  until dead-incarnation settlement or operator recovery
  (`crates/workloop-exec/src/remote_verify.rs:2278-2306`,
  `crates/workloop-core/src/capacity.rs:363-372`); no verification fence
  command exists in this change. An adopted live run with missing
  driveability keeps its slot and is classified `wedge_orphaned_subject`
  awaiting operator disposition.
- `verification_metrics.slot_utilization` is an aggregate over recorded run
  timestamps (`crates/workloop-core/src/projection.rs:2061-2095`); the
  current single-endpoint model keeps it within one slot, and any future
  multi-endpoint slot pool would need per-endpoint denominators (no such
  pool is authorized by `docs/capacity-model-decision.md:15-21`).
