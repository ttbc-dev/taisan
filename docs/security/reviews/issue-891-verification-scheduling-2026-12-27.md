# Per-change security review — issue #891 (verification slot scheduling, recovery and metrics)

- **Reviewed head**: current `issue-891-agent` working tree (base `3144fc73`,
  PR commits through `b7ba75f6` plus the shadow-verdict `524869e5` fixes
  in this working tree).
- **Verdict**: **pass** — self-review against
  `docs/security/audit-checklist.md` found no surviving trust-boundary
  defect. Shadow verdicts `593dae52`, `4f0afda9`, `bca6aa4b`,
  `08d01d93`, `524869e5`, and pi invariants review findings are
  dispositioned below with regression tests.
- **Reviewer**: implementer self-review plus independent pi review.
- **Scope**:
  `crates/workloop-core/src/{capacity,projection,store,work}.rs`,
  `crates/workloop-store/src/sqlite.rs`,
  `crates/workloop-exec/src/{remote_verify,supervisor,handoff,request_v2}.rs`,
  `crates/workloop-exec/tests/{remote_verify_driver,request_v2_dispatch}.rs`,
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
`crates/workloop-exec/src/remote_verify.rs:1702-1740`), so an orphaned
non-driveable subject is a capacity wedge rather than a queue head. A
`prepared` run that already spent a start ordinal is reconciled instead of
deferring against its own unproven residue
(`crates/workloop-exec/src/remote_verify.rs:2097-2261`); an `unknown` start
receipt moves to observation-driven reconciliation in `started`
(`:2238-2246`), and at the deadline a prepared run with any spent/unproven
start or unreadable detail joins the same stop reconciliation rather than
terminal-refusing (`:1823-1871`); an `unknown` start proves no writer
absent, so the run is driven through stop reconciliation and the
stop-reconcile fence while the slot stays held fail-closed
(`:2263-2354`, `:3685-3870`), never a coordinator-side terminal release;
once proven live (`running`/`exited`) the unproven-start flag clears
(`:2341-2351`). A verified
`refused:limit_exceeded` answer is transient backpressure and does not hold
the slot against peers while parked
(`crates/workloop-exec/src/remote_verify.rs:2223-2228`,
`crates/workloop-core/src/capacity.rs:373-390`). The
stop-reconcile fence applies only after a `request_stop` operation was
attempted (`crates/workloop-exec/src/remote_verify.rs:2286-2307`,
`:3800-3828`), so a run first observed after
downtime still asks a healthy endpoint to stop and adopts the bound proof;
a fenced run keeps the slot held fail-closed. A live run with no driveable
subject is recovered by `recover_orphan_run`
(`crates/workloop-exec/src/remote_verify.rs:3685-3870`,
`crates/workloop-exec/src/supervisor.rs:2462-2504`) using
the fail-closed `run_holds_execution_slot` predicate
(`crates/workloop-core/src/capacity.rs:363-391`); adopted-head runs are
skipped by the handoff orphan path
(`crates/workloop-exec/src/supervisor.rs:2464-2469`). Recorded terminal
results are reused only when collected `verify-result/1` evidence re-parses
and binds the same revision, argv, environment declaration, repository,
endpoint identity and sealed limits (`crates/workloop-exec/src/remote_verify.rs:1148-1218`);
unparseable detail fails closed on the limits seal (`:1182-1190`), and
fresh evidence superseding a stale terminal row writes only through the
single guarded transaction that evaluates staleness on the current row
(`crates/workloop-core/src/work.rs:10371-10485`,
`crates/workloop-exec/src/remote_verify.rs:3488-3509`). Adopted subject
enqueue sequences are allocated from the same global event sequence as
handoff rows (`crates/workloop-exec/src/request_v2.rs:387`,
`crates/workloop-exec/src/supervisor.rs:2826`,
`crates/workloop-exec/src/handoff.rs:389`, `:1321`). Durable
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
  `crates/workloop-exec/src/remote_verify.rs:4029-4072`). Reuse
  (`crates/workloop-exec/src/remote_verify.rs:1148-1218`) re-parses
  `VerifyResultV1` and requires the collected evidence to bind the same
  verification identity, artifact, produced commit, repository, command-set
  digest, profile, egress set, writable paths, enforcement, recorded
  environment digest, endpoint identity and sealed limits; a stale revision
  or drifted environment is history and mints a fresh attempt, and a
  contradicting verdict contests rather than passing.
- **Single writer and duplicate start.** The FIFO gate only defers a
  *first* start mint (`crates/workloop-exec/src/remote_verify.rs:2115-2173`);
  a run that already spent a start ordinal re-mints under a fresh ordinal
  and the endpoint's own admission/replay fence answers (`:2174-2228`).
  `start_admission_refused` is set only from a verified
  `refused:limit_exceeded` receipt (`:2223-2228`), clears before every fresh
  start mint (`:2185-2186`), and a crash/fault leaves it false so a
  possibly-live start fails closed; `mint_and_issue` persists detail before
  sending (`:1659-1683`). The endpoint answers `limit_exceeded` only after
  checking live occupancy and before committing start intent
  (`crates/workloop-executor/src/service.rs:1660-1684`).
- **No release without bound proof.** `started`/`stopping` and
  `prepared`-with-spent-start runs keep the slot until a `stopped` receipt
  whose proof binds the recorded incarnation
  (`crates/workloop-core/src/capacity.rs:363-391`); `recover_orphan_run`
  uses the same fail-closed predicate
  (`crates/workloop-exec/src/remote_verify.rs:3694-3700`), and only
  no-writer phases settle `lost`. At the prepared deadline the guard
  routes any spent/unproven start or unreadable detail into stop intent
  and `stopping`, terminal-refusing only runs proven never-started
  (`crates/workloop-exec/src/remote_verify.rs:1823-1871`). The stop-fenced
  state mints no further stop/observe operations and never fabricates a
  stopped receipt (`:2279-2307`, `:3797-3828`), and it only fires after a
  stop attempt (`:2286-2307`, `:3800-3828`). An unknown-start run never
  settles terminal without a bound stop proof: the deadline commits stop
  intent and mints `request_stop` (`:2308-2324`), then the fence holds the
  slot fail-closed. A foreign serving incarnation loses the run without
  adopting evidence or sending a stop under the dead incarnation
  (`:3780-3796`).
- **Bounded fairness and capacity accounting.** Queue order is the durable
  subject enqueue sequence (mint sequence fallback), tie-broken by
  verification id (`crates/workloop-exec/src/remote_verify.rs:1076-1085`,
  `:1694-1740`), with adopted provenance sequences allocated from the global
  event sequence domain (`crates/workloop-exec/src/request_v2.rs:387`,
  `crates/workloop-exec/src/supervisor.rs:2826`) so cross-subject FIFO
  comparison and `queue_age_events` (`crates/workloop-core/src/projection.rs:2016-2018`)
  share one durable clock,
  and both `queue_ahead` and projection waiters exclude slot holders and
  non-driveable orphan subjects
  (`crates/workloop-exec/src/remote_verify.rs:1710-1735`,
  `crates/workloop-core/src/projection.rs:1925-1944`,
  `crates/workloop-core/src/capacity.rs:303-359`). A head waiter persists
  position 1 (`crates/workloop-exec/src/remote_verify.rs:2131-2146`).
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
  (`crates/workloop-exec/src/remote_verify.rs:2115-2228`); failure reasons
  come from bounded `note`/`wait_reason` and orphan classification
  (`crates/workloop-core/src/projection.rs:1980-2030`). No credential or raw
  wire body enters the new metrics
  (`crates/workloop-core/src/capacity.rs:244-289`).
- **Orphan marker writes are binding-scoped.** Orphan recovery writes a
  bound `Inconclusive` marker only over bound-marker rows matching the
  orphan run's recorded `subject_produced` and requirement argv digest;
  resolved typed non-verdict/verdict/contested rows and rows for another
  revision/argv are preserved, and a legacy run without recorded binding
  writes nothing (`crates/workloop-exec/src/remote_verify.rs:3875-3931`,
  `:1076-1085`).
- **Guarded verification result write.** `record_evidence` writes every
  result through `record_verification_result_superseding_stale`
  (`crates/workloop-exec/src/remote_verify.rs:3488-3509`,
  `crates/workloop-core/src/work.rs:10371-10485`): the read of the current
  row and the stale-binding evaluation run inside the write transaction,
  a sticky conflict marker is preserved, a contradicting terminal contests,
  and a concurrent terminal committed after the drive snapshot is never
  overwritten.
- **Orphan collected acknowledge is bounded.** The orphan collected arm
  applies the same `deadline + VERIFY_ACKNOWLEDGE_BOUND_SECONDS` settlement
  as the driven collected path
  (`crates/workloop-exec/src/remote_verify.rs:3706-3727`, `:2521-2575`)
  and writes bounded markers on `lost`.

## Shadow verdict 593dae52 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-001 projection queue position excludes `refused:limit_exceeded` waiters | fixed: waiter filter aligns with slot/queue predicates (`crates/workloop-core/src/projection.rs:1925-1944`, `crates/workloop-exec/src/remote_verify.rs:1710-1735`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5411` |
| FIND-002 wedge classification misses execution/Work/request/spec driveability | fixed: shared predicate (`crates/workloop-core/src/capacity.rs:303-359`); adopted runs excluded from handoff orphan recovery (`crates/workloop-exec/src/supervisor.rs:2464-2469`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5483`, `:6195` |
| FIND-003 unknown start / stopping branch unbounded Observe past deadline | fixed and corrected by FIND-019: unproven start follows stop reconciliation and fences mints past deadline+reconcile bound while holding the slot fail-closed, never a terminal release (`crates/workloop-exec/src/remote_verify.rs:2263-2354`); unproven stop fenced after attempt past bound (`:2286-2307`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5613`, `:5695` |
| FIND-004 orphan collected ack has no bound | fixed: shares `VERIFY_ACKNOWLEDGE_BOUND_SECONDS` (`crates/workloop-exec/src/remote_verify.rs:3706-3727`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5792` |
| FIND-005 orphan marker overwrites unbound/newer rows | fixed: marker write binding-scoped (`crates/workloop-exec/src/remote_verify.rs:3875-3931`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5893` |
| FIND-006 review record lacks file:line citations | fixed: this record cites real `file:line` claims at current revision (`docs/security/review-policy.md:126-131`) | static citation check (`invariants.json` INV-007) |

## Shadow verdict 4f0afda9 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-013 non-driveable orphan stays queue head and blocks later waiters | fixed: shared core driveability predicate excludes orphaned prepared subjects from both `queue_ahead` and projection positions (`crates/workloop-core/src/capacity.rs:303-359`, `crates/workloop-exec/src/remote_verify.rs:1722-1730`, `crates/workloop-core/src/projection.rs:1925-1944`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6501` |
| FIND-014 clock-only stop fence fires before any stop attempt | fixed: fence requires `request_stop` op count > 0 in driven and orphan-recovery paths (`crates/workloop-exec/src/remote_verify.rs:2286-2307`, `:3806-3828`); first encounter past bound mints RequestStop and adopts bound proof | `crates/workloop-exec/tests/remote_verify_driver.rs:6619` |

## Shadow verdict bca6aa4b disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-015 fresh evidence under drifted environment could not replace stale terminal row (same verdict/typed non-verdict), looping attempts | fixed via the guarded transaction (corrected by FIND-020): `record_evidence` evaluates staleness inside the write transaction (`crates/workloop-exec/src/remote_verify.rs:3488-3509`, `crates/workloop-core/src/work.rs:10371-10485`), preserving conflicting-terminal contest and valid-binding finality | `crates/workloop-exec/tests/remote_verify_driver.rs:6725`, `:6826` |
| FIND-016 orphan recovery omitted driven unknown-start deadline settlement, permanently fenced slot | superseded by FIND-019: orphan recovery now matches the driven fail-closed stop reconciliation/fence while keeping the slot held (`crates/workloop-exec/src/remote_verify.rs:3797-3867`, `:2263-2354`); coordinator-side terminal release is rejected by FIND-019 | `crates/workloop-exec/tests/remote_verify_driver.rs:6911` |

## Shadow verdict 08d01d93 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-018 data: adopted `recorded_seq` allocated from isolated `adopted_artifact` id counter, not the global event sequence domain shared with handoff rows | fixed: both adopted mint sites allocate `recorded_seq` via `tx.alloc_seq()` (`crates/workloop-exec/src/request_v2.rs:387`, `crates/workloop-exec/src/supervisor.rs:2826`), matching handoff allocation (`crates/workloop-exec/src/handoff.rs:389`, `:1399`); FIFO key and age share one durable domain (`crates/workloop-exec/src/remote_verify.rs:1081`, `:1702`, `crates/workloop-core/src/projection.rs:2016-2018`) | `crates/workloop-exec/tests/request_v2_dispatch.rs:6292`, `crates/workloop-exec/src/supervisor.rs:7877` |
| FIND-019 security: unknown-start deadline shortcut released the slot terminal refused without a bound stop proof | fixed: removed the terminal-refusal shortcut in driven, prepared-spent-start, and orphan paths; unproven start commits stop intent, mints RequestStop at deadline, and fences past deadline+reconcile bound while the slot stays held fail-closed (`crates/workloop-exec/src/remote_verify.rs:1823-1871`, `:2263-2354`, `:3797-3828`, `crates/workloop-core/src/capacity.rs:363-391`, `docs/remote-executor.md:133-154`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5613`, `:6911`, `::prepared_spent_start_deadline_reconciles_and_fences_while_holding_slot` |
| FIND-020 concurrency: `record_fresh_verification_result` raw `InsertVerificationResult` outside the guarded write transaction | fixed: removed raw write; single guarded transaction evaluates stale binding against the current row/runs inside the write and preserves terminal/contest rules (`crates/workloop-core/src/work.rs:10371-10485`, `crates/workloop-exec/src/remote_verify.rs:3488-3509`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6983` |

## Shadow verdict 524869e5 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-021 security: `prepared` run with spent non-`limit_exceeded` start ordinal terminal-refused at deadline, releasing slot without bound stop proof | fixed: prepared deadline guard routes spent/unproven starts (and unreadable detail) to durable stop intent + `stopping` + RequestStop and the existing fence while holding the slot fail-closed; only never-started or verified `limit_exceeded` prepared runs refuse (`crates/workloop-exec/src/remote_verify.rs:1823-1871`) | `crates/workloop-exec/tests/remote_verify_driver.rs:3171` (`prepared_spent_start_deadline_reconciles_and_fences_while_holding_slot`), `:3305` (`prepared_unreadable_detail_deadline_fails_closed_without_release`), `:3119` (`a_deadline_with_a_spent_start_reconciles_stop_without_release`) |
| FIND-022 docs: review record overstated the prepared-with-spent-start slot guarantee while the deadline guard still terminal-refused | fixed: guard now holds the claimed guarantee and this record's claims cite the current settling lines (`crates/workloop-exec/src/remote_verify.rs:1836-1871`, `:2263-2354`) | `crates/workloop-exec/tests/remote_verify_driver.rs:3171` (`prepared_spent_start_deadline_reconciles_and_fences_while_holding_slot`); INV-007 citation check |

## Pi invariants review disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-007 high: proven-live unknown-start terminal shortcut released slot without stop proof | fixed: clear unproven flag on proven live and require `slot_acquired_unix_seconds.is_none()` (`crates/workloop-exec/src/remote_verify.rs:2341-2351`, `:2238-2246`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6079` |
| FIND-008 medium: adopted driveability branches untested | fixed: adopted/non-adopted/spec/prefix/supervisor skip regression (`crates/workloop-core/src/projection.rs:1898-2090`, `crates/workloop-exec/src/supervisor.rs:2464-2469`); manifest unknowns records adopted wedge hold | `crates/workloop-exec/tests/remote_verify_driver.rs:6195` |
| FIND-009 low: head waiter persisted later-waiter count+1 | fixed: head fallback is position 1 (`crates/workloop-exec/src/remote_verify.rs:2131-2146`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6128` |
| FIND-010 high: corrupt prepared orphan released slot without proof | fixed: `recover_orphan_run` uses `run_holds_execution_slot` fail-closed predicate (`crates/workloop-exec/src/remote_verify.rs:3694-3700`, `crates/workloop-core/src/capacity.rs:363-391`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6384` |
| FIND-011 medium: limit_exceeded prepared orphan stop-fenced slot wedge | fixed: same predicate treats it as no-writer and settles lost without stop ops (`crates/workloop-core/src/capacity.rs:373-390`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6427` |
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
  (`crates/workloop-exec/src/remote_verify.rs:2279-2307`,
  `crates/workloop-core/src/capacity.rs:363-372`); no verification fence
  command exists in this change. An adopted live run with missing
  driveability keeps its slot and is classified `wedge_orphaned_subject`
  awaiting operator disposition.
- `verification_metrics.slot_utilization` is an aggregate over recorded run
  timestamps (`crates/workloop-core/src/projection.rs:2061-2095`); the
  current single-endpoint model keeps it within one slot, and any future
  multi-endpoint slot pool would need per-endpoint denominators (no such
  pool is authorized by `docs/capacity-model-decision.md:15-21`).
