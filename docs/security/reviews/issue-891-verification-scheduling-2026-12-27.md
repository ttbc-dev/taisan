# Per-change security review — issue #891 (verification slot scheduling, recovery and metrics)

- **Reviewed head**: working tree on `issue-891-agent` (base `3144fc73`,
  committed PR head `ca62332f` plus the shadow-verdict / pi-review fixes
  in this working tree).
- **Verdict**: **pass** — self-review against
  `docs/security/audit-checklist.md` found no surviving trust-boundary
  defect. Shadow verdict `593dae52` and the subsequent pi invariants
  review findings are dispositioned below with regression tests.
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
`:1694-1718`), so newer arrivals cannot overtake older prepared waiters
(`crates/workloop-core/src/projection.rs:1913-1949`). A `prepared` run that
already spent a start ordinal is reconciled instead of deferring against
its own unproven residue (`crates/workloop-exec/src/remote_verify.rs:2063-2228`);
an `unknown` start receipt moves to observation-driven reconciliation in
`started` bounded by the sealed deadline (`:2212-2260`); once an
`unknown`-start run is observed proven live (`running`/`exited`) it
clears the unproven-start flag and stays on the bound stop-proof/fence
path (`:2320-2330`). A verified `refused:limit_exceeded` answer is
transient backpressure that does not hold the slot against peers while
parked (`:2197-2205`, `crates/workloop-core/src/capacity.rs:316-329`).
A stop proof that still does not land past the deadline + reconcile bound
is fenced while keeping the slot held fail-closed
(`crates/workloop-exec/src/remote_verify.rs:2253-2279`,
`crates/workloop-core/src/projection.rs:2007-2010`). A live run with no
driveable subject is recovered by `recover_orphan_run` (`:3653-3829`,
`crates/workloop-exec/src/supervisor.rs:2462-2504`) and adopted-head live
runs are skipped by the handoff orphan path
(`crates/workloop-exec/src/supervisor.rs:2464-2469`). Recorded terminal
results are reused only when the collected `verify-result/1` evidence
re-parses and binds the same revision, argv, environment declaration,
repository, endpoint identity and sealed limits
(`crates/workloop-exec/src/remote_verify.rs:1148-1218`). Durable
queue-wait, service-time, slot utilization, age, failure-reason and
stop-fenced fields land in the capacity projection
(`crates/workloop-core/src/capacity.rs:244-289`,
`crates/workloop-core/src/projection.rs:1898-2095`). No slot count,
capacity model or budget-accounting rule is changed
(`docs/capacity-model-decision.md:15-21`).

## Invariants checked at the settling code

- **Trust boundary and stale evidence.** The only new deserialisation is
  additive members of the existing sealed run-detail JSON
  (`crates/workloop-exec/src/remote_verify.rs:363-441`) and the
  `RunSlotDetail` mirror with `#[serde(default)]`
  (`crates/workloop-core/src/capacity.rs:205-235`); wrong-typed members
  still fail the whole decode and the slot probe fails closed holding the
  slot (`crates/workloop-core/src/capacity.rs:306-333`, mirror test
  `crates/workloop-exec/src/remote_verify.rs:3903-4005`). Reuse
  (`crates/workloop-exec/src/remote_verify.rs:1148-1218`) re-parses
  `VerifyResultV1` and requires the collected evidence to bind the same
  verification identity, artifact, produced commit, repository, command-set
  digest, profile, egress set, writable paths, enforcement, recorded
  environment digest, endpoint identity and sealed limits; a stale revision
  or drifted environment is history and mints a fresh attempt. A
  contradicting fresh verdict still contests rather than passing
  (`crates/workloop-exec/src/remote_verify.rs:1148-1218`).
- **Single writer and duplicate start.** The FIFO gate only defers a
  *first* start mint (`crates/workloop-exec/src/remote_verify.rs:2063-2196`);
  a run that already spent a start ordinal re-mints under a fresh ordinal
  and the endpoint's own admission/replay fence answers (`:2145-2205`).
  `start_admission_refused` is set only from a verified
  `refused:limit_exceeded` receipt (`:2197-2205`), is cleared before every
  fresh start mint (`:2145-2150`), and a crash/fault leaves it false so an
  unreceipted start remains fail-closed; `mint_and_issue` persists the
  detail before sending (`:1651-1675`). The endpoint answers
  `limit_exceeded` only after checking live occupancy and before committing
  start intent (`crates/workloop-executor/src/service.rs:1660-1684`).
- **No release without bound proof.** `started`/`stopping` and
  `prepared`-with-spent-start runs keep the slot until a `stopped` receipt
  whose proof binds the recorded incarnation
  (`crates/workloop-core/src/capacity.rs:311-333`); `recover_orphan_run`
  uses the same rule, and only `bound` / `prepared`-without-start /
  already-proven phases settle as no-writer `lost`
  (`crates/workloop-exec/src/remote_verify.rs:3655-3839`). The stop-fenced
  state mints no further stop/observe operations and does not fabricate a
  stopped receipt (`:2261-2287`, `:3776-3800`); once observation proves a
  writer live (`running`/`exited`), the unknown-start terminal shortcut no
  longer applies (`:2245-2260`, `:2320-2330`). A foreign serving
  incarnation loses the run without adopting evidence or sending a stop
  under the dead incarnation (`:3745-3758`).
- **Bounded fairness and capacity accounting.** Queue order is the durable
  subject enqueue sequence (mint sequence fallback), tie-broken by
  verification id (`crates/workloop-exec/src/remote_verify.rs:1694-1718`),
  and the projection waiter set matches the same slot-holding filter
  (`crates/workloop-core/src/projection.rs:1915-1918`,
  `crates/workloop-exec/src/remote_verify.rs:1702-1708`). A head waiter
  persists position 1, never the count of later waiters
  (`crates/workloop-exec/src/remote_verify.rs:2093-2101`). Positions and
  wait/service times are computed from recorded timestamps with saturating
  subtraction (`:444-530`). No global capacity slot is claimed, no priority
  lane or pool is added, and the read-only capacity projection derives all
  queue metrics from durable rows
  (`crates/workloop-core/src/projection.rs:1898-2095`; corrupt run rows
  still error in `crates/workloop-store/src/sqlite.rs:5020-5058`).
- **Orphan/wedge classification matches driveability.** The projection's
  orphan reason mirrors `handoff_seed`'s
  handoff/invocation/execution/Work/request/spec gates and the adopted-work
  approved-spec/prefix gates
  (`crates/workloop-core/src/projection.rs:1962-2006`,
  `crates/workloop-exec/src/supervisor.rs:2947-2968`,
  `crates/workloop-exec/src/supervisor.rs:2598-2675`), and adopted live
  runs are never recovered through the handoff orphan path
  (`crates/workloop-exec/src/supervisor.rs:2462-2469`).
- **Observability reasons are bounded and fail-closed.** Queue wait reasons
  are the transient `slot_busy` deferral class plus a stable queue-head note
  (`crates/workloop-exec/src/remote_verify.rs:2063-2196`); failure reasons
  come from bounded `note`/`wait_reason` (`:2261-2287`,
  `crates/workloop-core/src/projection.rs:2035-2038`). No credential or raw
  wire body enters the new metrics
  (`crates/workloop-core/src/capacity.rs:244-289`).
- **Orphan marker writes are binding-scoped.** Orphan recovery writes a
  bound `Inconclusive` marker only over bound-marker rows matching the
  orphan run's recorded `subject_produced` and requirement argv digest;
  resolved typed non-verdict/verdict/contested rows and rows for another
  revision/argv are preserved, and a legacy run without recorded binding
  writes nothing (`crates/workloop-exec/src/remote_verify.rs:3844-3900`,
  `:1076-1085`).
- **Orphan collected acknowledge is bounded.** The orphan collected arm
  applies the same `deadline + VERIFY_ACKNOWLEDGE_BOUND_SECONDS` settlement
  as the driven collected path
  (`crates/workloop-exec/src/remote_verify.rs:3687-3704`, `:2523-2542`)
  and writes bounded markers on `lost`.

## Shadow verdict 593dae52 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-001 projection queue position excludes `refused:limit_exceeded` waiters | fixed: waiter filter uses `!run_holds_execution_slot` (`crates/workloop-core/src/projection.rs:1915-1918`) matching `queue_ahead` (`crates/workloop-exec/src/remote_verify.rs:1702-1708`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5208` |
| FIND-002 wedge classification misses execution/Work/request/spec driveability | fixed: full driveability gates mirrored (`crates/workloop-core/src/projection.rs:1962-2006`); adopted runs excluded from handoff orphan recovery (`crates/workloop-exec/src/supervisor.rs:2464-2469`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5280`, `:5956` |
| FIND-003 unknown start / stopping branch unbounded Observe past deadline | fixed: unproven-start settles terminal at the deadline (`crates/workloop-exec/src/remote_verify.rs:2245-2260`); unproven stop fenced at deadline+reconcile bound (`:2261-2287`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5408`, `:5455` |
| FIND-004 orphan collected ack has no bound | fixed: shares `VERIFY_ACKNOWLEDGE_BOUND_SECONDS` (`crates/workloop-exec/src/remote_verify.rs:3687-3704`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5553` |
| FIND-005 orphan marker overwrites unbound/newer rows | fixed: marker write binding-scoped and resolved rows preserved (`crates/workloop-exec/src/remote_verify.rs:3844-3900`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5654` |
| FIND-006 review record lacks file:line citations | fixed: this record cites real `file:line` claims at the current revision (`docs/security/review-policy.md:126-131`) | static citation check (`invariants.json` INV-007) |

## Pi invariants review disposition (packet-only)

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-007 high: proven-live unknown-start still took terminal deadline shortcut and released slot without stop proof | fixed: `start_outcome_unproven` cleared on proven `running`/`exited` (`crates/workloop-exec/src/remote_verify.rs:2320-2330`) and shortcut requires `slot_acquired_unix_seconds.is_none()` (`:2245-2260`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5839` |
| FIND-008 medium: adopted driveability branches and handoff-orphan skip untested | fixed: regression covers non-adopted work, missing adopted spec, adopted prefix mismatch, and supervisor no-op (`crates/workloop-core/src/projection.rs:1962-2006`, `crates/workloop-exec/src/supervisor.rs:2464-2469`); manifest unknowns records adopted wedge hold | `crates/workloop-exec/tests/remote_verify_driver.rs:5955` |
| FIND-009 low: slot_busy head waiter persisted later-waiter count+1 as position | fixed: head fallback is position 1 (`crates/workloop-exec/src/remote_verify.rs:2093-2101`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5888` |

Pi context checks resolved: `mint_and_issue` persists before send
(`crates/workloop-exec/src/remote_verify.rs:1651-1675`); `handoff_seed`
gates execution/Work/request/spec in the same order as projection
(`crates/workloop-exec/src/supervisor.rs:2947-2968`); adopted drive has no
auto orphan recovery and manifest `unknowns` records the operator-fence
residual; cited diff-out lines checked (`docs/security/review-policy.md:33-45`,
`:126-131`).

## Pi invariants review round 2 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-010 high: corrupt/missing prepared orphan detail fell back to no-writer lost, releasing slot without proof | fixed: `recover_orphan_run` uses fail-closed `run_holds_execution_slot(run)` as `possibly_live` (`crates/workloop-exec/src/remote_verify.rs:3670-3676`, `crates/workloop-core/src/capacity.rs:306-333`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6144` |
| FIND-011 medium: verified `limit_exceeded` prepared orphan was treated possibly-live and minted stop ops / stop-fenced slot wedge | fixed: same slot predicate treats `start_admission_refused` prepared runs as no-writer and settles lost without a stop wedge (`crates/workloop-exec/src/remote_verify.rs:3670-3676`, `crates/workloop-core/src/capacity.rs:316-329`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6187` |
| FIND-012 low: manifest omitted 5 tests, changed slot-hold test, and limit_exceeded slot behavior | fixed: `impact_manifest.json` now lists all 16 added tests and the changed slot-hold test, records `start_admission_refused` non-slot-holder behavior and corrupt-detail reuse fail-closed | `check-manifest.py --findings --require-findings` passed |

Pi round-2 context checks resolved: `evidence_reuse_matches` now fails
closed on an unparseable run detail rather than resolving default limits
(`crates/workloop-exec/src/remote_verify.rs:1182-1190`); scoped `--work`
passes intentionally skip orphan recovery because scope cannot resolve a
missing subject (`crates/workloop-exec/src/supervisor.rs:2494-2496`), and
the unscoped sweep owns recovery; the preexisting prepared-deadline
refusal for spent-start runs is retained as tested (#726) and does not
depend on a fabricated stop proof.

## Findings and disposition

No surviving trust-boundary findings. Accepted design notes:

- A stop-fenced verification run keeps the endpoint slot held fail-closed
  until dead-incarnation settlement or operator recovery
  (`crates/workloop-exec/src/remote_verify.rs:2253-2279`,
  `crates/workloop-core/src/capacity.rs:306-315`); no verification fence
  command exists in this change. An adopted live run with missing
  driveability keeps its slot and is classified `wedge_orphaned_subject`
  awaiting operator disposition.
- `verification_metrics.slot_utilization` is an aggregate over recorded run
  timestamps (`crates/workloop-core/src/projection.rs:2061-2095`); the
  current single-endpoint model keeps it within one slot, and any future
  multi-endpoint slot pool would need per-endpoint denominators (no such
  pool is authorized by `docs/capacity-model-decision.md:15-21`).
