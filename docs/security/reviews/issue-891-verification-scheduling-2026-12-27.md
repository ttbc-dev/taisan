# Per-change security review — issue #891 (verification slot scheduling, recovery and metrics)

- **Reviewed head**: current `issue-891-agent` working tree (base `3144fc73`,
  PR commits through `e1a799f1` plus the shadow-verdict `4ee0a20de92b` fixes
  in this working tree).
- **Verdict**: **pass** — self-review against
  `docs/security/audit-checklist.md` found no surviving trust-boundary
  defect. Shadow verdicts `593dae52`, `4f0afda9`, `bca6aa4b`,
  `08d01d93`, `524869e5`, `4ec6ebc6`, `6421f258`, `a0a397eb`, `5bf38343`,
  `8ab33f24`, `6546b6cd`, `0d77850f`, `324c31506218`, `3660f19ad355`,
  `147af9af4c15`, `4ee0a20de92b`, and pi findings are dispositioned below
  with regression tests.
- **Reviewer**: implementer self-review plus independent pi review.
- **Scope**:
  `crates/workloop-core/src/{capacity,projection,store,work}.rs`,
  `crates/workloop-store/src/sqlite.rs`,
  `crates/workloop-exec/src/{remote_verify,supervisor,handoff,request_v2}.rs`,
  `crates/workloop-exec/tests/{remote_verify_driver,request_v2_dispatch}.rs`,
  `docs/remote-executor.md`, `docs/mechanical-proof-decision.md`,
  `docs/capacity-model-decision.md`.
- **Required tier**: `docs/security/review-policy.md:33-45` ("Review
  required" — the diff touches `crates/workloop-exec/src/supervisor.rs`);
  the `workloop-store` change is recommended tier. A record is kept
  because the required tier applies (`docs/security/review-policy.md:126-131`).

## What the change does

Remote verification requests on the single endpoint execution slot gain a
durable FIFO admission queue keyed by the subject's stable enqueue
sequence (`crates/workloop-exec/src/remote_verify.rs:1292-1321`,
`:2106-2136`), so newer arrivals cannot overtake older prepared waiters.
`queue_ahead` and the projection waiter positions share the fail-closed
slot predicate and the shared driveability predicate
(`crates/workloop-core/src/capacity.rs:305-362`,
`crates/workloop-core/src/projection.rs:1918-1947`,
`crates/workloop-exec/src/remote_verify.rs:2106-2136`), so an orphaned
non-driveable subject is a capacity wedge rather than a queue head. A
`prepared` run that already spent a start ordinal is reconciled instead of
deferring against its own unproven residue
(`crates/workloop-exec/src/remote_verify.rs:2648-2813`); an `unknown` start
receipt moves to observation-driven reconciliation in `started`
(`:2791-2799`), and at the deadline a prepared run with any spent/unproven
start or unreadable detail joins the same stop reconciliation rather than
terminal-refusing (`:2382-2413`); an absent or undecodable prepared detail
before the deadline fails closed the same way immediately, committing stop
intent/`stopping` and minting RequestStop instead of decoding to an empty
op ledger and minting an ordinal-0 Start
(`crates/workloop-exec/src/remote_verify.rs:2634-2655`), with the stale
terminal-rejection map preserved through that rewrite
(`:2321-2326`) and never normalized into a decodable default before the
drive (`:1086-1110`); an `unknown` start proves no writer
absent, so the run is driven through stop reconciliation and the
stop-reconcile fence while the slot stays held fail-closed
(`:2815-2937`, `:4246-4446`), never a coordinator-side terminal release;
once proven live (`running`/`exited`) the unproven-start flag clears
(`:2903-2912`). A verified
`refused:limit_exceeded` answer is transient backpressure and does not hold
the slot against peers while parked
(`crates/workloop-exec/src/remote_verify.rs:2776-2781`,
`crates/workloop-core/src/capacity.rs:375-406`). The
stop-reconcile fence waits for at least one `request_stop` and a following
`observe` attempt (`crates/workloop-exec/src/remote_verify.rs:2838-2886`,
`:4372-4437`), so a run first observed after
downtime still asks a healthy endpoint to stop, observes for the bound
proof before any fence, and keeps the slot held fail-closed once fenced;
its post-stop Observe progress is recorded in the mirrored detail
(`crates/workloop-exec/src/remote_verify.rs:447`,
`crates/workloop-core/src/capacity.rs:206-238`). A live run with no driveable
subject is recovered by `recover_orphan_run`
(`crates/workloop-exec/src/remote_verify.rs:4246-4446`,
`crates/workloop-exec/src/supervisor.rs:2462-2504`) using
the fail-closed `run_holds_execution_slot` predicate
(`crates/workloop-core/src/capacity.rs:365-409`); adopted-head runs are
skipped by the handoff orphan path
(`crates/workloop-exec/src/supervisor.rs:2464-2469`). Recorded terminal
results are reused only when collected `verify-result/1` evidence re-parses
and binds the same revision, argv, environment declaration, repository,
endpoint identity and sealed limits (`crates/workloop-exec/src/remote_verify.rs:1427-1533`);
a pin-mismatch deferral to another remote executor still validates the
request-side binding (artifact, produced commit, repository, command set,
argv, egress hosts, writable paths, honest enforcement) against collected
runs recorded under that pinned executor without re-binding the configured
endpoint's identity/profile/limits, and the foreign-live-run mismatch
branch validates the configured pin contract (`:706-744`, `:838-854`,
`crates/workloop-exec/src/remote_verify.rs:1920-2055`);
unparseable detail fails closed on the limits seal (`:1490-1505`), and
fresh evidence superseding a stale terminal row writes only through the
single guarded transaction that evaluates staleness on the current row
(`crates/workloop-core/src/work.rs:10371-10485`,
`crates/workloop-exec/src/remote_verify.rs:4042-4076`). A stale terminal
row rejected by that reuse check is never left as accepted proof:
refusal/loss markers (`crates/workloop-exec/src/remote_verify.rs:4116-4170`),
deferral markers (`:1958-2058`), and attempt exhaustion (`:871-887`,
`:2218-2299`) all supersede it through the same guarded transaction while
valid terminal rows and sticky contests stay final. Adopted subject
enqueue sequences are allocated from the same global event sequence as
handoff rows (`crates/workloop-exec/src/request_v2.rs:387`,
`crates/workloop-exec/src/supervisor.rs:2826`,
`crates/workloop-exec/src/handoff.rs:389`, `:1322`, `:1394-1404`), and
legacy adopted rows minted from the isolated `adopted_artifact` counter
before that fix are re-anchored once at store open to fresh global event
sequences in stable recorded order (`crates/workloop-store/src/sqlite.rs:378-447`,
`:2296`, test `:9084-9169`). Legacy verification-run details lacking a
durable `queue_seq` are backfilled once at store open from the row's
current `updated_seq` through the idempotent
`verification_run_queue_seq_backfilled` marker, preserving other detail
members and leaving malformed details untouched
(`crates/workloop-store/src/sqlite.rs:453-530`, `:2296`, test `:9172`),
and drive/resume/orphan recovery freeze `queue_seq` into a decoded
legacy detail before any persist can advance `updated_seq`
(`crates/workloop-exec/src/remote_verify.rs:1086-1110`, `:2318`, `:4256`).
Durable queue-wait, service-time, slot utilization, age, failure-reason
and stop-fenced fields land in the capacity projection
(`crates/workloop-core/src/capacity.rs:246-295`,
`crates/workloop-core/src/projection.rs:1907-2110`); the observation
window spans every recorded queued/ready/acquired/released timestamp so a
legacy resumed run without `queued_unix_seconds` still contributes its
service interval to the utilization denominator
(`crates/workloop-core/src/projection.rs:2061-2110`). A deterministic
refusal minted directly in phase `refused` closes its terminal
queue-wait/release timing with `mark_terminal`
(`crates/workloop-exec/src/remote_verify.rs:1323-1329`), and a prepared
waiter behind a healthy Invocation binding is classified with the same
fail-closed `remote_slot_busy` admission probe the drive uses
(`crates/workloop-core/src/projection.rs:1996-2010`). No slot count,
capacity model or budget-accounting rule is changed
(`docs/capacity-model-decision.md:15-21`).

## Invariants checked at the settling code

- **Trust boundary and stale evidence.** Additive run-detail members
  (`crates/workloop-exec/src/remote_verify.rs:311-454`) mirror into
  `RunSlotDetail` with `#[serde(default)]`
  (`crates/workloop-core/src/capacity.rs:206-238`); wrong-typed members
  fail the whole decode and the slot probe fails closed holding the slot
  (`crates/workloop-core/src/capacity.rs:365-409`, mirror test
  `crates/workloop-exec/src/remote_verify.rs:4702-4738`). Reuse
  (`crates/workloop-exec/src/remote_verify.rs:1427-1533`) re-parses
  `VerifyResultV1` and requires the collected evidence to bind the same
  verification identity, artifact, produced commit, repository, command-set
  digest, profile, egress set, writable paths, enforcement, recorded
  environment digest, endpoint identity and sealed limits; a stale revision
  or drifted environment is history and mints a fresh attempt, and a
  contradicting verdict contests rather than passing.
- **Single writer and duplicate start.** The FIFO gate only defers a
  *first* start mint (`crates/workloop-exec/src/remote_verify.rs:2648-2813`);
  a run that already spent a start ordinal re-mints under a fresh ordinal
  and the endpoint's own admission/replay fence answers (`:2665-2813`).
  `start_admission_refused` is set only from a verified
  `refused:limit_exceeded` receipt (`:2776-2781`), clears before every fresh
  start mint (`:2738-2757`), and a crash/fault leaves it false so a
  possibly-live start fails closed; `mint_and_issue` persists detail before
  sending (`:2063-2088`). The endpoint answers `limit_exceeded` only after
  checking live occupancy and before committing start intent
  (`crates/workloop-executor/src/service.rs:1660-1684`).
- **No release without bound proof.** `started`/`stopping` and
  `prepared`-with-spent-start runs keep the slot until a `stopped` receipt
  whose proof binds the recorded incarnation
  (`crates/workloop-core/src/capacity.rs:365-409`); `recover_orphan_run`
  uses the same fail-closed predicate
  (`crates/workloop-exec/src/remote_verify.rs:4266-4270`), and only
  no-writer phases settle `lost`. At the prepared deadline the guard
  routes any spent/unproven start or unreadable detail into stop intent
  and `stopping`, terminal-refusing only runs proven never-started
  (`crates/workloop-core/src/capacity.rs:365-409`); a verified
  `refused:limit_exceeded` prepared deadline refusal records durable
  `refused_before_remote_start` proof and is freed from the attempt bound
  (`crates/workloop-exec/src/remote_verify.rs:2382-2413`,
  `crates/workloop-core/src/executor.rs:2289-2341`); before the
  deadline a prepared run with absent/undecodable detail also enters
  `stopping` + RequestStop without minting an ordinal-0 Start or
  terminal-releasing the slot (`:2514-2535`), preserving its
  stale-terminal map (`:2201-2206`). The stop-fenced
  state mints no further stop/observe operations and never fabricates a
  stopped receipt (`:2711-2747`, `:4249-4288`), and it only fires after a
  stop attempt plus a following Observe attempt (`:2718-2766`,
  `:4252-4317`). An unknown-start run never
  settles terminal without a bound stop proof: the deadline commits stop
  intent and mints `request_stop` (`:2751-2766`), then the fence holds the
  slot fail-closed. A foreign serving incarnation loses the run without
  adopting evidence or sending a stop under the dead incarnation
  (`:4232-4249`).
- **Stale terminal rows never remain accepted proof.** A terminal row
  rejected by the reuse binding check is superseded by the bounded marker
  through `record_verification_result_superseding_stale` inside the write
  transaction on the refusal/loss path
  (`crates/workloop-exec/src/remote_verify.rs:4116-4170`), the deferral
  path (`:1958-2058`), and attempt exhaustion (`:871-887`, `:2218-2299`),
  while a valid same-binding terminal row or sticky conflict marker is
  preserved (`crates/workloop-core/src/work.rs:10371-10485`); a
  pin-mismatch deferral (configured drive endpoint differs from the
  subject's pinned executor) preserves that pinned executor's valid
  terminal evidence without re-binding it against the configured endpoint
  while still checking request-side binding against the pinned executor's
  collected runs (`crates/workloop-exec/src/remote_verify.rs:706-744`,
  `:1427-1533`, `:1934-2058`); a foreign live-run mismatch validates the
  configured pinned contract (`:838-854`). A drifted declaration row is
  superseded by the deferral marker through the guarded stale-supersede
  transaction. A legacy or local-target row without remote collected
  evidence keeps the preserve-only deferral (`:713-721`, `:2025-2052`). A
  live run minted after rejecting a stale terminal row records its
  requirement -> environment_digest map on the run detail (`:453`,
  `:747-812`, `:1254`, `:1320`); the drive leaves only prepared detail that fails
  `prepared_ledger_unproven` (absent/unparseable or no recorded prepare
  ordinal) raw for stop reconciliation while other phases preserve the
  map on resume, and corrupt detail decode salvages just the marker
  binding scope (produced, argv digests, stale map, queue_seq and
  stop_fenced=true) so orphan recovery supersedes only those marked stale
  terminal rows through the guarded stale-supersede transaction and
  preserves valid terminal, typed non-verdict and contested rows
  (`:457-518`, `:1086-1110`, `:4451-4526`).
- **Prepared slot predicate mirrors the drive's fail-closed ledger.** A
  prepared run whose detail is absent, undecodable, or lacks a recorded
  prepare ordinal holds the endpoint slot in the core probe just as the
  drive fails closed on `prepared_ledger_unproven`
  (`crates/workloop-core/src/capacity.rs:365-409`,
  `crates/workloop-exec/src/remote_verify.rs:526-541`); a proven ledger
  with zero start ordinals or a verified `start_admission_refused` answer
  releases the slot (the endpoint admitted no writer). Orphan recovery,
  capacity projection, FIFO admission and `remote_slot_busy` therefore
  agree and cannot settle or admit over an unproven prepared run.
- **Orphan recovery honors the fail-closed slot predicate.** Settlement
  and slot release in `recover_orphan_run` require
  `!run_holds_execution_slot(&run)`; a stop_receipt carried on a run the
  predicate still holds as possibly live (a prepared run with spent
  start) is dropped before stop reconciliation rather than inherited as
  proof, and only a bound stopped receipt from the endpoint settles
  lost (`crates/workloop-exec/src/remote_verify.rs:4246-4446`,
  `crates/workloop-core/src/capacity.rs:365-409`).
- **Bounded fairness and capacity accounting.** Queue order is the durable
  subject enqueue sequence (mint sequence fallback), tie-broken by
  verification id (`crates/workloop-exec/src/remote_verify.rs:1292-1321`,
  `:2106-2136`), with legacy run details backfilled/frozen before any
  mutable `updated_seq` advance (`crates/workloop-store/src/sqlite.rs:453-530`,
  `crates/workloop-exec/src/remote_verify.rs:2318`, `:4256`), so a waiting
  run cannot lose its FIFO position across wait persists, and adopted
  provenance sequences allocated from the global
  event sequence domain (`crates/workloop-exec/src/request_v2.rs:387`,
  `crates/workloop-exec/src/supervisor.rs:2826`), and legacy `adopted_artifacts`
  rows once re-anchored at store open through the idempotent `store_meta`
  marker (`crates/workloop-store/src/sqlite.rs:378-447`, `:2296`) so cross-subject FIFO
  comparison and `queue_age_events` (`crates/workloop-core/src/projection.rs:2028-2030`)
  share one durable clock,
  and both `queue_ahead` and projection waiters exclude slot holders and
  non-driveable orphan subjects
  (`crates/workloop-exec/src/remote_verify.rs:2106-2136`,
  `crates/workloop-core/src/projection.rs:1928-1947`,
  `crates/workloop-core/src/capacity.rs:305-362`). A head waiter persists
  position 1 (`crates/workloop-exec/src/remote_verify.rs:2673-2699`).
  Positions and wait/service times use recorded timestamps with saturating
  subtraction (`:552-627`), deterministic refusals close their
  queue-wait/release timing at mint (`:1323-1329`), and the projection's
  `normal_slot_wait`/`queued` split asks the same fail-closed
  `remote_slot_busy` probe for healthy Invocation bindings as for live
  verification holders (`crates/workloop-core/src/projection.rs:1996-2010`).
  No global capacity slot is claimed, no priority
  lane or pool is added, and the read-only projection derives queue metrics
  from durable rows (`crates/workloop-core/src/projection.rs:1907-2110`;
  corrupt run rows still error in `crates/workloop-store/src/sqlite.rs:5141-5236`).
- **Orphan/wedge classification matches driveability.** The shared
  `verification_subject_orphan_reason` predicate mirrors `handoff_seed`'s
  handoff/invocation/execution/Work/request/spec gates and adopted-work
  approved-spec/prefix gates (`crates/workloop-core/src/capacity.rs:305-362`,
  `crates/workloop-exec/src/supervisor.rs:2947-2968`,
  `crates/workloop-exec/src/supervisor.rs:2598-2675`), and adopted live
  runs are skipped by handoff orphan recovery
  (`crates/workloop-exec/src/supervisor.rs:2462-2469`). The contract
  (`docs/remote-executor.md:145-187`) states that scope explicitly: a
  handoff-backed live run with no driveable subject is recovered, while an
  adopted-prefix live run whose Work or approved spec is missing is a
  `wedge_orphaned_subject` holding its slot fail-closed only until operator
  action (no automatic dead-incarnation settlement is reachable), not an
  automatically recovered orphan or FIFO waiter.
- **Observability reasons are bounded and fail-closed.** Queue wait reasons
  are the transient `slot_busy` deferral class plus a stable queue-head note
  (`crates/workloop-exec/src/remote_verify.rs:2662-2725`); failure reasons
  come from bounded `note`/`wait_reason` and orphan classification
  (`crates/workloop-core/src/projection.rs:1983-2042`). No credential or raw
  wire body enters the new metrics
  (`crates/workloop-core/src/capacity.rs:246-295`).
- **Orphan marker writes are binding-scoped.** Orphan recovery writes a
  bound `Inconclusive` marker only over bound-marker rows or terminal rows
  explicitly stale-marked in the live run's `stale_terminal_results` map
  (superseded through the guarded stale-supersede transaction), matching
  the orphan run's recorded `subject_produced` and requirement argv digest;
  unmarked terminal, resolved typed non-verdict/verdict/contested rows and
  rows for another revision/argv are preserved, and a legacy run without
  recorded binding writes nothing (`crates/workloop-exec/src/remote_verify.rs:4451-4526`,
  `:1292-1321`).
- **Guarded verification result write.** `record_evidence` writes every
  result through `record_verification_result_superseding_stale`
  (`crates/workloop-exec/src/remote_verify.rs:3902-4076`,
  `crates/workloop-core/src/work.rs:10371-10485`): the read of the current
  row and the stale-binding evaluation run inside the write transaction,
  a sticky conflict marker is preserved, a contradicting terminal contests,
  and a concurrent terminal committed after the drive snapshot is never
  overwritten.
- **Orphan collected acknowledge is bounded.** The orphan collected arm
  applies the same `deadline + VERIFY_ACKNOWLEDGE_BOUND_SECONDS` settlement
  as the driven collected path
  (`crates/workloop-exec/src/remote_verify.rs:4271-4299`, `:3077-3112`)
  and writes bounded markers on `lost`.

## Shadow verdict 593dae52 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-001 projection queue position excludes `refused:limit_exceeded` waiters | fixed: waiter filter aligns with slot/queue predicates (`crates/workloop-core/src/projection.rs:1928-1947`, `crates/workloop-exec/src/remote_verify.rs:2106-2136`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5447` |
| FIND-002 wedge classification misses execution/Work/request/spec driveability | fixed: shared predicate (`crates/workloop-core/src/capacity.rs:305-362`); adopted runs excluded from handoff orphan recovery (`crates/workloop-exec/src/supervisor.rs:2464-2469`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5519`, `:6273` |
| FIND-003 unknown start / stopping branch unbounded Observe past deadline | fixed and corrected by FIND-019/FIND-023: unproven start follows stop reconciliation and fences mints past deadline+reconcile bound only after a stop and following Observe attempt while holding the slot fail-closed, never a terminal release (`crates/workloop-exec/src/remote_verify.rs:2815-2937`); unproven stop fenced after those attempts past bound (`:2838-2886`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5649`, `:5757` |
| FIND-004 orphan collected ack has no bound | fixed: shares `VERIFY_ACKNOWLEDGE_BOUND_SECONDS` (`crates/workloop-exec/src/remote_verify.rs:4271-4299`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5854` |
| FIND-005 orphan marker overwrites unbound/newer rows | fixed: marker write binding-scoped (`crates/workloop-exec/src/remote_verify.rs:4451-4526`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5955` |
| FIND-006 review record lacks file:line citations | fixed: this record cites real `file:line` claims at current revision (`docs/security/review-policy.md:126-131`) | static citation check (`invariants.json` INV-007) |

## Shadow verdict 4f0afda9 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-013 non-driveable orphan stays queue head and blocks later waiters | fixed: shared core driveability predicate excludes orphaned prepared subjects from both `queue_ahead` and projection positions (`crates/workloop-core/src/capacity.rs:305-362`, `crates/workloop-exec/src/remote_verify.rs:2106-2142`, `crates/workloop-core/src/projection.rs:1928-1947`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6579` |
| FIND-014 clock-only stop fence fires before any stop attempt | fixed: fence requires `request_stop` and a following Observe attempt in driven and orphan-recovery paths (`crates/workloop-exec/src/remote_verify.rs:2838-2886`, `:4372-4437`); first encounter past bound mints RequestStop and adopts bound proof | `crates/workloop-exec/tests/remote_verify_driver.rs:6697` |

## Shadow verdict bca6aa4b disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-015 fresh evidence under drifted environment could not replace stale terminal row (same verdict/typed non-verdict), looping attempts | fixed via the guarded transaction (corrected by FIND-020): `record_evidence` evaluates staleness inside the write transaction (`crates/workloop-exec/src/remote_verify.rs:4042-4076`, `crates/workloop-core/src/work.rs:10371-10485`), preserving conflicting-terminal contest and valid-binding finality | `crates/workloop-exec/tests/remote_verify_driver.rs:6803`, `:6904` |
| FIND-016 orphan recovery omitted driven unknown-start deadline settlement, permanently fenced slot | superseded by FIND-019/FIND-023: orphan recovery now matches the driven fail-closed stop reconciliation/fence while keeping the slot held (`crates/workloop-exec/src/remote_verify.rs:4369-4448`, `:2815-2937`); coordinator-side terminal release is rejected by FIND-019 | `crates/workloop-exec/tests/remote_verify_driver.rs:6989` |

## Shadow verdict 08d01d93 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-018 data: adopted `recorded_seq` allocated from isolated `adopted_artifact` id counter, not the global event sequence domain shared with handoff rows | fixed: both adopted mint sites allocate `recorded_seq` via `tx.alloc_seq()` (`crates/workloop-exec/src/request_v2.rs:387`, `crates/workloop-exec/src/supervisor.rs:2826`), matching handoff allocation (`crates/workloop-exec/src/handoff.rs:389`, `:1394-1404`); FIFO key and age share one durable domain (`crates/workloop-exec/src/remote_verify.rs:1316`, `:2106`, `crates/workloop-core/src/projection.rs:2028-2030`) | `crates/workloop-exec/tests/request_v2_dispatch.rs:6292`, `crates/workloop-exec/src/supervisor.rs:7877` |
| FIND-019 security: unknown-start deadline shortcut released the slot terminal refused without a bound stop proof | fixed: removed the terminal-refusal shortcut in driven, prepared-spent-start, and orphan paths; unproven start commits stop intent, mints RequestStop at deadline, and fences past deadline+reconcile bound only after a following Observe while the slot stays held fail-closed (`crates/workloop-exec/src/remote_verify.rs:2382-2413`, `:2815-2937`, `:4369-4448`, `crates/workloop-core/src/capacity.rs:365-409`, `docs/remote-executor.md:145-187`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5649`, `:6989`, `::stop_requested_answer_observes_bound_proof_before_fencing` |
| FIND-020 concurrency: `record_fresh_verification_result` raw `InsertVerificationResult` outside the guarded write transaction | fixed: removed raw write; single guarded transaction evaluates stale binding against the current row/runs inside the write and preserves terminal/contest rules (`crates/workloop-core/src/work.rs:10371-10485`, `crates/workloop-exec/src/remote_verify.rs:4042-4076`) | `crates/workloop-exec/tests/remote_verify_driver.rs:7083` |

## Shadow verdict 524869e5 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-021 security: `prepared` run with spent non-`limit_exceeded` start ordinal terminal-refused at deadline, releasing slot without bound stop proof | fixed: prepared deadline guard routes spent/unproven starts (and unreadable detail) to durable stop intent + `stopping` + RequestStop and the existing fence while holding the slot fail-closed; only never-started or verified `limit_exceeded` prepared runs refuse (`crates/workloop-exec/src/remote_verify.rs:2382-2413`) | `crates/workloop-exec/tests/remote_verify_driver.rs:3182` (`prepared_spent_start_deadline_reconciles_and_fences_while_holding_slot`), `:3341` (`prepared_unreadable_detail_deadline_fails_closed_without_release`), `:3130` (`a_deadline_with_a_spent_start_reconciles_stop_without_release`) |
| FIND-022 docs: review record overstated the prepared-with-spent-start slot guarantee while the deadline guard still terminal-refused | fixed: guard now holds the claimed guarantee and this record's claims cite the current settling lines (`crates/workloop-exec/src/remote_verify.rs:2382-2413`, `:2815-2937`) | `crates/workloop-exec/tests/remote_verify_driver.rs:3182` (`prepared_spent_start_deadline_reconciles_and_fences_while_holding_slot`); INV-007 citation check |

## Shadow verdict 4ec6ebc6 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-023 concurrency: stop-reconcile fence fires after one RequestStop past the bound without ever issuing Observe to collect a bound stop proof | fixed: `RunDetail.stop_observe_attempted` records a post-RequestStop Observe attempt (`crates/workloop-exec/src/remote_verify.rs:447`, `:2885`, `:4413`), and the fence now requires both a RequestStop and that Observe attempt in driven and orphan paths (`:2838-2867`, `:4372-4408`), so a `stop_requested`/`unknown` stop answer gets an Observe that can adopt the bound stopped proof before any fence | `crates/workloop-exec/tests/remote_verify_driver.rs:7435` (`stop_requested_answer_observes_bound_proof_before_fencing`), `:7497` (`orphan_stop_requested_answer_observes_bound_proof_before_fencing`), `:5649`, `:6141`, `:6989` |
| FIND-024 security: stale terminal row rejected by evidence-reuse check was still treated as final by refusal/loss marker path and after MAX_VERIFY_ATTEMPTS exhaustion | fixed: `record_terminal_inconclusive` writes through the guarded stale-supersede transaction (`crates/workloop-exec/src/remote_verify.rs:4116-4170`), attempt exhaustion supersedes only stale terminal rows via the bounded marker (`:871-887`, `:2218-2299`), and the same-class deferral path uses the same guarded supersede (`:1958-2058`); valid terminal rows and sticky contests stay final (`crates/workloop-core/src/work.rs:10371-10485`) | `crates/workloop-exec/tests/remote_verify_driver.rs:7260` (`stale_terminal_result_is_superseded_by_refusal_marker_not_left_as_proof`), `:7306` (`stale_terminal_result_is_superseded_when_attempt_bound_is_exhausted`), `:7365` (`stale_terminal_result_is_superseded_by_session_deferral_marker`) |

## Shadow verdict 6421f258 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-025 data: legacy `adopted_artifacts` rows retain isolated `adopted_artifact` counter `recorded_seq` after upgrade, so new verification runs take spurious small FIFO keys and distort queue order/age | fixed: `SqliteStore::init` runs a one-time idempotent `migrate_adopted_artifact_sequences` data migration (no schema/format bump), re-anchoring every existing adopted row in stable recorded order to fresh global event sequences and recording the marker in `store_meta`; newly minted rows continue allocating with `alloc_seq` (`crates/workloop-store/src/sqlite.rs:378-447`, `:2296`, `crates/workloop-exec/src/request_v2.rs:387`, `crates/workloop-exec/src/supervisor.rs:2826`) | `crates/workloop-store/src/sqlite.rs:9084` (`legacy_adopted_rows_are_reanchored_to_the_global_event_sequence_domain`), `crates/workloop-exec/tests/request_v2_dispatch.rs:6292` |
| FIND-026 docs: contract claimed every live run with no driveable subject is recovered and an orphan wedge cannot block later driveable waiters, while adopted-prefix runs missing Work/approved spec are skipped by handoff orphan recovery and still hold the endpoint slot | fixed: `docs/remote-executor.md:145-187` now scopes automatic recovery to handoff-backed subjects, states the adopted-prefix operator-dispositioned wedge exception, and qualifies that a slot-holding wedge occupies the slot fail-closed rather than appearing as a queued waiter; the accepted design note in this record matches (`docs/security/reviews/issue-891-verification-scheduling-2026-12-27.md:433-439`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6273` (`adopted_live_run_wedge_classification_and_no_handoff_recovery`); INV-007 citation check |

## Shadow verdict a0a397eb disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-027 security: orphan recovery settled a run carrying any stop_receipt even when `run_holds_execution_slot` still held a prepared spent-start run possibly live, releasing a possibly-live writer without validated stop proof | fixed: `recover_orphan_run` now settles only when `!run_holds_execution_slot` and drops an unvalidated stop_receipt carried by a still-held prepared spent-start run before stop reconciliation/fencing (`crates/workloop-exec/src/remote_verify.rs:4246-4446`, `crates/workloop-core/src/capacity.rs:365-409`) | `crates/workloop-exec/tests/remote_verify_driver.rs:7564` (`orphan_prepared_spent_start_with_stop_receipt_still_holds_slot`) |
| FIND-028 security: orphan recovery preserved existing terminal Pass/Fail rows even when drive rejected them as stale under the current binding at live-run mint, leaving stale proof accepted after the orphan settled lost | fixed: the drive records requirement -> stale environment_digest on the live run detail (`crates/workloop-exec/src/remote_verify.rs:453`, `:747-812`, `:1254`, `:1320`, merged `:1086-1110`), and `record_orphan_inconclusive` supersedes only marked stale terminal rows through the guarded stale-supersede transaction while preserving valid terminal/typed/contested rows and binding scope (`:4451-4526`) | `crates/workloop-exec/tests/remote_verify_driver.rs:7651` (`orphan_recovery_supersedes_stale_terminal_rejected_at_live_run_mint`), `:5955` (`orphan_recovery_preserves_typed_non_verdicts_and_newer_revision_rows`) |

## Shadow verdict 5bf38343 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-029 data: pin-mismatch deferral evaluated evidence reuse against the configured drive endpoint instead of the subject's pinned executor, superseding otherwise valid recorded terminal results with an Inconclusive deferral marker on a configuration mismatch | fixed (corrected by FIND-031): the pinned-executor mismatch path validates request-side binding against the pinned executor's collected runs and the foreign-live-run mismatch path validates the configured pin contract, so the configured endpoint's identity/profile/limits never re-bind the pinned executor's valid evidence (`crates/workloop-exec/src/remote_verify.rs:706-744`, `:838-854`, `:1427-1533`, `:1920-2055`) | `crates/workloop-exec/tests/remote_verify_driver.rs:7707` (`pin_mismatch_deferral_preserves_valid_pinned_executor_terminal_evidence`), `:2003` (`a_reloaded_endpoint_never_retargets_the_pin`), `:7748` (`::live_run_pin_mismatch_defers_without_superseding_terminal_evidence`) |

## Shadow verdict 8ab33f24 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-030 bug: legacy live verification runs never had queue_seq backfilled after upgrade, so queue_key fell back to mutable updated_seq and every record_slot_wait persist could reorder FIFO/projection positions | fixed: one-time idempotent store-open backfill writes `queue_seq = updated_seq` into legacy `verification_runs.detail` JSON (missing/null only; malformed detail untouched) through the `verification_run_queue_seq_backfilled` marker (`crates/workloop-store/src/sqlite.rs:453-530`, `:2296`), and drive merge, drive_run, and orphan recovery freeze `queue_seq` before any persist can advance `updated_seq` (`crates/workloop-exec/src/remote_verify.rs:1086-1110`, `:2318`, `:4256`) | `crates/workloop-store/src/sqlite.rs:9172` (`legacy_verification_runs_backfill_a_stable_queue_seq_at_open`), `crates/workloop-exec/tests/remote_verify_driver.rs:7947` (`legacy_prepared_run_freezes_queue_seq_across_wait_persists`) |

## Shadow verdict 6546b6cd disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-031 security: pin-mismatch deferral bypassed the #891 evidence-reuse binding check, preserving terminal rows under a drifted declaration | fixed: both mismatch paths evaluate the guarded stale-supersede binding instead of passing no context; the pinned-executor mismatch checks request-side declarations against collected runs on the pinned executor (`crates/workloop-exec/src/remote_verify.rs:706-744`, `:1427-1533`, `:1934-1988`), the foreign-live-run mismatch checks the configured pinned contract (`:838-854`), and a stale terminal row is superseded by the bounded deferral marker through the guarded transaction (`:2005-2022`) | `crates/workloop-exec/tests/remote_verify_driver.rs:7793` (`pin_mismatch_deferral_supersedes_terminal_evidence_under_drifted_environment`), `:7833` (`live_run_pin_mismatch_supersedes_terminal_evidence_under_drifted_environment`); valid preserve `:7707`, `:7748` |
| FIND-032 data: `slot_utilization` could exceed 1 for upgraded stores with legacy live runs because `window_start` used only `queued_unix_seconds` while `service_seconds_total` summed every run | fixed: the projection observation window takes the min/max across every recorded queued/ready/acquired/released timestamp, so legacy resumed service intervals without queued timestamps stay inside the denominator (`crates/workloop-core/src/projection.rs:2061-2110`) | `crates/workloop-exec/tests/remote_verify_driver.rs:7880` (`legacy_service_without_queued_timestamp_is_in_utilization_window`) |

## Shadow verdict 0d77850f disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-033 bug: capacity projection computed `held_endpoints` only from live verification runs, marking a prepared waiter `queued` instead of `normal_slot_wait` while a healthy Invocation binding held the endpoint slot | fixed: the prepared wait-class branch asks `remote_slot_busy(tx, endpoint, excluding_verification_id)`, the same fail-closed admission probe the drive uses over both healthy Invocation bindings and other verification runs (`crates/workloop-core/src/projection.rs:1996-2010`), so a healthy binding holder reports `normal_slot_wait` and a free slot still reports `queued` | `crates/workloop-exec/tests/remote_verify_driver.rs:8030` (`prepared_waiter_wait_class_reflects_healthy_invocation_binding_holder`) |
| FIND-034 data: deterministic refusal minted directly in phase `refused` never called `mark_terminal`, leaving queued timing without release/queue-wait and omitting it from `queue_wait_runs` | fixed: `mint_run` calls `detail.mark_terminal(now_unix_seconds)` when `refusal.is_some()` before sealing the row (`crates/workloop-exec/src/remote_verify.rs:1323-1329`), closing `slot_released_unix_seconds` and `queue_wait_unix_seconds` so projection metrics account never-started terminal refusals | `crates/workloop-exec/tests/remote_verify_driver.rs:8164` (`deterministic_refusal_marks_terminal_timing_and_queue_wait_metric`) |
| FIND-035 security: prepared run with absent or undecodable detail was decoded to `RunDetail::default` before its deadline, treated as zero start ordinals and minted an ordinal-0 Start, allowing a conflicting/refused answer to terminal-release the endpoint slot without bound stop proof | fixed: `drive_run`'s prepared arm detects `prepared_ledger_unproven` (absent/undecodable or no recorded prepare ordinal), commits stop intent + `stopping`, preserves the stale-terminal map through the rewrite, and mints RequestStop without any Start mint (`crates/workloop-exec/src/remote_verify.rs:2634-2655`, `:2321-2326`); the pre-drive resume block refuses to normalize that prepared detail into a decodable default (`:1086-1110`) | `crates/workloop-exec/tests/remote_verify_driver.rs:8199` (`prepared_unreadable_detail_before_deadline_fails_closed_without_start_mint`) |

## Shadow verdict 324c31506218 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-043 security: `run_holds_execution_slot` did not mirror the prepared-ledger fail-closed rule, so a decodable `prepared` detail without a `prepare` ordinal (`{}` / `{"op_counts":{}}`) was treated as not holding the endpoint slot, letting orphan recovery settle `lost` without bound stop proof and peer admission/projection treat it as no-writer/queued | fixed: the core prepared branch requires a recorded prepare ordinal before considering start counts, else holds the slot fail-closed exactly like `RunDetail::prepared_ledger_unproven`; only a proven ledger with no spent start or verified `start_admission_refused` releases (`crates/workloop-core/src/capacity.rs:365-409`, drive predicate `crates/workloop-exec/src/remote_verify.rs:526-541`); capacity/projection/orphan recovery share the predicate | `crates/workloop-exec/tests/remote_verify_driver.rs:8435` (`prepared_empty_detail_orphan_holds_slot_without_stop_proof`), `:8292` (`prepared_corrupt_detail_holder_is_not_classified_queued`), unit matrix `crates/workloop-exec/src/remote_verify.rs:4625` (`slot_hold_is_fail_closed_and_released_by_stop_proof`) |
| FIND-044 bug: a prepared deadline refusal after a verified `refused:limit_exceeded` start admission was not marked `refused_before_remote_start`, so `refused_before_remote_start()` returned false and each slot-contention refusal consumed `MAX_VERIFY_ATTEMPTS`, stranding the requirement pending | fixed: the prepared deadline guard marks both `never_started` and verified `start_admission_refused` refusals with `refused_before_remote_start=true` and the never-started deadline note (`crates/workloop-exec/src/remote_verify.rs:2382-2413`); the core predicate also recognizes durable `start_admission_refused` proof for pre-fix rows (`crates/workloop-core/src/executor.rs:2289-2341`) while spent/unproven starts and other refusals remain attempt-consuming | `crates/workloop-exec/tests/remote_verify_driver.rs:8544` (`prepared_limit_exceeded_deadline_refusals_free_the_attempt_bound`), `crates/workloop-exec/src/remote_verify.rs:4746` (`pre_launch_refusal_recognition`) |

## Pi invariants review disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-007 high: proven-live unknown-start terminal shortcut released slot without stop proof | fixed: clear unproven flag on proven live and require `slot_acquired_unix_seconds.is_none()` (`crates/workloop-exec/src/remote_verify.rs:2903-2912`, `:2791-2799`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6141` |
| FIND-008 medium: adopted driveability branches untested | fixed: adopted/non-adopted/spec/prefix/supervisor skip regression (`crates/workloop-core/src/projection.rs:1907-2110`, `crates/workloop-exec/src/supervisor.rs:2464-2469`); manifest unknowns records adopted wedge hold | `crates/workloop-exec/tests/remote_verify_driver.rs:6273` |
| FIND-009 low: head waiter persisted later-waiter count+1 | fixed: head fallback is position 1 (`crates/workloop-exec/src/remote_verify.rs:2673-2699`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6206` |
| FIND-010 high: corrupt prepared orphan released slot without proof | fixed: `recover_orphan_run` uses `run_holds_execution_slot` fail-closed predicate (`crates/workloop-exec/src/remote_verify.rs:4266-4270`, `crates/workloop-core/src/capacity.rs:365-409`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6462` |
| FIND-011 medium: limit_exceeded prepared orphan stop-fenced slot wedge | fixed: same predicate treats it as no-writer and settles lost without stop ops (`crates/workloop-core/src/capacity.rs:375-406`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6505` |
| FIND-012 low: manifest omitted tests/behavior | fixed: manifest lists all added/changed tests and limit_exceeded slot behavior; `check-manifest.py --findings --require-findings` passed | manifest check |
| FIND-036 medium: pre-drive reject-map gate applied phase-independently to corrupt non-prepared detail, dropping the stale-terminal map on resumed started/collected runs | fixed: the pre-persist skip is scoped to prepared detail only (`crates/workloop-exec/src/remote_verify.rs:1086-1110`), non-prepared corruption keeps guarded normalization, and `RunDetail::decode` salvages only the marker binding scope (produced, argv digests, stale-terminal map, queue_seq, stop_fenced=true) from a corrupt JSON object (`:457-518`) so orphan recovery still supersedes marked stale rows | `crates/workloop-exec/tests/remote_verify_driver.rs:8328` (`corrupt_non_prepared_detail_resume_persists_stale_terminal_map_for_orphan_supersede`) |
| FIND-037 low: review record's stale-terminal bullet retained pre-delta line citations | fixed: all citations in that bullet synchronized to current lines (`crates/workloop-exec/src/remote_verify.rs:706-744`, `:1427-1533`, `:1934-2058`, `:838-854`, `:713-721`, `:2025-2052`, `:453`, `:747-812`, `:1254`, `:1320`, `:4451-4526`) | INV-007 static citation check |
| FIND-038 low: prepared corrupt-detail run held fail-closed by run_holds_execution_slot was classified queued instead of a holder | fixed: prepared queued/normal split is gated by `!slot_holder` so a prepared run the fail-closed predicate holds falls through to `in_service` (`crates/workloop-core/src/projection.rs:1996-2011`) | `crates/workloop-exec/tests/remote_verify_driver.rs:8287` (`prepared_corrupt_detail_holder_is_not_classified_queued`); `:8030` (`prepared_waiter_wait_class_reflects_healthy_invocation_binding_holder`) |
| FIND-039 low: stale-terminal bullet and FIND-028 row cited conflicting line ranges for the stale-map construction | fixed: both cite the current `stale_terminal_results` construction and persistence block (`crates/workloop-exec/src/remote_verify.rs:747-812`, `:1254`, `:1320`) | INV-007 static citation check |
| FIND-040 low: manifest `tests.executed` omitted cumulative changed workloop-store tests | fixed: ran and recorded `cargo test -p workloop-store` passed alongside core/exec suites and fmt/build/clippy in `tests.executed` | manifest check (`check-manifest.py --findings --require-findings`) |
| Pi residual R-1 medium: a decodable prepared detail with no prepare ordinal (`{}` / `{"op_counts":{}}`) was treated as proven never-started and could mint ordinal-0 Start then terminal-release on refused/conflicting_replay | fixed: `RunDetail::prepared_ledger_unproven` rejects absent/unparseable detail and decodable detail without a prepare op count (`crates/workloop-exec/src/remote_verify.rs:520-541`), applied in the pre-drive skip (`:1086-1110`), drive_run prologue (`:2321-2326`), deadline guard (`:2382-2395`), and prepared fail-closed arm (`:2642-2647`); empty-object/empty-op_counts cases added to the regression test | `crates/workloop-exec/tests/remote_verify_driver.rs:8199` (`prepared_unreadable_detail_before_deadline_fails_closed_without_start_mint`) |
| Pi residual R-2 low: corrupt detail salvage dropped `queue_seq` and `stop_fenced=true` | fixed: `salvage_binding` preserves the durable FIFO `queue_seq` and only `stop_fenced == true` (fail-closed, never fail-open) (`crates/workloop-exec/src/remote_verify.rs:511-516`), with corrupt-resume FIFO key assertion | `crates/workloop-exec/tests/remote_verify_driver.rs:8328` (`corrupt_non_prepared_detail_resume_persists_stale_terminal_map_for_orphan_supersede`) |

Pi context checks resolved: `mint_and_issue` persists before send
(`crates/workloop-exec/src/remote_verify.rs:2063-2088`); `handoff_seed`
gates match the shared predicate (`crates/workloop-exec/src/supervisor.rs:2947-2968`);
unparseable run detail fails closed on reuse limits
(`crates/workloop-exec/src/remote_verify.rs:1490-1505`); scoped `--work`
passes skip orphan recovery by design
(`crates/workloop-exec/src/supervisor.rs:2494-2496`) and the unscoped sweep
owns it; cited diff-out lines checked
(`docs/security/review-policy.md:33-45`, `:126-131`).

| FIND-045 low: review record FIND-026 row self-citation pointed at shifted lines, not the accepted design note | fixed: updated to the current accepted-note range (`docs/security/reviews/issue-891-verification-scheduling-2026-12-27.md:433-439`) | INV-007 citation check |
| FIND-046 low: review record mirror-test citation retained pre-delta `remote_verify.rs:4505-4548` range | fixed: updated to the current mirror-test range (`crates/workloop-exec/src/remote_verify.rs:4702-4738`) | INV-007 citation check |

## Findings and disposition

No surviving trust-boundary findings. Accepted design notes:

- A driveable stop-fenced verification run keeps the endpoint slot held
  fail-closed until dead-incarnation settlement or operator recovery
  (`crates/workloop-exec/src/remote_verify.rs:2831-2867`,
  `crates/workloop-core/src/capacity.rs:371-374`); no verification fence exists in this
  change. An adopted live run missing Work/approved spec has no such
  dead-incarnation path and stays `wedge_orphaned_subject` awaiting
  operator action only.
- `verification_metrics.slot_utilization` pools recorded service time over
  per-endpoint observation windows (`crates/workloop-core/src/projection.rs:353-365`,
  `:2045-2110`); each endpoint's window spans its recorded queue/slot
  timestamps, including legacy resumed service intervals, so numerator
  and denominator share endpoint-slot scope and retained multi-endpoint
  runs cannot exceed 1 (no multi-endpoint slot pool is authorized by
  `docs/capacity-model-decision.md:15-21`).
- During a pin mismatch to another remote executor the configured drive
  does not hold that executor's endpoint identity/profile/sealed limits,
  so only the request-side declaration binding (artifact, produced,
  repository, command set, argv, egress, writable paths, enforcement) is
  re-bound against collected runs under the pinned executor
  (`crates/workloop-exec/src/remote_verify.rs:706-744`, `:1427-1533`);
  endpoint-side contract checks resume when the configured endpoint owns
  the pin, and the configured endpoint can never re-bind the pinned
  executor's evidence against its own identity/limits. Local-target pin
  mismatches and unwired drives preserve existing rows because no remote
  collected evidence contract exists to judge them (`:713-721`,
  `:2025-2052`).

## Shadow verdict 3660f19ad355 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-047 data: `slot_utilization` summed service intervals across every stored run regardless of `endpoint_id` and divided by one global timestamp span, while queue positions are per endpoint; overlapping retained runs from different endpoints could report utilization above 1 | fixed: observation windows are tracked per endpoint and summed as the pooled slot-time denominator (`crates/workloop-core/src/projection.rs:353-365`, `:2045-2110`), so numerator and denominator share endpoint-slot scope and valid single-slot endpoints stay within `[0, 1]` | `crates/workloop-exec/tests/remote_verify_driver.rs:8616` (`slot_utilization_uses_per_endpoint_observation_windows`) |
| FIND-048 security: a terminal verdict rejected as stale under the current binding was only recorded in the run's `stale_terminal_results` map, leaving the old Pass/Fail row standing as proof while the replacement run was live or wedged | fixed: the drive supersedes only the exact rejected digest through the guarded stale-supersede transaction on early deterministic refusal and again before returning whenever no fresh result replaced it — including a still-live/wedged replacement run (`crates/workloop-exec/src/remote_verify.rs:747-812`, `:932-944`, `:1112-1146`, `:2209-2299`); a concurrent newer terminal/conflict row with a different digest is preserved/contested, fresh same-verdict/typed evidence replaces the stale row, and refusal/loss/exhaustion/orphan paths keep naming their reason | `crates/workloop-exec/tests/remote_verify_driver.rs:8666` (`stale_terminal_result_is_superseded_while_replacement_run_is_live`), `:8717` (`stale_terminal_result_is_superseded_on_early_deterministic_refusal`), updated `:7651`, `:8199`; concurrency/contest regressions `:7083`, `:5339` |

## Pi invariants review round-6 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-049 low: review record disposition rows kept pre-delta `remote_verify.rs` / `projection.rs` line numbers alongside updated Scope lines | fixed: all code citations in the record were re-mapped positionally from the disposition line's preceding file context to current working-tree lines (`crates/workloop-exec/src/remote_verify.rs:2218-2299`, `:1086-1110`, `:4451-4526`, `:2815-2937`, `:2838-2886`, `crates/workloop-core/src/projection.rs:1907-2110`); positional mapping avoids the prior last-path-in-line context bug | INV-007 static citation check; `crates/workloop-exec/tests/remote_verify_driver.rs:8717` covers the early refusal path flagged as unverified context |

## Pi invariants review round-7 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-050 medium: stale supersede pre-check ran outside the write transaction and the guarded closure did not re-check the expected digest; concurrent different-digest terminal row could be replaced and code assumed a history prefix | fixed: storage enforces one row per `(artifact_id, requirement)` via upsert (`crates/workloop-store/src/sqlite.rs:8762-8785`), so the lookup is the unique current row; the guarded closure now re-checks `recorded_row.environment_digest == expected_digest` inside the write transaction before the reuse-binding check (`crates/workloop-exec/src/remote_verify.rs:2276-2296`) | `crates/workloop-exec/tests/remote_verify_driver.rs:8788` (`stale_terminal_result_supersede_preserves_concurrent_different_digest`), existing concurrency/contest `:7083`, `:5339`; early refusal `:8717` |
| FIND-051 low: accepted `slot_utilization` bullet was concatenated with the pin-mismatch bullet without a newline | fixed: restored the bullet line break after `docs/capacity-model-decision.md:15-21` | INV-007 formatting/citation check |

## Shadow verdict 147af9af4c15 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-052 data: legacy pre-pin local Pass/Fail rows have no `verification_runs` row (local runner never creates one), so wiring a remote drive classified them stale and superseded them under the reuse check | fixed: legacy local evidence is recognized only by exact local hygiene environment-digest equality or a subject with no verification_runs at all (`crates/workloop-exec/src/remote_verify.rs:766-785`), preserving it under #506 without minting/superseding while remote digests matching neither still go through reuse/stale supersede | `crates/workloop-exec/tests/remote_verify_driver.rs:8856` (`legacy_local_terminal_result_is_preserved_with_remote_drive_wired`), `:8975` (`partial_legacy_local_result_survives_sibling_remote_run`), `:9044` (`stale_remote_terminal_result_with_parsed_sibling_run_is_superseded`), `:9109` (`unpinned_legacy_local_result_survives_sibling_prepared_run`), existing `crates/workloop-exec/tests/handoff_contract.rs:3477` |
| FIND-053 security: drive returns early via `mint_run(...)?` and `None => return Ok(())` arms before the end-of-drive guarded stale supersede, so a mint/staging error could leave a rejected Pass/Fail standing as proof | fixed: a drop guard armed immediately after the stale scan supersedes the exact rejected digest on every return or error path (`crates/workloop-exec/src/remote_verify.rs:813-827`, `:2178-2207`), including mint/staging faults and `mint_run` None arms, while fresh results and specific terminal markers change the digest so the guard is a no-op | `crates/workloop-exec/tests/remote_verify_driver.rs:8919` (`stale_terminal_result_is_superseded_when_mint_faults`), existing early-refusal and live-replacement regressions `:8666`, `:8717` |
| FIND-054 docs: contract said adopted live wedge held until dead-incarnation settlement or operator disposition, but handoff orphan recovery skips adopted-prefix runs and adopted driving skips missing Work/approved spec, so no dead-incarnation path is reachable | fixed: `docs/remote-executor.md:151-158` and this record state operator disposition only with no automatic dead-incarnation settlement path (`crates/workloop-exec/src/supervisor.rs:2462-2469`, `:2626-2632`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6273` (`adopted_live_run_wedge_classification_and_no_handoff_recovery`); INV-007 citation check |

## Pi invariants review round-8 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-055 medium: legacy-local predicate was too broad (pin-only / any parsed sibling run) and could preserve stale remote terminal rows as local | fixed: local classification now requires exact `hygiene_verification_env_digest` match or `attempts.is_empty()` (`crates/workloop-exec/src/remote_verify.rs:766-785`); pin-only and parsed-sibling disjuncts removed | `crates/workloop-exec/tests/remote_verify_driver.rs:9044` (`stale_remote_terminal_result_with_parsed_sibling_run_is_superseded`), `:9109` (`unpinned_legacy_local_result_survives_sibling_prepared_run`), `:8975` |
| FIND-056 low: manifest `tests.executed` omitted store/handoff_contract/request_v2_dispatch/supervisor suites referenced by FIND-040 | fixed: ran and recorded workloop-store, handoff_contract (64), request_v2_dispatch (319), supervisor:: (33 on rerun after one timing-sensitive failure), core (135), remote_verify_driver (106), remote_verify unit (3), fmt/build/clippy | manifest `tests.executed`; `check-manifest.py --findings --require-findings` |
| FIND-057 low: FIND-054 docs citation overbroad and FIND-052 code citation unfocused/shifted after predicate edit | fixed: rebuilt all record line citations from HEAD against final working tree; FIND-052 cites `:766-785`, FIND-054 cites `docs/remote-executor.md:151-158`, guard/struct/tests cite current lines | INV-007 static citation check / rebuilt positional citation mapping |

## Shadow verdict 4ee0a20de92b disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-058 bug: legacy pre-pin local terminal rows were recognized as preserved only in the drive scan, while guarded stale-supersede paths (`record_deferral`, `record_terminal_inconclusive`, `record_evidence`, `supersede_stale_terminal_markers`) ran the remote reuse check, classified the local row stale, and overwrote it with a deferral/terminal marker on a sibling's transient failure | fixed: one shared `legacy_local_terminal_evidence` predicate (`crates/workloop-exec/src/remote_verify.rs:4528-4557`) recognizes the #506 local contract (same argv/produced, terminal non-marker, no remote runs or exact local hygiene digest), and `recorded_terminal_row_is_stale` (`:4559-4591`) keeps it settled on every guarded stale-supersede path (`:766-785`, `:2010`, `:2284-2285`, `:4047-4048`, `:4155-4156`) while remote rows still go through evidence reuse | `crates/workloop-exec/tests/remote_verify_driver.rs:9197` (`legacy_local_result_survives_sibling_deferral_and_refusal_markers`), `:9258` (`legacy_local_result_survives_sibling_collected_evidence`), `:9336` (`legacy_local_pass_contests_contradicting_fresh_remote_fail`) |

The five kept-open findings from earlier verdicts were rechecked at this
head: `slot_utilization` per-endpoint windows (`4a6b2478`, test `:8616`),
stale terminal supersede while live (`705790a3`/`e1a799f1`, test `:8666`),
adopted-wedge operator-disposition-only contract (`e1a799f1`,
`docs/remote-executor.md:151-158`), mint-fault drop guard (`e1a799f1`, test
`:8919`), and legacy local scan preservation (`e1a799f1`, now extended to
all guarded stale-supersede paths by FIND-058). Residual boundary:
`record_orphan_inconclusive` supersedes only terminal rows explicitly
listed in a run detail's `stale_terminal_results` map; the fixed drive
scan never places legacy local evidence in that map, so new runs preserve
it, but a `stale_terminal_results` map persisted by a pre-fix build could
still supersede a legacy local row during post-upgrade orphan recovery.

## Pi invariants review round-9 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| MINOR test gap: local Pass with a contradicting fresh remote Fail for the same requirement was not pinned | fixed: fresh Fail reaches the ordinary guarded rules (legacy local is non-stale), so the slot resolves to the sticky conflict marker rather than preserving the local Pass as proof (`crates/workloop-exec/tests/remote_verify_driver.rs:9336`) | `legacy_local_pass_contests_contradicting_fresh_remote_fail` |
| MINOR manifest `head_sha`/summary verdict list/`tests.executed` drift; duplicate doc comment in new test | fixed: `head_sha` now `e1a799f1de92cefee5009171eb5e454c8b97b51e`, summary verdict list includes `4ee0a20de92b` and pi round-8, executed suites restored with current results, duplicate doc comment removed; drive scan's predicate re-applies the existing argv/produced/terminal/non-marker guards, so no scan behavior changes unrecorded | manifest `check-manifest.py --findings --require-findings`; `cargo fmt --check` |
| FIND-059 low: residual boundary (pre-fix run detail `stale_terminal_results` could still supersede a legacy local row during post-upgrade orphan recovery) was not recorded in manifest unknowns/invariants residual risks | fixed: recorded in manifest `unknowns`/`risks`, invariants `residual_risks`, and the FIND-058 section above; new drives never place legacy local evidence in the stale map | manifest `check-manifest.py --findings --require-findings` |
