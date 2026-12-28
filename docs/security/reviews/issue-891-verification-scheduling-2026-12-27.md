# Per-change security review — issue #891 (verification slot scheduling, recovery and metrics)

- **Reviewed head**: current `issue-891-agent` working tree (base `3144fc73`,
  PR commits through `9c15f1da` plus the shadow-verdict `6546b6cd` fixes
  in this working tree).
- **Verdict**: **pass** — self-review against
  `docs/security/audit-checklist.md` found no surviving trust-boundary
  defect. Shadow verdicts `593dae52`, `4f0afda9`, `bca6aa4b`,
  `08d01d93`, `524869e5`, `4ec6ebc6`, `6421f258`, `a0a397eb`, `5bf38343`,
  `8ab33f24`, `6546b6cd`, and pi invariants review findings are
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
sequence (`crates/workloop-exec/src/remote_verify.rs:1127-1156`,
`:1934-1964`), so newer arrivals cannot overtake older prepared waiters.
`queue_ahead` and the projection waiter positions share the fail-closed
slot predicate and the shared driveability predicate
(`crates/workloop-core/src/capacity.rs:305-362`,
`crates/workloop-core/src/projection.rs:1908-1944`,
`crates/workloop-exec/src/remote_verify.rs:1934-1964`), so an orphaned
non-driveable subject is a capacity wedge rather than a queue head. A
`prepared` run that already spent a start ordinal is reconciled instead of
deferring against its own unproven residue
(`crates/workloop-exec/src/remote_verify.rs:2409-2574`); an `unknown` start
receipt moves to observation-driven reconciliation in `started`
(`:2552-2560`), and at the deadline a prepared run with any spent/unproven
start or unreadable detail joins the same stop reconciliation rather than
terminal-refusing (`:2154-2188`); an `unknown` start proves no writer
absent, so the run is driven through stop reconciliation and the
stop-reconcile fence while the slot stays held fail-closed
(`:2576-2698`, `:4007-4207`), never a coordinator-side terminal release;
once proven live (`running`/`exited`) the unproven-start flag clears
(`:2664-2673`). A verified
`refused:limit_exceeded` answer is transient backpressure and does not hold
the slot against peers while parked
(`crates/workloop-exec/src/remote_verify.rs:2537-2542`,
`crates/workloop-core/src/capacity.rs:375-394`). The
stop-reconcile fence waits for at least one `request_stop` and a following
`observe` attempt (`crates/workloop-exec/src/remote_verify.rs:2599-2647`,
`:4133-4198`), so a run first observed after
downtime still asks a healthy endpoint to stop, observes for the bound
proof before any fence, and keeps the slot held fail-closed once fenced;
its post-stop Observe progress is recorded in the mirrored detail
(`crates/workloop-exec/src/remote_verify.rs:447`,
`crates/workloop-core/src/capacity.rs:206-238`). A live run with no driveable
subject is recovered by `recover_orphan_run`
(`crates/workloop-exec/src/remote_verify.rs:4007-4207`,
`crates/workloop-exec/src/supervisor.rs:2462-2504`) using
the fail-closed `run_holds_execution_slot` predicate
(`crates/workloop-core/src/capacity.rs:365-394`); adopted-head runs are
skipped by the handoff orphan path
(`crates/workloop-exec/src/supervisor.rs:2464-2469`). Recorded terminal
results are reused only when collected `verify-result/1` evidence re-parses
and binds the same revision, argv, environment declaration, repository,
endpoint identity and sealed limits (`crates/workloop-exec/src/remote_verify.rs:1255-1361`);
a pin-mismatch deferral to another remote executor still validates the
request-side binding (artifact, produced commit, repository, command set,
argv, egress hosts, writable paths, honest enforcement) against collected
runs recorded under that pinned executor without re-binding the configured
endpoint's identity/profile/limits, and the foreign-live-run mismatch
branch validates the configured pin contract (`:625-663`, `:720-736`,
`crates/workloop-exec/src/remote_verify.rs:1748-1883`);
unparseable detail fails closed on the limits seal (`:1318-1333`), and
fresh evidence superseding a stale terminal row writes only through the
single guarded transaction that evaluates staleness on the current row
(`crates/workloop-core/src/work.rs:10371-10485`,
`crates/workloop-exec/src/remote_verify.rs:3803-3837`). A stale terminal
row rejected by that reuse check is never left as accepted proof:
refusal/loss markers (`crates/workloop-exec/src/remote_verify.rs:3877-3931`),
deferral markers (`:1786-1886`), and attempt exhaustion (`:753-768`,
`:2013-2078`) all supersede it through the same guarded transaction while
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
(`crates/workloop-exec/src/remote_verify.rs:956-968`, `:2096`, `:4017`).
Durable queue-wait, service-time, slot utilization, age, failure-reason
and stop-fenced fields land in the capacity projection
(`crates/workloop-core/src/capacity.rs:246-295`,
`crates/workloop-core/src/projection.rs:1898-2099`); the observation
window spans every recorded queued/ready/acquired/released timestamp so a
legacy resumed run without `queued_unix_seconds` still contributes its
service interval to the utilization denominator
(`crates/workloop-core/src/projection.rs:2044-2083`). No slot count,
capacity model or budget-accounting rule is changed
(`docs/capacity-model-decision.md:15-21`).

## Invariants checked at the settling code

- **Trust boundary and stale evidence.** Additive run-detail members
  (`crates/workloop-exec/src/remote_verify.rs:311-454`) mirror into
  `RunSlotDetail` with `#[serde(default)]`
  (`crates/workloop-core/src/capacity.rs:206-238`); wrong-typed members
  fail the whole decode and the slot probe fails closed holding the slot
  (`crates/workloop-core/src/capacity.rs:365-394`, mirror test
  `crates/workloop-exec/src/remote_verify.rs:4386-4429`). Reuse
  (`crates/workloop-exec/src/remote_verify.rs:1255-1361`) re-parses
  `VerifyResultV1` and requires the collected evidence to bind the same
  verification identity, artifact, produced commit, repository, command-set
  digest, profile, egress set, writable paths, enforcement, recorded
  environment digest, endpoint identity and sealed limits; a stale revision
  or drifted environment is history and mints a fresh attempt, and a
  contradicting verdict contests rather than passing.
- **Single writer and duplicate start.** The FIFO gate only defers a
  *first* start mint (`crates/workloop-exec/src/remote_verify.rs:2409-2574`);
  a run that already spent a start ordinal re-mints under a fresh ordinal
  and the endpoint's own admission/replay fence answers (`:2426-2574`).
  `start_admission_refused` is set only from a verified
  `refused:limit_exceeded` receipt (`:2537-2542`), clears before every fresh
  start mint (`:2499-2518`), and a crash/fault leaves it false so a
  possibly-live start fails closed; `mint_and_issue` persists detail before
  sending (`:1891-1916`). The endpoint answers `limit_exceeded` only after
  checking live occupancy and before committing start intent
  (`crates/workloop-executor/src/service.rs:1660-1684`).
- **No release without bound proof.** `started`/`stopping` and
  `prepared`-with-spent-start runs keep the slot until a `stopped` receipt
  whose proof binds the recorded incarnation
  (`crates/workloop-core/src/capacity.rs:365-394`); `recover_orphan_run`
  uses the same fail-closed predicate
  (`crates/workloop-exec/src/remote_verify.rs:4027-4031`), and only
  no-writer phases settle `lost`. At the prepared deadline the guard
  routes any spent/unproven start or unreadable detail into stop intent
  and `stopping`, terminal-refusing only runs proven never-started
  (`crates/workloop-exec/src/remote_verify.rs:2154-2188`). The stop-fenced
  state mints no further stop/observe operations and never fabricates a
  stopped receipt (`:2592-2628`, `:4130-4169`), and it only fires after a
  stop attempt plus a following Observe attempt (`:2599-2647`,
  `:4133-4198`). An unknown-start run never
  settles terminal without a bound stop proof: the deadline commits stop
  intent and mints `request_stop` (`:2632-2647`), then the fence holds the
  slot fail-closed. A foreign serving incarnation loses the run without
  adopting evidence or sending a stop under the dead incarnation
  (`:4113-4130`).
- **Stale terminal rows never remain accepted proof.** A terminal row
  rejected by the reuse binding check is superseded by the bounded marker
  through `record_verification_result_superseding_stale` inside the write
  transaction on the refusal/loss path
  (`crates/workloop-exec/src/remote_verify.rs:3877-3931`), the deferral
  path (`:1786-1886`), and attempt exhaustion (`:753-768`, `:2013-2078`),
  while a valid same-binding terminal row or sticky conflict marker is
  preserved (`crates/workloop-core/src/work.rs:10371-10485`); a
  pin-mismatch deferral (configured drive endpoint differs from the
  subject's pinned executor) preserves that pinned executor's valid
  terminal evidence without re-binding it against the configured endpoint
  while still checking request-side binding against the pinned executor's
  collected runs (`:625-663`, `:1255-1361`, `:1748-1883`); a foreign
  live-run mismatch validates the configured pinned contract (`:720-736`).
  A drifted declaration row is superseded by the deferral marker through
  the guarded stale-supersede transaction. A legacy or local-target row
  without remote collected evidence keeps the preserve-only deferral
  (`:632-640`, `:1853-1880`). A live run
  minted after rejecting a stale terminal row records its
  requirement -> environment_digest map on the run detail
  (`:453`, `:654-697`, `:1076`, `:1142`), so orphan recovery supersedes
  only those marked stale terminal rows through the guarded
  stale-supersede transaction and preserves valid terminal, typed
  non-verdict and contested rows (`:4092-4167`).
- **Orphan recovery honors the fail-closed slot predicate.** Settlement
  and slot release in `recover_orphan_run` require
  `!run_holds_execution_slot(&run)`; a stop_receipt carried on a run the
  predicate still holds as possibly live (a prepared run with spent
  start) is dropped before stop reconciliation rather than inherited as
  proof, and only a bound stopped receipt from the endpoint settles
  lost (`crates/workloop-exec/src/remote_verify.rs:4007-4207`,
  `crates/workloop-core/src/capacity.rs:365-394`).
- **Bounded fairness and capacity accounting.** Queue order is the durable
  subject enqueue sequence (mint sequence fallback), tie-broken by
  verification id (`crates/workloop-exec/src/remote_verify.rs:1127-1156`,
  `:1934-1964`), with legacy run details backfilled/frozen before any
  mutable `updated_seq` advance (`crates/workloop-store/src/sqlite.rs:453-530`,
  `crates/workloop-exec/src/remote_verify.rs:2096`, `:4017`), so a waiting
  run cannot lose its FIFO position across wait persists, and adopted
  provenance sequences allocated from the global
  event sequence domain (`crates/workloop-exec/src/request_v2.rs:387`,
  `crates/workloop-exec/src/supervisor.rs:2826`), and legacy `adopted_artifacts`
  rows once re-anchored at store open through the idempotent `store_meta`
  marker (`crates/workloop-store/src/sqlite.rs:378-447`, `:2296`) so cross-subject FIFO
  comparison and `queue_age_events` (`crates/workloop-core/src/projection.rs:2016-2018`)
  share one durable clock,
  and both `queue_ahead` and projection waiters exclude slot holders and
  non-driveable orphan subjects
  (`crates/workloop-exec/src/remote_verify.rs:1934-1964`,
  `crates/workloop-core/src/projection.rs:1925-1944`,
  `crates/workloop-core/src/capacity.rs:305-362`). A head waiter persists
  position 1 (`crates/workloop-exec/src/remote_verify.rs:2434-2460`).
  Positions and wait/service times use recorded timestamps with saturating
  subtraction (`:471-546`). No global capacity slot is claimed, no priority
  lane or pool is added, and the read-only projection derives queue metrics
  from durable rows (`crates/workloop-core/src/projection.rs:1898-2099`;
  corrupt run rows still error in `crates/workloop-store/src/sqlite.rs:5141-5236`).
- **Orphan/wedge classification matches driveability.** The shared
  `verification_subject_orphan_reason` predicate mirrors `handoff_seed`'s
  handoff/invocation/execution/Work/request/spec gates and adopted-work
  approved-spec/prefix gates (`crates/workloop-core/src/capacity.rs:305-362`,
  `crates/workloop-exec/src/supervisor.rs:2947-2968`,
  `crates/workloop-exec/src/supervisor.rs:2598-2675`), and adopted live
  runs are skipped by handoff orphan recovery
  (`crates/workloop-exec/src/supervisor.rs:2462-2469`). The contract
  (`docs/remote-executor.md:145-186`) states that scope explicitly: a
  handoff-backed live run with no driveable subject is recovered, while an
  adopted-prefix live run whose Work or approved spec is missing is a
  `wedge_orphaned_subject` holding its slot fail-closed until
  dead-incarnation settlement or operator disposition, not an automatically
  recovered orphan or FIFO waiter.
- **Observability reasons are bounded and fail-closed.** Queue wait reasons
  are the transient `slot_busy` deferral class plus a stable queue-head note
  (`crates/workloop-exec/src/remote_verify.rs:2423-2486`); failure reasons
  come from bounded `note`/`wait_reason` and orphan classification
  (`crates/workloop-core/src/projection.rs:1980-2030`). No credential or raw
  wire body enters the new metrics
  (`crates/workloop-core/src/capacity.rs:246-295`).
- **Orphan marker writes are binding-scoped.** Orphan recovery writes a
  bound `Inconclusive` marker only over bound-marker rows or terminal rows
  explicitly stale-marked in the live run's `stale_terminal_results` map
  (superseded through the guarded stale-supersede transaction), matching
  the orphan run's recorded `subject_produced` and requirement argv digest;
  unmarked terminal, resolved typed non-verdict/verdict/contested rows and
  rows for another revision/argv are preserved, and a legacy run without
  recorded binding writes nothing (`crates/workloop-exec/src/remote_verify.rs:4212-4287`,
  `:1127-1156`).
- **Guarded verification result write.** `record_evidence` writes every
  result through `record_verification_result_superseding_stale`
  (`crates/workloop-exec/src/remote_verify.rs:3663-3837`,
  `crates/workloop-core/src/work.rs:10371-10485`): the read of the current
  row and the stale-binding evaluation run inside the write transaction,
  a sticky conflict marker is preserved, a contradicting terminal contests,
  and a concurrent terminal committed after the drive snapshot is never
  overwritten.
- **Orphan collected acknowledge is bounded.** The orphan collected arm
  applies the same `deadline + VERIFY_ACKNOWLEDGE_BOUND_SECONDS` settlement
  as the driven collected path
  (`crates/workloop-exec/src/remote_verify.rs:4032-4060`, `:2838-2873`)
  and writes bounded markers on `lost`.

## Shadow verdict 593dae52 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-001 projection queue position excludes `refused:limit_exceeded` waiters | fixed: waiter filter aligns with slot/queue predicates (`crates/workloop-core/src/projection.rs:1925-1944`, `crates/workloop-exec/src/remote_verify.rs:1934-1964`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5436` |
| FIND-002 wedge classification misses execution/Work/request/spec driveability | fixed: shared predicate (`crates/workloop-core/src/capacity.rs:305-362`); adopted runs excluded from handoff orphan recovery (`crates/workloop-exec/src/supervisor.rs:2464-2469`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5508`, `:6262` |
| FIND-003 unknown start / stopping branch unbounded Observe past deadline | fixed and corrected by FIND-019/FIND-023: unproven start follows stop reconciliation and fences mints past deadline+reconcile bound only after a stop and following Observe attempt while holding the slot fail-closed, never a terminal release (`crates/workloop-exec/src/remote_verify.rs:2576-2698`); unproven stop fenced after those attempts past bound (`:2599-2647`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5638`, `:5746` |
| FIND-004 orphan collected ack has no bound | fixed: shares `VERIFY_ACKNOWLEDGE_BOUND_SECONDS` (`crates/workloop-exec/src/remote_verify.rs:4032-4060`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5843` |
| FIND-005 orphan marker overwrites unbound/newer rows | fixed: marker write binding-scoped (`crates/workloop-exec/src/remote_verify.rs:4212-4287`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5944` |
| FIND-006 review record lacks file:line citations | fixed: this record cites real `file:line` claims at current revision (`docs/security/review-policy.md:126-131`) | static citation check (`invariants.json` INV-007) |

## Shadow verdict 4f0afda9 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-013 non-driveable orphan stays queue head and blocks later waiters | fixed: shared core driveability predicate excludes orphaned prepared subjects from both `queue_ahead` and projection positions (`crates/workloop-core/src/capacity.rs:305-362`, `crates/workloop-exec/src/remote_verify.rs:1934-1970`, `crates/workloop-core/src/projection.rs:1925-1944`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6568` |
| FIND-014 clock-only stop fence fires before any stop attempt | fixed: fence requires `request_stop` and a following Observe attempt in driven and orphan-recovery paths (`crates/workloop-exec/src/remote_verify.rs:2599-2647`, `:4133-4198`); first encounter past bound mints RequestStop and adopts bound proof | `crates/workloop-exec/tests/remote_verify_driver.rs:6686` |

## Shadow verdict bca6aa4b disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-015 fresh evidence under drifted environment could not replace stale terminal row (same verdict/typed non-verdict), looping attempts | fixed via the guarded transaction (corrected by FIND-020): `record_evidence` evaluates staleness inside the write transaction (`crates/workloop-exec/src/remote_verify.rs:3803-3837`, `crates/workloop-core/src/work.rs:10371-10485`), preserving conflicting-terminal contest and valid-binding finality | `crates/workloop-exec/tests/remote_verify_driver.rs:6792`, `:6893` |
| FIND-016 orphan recovery omitted driven unknown-start deadline settlement, permanently fenced slot | superseded by FIND-019/FIND-023: orphan recovery now matches the driven fail-closed stop reconciliation/fence while keeping the slot held (`crates/workloop-exec/src/remote_verify.rs:4130-4209`, `:2576-2698`); coordinator-side terminal release is rejected by FIND-019 | `crates/workloop-exec/tests/remote_verify_driver.rs:6978` |

## Shadow verdict 08d01d93 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-018 data: adopted `recorded_seq` allocated from isolated `adopted_artifact` id counter, not the global event sequence domain shared with handoff rows | fixed: both adopted mint sites allocate `recorded_seq` via `tx.alloc_seq()` (`crates/workloop-exec/src/request_v2.rs:387`, `crates/workloop-exec/src/supervisor.rs:2826`), matching handoff allocation (`crates/workloop-exec/src/handoff.rs:389`, `:1394-1404`); FIFO key and age share one durable domain (`crates/workloop-exec/src/remote_verify.rs:1151`, `:1934`, `crates/workloop-core/src/projection.rs:2016-2018`) | `crates/workloop-exec/tests/request_v2_dispatch.rs:6292`, `crates/workloop-exec/src/supervisor.rs:7877` |
| FIND-019 security: unknown-start deadline shortcut released the slot terminal refused without a bound stop proof | fixed: removed the terminal-refusal shortcut in driven, prepared-spent-start, and orphan paths; unproven start commits stop intent, mints RequestStop at deadline, and fences past deadline+reconcile bound only after a following Observe while the slot stays held fail-closed (`crates/workloop-exec/src/remote_verify.rs:2154-2188`, `:2576-2698`, `:4130-4209`, `crates/workloop-core/src/capacity.rs:365-394`, `docs/remote-executor.md:145-186`) | `crates/workloop-exec/tests/remote_verify_driver.rs:5638`, `:6978`, `::stop_requested_answer_observes_bound_proof_before_fencing` |
| FIND-020 concurrency: `record_fresh_verification_result` raw `InsertVerificationResult` outside the guarded write transaction | fixed: removed raw write; single guarded transaction evaluates stale binding against the current row/runs inside the write and preserves terminal/contest rules (`crates/workloop-core/src/work.rs:10371-10485`, `crates/workloop-exec/src/remote_verify.rs:3803-3837`) | `crates/workloop-exec/tests/remote_verify_driver.rs:7072` |

## Shadow verdict 524869e5 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-021 security: `prepared` run with spent non-`limit_exceeded` start ordinal terminal-refused at deadline, releasing slot without bound stop proof | fixed: prepared deadline guard routes spent/unproven starts (and unreadable detail) to durable stop intent + `stopping` + RequestStop and the existing fence while holding the slot fail-closed; only never-started or verified `limit_exceeded` prepared runs refuse (`crates/workloop-exec/src/remote_verify.rs:2154-2188`) | `crates/workloop-exec/tests/remote_verify_driver.rs:3171` (`prepared_spent_start_deadline_reconciles_and_fences_while_holding_slot`), `:3330` (`prepared_unreadable_detail_deadline_fails_closed_without_release`), `:3119` (`a_deadline_with_a_spent_start_reconciles_stop_without_release`) |
| FIND-022 docs: review record overstated the prepared-with-spent-start slot guarantee while the deadline guard still terminal-refused | fixed: guard now holds the claimed guarantee and this record's claims cite the current settling lines (`crates/workloop-exec/src/remote_verify.rs:2154-2188`, `:2576-2698`) | `crates/workloop-exec/tests/remote_verify_driver.rs:3171` (`prepared_spent_start_deadline_reconciles_and_fences_while_holding_slot`); INV-007 citation check |

## Shadow verdict 4ec6ebc6 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-023 concurrency: stop-reconcile fence fires after one RequestStop past the bound without ever issuing Observe to collect a bound stop proof | fixed: `RunDetail.stop_observe_attempted` records a post-RequestStop Observe attempt (`crates/workloop-exec/src/remote_verify.rs:447`, `:2646`, `:4174`), and the fence now requires both a RequestStop and that Observe attempt in driven and orphan paths (`:2599-2628`, `:4133-4169`), so a `stop_requested`/`unknown` stop answer gets an Observe that can adopt the bound stopped proof before any fence | `crates/workloop-exec/tests/remote_verify_driver.rs:7424` (`stop_requested_answer_observes_bound_proof_before_fencing`), `:7486` (`orphan_stop_requested_answer_observes_bound_proof_before_fencing`), `:5638`, `:6130`, `:6978` |
| FIND-024 security: stale terminal row rejected by evidence-reuse check was still treated as final by refusal/loss marker path and after MAX_VERIFY_ATTEMPTS exhaustion | fixed: `record_terminal_inconclusive` writes through the guarded stale-supersede transaction (`crates/workloop-exec/src/remote_verify.rs:3877-3931`), attempt exhaustion supersedes only stale terminal rows via the bounded marker (`:753-768`, `:2013-2078`), and the same-class deferral path uses the same guarded supersede (`:1786-1886`); valid terminal rows and sticky contests stay final (`crates/workloop-core/src/work.rs:10371-10485`) | `crates/workloop-exec/tests/remote_verify_driver.rs:7249` (`stale_terminal_result_is_superseded_by_refusal_marker_not_left_as_proof`), `:7295` (`stale_terminal_result_is_superseded_when_attempt_bound_is_exhausted`), `:7354` (`stale_terminal_result_is_superseded_by_session_deferral_marker`) |

## Shadow verdict 6421f258 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-025 data: legacy `adopted_artifacts` rows retain isolated `adopted_artifact` counter `recorded_seq` after upgrade, so new verification runs take spurious small FIFO keys and distort queue order/age | fixed: `SqliteStore::init` runs a one-time idempotent `migrate_adopted_artifact_sequences` data migration (no schema/format bump), re-anchoring every existing adopted row in stable recorded order to fresh global event sequences and recording the marker in `store_meta`; newly minted rows continue allocating with `alloc_seq` (`crates/workloop-store/src/sqlite.rs:378-447`, `:2296`, `crates/workloop-exec/src/request_v2.rs:387`, `crates/workloop-exec/src/supervisor.rs:2826`) | `crates/workloop-store/src/sqlite.rs:9084` (`legacy_adopted_rows_are_reanchored_to_the_global_event_sequence_domain`), `crates/workloop-exec/tests/request_v2_dispatch.rs:6292` |
| FIND-026 docs: contract claimed every live run with no driveable subject is recovered and an orphan wedge cannot block later driveable waiters, while adopted-prefix runs missing Work/approved spec are skipped by handoff orphan recovery and still hold the endpoint slot | fixed: `docs/remote-executor.md:145-186` now scopes automatic recovery to handoff-backed subjects, states the adopted-prefix operator-dispositioned wedge exception, and qualifies that a slot-holding wedge occupies the slot fail-closed rather than appearing as a queued waiter; the accepted design note in this record matches (`docs/security/reviews/issue-891-verification-scheduling-2026-12-27.md:347-349`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6262` (`adopted_live_run_wedge_classification_and_no_handoff_recovery`); INV-007 citation check |

## Shadow verdict a0a397eb disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-027 security: orphan recovery settled a run carrying any stop_receipt even when `run_holds_execution_slot` still held a prepared spent-start run possibly live, releasing a possibly-live writer without validated stop proof | fixed: `recover_orphan_run` now settles only when `!run_holds_execution_slot` and drops an unvalidated stop_receipt carried by a still-held prepared spent-start run before stop reconciliation/fencing (`crates/workloop-exec/src/remote_verify.rs:4007-4207`, `crates/workloop-core/src/capacity.rs:365-394`) | `crates/workloop-exec/tests/remote_verify_driver.rs:7553` (`orphan_prepared_spent_start_with_stop_receipt_still_holds_slot`) |
| FIND-028 security: orphan recovery preserved existing terminal Pass/Fail rows even when drive rejected them as stale under the current binding at live-run mint, leaving stale proof accepted after the orphan settled lost | fixed: the drive records requirement -> stale environment_digest on the live run detail (`crates/workloop-exec/src/remote_verify.rs:453`, `:666-709`, `:1089`, `:1155`, merged `:956-968`), and `record_orphan_inconclusive` supersedes only marked stale terminal rows through the guarded stale-supersede transaction while preserving valid terminal/typed/contested rows and binding scope (`:4212-4287`) | `crates/workloop-exec/tests/remote_verify_driver.rs:7640` (`orphan_recovery_supersedes_stale_terminal_rejected_at_live_run_mint`), `:5944` (`orphan_recovery_preserves_typed_non_verdicts_and_newer_revision_rows`) |

## Shadow verdict 5bf38343 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-029 data: pin-mismatch deferral evaluated evidence reuse against the configured drive endpoint instead of the subject's pinned executor, superseding otherwise valid recorded terminal results with an Inconclusive deferral marker on a configuration mismatch | fixed (corrected by FIND-031): the pinned-executor mismatch path validates request-side binding against the pinned executor's collected runs and the foreign-live-run mismatch path validates the configured pin contract, so the configured endpoint's identity/profile/limits never re-bind the pinned executor's valid evidence (`crates/workloop-exec/src/remote_verify.rs:625-663`, `:720-736`, `:1255-1361`, `:1748-1883`) | `crates/workloop-exec/tests/remote_verify_driver.rs:7696` (`pin_mismatch_deferral_preserves_valid_pinned_executor_terminal_evidence`), `:2003` (`a_reloaded_endpoint_never_retargets_the_pin`), `:7737` (`::live_run_pin_mismatch_defers_without_superseding_terminal_evidence`) |

## Shadow verdict 8ab33f24 disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-030 bug: legacy live verification runs never had queue_seq backfilled after upgrade, so queue_key fell back to mutable updated_seq and every record_slot_wait persist could reorder FIFO/projection positions | fixed: one-time idempotent store-open backfill writes `queue_seq = updated_seq` into legacy `verification_runs.detail` JSON (missing/null only; malformed detail untouched) through the `verification_run_queue_seq_backfilled` marker (`crates/workloop-store/src/sqlite.rs:453-530`, `:2296`), and drive merge, drive_run, and orphan recovery freeze `queue_seq` before any persist can advance `updated_seq` (`crates/workloop-exec/src/remote_verify.rs:956-968`, `:2096`, `:4017`) | `crates/workloop-store/src/sqlite.rs:9172` (`legacy_verification_runs_backfill_a_stable_queue_seq_at_open`), `crates/workloop-exec/tests/remote_verify_driver.rs:7936` (`legacy_prepared_run_freezes_queue_seq_across_wait_persists`) |

## Shadow verdict 6546b6cd disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-031 security: pin-mismatch deferral bypassed the #891 evidence-reuse binding check, preserving terminal rows under a drifted declaration | fixed: both mismatch paths evaluate the guarded stale-supersede binding instead of passing no context; the pinned-executor mismatch checks request-side declarations against collected runs on the pinned executor (`:625-663`, `:1255-1361`, `:1748-1883`), the foreign-live-run mismatch checks the configured pinned contract (`:720-736`), and a stale terminal row is superseded by the bounded deferral marker through the guarded transaction (`:1833-1850`) | `crates/workloop-exec/tests/remote_verify_driver.rs:7782` (`pin_mismatch_deferral_supersedes_terminal_evidence_under_drifted_environment`), `:7822` (`live_run_pin_mismatch_supersedes_terminal_evidence_under_drifted_environment`); valid preserve `:7696`, `:7737` |
| FIND-032 data: `slot_utilization` could exceed 1 for upgraded stores with legacy live runs because `window_start` used only `queued_unix_seconds` while `service_seconds_total` summed every run | fixed: the projection observation window takes the min/max across every recorded queued/ready/acquired/released timestamp, so legacy resumed service intervals without queued timestamps stay inside the denominator (`crates/workloop-core/src/projection.rs:2044-2083`) | `crates/workloop-exec/tests/remote_verify_driver.rs:7869` (`legacy_service_without_queued_timestamp_is_in_utilization_window`) |

## Pi invariants review disposition

| Finding | Disposition | Regression test |
| --- | --- | --- |
| FIND-007 high: proven-live unknown-start terminal shortcut released slot without stop proof | fixed: clear unproven flag on proven live and require `slot_acquired_unix_seconds.is_none()` (`crates/workloop-exec/src/remote_verify.rs:2664-2673`, `:2552-2560`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6130` |
| FIND-008 medium: adopted driveability branches untested | fixed: adopted/non-adopted/spec/prefix/supervisor skip regression (`crates/workloop-core/src/projection.rs:1898-2099`, `crates/workloop-exec/src/supervisor.rs:2464-2469`); manifest unknowns records adopted wedge hold | `crates/workloop-exec/tests/remote_verify_driver.rs:6262` |
| FIND-009 low: head waiter persisted later-waiter count+1 | fixed: head fallback is position 1 (`crates/workloop-exec/src/remote_verify.rs:2434-2460`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6195` |
| FIND-010 high: corrupt prepared orphan released slot without proof | fixed: `recover_orphan_run` uses `run_holds_execution_slot` fail-closed predicate (`crates/workloop-exec/src/remote_verify.rs:4027-4031`, `crates/workloop-core/src/capacity.rs:365-394`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6451` |
| FIND-011 medium: limit_exceeded prepared orphan stop-fenced slot wedge | fixed: same predicate treats it as no-writer and settles lost without stop ops (`crates/workloop-core/src/capacity.rs:375-394`) | `crates/workloop-exec/tests/remote_verify_driver.rs:6494` |
| FIND-012 low: manifest omitted tests/behavior | fixed: manifest lists all added/changed tests and limit_exceeded slot behavior; `check-manifest.py --findings --require-findings` passed | manifest check |

Pi context checks resolved: `mint_and_issue` persists before send
(`crates/workloop-exec/src/remote_verify.rs:1891-1916`); `handoff_seed`
gates match the shared predicate (`crates/workloop-exec/src/supervisor.rs:2947-2968`);
unparseable run detail fails closed on reuse limits
(`crates/workloop-exec/src/remote_verify.rs:1318-1333`); scoped `--work`
passes skip orphan recovery by design
(`crates/workloop-exec/src/supervisor.rs:2494-2496`) and the unscoped sweep
owns it; cited diff-out lines checked
(`docs/security/review-policy.md:33-45`, `:126-131`).

## Findings and disposition

No surviving trust-boundary findings. Accepted design notes:

- A stop-fenced verification run keeps the endpoint slot held fail-closed
  until dead-incarnation settlement or operator recovery
  (`crates/workloop-exec/src/remote_verify.rs:2592-2628`,
  `crates/workloop-core/src/capacity.rs:365-374`); no verification fence
  command exists in this change. An adopted live run with missing
  driveability keeps its slot and is classified `wedge_orphaned_subject`
  awaiting operator disposition.
- `verification_metrics.slot_utilization` is an aggregate over recorded run
  timestamps (`crates/workloop-core/src/projection.rs:2044-2083`); the
  observation window spans all recorded queue/slot timestamps, including
  legacy resumed service intervals, and the current single-endpoint model
  keeps it within one slot; any future multi-endpoint slot pool would need
  per-endpoint denominators (no such pool is authorized by
  `docs/capacity-model-decision.md:15-21`).
- During a pin mismatch to another remote executor the configured drive
  does not hold that executor's endpoint identity/profile/sealed limits,
  so only the request-side declaration binding (artifact, produced,
  repository, command set, argv, egress, writable paths, enforcement) is
  re-bound against collected runs under the pinned executor
  (`crates/workloop-exec/src/remote_verify.rs:625-663`, `:1255-1361`);
  endpoint-side contract checks resume when the configured endpoint owns
  the pin, and the configured endpoint can never re-bind the pinned
  executor's evidence against its own identity/limits. Local-target pin
  mismatches and unwired drives preserve existing rows because no remote
  collected evidence contract exists to judge them (`:632-640`,
  `:1853-1880`).
