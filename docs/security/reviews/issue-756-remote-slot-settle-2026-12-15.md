# Per-change security review — issue #756 (remote slot probe + dead-incarnation settle)

- **Reviewed head**: the `issue-756-agent` branch tip at review time —
  `c25431916002400aeae6a7a4a10a14160ffc8e2f`; this record file itself
  and the finding dispositions it documents after that head are the
  only content not covered by the pin.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus eight independent
  shadow-review rounds (verdicts `d4140e919508`, `60ce053581b7`,
  `6165a8a1f9a9`, `92b15b14d001`, `492167407fd2`, `be285ebf044f`,
  `57c6a4a35889`, `d6051878838a`, `56d95fef193e`,
  `46c8cbe153ea`, `e30285ce2f53`) — every finding's disposition is
  recorded below.
- **Scope**: `crates/workloop-exec/src/remote_reconcile.rs`,
  `remote_driver.rs`, `remote_dispatch.rs`, `remote_verify.rs`,
  `supervisor.rs`, `crates/workloop-core/src/store.rs`,
  `crates/workloop-store/src/sqlite.rs`,
  `crates/workloop-store/tests/contract_executor_bindings.rs`,
  `crates/workloop-executor/src/{runner,state}.rs`,
  `crates/workloop-executor/tests/contract.rs`,
  `crates/workloop-exec/tests/{placement_dispatch,remote_reconcile_faults}.rs`,
  and the normative text in `docs/executor-transport-contract.md` §4–5
  and `docs/remote-executor.md` §2.1.
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `supervisor.rs` and transport-contract §4, both named
  trust-boundary surfaces; `workloop-store` adds the "recommended"
  tier.

## Invariants checked at the settling code

- **A possibly-live writer's reservation never releases on ambiguous
  evidence.** `remote_slot_busy` reads `possibly_live` over
  `writer_state` (`remote_reconcile.rs:216-297`): `UnreceiptedStart`,
  `UnknownStart`, and `Live` all hold the endpoint's single slot. A
  stored `refused:limit_exceeded` start receipt classifies as
  `UnreceiptedStart` — occupied — because builds predating
  unanswer-before-resend replayed such commands without stripping the
  stored answer, so the row cannot prove the spawn question
  (`remote_reconcile.rs:282-294`). A binding whose reconcile cursor
  is `settled` is excluded from the probe before its operation bodies
  are read (`remote_reconcile.rs:226-242`), so a wrong settle is the
  only release path — which is why the settle gate below is the
  security-critical surface.
- **Settle requires an endpoint-produced never-started proof.**
  `receipt_proves_never_started` admits only `known_not_started` and
  the definitive refusals — `incarnation_mismatch`, `input_invalid`,
  `capability_missing`, `configuration_mismatch`
  (`remote_reconcile.rs:684-701`). `incarnation_mismatch` is reachable
  in `op_start` only after the process-record and past-`prepared`
  checks pass, and the `bound_request` refusals reject command
  identity or inputs before any spawn path — so a sealed verdict of
  that shape is durable proof the start never ran. Every other
  refusal is ambiguous: durable stop intent answers
  `refused:request_identity_mismatch` *before* the process record is
  consulted, under any incarnation — so `writer_state` classifies it
  `UnknownStart`, possibly-live, under every session
  (`remote_reconcile.rs:826-840`), never `NeverStarted`. An
  unreachable session is no loophole either: `NullTransport` reports
  the bound incarnation because it cannot disprove it
  (`remote_driver.rs:1322`), and the incarnation-independent
  classification is what makes that read safe — ambiguous evidence
  under a down endpoint counts bounded faults, never settles.
- **The consume pass cannot starve on dead-incarnation residue.**
  `consume_requests_scoped` runs before `drive_remote_scoped`
  (`supervisor.rs:1949` vs `:1965`), so a `Fault` inside
  `dispatch_remote` would abort the pass before reconcile could ever
  close the writer question. Three non-faulting outcomes cover the
  space: a fenced binding parks (`supervisor.rs:3520-3530`), a sealed
  never-started verdict consumes as `request.placement_unavailable`
  (`supervisor.rs:3539-3555`), and a session answering under a
  different incarnation than the recorded binding returns the typed
  `RemoteDispatchError::IncarnationDrift`
  (`remote_dispatch.rs:153-167`, produced at `remote_driver.rs:666`
  and `:737`), which parks pending — reconcile then resends under the
  live session in the same pass.
- **Unanswer-before-resend is bounded to the one transient answer.**
  `Effect::ClearExecutorReceipt` un-answers only a
  `refused:limit_exceeded` start receipt — an unrecorded operation is
  a `ConstraintConflict`, and a sealed verdict or a non-start
  operation's receipt cannot be cleared (`workloop-store/src/
  sqlite.rs:5378`, contract tests at `contract_executor_bindings.rs:
  617-760`). The effect exists so a resend re-runs admission instead
  of replaying a stale busy answer (`remote_reconcile.rs:632`).
- **Busy remains transient.** `refused:limit_exceeded` is never
  sealed by this build; `attach_receipt` declines it and the
  supervisor maps the endpoint's busy answer to a `remote_slot_busy`
  deferral, not a refusal (`supervisor.rs:3756-3768`).
- **Residue the dispatcher can never re-drive is closed, not
  parked.** A consumed request's unreceipted start is driven to its
  stop proof under the live incarnation (`remote_reconcile.rs:1445-
  1470`): the minted `request_stop` lands durable intent, and a
  `prepared` endpoint record plus that intent is honest never-started
  proof — the endpoint answers `stopped` with a
  `never_started`-manner proof (`runner.rs:2557-2568`, `:2769-2800`)
  and the binding settles. A binding orphaned from its request or
  placement row — unreachable by any session but still counted by
  the slot probe — settles when its residue is provably empty and
  fences `unanswerable` when possibly-live
  (`remote_driver.rs:1175-1233`), with `conflicting_replay` keeping
  its own fence class — ledger disagreement is not a never-started
  proof.

## Findings and dispositions (independent review rounds)

- **Verdict `d4140e919508` — stored `refused:limit_exceeded` read as
  durable no-writer proof; dead-incarnation pending settle on a
  resendable receipt** (`remote_reconcile.rs`). **Resolved** —
  unanswer-before-resend (`ClearExecutorReceipt`) plus the
  dead-incarnation resend that closes the writer question on the
  endpoint's own verdict, `39e649c5`.
- **Verdict `60ce053581b7` — `ClearExecutorReceipt` doc claimed
  idempotent replay for unrecorded ops; pre-strip rows could already
  mask a spawn** (`store.rs`, `remote_reconcile.rs`). **Resolved** —
  doc corrected (unrecorded op is a `ConstraintConflict`, an
  unanswered op is the idempotent no-op) and the probe exemption
  removed so stored busy receipts read occupied until a fresh sealed
  verdict, `599fd9a8`.
- **Verdict `6165a8a1f9a9` — settled pending request left unconsumed,
  and the recorded-start incarnation gate then aborted the whole
  consume pass; generic replay could seal an ambiguous verdict onto
  the settle path** (`supervisor.rs`, `remote_reconcile.rs`).
  **Resolved** — fenced park + sealed-never-started consume in
  `dispatch_remote`, and the settle arm narrowed to the
  never-started proof, `d2b4518a`.
- **Verdict `92b15b14d001` — the never-started gate covered only the
  `invocation.is_none()` shape; an ambiguous sealed refusal resolved
  an unresolved writer via `LaunchRefused`** (`remote_reconcile.rs`).
  **Resolved** — the gate now fires whenever the Invocation is absent
  or unresolved; ambiguous verdicts fence, `408bb455`.
- **Verdict `492167407fd2` — a pending request with a recorded start
  under a dead bound incarnation faulted `dispatch_remote` before
  `drive_remote` could run, starving the pass every pass**
  (`supervisor.rs:3541`). **Resolved** — the incarnation gate returns
  `RemoteDispatchError::IncarnationDrift`; `dispatch_remote` parks on
  it like a fenced binding, `c2543191`.
- **Verdict `be285ebf044f` — unqualified "recorded start receipt is
  final" sentence contradicted the strip-and-resend rule; this review
  record missing** (`docs/remote-executor.md`). **Resolved** — the
  sentence is qualified to sealed receipts, and this file is the
  record, in the commit carrying it.
- **Verdict `57c6a4a35889` — two pending peers each carrying a stored
  `refused:limit_exceeded` start defer their own dispatch on the
  other forever; reconcile reports only `awaiting_dispatch`**
  (`supervisor.rs`, `remote_reconcile.rs`). **Resolved** — the
  slot-busy deferral now binds only a *first* start mint: a request
  that already carries its recorded start resends the same operation
  id and re-runs the endpoint's own admission, so the wire's fresh
  verdict — never a stored transient row — clears the probe.
- **Verdict `d6051878838a` — `NullTransport` reported the bound
  incarnation, so unreachable endpoints bypassed every
  dead-incarnation gate; bindings orphaned from their request or
  placement rows were skipped by `drive_remote` while the slot probe
  still counted them** (`remote_driver.rs`, `remote_reconcile.rs`).
  **Resolved** — the deeper hole the first finding exposed —
  `request_identity_mismatch` being ambiguous under *every*
  incarnation — is closed by classifying non-whitelist refusals
  `UnknownStart`, so the unreachable-session read is honest either
  way; `NullTransport` keeps reporting the bound incarnation (a
  failed session cannot disprove it — `""` would take the
  dead-incarnation arms and fence `incarnation_changed` instantly,
  bypassing the bounded-fault budget a down endpoint owes).
  Consumed-request residue closes through the stop drive against the
  new `never_started` endpoint proof, and orphaned bindings
  settle-or-fence instead of skipping, in the head carrying this
  record.
- **Verdict `56d95fef193e` — the orphaned-binding close treated a
  `refused:conflicting_replay` start as non-possibly-live and
  settled the cursor, even though `conflicting_replay` is endpoint
  ledger disagreement, never a never-started proof**
  (`remote_driver.rs:1203`). **Resolved** — the orphan close keeps
  the driven path's class: `conflicting_replay` fences
  `ConflictingReplay` like `reconcile_driven`'s `NeverStarted` arm.
- **Verdict `46c8cbe153ea` — `writer_state` classified a stored
  `refused:conflicting_replay` start as `NeverStarted`, so
  `possibly_live` returned false and `remote_slot_busy` stopped
  counting the binding as a slot holder even though the writer
  question is unanswerable under ledger disagreement**
  (`remote_reconcile.rs:835`). **Resolved** — `conflicting_replay`
  is its own `WriterState::LedgerConflict`: possibly-live, so the
  probe keeps holding the slot until the `ConflictingReplay` fence
  lands, which the driven path and the orphan close both still emit.
  `ensure_started` reports it `Unknown` for the same reason — it
  cannot prove the start never ran.
- **Verdict `e30285ce2f53` — the orphan close propagated
  operation-ledger read errors out of the sweep, so one corrupted
  orphan aborted reconciliation for every other binding; and it
  settled every non-possibly-live `WriterState` directly — a
  `Terminal` proof was never adopted, a `NeverStarted` verdict never
  reported `LaunchRefused`, and an already-fenced cursor was settled
  over** (`remote_driver.rs:1202-1229`). **Resolved** — the orphan
  close mirrors the driven path: corrupt ledgers fence
  `RecordCorrupt` (integrity errors) or absorb contention through the
  same `absorb_reconcile_outcome` `reconcile_one` runs (extracted as a
  shared helper); a bound terminal proof is adopted before settling;
  a never-started verdict reports `LaunchRefused` to an unresolved
  Invocation; and a durable fence is re-reported, never settled —
  `settled=true` would drop the fence fact's at-least-once repair
  duty. The settled/backoff cursor gates apply like the driven path's.

## Accepted residues

- A stored `refused:limit_exceeded` row written by a pre-strip build
  reads possibly-live until a fresh sealed verdict lands. Deliberate:
  the row cannot prove the spawn question, and the conservative read
  costs one pass of deferral, never a wrong release.
- A drift-parked request opens a session per pass to learn the drift
  — the same cost class as the routine `Busy` resend, and the only
  honest way to learn responder incarnation (handshake).
