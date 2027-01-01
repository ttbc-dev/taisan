# Per-change security review — bounded concurrent remote invocations (#696, PR #792)

Date: 2027-01-01
Scope: `issue-696-agent` rebased onto `main` (contract §4 execution-slot
pool, endpoint config/admission, coordinator capacity probe, receipt-scope
classification, verification pending-start replay, and normative docs).

## Surfaces reviewed

- `crates/workloop-core/src/executor.rs` — closed receipt vocabulary and the
  shared `limit_scope` classification (`EXECUTION_SLOTS_LIMIT_SCOPE`,
  `result_is_slot_saturation`, `receipt_is_slot_saturation`). No secret or
  credential material is read or echoed; classification is a pure status/
  reason/scope predicate.
- `crates/workloop-core/src/capacity.rs`, `projection.rs`, `work.rs` —
  coordinator endpoint-pool probe counts possibly-live peer bindings and
  slot-holding verification runs against the sealed
  `max_concurrent_invocations`; every unreadable/corrupt state read fails
  closed to busy. The probe runs inside the caller's transaction against the
  same snapshot as the global capacity claim.
- `crates/workloop-executor/src/config.rs` — `max_concurrent_invocations`
  defaults to 1 and rejects 0 at load; no weakening of credential, socket,
  or containment configuration.
- `crates/workloop-executor/src/service.rs` — start admission counts durable
  `started` and `live_unknown` request records across every incarnation and
  keeps the shared service lock, so concurrent starts cannot exceed the
  bound; saturation leaves the staged credential and request `prepared`, and
  `limit_scope: "execution_slots"` is left unanswered on the operation
  ledger. Foreign-scope `limit_exceeded` and all other refusals stay durable
  and replay verbatim.
- `crates/workloop-exec/src/remote_reconcile.rs`,
  `remote_verify.rs`, `supervisor.rs` — the coordinator deferral/wait paths,
  verification FIFO queue, mint-time sealed bound, and verbatim pending-start
  replay preserve the sealed-binding rule (no live-config rebinding), do not
  extend the authorization deadline, and never bypass ownership checks.
- `docs/executor-transport-contract.md` §4, `docs/remote-executor.md`,
  `docs/remote-executor-endpoint.md`, `docs/remote-executor-quickstart.md`
  — normative pool/admission text, mixed-version scope classification, and
  the decision table + fault-case test map.

## Invariants checked

- Credential refs/values: unchanged; no new argv/env/request/log/error
  surface carries a resolved credential. Saturation keeps the staged
  `runtime-auth` file at its original retention point; overlapping
  Invocations keep separate request directories and reclaim only their own
  bodies.
- Containment/isolation: each concurrent Invocation retains its own
  workspace, output, staging and process lifecycle; stopping or reclaiming
  one sibling leaves the other's process, credential and state intact
  (`overlapping_invocations_keep_isolated_resources_and_cleanup`).
- Identity before effect / durable receipts: start admission scan and
  `live_unknown` commit serialize under the service lock; transient
  execution-slot refusals are never stored, foreign-scope refusals are
  stored and replayed byte-for-byte, pending verify starts replay the same
  operation id instead of accumulating new records.
- Fail-closed state: corrupt or unreadable binding/run detail holds the
  endpoint pool busy; zero concurrency is rejected at configuration load.
- Deadline authority: waiting on saturation stays inside the sealed
  authorization deadline and does not extend it; a spent/unproven start
  reconciles stop and fences while holding its slot fail-closed.

## Findings and dispositions

- **Finding (shadow review on `c2f6021b`, security, blocker):** the
  pending verification-start replay left `start_admission_refused` true
  across the resend, so a faulted or crash-interrupted resend could have
  spawned a live writer that the coordinator classified as never-started
  and did not count against the endpoint pool. **Disposition: fixed in
  the same change.** The replay now clears and persists the flag before
  the wire send (fail-closed on a fault or crash), the verified
  saturation arm persists the flag explicitly before the wait bookkeeping,
  and `a_faulted_pending_start_resend_holds_the_slot_fail_closed`
  regresses the faulted-resend shape.

- **Finding (shadow review on `910e8a91`, concurrency):** the pending
  verification-start replay ran before the `unproven_start` / slot-probe /
  `queue_ahead` admission block, so a run whose last start was answered
  verified slot saturation could bypass the bounded-FIFO gate and overtake
  an older prepared waiter. **Disposition: fixed in the same change.** A
  verified-saturated run re-enters the slot probe and queue gate (it holds
  no slot, so saturated waiters do not deadlock each other), while a
  genuinely unproven start still bypasses the probe and replays verbatim.
  Covered by `a_verified_saturated_start_reenters_the_slot_probe`,
  `a_verified_saturated_start_waits_behind_an_older_waiter`, and
  `a_recorded_start_bypasses_the_slot_probe`.
- **Finding (shadow review on `910e8a91`, docs):** the §4.1 decision table
  said a foreign-scope `limit_exceeded` does not occupy a slot, while
  `writer_state` classifies that durable refusal as `UnknownStart`
  (possibly live) so the probe counts it and reconcile fences it.
  **Disposition: fixed in the same change** — the table row now states the
  fail-closed occupancy and the fence behavior.

- **Finding (shadow review on `8b10ba16`, security, blocker):** the
  verification drive terminal-refused (and released its slot on) any
  start-leg `refused` receipt, including a foreign-scope `limit_exceeded`
  that cannot prove the start never ran and that contract §4.1 classifies
  as possibly-live. **Disposition: fixed in the same change.** Only a
  refusal proving never-started (`known_not_started` or a definitive
  refusal reason) terminal-refuses; every ambiguous durable refusal moves
  the run to observation-driven reconciliation and holds its slot
  fail-closed until a bound stop proof or fence. Covered by
  `a_foreign_scope_start_refusal_holds_the_slot_fail_closed`.

- **Finding (shadow review on `41af2d72`, security, blocker):** the
  endpoint's execution-slot occupancy counted only `started`/`live_unknown`
  records, so a `prepared` record whose stored start receipt is an
  ambiguous durable refusal (a foreign-scope `limit_exceeded` verdict,
  contract §4.1's fail-closed rows) was not counted and a peer start could
  be admitted over it while the coordinator probe held the slot.
  **Disposition: fixed in the same change.** The endpoint occupancy scan
  now also counts a `prepared` record whose latest stored start receipt is
  an ambiguous durable refusal (fail closed on unreadable ops). Covered by
  `an_ambiguous_stored_start_refusal_holds_the_endpoint_slot`.

- **Finding (shadow review on `4924ca98`, security, blocker):**
  `stored_ambiguous_start_verdict` answered the first ambiguous receipt
  without inspecting lexicographically later corrupt receipts, and both
  regression tests seeded only one receipt-bearing start operation.
  **Disposition: fixed** — the verdict scan fails closed to `unknown` when
  any stored start receipt is corrupt before answering any verdict, and
  the tests now seed multiple receipt-bearing start operations (an
  ambiguous refusal plus a later saturation receipt, and a corrupt receipt
  after a transient one) covering the scan-all behavior (follow-up PR
  #933).
- **Finding (shadow review on `d7b2c52d`, security, blocker):** the
  helpers inspected only the lexicographically-last receipt-bearing start
  operation while `operations_for` sorts by operation id, so an older
  ambiguous or corrupt receipt could be missed. **Disposition: fixed** —
  both helpers now scan every receipt-bearing start operation: one
  ambiguous refusal answers verbatim and one corrupt receipt fails closed
  (follow-up PR #933).
- **Finding (shadow review on `459b088d`, security, blocker):**
  `stored_ambiguous_start_verdict` converted an unreadable operation
  ledger into "no prior start" and let `op_start` re-run admission over a
  possibly-live writer. **Disposition: fixed** — an unreadable ledger now
  answers `unknown`/`unavailable` fail-closed, matching the occupancy
  helper's rule (follow-up PR #933).
- **Finding (shadow review on `7c7e2cda`, security, blocker ×2):** (a) a
  fresh start operation id for a prepared request whose prior start carries
  an ambiguous durable refusal re-ran admission and could spawn, contradicting
  the one-start-slot and never-re-admit rules; (b)
  `ambiguous_start_refusal_holds_slot` silently treated an undecodable stored
  start receipt as not occupying. **Disposition: both fixed in the same
  change.** A fresh start id now returns the recorded refused verdict
  verbatim (an `unknown` outcome with a `prepared` record still re-runs
  admission — its start intent never committed), and an unreadable/corrupt
  stored receipt fails closed to occupied (an unreadable own receipt answers
  `unknown`). Covered by `a_fresh_start_id_replays_an_ambiguous_durable_refusal`
  and `a_corrupt_stored_start_receipt_holds_the_endpoint_slot_fail_closed`.

## Verdict

The change widens endpoint concurrency only through an
explicit validated operator bound, preserves the trust boundary and
fail-closed capacity accounting, and adds regression coverage for the
scope-distinction, pending-replay, slot-wait, and overlapping-isolation
cases. Residual accepted risks remain those in `AGENTS.md` "Out of scope"
(sandbox escapes, same-UID state-root writer, private transport, operator
environment trust, and resource exhaustion inside declared per-Invocation
limits).
