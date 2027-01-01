# Per-change security review — Stage B verification lifecycle and write guards (#602, second follow-up to PR #604's review)

- **Scope**: branch `issue-602-agent`, working diff on top of
  `33c865bd` — the per-requirement lifecycle classification and
  `MechanicalSettle` dispositions (`crates/workloop-core/src/work.rs`
  `mechanical_lane_resolution`, `mechanical_requirement_lifecycle`,
  `mechanical_lane_settle`, `lane_assessed_artifact`), the guarded
  same-transaction evidence writer (`work.rs`
  `record_verification_result` + `VerificationRecordOutcome`) and its
  five call sites in `crates/workloop-exec/src/handoff.rs` and
  `remote_verify.rs`, the shared `MAX_VERIFY_ATTEMPTS` /
  `VerificationRunRecord::is_terminal`/`deterministic_refusal` helpers
  (`crates/workloop-core/src/executor.rs`), the bound-marker vocabulary
  moved to `crates/workloop-core/src/domain.rs`, the
  `invariant_set_proof_items` required-capability plumbing
  (`crates/workloop-core/src/worker_v2.rs`,
  `crates/workloop-exec/src/request_v2.rs`), the `adopt` admission
  refusal (`work.rs` `decide_adopt`), honest grammar declarations in
  `crates/workloop-contract-worker`, `workloop-fixture-worker`, and
  `taisan-worker-claude`, and the normative text in
  `docs/evidence-gates.md`, `v0.3.md`, `worker-protocol.md`, and
  `installation-config.md`.
- **Required tier**: the diff changes where durable terminal evidence
  can be overwritten (write-guard class) and adds a dispatch-time
  capability gate that decides which worker schema may receive the
  object item grammar — both are inside the review policy's
  contract/evidence classes that
  `issue-602-mechanical-settlement-2026-12-07.md` covered at the
  resolution layer.
- **Verdict**: no unresolved security findings. Terminal evidence
  cannot be silently superseded (contradictory verdicts under the same
  binding are a `ConstraintConflict`, not an overwrite); hold/adopt
  paths fail closed; and the capability gate keeps the object grammar
  away from string-only parsers by construction.
- **Authorship note**: this record was written by the implementing
  session under the owner-approved Stage B recovery plan — it is the
  required per-change record, not an independent review. Independent
  targeted review of the head is recorded separately (issue #602
  Stage B deliverables).

## Assessment

- **Terminal evidence is protected in-transaction, not by producer
  convention** (`work.rs` `record_verification_result`, D-5): the
  terminal-finality check and the write share one transaction. A
  re-delivered identical terminal row is `Idempotent`, a legitimately
  superseding row under a *different* argv or produced commit is
  `Recorded`, and a contradictory terminal verdict against the same
  `(artifact, requirement, argv, produced)` binding is
  `StoreError::ConstraintConflict` — loud, never an implicit
  overwrite. All five `InsertVerificationResult` sites route through
  the guard, so no producer can bypass it. Retention policy is
  unchanged (`(artifact_id, requirement)` upsert); what changed is
  that the row being replaced is validated before it is lost.
- **Hold never spends checker budget on machine-owned items**
  (`mechanical_lane_settle` → `MechanicalSettle::Hold`, D-1): pending
  evidence (live run, owed retry, local drive's next pass) suppresses
  every `invariant_check` mint — LLM re-evaluation is never triggered
  by machine-owned unresolved. Waiting is bounded by the run records
  and `MAX_VERIFY_ATTEMPTS`, not by marker existence, so the hold has
  an exit condition on every arm.
- **Exhausted paths settle named dispositions without a model call**:
  `Unproven` → `invariant_unproven` terminal (means ran out, honestly
  unproven); `Unavailable` → `invariant_verification_unavailable`
  repair pause (environment/custody repair owed); `Unsupported` →
  `invariant_verification_unsupported` repair pause (adopted-head
  artifact, unrecorded requirement index, empty argv slot). A
  conclusive negative still outranks pending; pending outranks a
  sibling's nonpositive class.
- **`adopt` + proof-bound set refuses before effect** (`decide_adopt`,
  D-2): the admission rejection fires before work claims or external
  effects, naming `RejectionCode::UnsupportedCapability` — the
  combination is known-unsupported since no verification machinery
  writes `adopted:` artifacts. `lane_assessed_artifact` now uses the
  codebase's union test (`change_binding.is_some() ||
  provenance == Adopted`) so both adopt paths — the command path that
  leaves `provenance == Lane` and the arm path — resolve the adopted
  artifact; an already-approved adopted Work under a bound set pauses
  `invariant_verification_unsupported`, minting no empty check and no
  semantic fallback.
- **`invariant_set_proof_items` is an honest, negotiated gate**
  (D-3): request building appends the capability only when the
  stamped set actually carries bound items; negotiation refuses
  `capability_missing` for undeclaring workers before any process
  exists — the object grammar never reaches a string-only items
  parser. Both reference adapters declare it only while parsing both
  item shapes (`validate_invariant_set_body` enforces the grammar in
  the contract worker), keeping the declaration honest per
  AGENTS.md's capability rule. String-only sets never trigger the
  requirement — old workers stay compatible.
- **Environment markers remain provenance, not proof** (D-7):
  bound-marker rows (`bound-marker-v1:`, `refused_verification_env_digest`)
  classify the requirement as `Unavailable`/`Unproven` per the
  lifecycle table — they never count as a valid `pass`. No synthetic
  expected environment digest is minted where none was declared.
- **Binder authority consistent with Core** (D-8): bound-requirement
  evidence rows are ordered first into `verification_evidence` under
  the `max_verification_commands` bound, so the rows the mechanical
  proof needs cannot drop behind unrelated evidence — the binder
  cannot see less proof authority than the gate used.
