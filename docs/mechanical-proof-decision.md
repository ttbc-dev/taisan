# Decision record — mechanical proof bindings for invariant items (#602)

Scoped design note required by `docs/development-policy.md` §2 (change class:
state transitions + external wire contract + persisted state). Records the
agreed contract, the complete disposition table, and the test-to-contract
matrix before the remaining behavior-changing implementation lands. The
normative wording that survives this change also lands in
`evidence-gates.md`, `worker-protocol.md`, `installation-config.md`, and
`v0.3.md`; this note is the issue-scoped planning record.

Pinned basis: `origin/main` `4fb85d25` plus PR #604's item-schema commit —
the union member shape, config validation, and binder merge recorded there
are kept; this record completes the contract the issue requires.

## 1. Scope and unchanged behavior

**Goal.** An approved invariant item may declare an explicit
`proof: mechanical(<verification requirements>)` binding. A bound,
supervisor-recorded `pass` on the exact produced commit satisfies the item
directly; the model never re-judges machine-provable facts. Items without a
binding stay on the model-assessment path byte-for-byte.

**Authority.** Proof authority lives in Core/Supervisor only. A durable
`VerificationResult` row — written solely by `Effect::InsertVerificationResult`
from `handoff.rs`/`remote_verify.rs` — is the only proof source. Only a
`Pass` row satisfies a binding; the typed exit-contract classes
`Insufficient` and `InfrastructureError` (#854) are non-verdicts
that are neither proof nor a violation and hold no finality over their
binding. Worker
self-report, log text, model verdicts, bare exit codes, and CI statuses are
not mechanical proof. The bound dimensions are work, spec, invariant-set
digest, artifact, produced commit, requirement, and argv.
`environment_digest` is recorded provenance of the environment the row
actually ran under; a row whose `environment_digest` is a `bound-marker-v1:`
sentinel (deadline/placement bound markers) records that no environment was
ever resolved and can never carry proof authority — a `Pass` under a
sentinel is corrupt evidence, not proof (#602 Stage B, D-7).

**Unchanged.** Legacy sets (bare-string items) keep identical canonical
bytes and wire digests; retained specs without the new member deserialize
with `None` and stay on the checker path; report `report/2` status
vocabulary is untouched (the sibling `unproven` classification is
shimpeiws/coding-worker#517's surface); review/required-check lanes,
writer-stop and capacity fences are unchanged. No live Work's spec is
mutated — the new spec member is written at admission only.

## 2. Contract surface

| Surface | Shape | Notes |
| --- | --- | --- |
| `InvariantSetBody.items` member | `"id"` bare string OR `{"id","proof":{"mechanical":["verification_argv[N]"]}}` | Untagged union; closed members; format tag stays `taisan.invariant-set/1` — a pre-change decoder refuses object members with a typed parse error (fail-closed) |
| Config `worker_dispatch.invariant_set.items` | same union | Boundary validation: non-empty `mechanical`, canonical `verification_argv[N]` grammar, no duplicate requirement, no duplicate item id across member forms |
| `SpecPayload.invariant_set` | `Option<{id, revision, digest, items}>` stamped at `admit_work` | `#[serde(default, skip_serializing_if)]` — new admissions only; the gate reads the approval-bound set, not live config |
| `TaskBody::InvariantCheck` | unchanged — `{kind, artifact, invariant_set, verification_evidence}` | No new task member: the whole set body ships; the worker's required-verdict list is the *unproven* ids the prompt lists |
| Capability `invariant_set_proof_items` | `WorkerDeclarationV1.supported_capabilities` member | Required on the request when the stamped set carries any `proof` member — dispatch refuses an undeclared worker before the new grammar ships (#602 Stage B, D-3). Legacy string-only sets add no requirement, so unamended workers keep working on them |
| `ObservationFact::Assessment` | `invocation_id: None` for Core-minted facts | `None` is the existing unbound/s1 surface; the gate re-derives mechanically at read time so an unbound foreign fact cannot substitute |
| `report/2` status | unchanged | No new classification; unamended workers fail closed as today |

## 3. Per-item resolution `R(item, artifact)`

Evaluated over the durable `VerificationResult` rows for the assessed
`artifact_id` (binder scope: intersected with the request's bound
`verification_evidence` ids — the check judges only what it was minted
with; gate scope: all rows on the artifact).

Per named requirement `verification_argv[N]`: candidate rows are those
with matching `requirement`, `produced == artifact.produced`, and
`argv == spec.verification_argv[N]` (an argv mismatch is foreign
evidence, ignored). The row with the highest `recorded_seq` decides —
the store upserts on `(artifact_id, requirement)` so a marker
`Inconclusive` row yields to the real row that lands over it, and the
producers never write past a terminal `Pass`/`Fail` for the same argv
and produced commit, so nothing lands after a terminal.

| Condition | Item verdict | Authority |
| --- | --- | --- |
| Item carries no `proof` | Semantic — model path only | unchanged |
| Every named requirement's newest bound row is `Pass` with a resolved (non-marker) `environment_digest` | **Positive** — refs = the proving evidence records | machine |
| Any named requirement's newest bound row is `Fail` | **Negative** — refs include the failing record | machine |
| Any named requirement's newest bound row is `Insufficient` or `InfrastructureError` under a resolved environment | **Unresolved** — machine-owned; lifecycle-classified as `Insufficient` / `InfrastructureError` below (never proof, never a violation) | none |
| Otherwise (inconclusive/marker/pending/absent/argv-mismatch) | **Unresolved** — machine-owned; no claim can settle it — and *lifecycle-classified* per the table below | none |

Multi-requirement coverage is conjunctive: `pass∧pass` proves, any `fail`
negates (precedence `Fail > Pass > pending`), partial evidence is
unresolved — never positive. A genuinely completed negative check is
negative evidence, distinct from toolchain/infrastructure/deadline
inconclusive rows, which are never negative and never positive.

### 3a. Unresolved-requirement lifecycle classification (Stage B, D-1)

"Unresolved" is not one state: the gate reads the verification *lifecycle*
— the pinned `verification_placement`, the durable `verification_runs`,
and the recorded rows — never marker existence alone — and classifies
each named requirement that carries no `Pass`/`Fail`:

| Verification state | Class |
| --- | --- |
| Local placement, no terminal row | **Pending** — the drive retries each pass |
| Remote placement, a live (non-terminal) verification run exists | **Pending** — wait on the run's terminal event |
| Remote placement, attempt-consuming terminal runs remain under `MAX_VERIFY_ATTEMPTS` (3), the last run is not a deterministic refusal, and the binding carries no settled conflict | **Pending** — the drive owes a bounded retry |
| Remote placement, a run refused before the remote run ever started (a `bound`/`prepared` deadline miss with no start operation spent, or a prepared deadline refusal after the endpoint's verified `refused:limit_exceeded` admission that admitted no writer — the recorded `refused_before_remote_start` flag, durable `start_admission_refused`, or the deadline-elapsed note with an unspent start ordinal) | **Pending** — transient coordinator-side slowness/backpressure: the refusal is freed, never counting toward `MAX_VERIFY_ATTEMPTS`; retries stay under the Work-wide automatic-time ceiling (#726, #891) |
| Any placement, the newest bound row under the same binding is the conflict bound marker | **Contested** — settled evidence, not a non-terminal state: a same-binding resend can never un-contest it, so remaining attempts are irrelevant (Stage D, §8i) |
| Remote placement, runs exhausted (`≥ MAX_VERIFY_ATTEMPTS` counting only attempts the remote may have executed, or deterministic refusal) and the last run `acknowledged` | **Unproven** — means ran to exhaustion without proof |
| Remote placement, runs exhausted and the last run `refused`/`lost` | **Unavailable** — environment/custody repair owed |
| Local `Inconclusive` row with the deadline bound marker | **Unproven** — the run bound spent before verification started |
| Local `Inconclusive` row with the recomputed refused-enforcement digest | **Unavailable** — enforcement refused; toolchain/egress repair owed |
| Local `Inconclusive` row under a real resolved environment | **Unproven** — the command concluded inconclusively |
| Any placement, newest bound row is `Insufficient` (typed exit code 2) under a resolved environment | **Insufficient** — repair owed (`invariant_verification_insufficient`), never a violation and never unproven; the row stays re-runnable so the post-repair re-verification supersedes it |
| Any placement, newest bound row is `InfrastructureError` (typed exit code 3) under a resolved environment | **InfrastructureError** — repair owed (`invariant_verification_infrastructure_error`), never a violation; the row stays re-runnable so the post-repair re-verification supersedes it |
| Any placement, newest bound row is a typed non-verdict (`Insufficient`/`InfrastructureError`) under a resolved environment | Repair-owed **now** — never pending until remote attempt exhaustion; the row class stands until a later verdict under the same binding supersedes it (the drives re-run the slot) |
| Any placement, newest bound row is a terminal verdict (`Pass`/`Fail`) | Settled — a `Pass` resolves the item, `Fail` is negative; no retry is owed |
| Requirement index absent from `spec.verification_argv`, or the slot's argv is empty | **Unsupported** — no verification path can ever satisfy it |
| The assessed artifact is an adopted-head row (`adopted:`) | **Classified like a handoff** (#664 supersedes D-2): the supervisor's adopted sweep establishes custody, pins placement on the provenance row, and writes results/runs keyed on the adopted artifact id — every row above applies unchanged |

An unresolved *item* is **Pending** when any named requirement is Pending;
otherwise it carries the **highest-precedence** unresolved class, never
the declaration-order first: `Contested > Unavailable > InfrastructureError >
Insufficient > Unsupported > Unproven` (Stage D, §8i; #854 inserts the two
typed verifier-repair classes between environment unavailability and
unsupported — the repair-owed classes all settle the same
`pause_for_repair` + `OperatorDecision` shape and always outrank the
honest-exhaustion terminal, so a repairable state is never hidden behind
`Unproven`; among themselves the ranking only names the recorded reason
code). Terminal run phases are `acknowledged`/`refused`/`lost`;
`bound`/`prepared`/`started`/`stopping`/`collected` are live —
collection and result derivation may still be outstanding
(`VerificationRunRecord::is_terminal`).

## 4. Lane-level dispositions (v2, `lanes.invariant_check` on)

The gate evaluates the stamped set against the artifact the lane's
subjects bind — `latest_acknowledged_handoff` (produce/fix) or the
recorded adopted head (adopt). Precedence: mechanical settlement first,
then the existing report-classification routing, then the bounded
recheck tail — a conclusive machine verdict always outranks a pending or
failed model pass.

| Set state on the subject artifact | Disposition | Prohibited |
| --- | --- | --- |
| Every declared item Positive | **Settle without a checker**: authorize publish (PendingProduced) / record lane evidence (CurrentHead). Core mints `Assessment{complete:true, all positive, invocation_id:None, set_digest: stamped}` once the produced head is the accepted `DiffTarget`. Completion itself settles only on that same binding — a produced commit whose republish is still outstanding (failed push under retry backoff, stage mint not yet driven) holds the gate like a pending-produced check, never `succeeded` at the previous head | No `invariant_check` Invocation minted; no empty/fake assessment |
| Any declared item Negative | Settle `invariant_violation` — a `pause_for_repair` on the produced artifact authorizes its own continuation (#713): the recorded prerequisite is `AutomaticRequeue` (not `OperatorDecision`) with `next_role: fix`, so the already-scheduled `requeue` intent fires without an operator Command unless a recorded `conflict_unresolvable` escalation on the current queueing still holds it. The bounded fix admission mints a `review` origin when the current target's latest sealed round carries a judgment with Fix dispositions, otherwise a `prepublication` origin carrying the stored verify output verbatim as failed evidence; the failure also counts toward the existing Work-wide equivalent-failure streak and `recovery.equivalent_failure_limit` (#914) using requirement identity + stable failure kind + the bounded sorted normalized failure identity set. An identity-unknown observation never counts and breaks continuity, and holds for classification or human action as an `OperatorDecision` repair pause with the automatic Fix requeue withheld (`docs/evidence-gates.md`); a passing bound verification resets a bound-verification failure streak, never a required-check streak. For a known identity below the limit the operative bound is the Work-wide `recovery.max_fix_invocations` account, which re-pauses on `operator_decision` when spent; at the equivalent-failure limit the pause settles as `equivalent_failure` on the `OperatorDecision` hold and no further automatic Fix requeue is admitted, with the invariant violation still negative and the gate closed. No produced artifact keeps the `OperatorDecision` hold. The minted fact carries the negative item once the produced commit is the accepted target head, the same binding the positive settle applies. When a base-revision verification baseline exists for the artifact's pinned verify environment (#693) it refines the pause: every item-bound failure the unmodified base already exhibited settles `invariant_base_degradation` instead — an operator hold, the change is not the defect — and a partial split keeps `invariant_violation` naming both sets | No publication; no model re-judgment of the failed item |
| Any bound item **Pending** (and none Negative / not all Positive) | **Hold**: no new `invariant_check` Invocation is minted this pass; existing recorded dispositions (negative assessment, unproven, failure-class reports) still apply; a bound `Pass`/`Fail`/`Ok(true)` evidence path stays closed. The hold's wait event is the supervisor pass that drives the verify machinery; its end conditions are evidence landing, run terminalization, attempt exhaustion, artifact supersession, or Work cancellation — never marker existence alone (Stage B, D-1) | No LLM re-evaluation minted while machine evidence is in flight; no unbounded wait on markers |
| Artifact-level machine evidence **Pending** (a remote-placed assessed artifact with a live or bounded-retryable verification run, whether or not a `proof:` item names the slots) | **Hold the `invariant_unproven` terminals only** (#738): the checker binds the artifact's `verification_argv` rows as staged `verification_evidence`, so the pending signal suppresses the unproven settle — both in the named-nonpositive row below and in a complete assessment carrying inconclusive items — under the same D-1 precedence. It suppresses nothing else: the check mint, rechecks, and every other disposition proceed; a bound-marker row is not settled evidence (D-7) and falls through to the run's lifecycle | No `invariant_unproven` terminal while a run can still land the verdict; no mint suppression |
| Every bound item unresolved and none Pending, none Negative | **Named nonpositive settle, no model call**: `Unproven` → `invariant_unproven` terminal fail naming the items (#575's vocabulary, honestly-complete-but-unproven); `Unavailable` → `invariant_verification_unavailable` repair pause + `OperatorDecision`; `Insufficient` → `invariant_verification_insufficient` repair pause + `OperatorDecision`; `InfrastructureError` → `invariant_verification_infrastructure_error` repair pause + `OperatorDecision`; `Unsupported` → `invariant_verification_unsupported` repair pause + `OperatorDecision`; `Contested` → `invariant_verification_conflict` repair pause + `OperatorDecision`. Mixed nonpositive classes resolve by the precedence `Contested > Unavailable > InfrastructureError > Insufficient > Unsupported > Unproven` — within an item over its unresolved requirements, and across items the highest-precedence class names the settle (ties take the first item in declared order); a repair-owed class is never hidden by the pure `Unproven` terminal (Stage D, §8i) | No semantic fallback; no empty check minted |
| Any declared item Semantic and no bound item Pending/Negative | **Checker path unchanged**: mint/await the check; binder merges — resolved items record machine verdicts, semantic items need exactly one claim each, unresolved bound items accept no claim | Claim on a resolved item is rejected coverage (complete:false → bounded recheck → pause) |
| No stamped set (pre-change spec) | Legacy checker path | Live config is never consulted for the gate — only the stamped set counts |
| Lane disabled | No lane work at all | Unchanged |

**Adopted works (#664 — D-2 lifted).** An adopted Work whose approved
spec carries `proof`-bound items admits and verifies exactly like a
lane-produced head: the adopted provenance row (`adopted/<work>/<head>`)
is a verification subject with its own durable placement pin, the
supervisor sweep establishes custody by fetching the head (and the
fork point the baseline measures) from the configured source mirror
into the handoff repository under the durable artifact ref, and the
shared verify loop — local runner or remote drive — records evidence
keyed on the adopted artifact id. Custody the mirror cannot provide is
never silent: a pre-pin mint failure records the executor-free
operational marker per unsettled requirement, while a pinned row's
runner records the marker it owns (local `operational`, remote
`artifact_unavailable` bound to the pinned executor) — repair-owed
unavailability, never pending-forever. A live verification run on a
superseded adopted head keeps being driven to its acknowledge; the
assessed subject is always the current head's row.

Boundaries this inherits, unchanged: `INVARIANT_RECHECK_LIMIT`,
`unjudged_conclusive_evidence` re-mint (#469), `invariant_unproven`
terminal (#575), classification routing (#653/#654), subject binding
(`CurrentHead`/`PendingProduced`/`Stale`), writer-stop and repair-pause
fences.

## 5. Freshness, supersession, replay

- The store keeps one `VerificationResult` row per `(artifact_id,
  requirement)`: a retried run upserts over the previous record
  wholesale, so the row carrying the newest `recorded_seq` is the
  evidence of record. A contested slot's single row *is* the conflict
  marker — a same-conflict resend reads it and preserves the slot
  without minting anything (Stage D, §8i). A new produced head is a
  new artifact id — a positive proof never transfers to a post-fix
  head. The fix lane re-verifies on its own artifact; the mechanical
  eval binds `argv` and `produced` exactly.
- Terminal finality is a store-enforced write constraint (Stage B, D-5):
  every `InsertVerificationResult` site writes through one guarded
  in-transaction helper that re-reads the recorded row. The rule: a
  recorded terminal **verdict** (`Pass`/`Fail`) for the same argv and
  produced commit is never overwritten — an identical re-delivery is idempotent
  (skipped), a non-terminal retry row against a terminal is skipped,
  and a *different* terminal for the same identity **contests the
  slot** (Stage C, §8f — superseding the Stage B `ConstraintConflict`
  surface): an `Inconclusive` row under the conflict bound marker
  names both verdicts, the contradiction stays durable and loudly
  surfaced, and nothing under that binding writes again until a new
  binding (different argv or produced commit) resets the slot.
  Non-terminal rows
  (markers/inconclusive, and the #854 typed non-verdicts
  `Insufficient`/`InfrastructureError` — §8m) remain upsertable: a bound-marker row yields
  to the real row that lands over it — same slot, newer `recorded_seq`.
  Rows keyed under a different requirement, argv, or produced commit
  are different evidence slots and unconstrained. The producer-side
  duty that remains is sequencing (don't run a redundant verify); the
  finality guarantee itself no longer depends on it.
- The Core-minted fact is dedupe-keyed on `(target, set_digest, items)`;
  re-eval on restart/replay re-derives the same fact or skips minting —
  no duplicate settlement, no stale-fact authority (the completion read
  re-derives mechanically; the fact is the audit record).
- Adopted works carry verification runs keyed on the adopted artifact
  id (#664): a proof-bound adopted head admits and verifies like a
  lane work, the sweep owns minting, custody, pinning, and the local
  or remote drive. Results bind `argv` and the adopted head's produced
  commit exactly; a head change mints a new artifact id so evidence
  never transfers across heads.

## 6. Precedence when conditions coincide

`Negative(mechanical) > Positive(all-resolved) > Pending(hold) >
nonpositive-blocking(Unproven/Unavailable/InfrastructureError/
Insufficient/Unsupported) > Semantic
(checker path)`. A mechanical `Fail` outranks a sibling's pending —
the gate waits for no further evidence once conclusive negative
exists. Within the checker path, `unjudged > violation > unproven >
incomplete > positive` — unchanged. A mechanical `Fail`/`Pass` cannot
be read both ways because terminal rows are write-protected and
newest-seq decides; a contradicting model claim is rejected coverage,
never a second verdict. Among the nonpositive classes the precedence
is the §8m order `Contested > Unavailable > InfrastructureError >
Insufficient > Unsupported > Unproven`; the typed classes are
repair-owed pauses, never a violation and never proof.

## 7. Test-to-contract matrix

Deterministic fixtures only (`workloop-fixture-worker` +
`AssessRig`-style rigs); no real model calls. "Same bound pass → same
item verdict" under varying report content is the deterministic
variance property.

| # | Contract clause | Test | Where |
| --- | --- | --- | --- |
| T1 | Legacy sets: identical canonical bytes/digest | `an_invariant_set_without_proofs_keeps_its_wire_digest` | worker_v2 (exists) |
| T2 | Item grammar: object w/o `proof` refused; dup ids/requirements refused; canonical `verification_argv[N]` only | `an_invariant_set_item_may_declare_a_mechanical_proof`, `worker_dispatch_validates_mechanical_proof_items`, `worker_dispatch_rejects_duplicate_invariant_items` | worker_v2 + config (exists) |
| T3 | Spec stamping: new admission carries set+digest; old payload deserializes `None` → checker path | new: spec-payload round-trip + admit stamping | workloop-core |
| T4 | Bound `pass` → Positive without member claim; refs = evidence | `a_mechanically_proven_item_is_positive_without_a_member_claim` | exec tests (exists) |
| T5 | Unsatisfied binding stays unresolved — bound item is machine-owned, claims rejected (fail/absent/other-requirement) | `an_unsatisfied_mechanical_binding_stays_unresolved` | exec tests (exists) |
| T6 | Claim on resolved item rejected — `violates` can never record | `a_member_claim_for_a_proven_item_is_rejected_coverage` + negative-item variant | exec tests (exists/extend) |
| T7 | Bound `fail` → item Negative, refs = failing record; settle `invariant_violation`, no publish — refined by the verification baseline (#693): every failure pre-existing on base settles `invariant_base_degradation` | `a_mechanical_failure_records_the_violation_and_pauses_the_lane` + `a_base_exhibited_failure_settles_as_base_degradation` | exec tests |
| T8 | Multi-requirement: all-pass proves; any-fail negates; partial → unresolved | `multi_requirement_proof_resolves_conjunctively` | exec tests |
| T9 | Stale-head / foreign-artifact / argv-mismatch rows never prove | `a_stale_produced_pass_proves_nothing_and_the_stamped_set_governs` | exec tests |
| T10 | Inconclusive + placement-marker rows → unresolved — bound items stay machine-owned; lifecycle classification decides hold vs settle | `multi_requirement_proof_resolves_conjunctively` (inconclusive arm) + hold test | exec tests |
| T11 | Model-output variance: fixture reports `conforms`/`violates`/`inconclusive` on unproven items — mechanical items' verdicts identical | `a_member_claim_for_a_proven_item_is_rejected_coverage` + `multi_requirement_proof_resolves_conjunctively` | exec tests |
| T12 | All-mechanical set, all-proven: no InvariantCheck invocation minted; publish + completion settle; minted fact complete/positive/refs | `an_all_mechanical_set_settles_with_no_invariant_check_invocation` | exec tests |
| T13 | All-mechanical, bound fail → `invariant_violation` pause; no dispatch; no publish — with a recorded baseline the pause classifies `invariant_base_degradation` when every failure is pre-existing on base, `invariant_violation` otherwise | `a_mechanical_failure_records_the_violation_and_pauses_the_lane` + `a_base_exhibited_failure_settles_as_base_degradation` | exec tests |
| T14 | All-mechanical, unresolved → **hold while verification lifecycle pending** (no check minted, no recheck burned); named nonpositive settle once exhausted/unavailable/unsupported | `a_pending_mechanical_binding_holds_without_a_check` + `an_exhausted_mechanical_binding_settles_nonpositively` | exec tests |
| T15 | New post-fix head: old artifact's pass does not transfer; fix-head results drive eval | `an_unpublished_proven_revision_never_completes_at_the_previous_head` | exec tests |
| T16 | Mint idempotent across restart/replay sweep — no duplicate facts, same gate outcome | `an_unpublished_proven_revision_never_completes_at_the_previous_head` (dedupe assert) | exec tests |
| T17 | Mixed set: semantic items claimed, mechanical resolved — combined complete assessment; pending mechanical suppresses the check mint entirely | new mixed gate tests (positive arm + hold arm) | exec tests |
| T18 | Pre-change spec (no stamped set) → legacy checker path unchanged | `an_invariant_check_binds_assessment_only_once_its_artifact_is_the_current_head` (unstamped rig) | exec tests |
| T19 | Request body keeps closed members — `invariant_check` member list unchanged | existing member-shape tests | workloop-core |
| T20 | Digest/upgrade: retained v0.4.0 store rows read; stamped-set spec digests differ only for new admissions; pre-stamping spec payloads deserialize `None` | `a_pre_stamping_spec_payload_round_trips_with_no_set` + T1/T3 | worker_v2 + core |
| T21 | All-proven on an unpublished produced revision: completion holds at the previous head (no `succeeded`, no unbound fact); the landed republish defers the mint and the settle to the fix head | `an_unpublished_proven_revision_never_completes_at_the_previous_head` | exec tests |
| T22 | Late-arriving proof: hold → `Pass` lands → gate progresses on the next pass (no recheck bound spent) | `a_pending_mechanical_binding_holds_without_a_check` (second arm) | exec tests |
| T23 | Terminal-finality guard: identical re-delivery idempotent; non-terminal never overwrites terminal; conflicting terminal → **`Contested`** — conflict-marker `Inconclusive` naming both verdicts supersedes the slot, sticky under the same binding (§8f supersedes the Stage B `ConstraintConflict` surface) | `terminal_verification_evidence_is_final` (all guard arms) + `independent_review_conflicting_remote_terminal_is_not_silently_ignored` (remote path) | workloop-exec |
| T24 | Marker-environment `Pass` carries no authority (D-7) | `a_pass_under_a_bound_marker_environment_proves_nothing` | workloop-core |
| T25 | Bound evidence ordering: request `verification_evidence` keeps bound-proving rows first under `max_verification_commands` (D-8) | `invariant_check_evidence_prefers_bound_requirement_rows` | exec request tests |
| T26 | Adopted work + proof-bound set admits; the sweep mints the provenance row, establishes custody, pins placement, and records Pass/Fail evidence the gate classifies like a lane artifact; custody failure records the typed operational/deferred marker; a head change re-verifies the new artifact id; live runs on a superseded head still acknowledge (#664) | `adopt_with_a_proof_bound_set_is_accepted` + `an_adopted_head_verifies_through_the_sweep` + `an_adopted_head_without_a_mirror_records_the_operational_marker` + `a_remote_pinned_adopted_head_defers_like_a_handoff` + `an_adopted_head_change_reverifies_the_new_artifact_id` + `a_live_run_on_a_superseded_adopted_head_is_still_driven` | core/exec tests |
| T27 | `invariant_set_proof_items` capability: dispatch refuses an undeclared worker; ref adapter + contract worker declare it | `an_invariant_check_requiring_proof_items_refuses_an_undeclared_worker` | exec request tests |
| T28 | Newest-writer basis (§8a): a newer `Done` writer with `Present` facts + in-flight handoff holds completion — no `succeeded` on the older artifact | `independent_review_done_fix_with_present_artifact_waits_for_ack` (P01) | exec request tests |
| T29 | Envelope coverage (§8b): `success` with missing/duplicate/unknown/machine-owned claims never mints a publish intent; coverage-invalid reports still bind `complete:false` assessments | `independent_review_pending_mixed_checks_coverage_before_push` (P02) + `an_invariant_check_with_*` coverage tests | exec request tests |
| T30 | Outcome traceability (§8c): `succeeded` names `assessment:` + `verification_result:` refs | `a_succeeded_outcome_references_the_used_assessment_and_verification_rows` | exec request tests |
| T31 | Contested is settled (§8i): a conflict-marker slot classifies `Contested` under a terminal run with attempts remaining and under a live run — never pending | `a_contested_remote_binding_is_settled_evidence_not_pending` | exec request tests |
| T32 | Repair-owed precedence (§8d): `{Unproven, Unavailable}` and `{Unproven, Contested}` settle the repair class in both declaration orders | `an_unproven_requirement_never_hides_a_repairable_sibling` | exec request tests |
| T33 | V1 file-only produce (§8k): no handoff row is ever owed — completion judges the recorded facts; the v2 shape still holds (P01) | `a_v1_file_only_produce_does_not_hold_for_a_handoff` | exec request tests |
| T34 | Terminal-execution run seeding (§8j): a live run under a terminal Execution still delivers its acknowledge | `a_terminal_executions_live_verification_run_is_still_driven` | exec request tests |
| T35 | Unusable collection bounded (§8j, W1): unparseable body → acknowledge lands → `refused` + terminal-inconclusive rows; the recorded `evidence_fault` never re-parses | `an_unparseable_collection_acknowledges_then_refuses` | exec remote_verify_driver |
| T36 | Real relay listen failure (§8e, L1): `TAISAN-RELAY-STATUS:listen-failed` through the real verify pipeline records `unavailable`, never `fail` | `a_real_relay_listen_failure_records_unavailable_not_fail` | workloop-executor contract tests |

## 8. Stage C contract — verification-first recovery

Stage C closes the defects the independent verification review found
against head `9535afc6`. Each batch extends this contract before its
implementation; the invariant wording here is the normative baseline
the reproducer tests assert.

### 8a. Newest-writer artifact basis (M01)

**Invariant.** Publication, settlement, and completion judge the same
writer and the same exact artifact: the newest `Done` producing
Invocation's produced revision. An older acknowledged handoff can never
stand in while a newer producing writer's produced revision is not yet
durable.

| Newest producing writer state | Artifact basis | Allowed | Forbidden |
| --- | --- | --- | --- |
| Handoff `Acknowledged` + `produced` + `manifest_digest` | That exact artifact | Lane resolution, publishability, completion all evaluate it | — |
| Handoff `ExportStarted`/collected/unacknowledged | **Pending** — no assessable artifact | Hold: completion returns, lane settle `Hold`, no check mint, no stage minting beyond the writer's own | `succeeded` at the previous head; using the previous acknowledged handoff as the basis; a checker pass minted against the stale artifact |
| Artifact facts present without an acknowledged row, and the writer's produce flows through the handoff pipeline (remote-bound request or v2 dispatch) | **Pending** — the produced revision is recorded but not yet durable | Same hold | Same prohibitions |
| Artifact facts present without an acknowledged row under a **v1 dispatch** (no `worker_request_body`, not remote-bound) | **The facts are the durable produce** — a v1 file-only execution has no handoff/ACK to wait for; the writer is `Absent` for basis purposes (its produce binds no produced commit) | Completion judges the recorded facts (§8k) | Holding completion or the lane for a row the pipeline never mints |
| `Done` with no produce evidence (empty produce / unfulfillable) | The next older durable artifact — the successor produced nothing to supersede it | Existing requeue/refusal paths own the empty outcome | Treating the empty writer as a newer artifact |
| No producing writer (adopted Work) | The adopted-head artifact (#382) | Unchanged adopted arm — the provenance row is itself a verification subject under the sweep (#664) | — |

**Evidence basis.** The handoff row state (`Acknowledged` +
`produced` + `manifest_digest`) is the durability proof — the same
row `latest_acknowledged_handoff` requires. `producing_done`'s
selection rule (latest `Coding|Fix` resolved `Done`) names the writer.

**Recovery.** The hold is event-driven: the export's acknowledge
writes the terminal handoff state and the level-triggered pass
re-evaluates — same wake machinery as every other pending-artifact
wait. No new timer, no new bound.

**Verification.** P01 (`independent_review_done_fix_with_present_artifact_waits_for_ack`):
Done fix + `Present` + `ExportStarted` ⇒ `Waiting`, no `succeeded`
outcome. Done / Present / ExportStarted / acknowledged combinations
each take their matrix row.

### 8b. Invariant-report coverage at envelope acceptance (M02; vocabulary unified with #661)

**Invariant.** An `invariant_check` report's *judgment* classification
(`success`/`negative`/`inconclusive`) is recordable only when its
`invariant_items` claims exactly cover the **semantic ids** of the
request's bound set — every unbound approved id claimed exactly once,
no unknown ids, no duplicates, no claim on a bound (machine-owned)
item. Coverage is judged at report acceptance — before any
classification fact can mint effects — so the gate and the binder can
never disagree on whether an envelope carried authority. The shared
classifier additionally derives the member verdict (`violates` ⇒
`negative`, `inconclusive` ⇒ `unproven`) and refuses statuses that
claim more than the verified members show (`report.contradictory`);
non-judgment statuses (`failed`, `unavailable`, `refused`, …) are
recorded set-independently (#661).

| Envelope + coverage | Recorded class | Gate/binder read |
| --- | --- | --- |
| judgment status + exact semantic coverage | member-derived `Success`/`Negative`/`Unproven` | PendingProduced → `Success` authorizes publish (`Unproven` fails `invariant_unproven`, `Negative` pauses); CurrentHead → binder assesses |
| judgment status + broken coverage (missing / unknown / duplicate / machine-owned claim) | `Invalid{report.unverifiable: invariant_items do not exactly cover the approved set}` | No push intent; the `Invalid│Absent` arm owns the bounded recheck (`invariant_check_unsatisfied`); the binder records nothing — an `invalid` report's retained bytes are the audit, never a parsed claim |
| Bound set unresolvable at acceptance (body reclaimed, digest mismatch) | `Invalid{report.unverifiable: the approved invariant set did not resolve}`; a corrupt/unsafe/unreadable set body names the fault (`report.unverifiable: <detail>`) | Set-independent classes still record; judgment statuses carry no authority on unverifiable coverage |
| `absent` / `failure` / `unavailable` / grammar `invalid` | Unchanged | Unchanged |

The machine-evidence half of full-set completeness lives where it has
verdict authority: the lane's `mechanical_lane_settle` (pre-publish —
a pending or unresolved bound item suppresses the check path before
the envelope's class matters) and the binder's `coverage_exact`
(post-publish — the shared claim predicate over semantic ids plus the
bound-evidence clause, so a report is never `success` at ingestion and
incomplete at bind).

**Shared rule.** One predicate — `invariant_coverage_exact`, verbatim
— serves the collection-time classifier and the binder's
`coverage_exact`; the bound-evidence clause is the only addition, and
it exists only at the binder and the lane.

**Verification.** P02
(`independent_review_pending_mixed_checks_coverage_before_push`):
mixed set, report claims only the bound item (missing semantic claim
+ prohibited machine claim) ⇒ no `PushRef` intent minted. Missing,
unknown, duplicate, and machine-owned claims each produce `Invalid`
(`an_invariant_check_with_*_is_invalid*`); the machine-owned-claim
form is `a_member_claim_for_a_proven_item_is_rejected_coverage`.

### 8c. Outcome evidence traceability (M14)

**Invariant.** A `succeeded` Outcome's `evidence_refs` name the
evidence the verdict actually used: when the lane's own assessment
carried the completion judgment, its `Assessment` fact is referenced;
when proof-bound items resolved mechanically, the used
`VerificationResult` rows are referenced by their durable row ids.

**Verification.** A succeeding execution under a stamped set records
`verification_result:*` refs for the bound rows and an `assessment:*`
ref for the lane's used fact.

### 8d. Order-independent requirement aggregation (M04; precedence revised Stage D)

**Invariant.** An item's nonpositive disposition is a function of its
*unresolved* requirements only — a requirement whose newest bound row
is `Pass` never reaches the lifecycle classifier, so a sibling's proof
can neither overwrite nor be overwritten by another requirement's
repair need. And the disposition is independent of declaration order
in *both* dimensions — proven-slot exclusion (M04) and the
unresolved-class selection (Stage D): `Unproven` and `Unavailable`
settle identically in either order, as do `Unproven` and `Contested`.

| Requirement states (one item) | Item disposition |
| --- | --- |
| Any unresolved requirement `Pending` | `pending` — the lane holds |
| No pending; an unresolved `Contested` exists | `invariant_verification_conflict` repair |
| No pending, no contested; an `Unavailable` exists | `invariant_verification_unavailable` repair |
| No pending/contested/unavailable; an `InfrastructureError` exists | `invariant_verification_infrastructure_error` repair (#854) |
| No pending/contested/unavailable/infrastructure_error; an `Insufficient` exists | `invariant_verification_insufficient` repair (#854) |
| No pending or earlier repair-owed class; an `Unsupported` exists | `invariant_verification_unsupported` repair |
| No pending or repair-owed class; all unresolved are `Unproven` | `invariant_unproven` terminal |

**Precedence.** `Contested > Unavailable > InfrastructureError >
Insufficient > Unsupported > Unproven` —
recorded-evidence contradiction outranks environment/custody repair,
which outranks a missing path; the honest-exhaustion terminal settles
only when *nothing* unresolved is repair-owed. `Contested`,
`Unavailable`, `InfrastructureError`, `Insufficient`, and `Unsupported`
all settle the same
`pause_for_repair` + `OperatorDecision` shape, so precedence between
them names only the recorded reason; the *effect* is always the
repair path. Across items the set's `blocked` class is the
highest-precedence unresolved class anywhere in the set (first item
in declared order wins a tie) — a repairable sibling is never hidden
behind another item's `Unproven`.

A requirement that resolves to no declared `verification_argv[N]`
slot is `Unsupported` — never reached by the proven-slot exclusion.

**Verification.** P03
(`independent_review_passing_sibling_does_not_hide_unavailable_requirement`):
both declaration orders of `{refused-env, Pass}` settle `Paused`, and
the refused requirement — not the proven one — names the repair.
Stage D adds the mixed-unresolved arms: `{Unproven, Unavailable}` and
`{Unproven, Contested}` settle the repair class in both declaration
orders, never the `Unproven` terminal.

### 8e. Typed run-evidence classes: operational vs conclusion (M06, M16)

**Invariant.** "The command ran and could not prove" and "the
machinery could not run the command" are different evidence classes
with different dispositions — persisted typed, read identically by
the drive and the gate, never aliased through an exit code.

| Producer event | Recorded class | Lifecycle |
| --- | --- | --- |
| Legacy command exits 0 / nonzero | `Pass` / `Fail` under the real env digest | proven / negative |
| Typed-contract command exits 0 / 1 | `Pass` / `Fail` under the real env digest | proven / negative |
| Typed-contract command exits 2 / 3 | `Insufficient` / `InfrastructureError` under the real env digest | `Insufficient` / `InfrastructureError` repair pause |
| Typed-contract command exits any other nonzero | `Inconclusive` under the real env digest | `Unproven` (honest; out-of-contract exit) |
| Timeout, signal kill | `Inconclusive` under the real env digest | `Unproven` (honest) |
| Enforcement never resolves (missing toolchain/cache, denied egress) | `Inconclusive` under `refused_verification_env_digest` | `Unavailable` |
| Enforcement resolved, then: spawn failure, worktree/git failure, containment refusal, egress-relay infrastructure failure (`TAISAN-RELAY-STATUS:*`) | `Inconclusive` under `bound-marker-v1:operational:` | `Unavailable` |
| Remote: endpoint per-command `outcome:"unavailable"` | `Inconclusive` under `bound-marker-v1:operational:` | `Unavailable` |
| Remote: run `refused`/`lost` | marker rows (existing) | `Unavailable` after exhaustion |
| Remote: exhausted-by-acknowledgement | row read — same as local | marker → `Unavailable`; conflict → `Contested`; real-env typed `Insufficient`/`InfrastructureError` → their repair pauses (#854); other real-env rows → `Unproven` |

The egress relay keeps its exit codes but precedes them with a typed
`TAISAN-RELAY-STATUS:<class>` stderr line; settle readers scan the
captured tail. A forged sentinel can only downgrade a genuine `Fail`
to `Inconclusive` — it can never fabricate `Pass` — so the safe
direction is the only spoofable direction.

Local/remote parity is proven end-to-end: a real
`taisan-executor`/`taisan-verifier` `__sandbox-relay` failing its
listen records `Inconclusive` under the operational bound marker on
both the local recorder (`handoff::verify`) and the endpoint
verifier→collector path — never `Fail`. Conversely, a recorded row
that pairs `Fail` with any bound-marker environment is corrupt
evidence at read time too: the item verdict never mints `Negative`
from a marker row (the same D-7 rule the `Pass` arm applies), and a
marker row never holds terminal-finality against a later genuine
verdict under the same binding.

Endpoint wire compatibility: `VerifyCommandEvidence.outcome` carries
`"unavailable"` for `SpawnFailed`/`Refused`/relay-status failures — a
member of the closed wire set (contract §6), admitted by the
validator and recorded by the collector under the operational marker.
#854 adds `"insufficient"` and `"infrastructure_error"` to the same
closed set; the collector records them as the distinct
`VerificationOutcome::{Insufficient,InfrastructureError}` variants
under the parsed resolved `environment_digest` (never an operational
marker). Mixed-version peers fail closed: an older collector parses
the same format version with the narrower outcome set and refuses the
body with a typed `verify_result.invalid` — a bounded, operator-visible
refusal (the collection acknowledge still releases the endpoint per
§8j), never a silent read or a fabricated verdict; a newer collector
accepts everything an older endpoint emits.

### 8f. Conflicting terminal verdicts under one binding (M11)

**Invariant.** Two terminal verdicts (`Pass`/`Fail`) under one
`(artifact_id, requirement, argv, produced)` binding never reconcile
silently, and a contested slot is never usable as positive evidence —
in either direction — while the contradiction stands. The #854 typed
classes are non-verdicts (§8m): a later verdict supersedes them under
the same binding (repair → re-verification), and an incoming typed
non-verdict never contests a recorded verdict.

| Recorded slot + incoming | Guard outcome | Written row |
| --- | --- | --- |
| terminal + non-terminal | `Preserved` (existing) | none |
| terminal + identical-terminal | `Idempotent` (existing) | none |
| terminal + *different* terminal, same binding | **`Contested`** | `Inconclusive` under `bound-marker-v1:conflict:` superseding the slot; `output` names the recorded row id, its verdict, and the incoming verdict; both raw evidence bodies stay durable on their run rows |
| conflict-marker row + anything, same binding | `Preserved` — the contest is sticky until a new binding (new produced/spec revision) resets the slot | none |
| conflict-marker row + anything, different binding | write proceeds (new binding, fresh evidence) | incoming |

**Collector.** The remote collector's per-slot dedup no longer
swallows a conflicting terminal: the row passes through the guard,
and a `Contested` result marks the run `refused` with
`detail.conflict` naming the requirement and both verdicts — the
contradiction is a durable fact, never a dropped receipt. Drive-side
dedup treats a conflict-marker row as settled, so the slot is not
re-run into an overwrite loop.

**Gate.** A requirement whose newest bound row carries the conflict
marker is lifecycle `Contested`: excluded from proof (no `Positive`
verdict, no coverage-proven slot) and settled as the
`invariant_verification_conflict` repair pause.

**Verification.** P05
(`independent_review_conflicting_remote_terminal_is_not_silently_ignored`):
two sealed collections `[Pass, Inconclusive]` then `[Fail, Pass]` —
the persisted set is never `[Pass, Pass]`; slot 0 holds the conflict
marker and the second run refuses.

### 8g. Typed drive deferral (M05)

**Invariant.** When the remote drive cannot progress, the reason is a
durable typed record the gate reads — a silent pass-fault or a
marker-only wait never stands in for a lifecycle.

A deferral is recorded as per-requirement evidence rows: every
still-unsettled requirement records one `Inconclusive` whose
environment digest is `bound-marker-v1:deferred:<class>:<digest>` —
a bound-marker row, so it never satisfies proof, it dedups through
the guarded write, and real evidence supersedes it the pass the
drive recovers. (A `deferred` run-ledger phase was considered and
rejected: run phases are a closed, monotonic, CHECK-constrained
vocabulary and terminal rows are immutable — a requirement row is
the honest carrier.)

| Deferral class | Written when | Lifecycle |
| --- | --- | --- |
| `pin_mismatch` | the handoff's recorded placement names a different executor than the configured drive | `Unavailable` (configuration repair) |
| `drive_unwired` | remote placement pinned but no `RemoteVerifyDrive` is configured | `Unavailable` (configuration repair) |
| `artifact_unavailable` | the produced ref cannot be resolved/bundled | `Unavailable` (custody repair) |
| `session_unavailable` | the endpoint session cannot be established | `Pending` — every pass re-attempts the session, a concrete progress event; the Execution's own deadline bounds the wait |

A faulted acknowledge also replays: when every requirement already
carries terminal evidence but the run is still live (`collected`),
the drive re-issues `Acknowledge` instead of returning early — the
reservation never strands (M08).

**Verification.** Deferred rows feed the same lifecycle the gate
reads: pin/drive/artifact classes pause for repair; a session fault
stays `Pending` without consuming attempts and resumes on the next
successful session. P06 drives a collected run through a faulted
acknowledge and asserts the next pass lands `acknowledged`.

### 8h. Approval-bound authority and evidence cap (M03, M07)

**Invariant (M03).** Machine-proof authority flows from the approved
spec's stamped set only — never from live configuration and never
from the request's bound ref alone.

| Approved spec `invariant_set` | Request `invariant_set` ref | Authority |
| --- | --- | --- |
| stamped | equals the stamp `(id, revision, digest)` | full — `proof:` items mint machine verdicts from bound evidence |
| stamped | differs from the stamp | none — coverage is unverifiable |
| `None` | any resolvable set | legacy semantic contract — every `proof:` declaration degrades to a plain item; `proven` is empty; a `conforms` claim is the only Positive path |

Binder and gate read the same authority: `authorized_set` degrades
unstamped sets identically in the deferred bind and in the
envelope-acceptance coverage check, so a live-config retrofit can
never mint a machine verdict for a spec that approved none.

**Invariant (M07).** A check that can never carry its required proof
is never minted: `verification_evidence` ships every authoritative
bound row — the record bound to this produced commit and the spec's
argv slot — before unrelated context rows; when even those exceed
the `max_verification_commands` wire bound, dispatch refuses
`request.body_oversize` with the deficit instead of minting a check
that re-mints with the same missing evidence.

**Verification.** P04 admits an unstamped spec, records a `pass` row,
and asserts no `complete` Assessment mints `tests-pass Positive`.
`authorized_set`'s three arms are exercised by the stamped-set
binder tests (full authority), the mismatch arm by the deferred-bind
rejection tests, and the degrade arm by P04.

### 8i. Contested is settled evidence, never pending (Stage D, A2)

**Invariant.** A `Contested` lifecycle is *terminal knowledge*, not a
non-terminal state: once a conflict-marker row stands under a
binding, no resend under that binding can un-contest it (§8f
stickiness), so classification must not wait on any run-phase state —
a live run's in-flight collection and a bounded retry owed to *other*
unsettled requirements alike cannot produce a different verdict for
this slot. The remote arm reads the newest bound row before *any*
run classification: a conflict marker classifies `Contested`
(repair-owed) whether the newest run is still live, terminal with
`MAX_VERIFY_ATTEMPTS` remaining, or exhausted.

Crash reconstruction: the conflict marker is written inside the same
transaction as the verdict it supersedes, so a fault between marker
write and run-phase update re-derives the identical `Contested`
disposition on reopen — the slot's newest row is the marker.

**Verification.** A remote artifact with a conflict-marker row
classifies `Contested` → the lane settles
`invariant_verification_conflict`, never holds pending — under a
terminal run with attempts remaining and under a live run alike.
A SQLite fault between marker write and phase update reopens to the
same disposition.

### 8j. Collection faults terminate bounded; the endpoint is always released (Stage D, W1, R3)

**Invariant.** Accepting no invalid body and recovering finitely are
separate contracts, and both hold: a durably-recorded collection
that cannot be used — unreadable body, or a body whose bound fields
(artifact, produced commit, argv set, environment) do not match the
sealed run — never mints `Positive`/`Negative` evidence, and never
replays the same fault pass after pass. The run acknowledges the
collection *receipt* first (releasing the endpoint's staged set),
then settles `refused` with the typed terminal-inconclusive rows —
the same bounded shape every other refusal takes. The fault class is
recorded on the run row itself (`evidence_fault`), so a reopened or
re-driven run re-settles from the durable record without re-parsing
the body — the parse fault can never recur across passes, and the
acknowledge is what a bounded retry's fresh body replaces.

| Collection state | Disposition | Recovery |
| --- | --- | --- |
| `verification.json` unparseable (unknown outcome, grammar fault, oversize member) | `refused` + terminal-inconclusive markers after the acknowledge lands | bounded retry mints a fresh run with a fresh body |
| body parsed, bound fields mismatch | `refused` + terminal-inconclusive markers after the acknowledge lands | same |
| body parsed, contradicts recorded terminal verdicts | `refused` + `detail.conflict` after the acknowledge lands; the contested slots already stand | a new binding resets the slot (§8f) |
| evidence derived, acknowledge lost | stay `collected`; the acknowledge replays next pass | M08 replay — unchanged |
| fault between marker write and phase update | rows are durable; the pass re-derives the same refusal | reopen reads the recorded rows |

Replaying `record_evidence` is idempotent: recorded rows dedup
through the guarded write, and a binding already contested
re-derives the same `refused` disposition — a conflict marker read
on replay counts as the contradiction it records.

**Terminal executions do not strand runs.** Verification runs are
seeded from `live_verification_runs` — acknowledged handoff rows
with a non-terminal run are driven whether or not their owning
Execution is still nonterminal — so an Execution that settles
terminal with a `collected` run still delivers its acknowledge, its
evidence rows, and its terminal refusal. Unclaimed endpoint
reservations and retained transfer journals are the failure mode
this removes; the keep-set sweep (`remote_driver`) already treats
the same live-run set as reclaimable-once-terminal.

**Verification.** A collected run whose recorded body is unparseable
settles `refused` + per-requirement terminal-inconclusive rows in
one pass — never a second identical parse fault. A run left
`collected` when its Execution terminates still delivers the
acknowledge on the next sweep.

### 8k. V1/V2 produce durability split (Stage D, R1)

**Invariant.** "Produce is durable" means different evidence per
dispatch family, and the basis judgment must not wait for evidence a
family never produces:

- **v2 dispatch / remote-bound** — the produced commit's durability is
  the `artifact_handoffs` row (`Acknowledged` + `produced` +
  `manifest_digest`); artifact facts without the row mean the
  revision is recorded but not yet durable → `Pending` (§8a).
- **v1 dispatch** (no `worker_request_body`, not remote-bound) — the
  produce is file artifacts; the `Artifact::Present` facts *are* the
  durable produce record, and no handoff/ACK will ever exist to wait
  for (`!remote && !workspace_git` rows are never seeded). The writer
  reads `Absent` for artifact-basis purposes — its produce binds no
  produced commit, so no mechanical lane binds it — and completion
  judges its recorded facts, stage receipts, and push receipts under
  the legacy contract, exactly as before the newest-writer basis.

**Verification.** A Done v1 file-only writer with `Present` facts
and no handoff rows does not hold completion; the same shape under a
v2 request body still holds `Pending` until the row lands (P01
unchanged).

### 8l. `unavailable` wire compatibility — deployment contract (Stage D)

**Invariant.** The `unavailable` outcome added to the verify-result
vocabulary (§8e) is safe in both mix directions, but finite recovery
is only guaranteed same-version:

| Peer pair | Result |
| --- | --- |
| new endpoint → new collector | `unavailable` → typed operational marker rows |
| old endpoint → new collector | `inconclusive`/legacy outcomes — accepted, unchanged |
| new endpoint → old collector | whole body refused `verify_result.invalid` — *safe* (no fabricated verdicts) but the old collector replays the same parse fault without bound: the run wedges `collected` with the endpoint reservation un-acked |

**Deployment management, not negotiation.** No existing wire field
lets the endpoint learn the collector's vocabulary (`supported_
protocols` selects a version both peers share; a vocabulary-gated
`unavailable` would need a new protocol version — deferred to an
owner decision, not introduced here). These are *documented*
ordering contracts — they do not technically exclude a mixed
deployment; an out-of-order mix is safe but can wedge a run as the
table records.

**Upgrade order — collector/coordinator first, endpoints second:**
an old endpoint never emits `unavailable`, so a new collector is
compatible with every endpoint version. Pre-deployment conditions:
no live verification runs bound to old-version endpoints may be
outstanding when those endpoints upgrade first (upgrade order
prevents the wedge entirely). In-flight verification at coordinator
upgrade: a `collected` run's recorded body is durable and re-parses
under the new vocabulary on the next pass — collection resumes
without re-execution. Restart: the collector's drive is
level-triggered; wedge-free upgrade needs only the ordering rule.

**Rollback order — endpoints first, collector/coordinator last:**

1. Stop or downgrade every endpoint running this revision or newer —
   the `unavailable` emitter goes dark.
2. Confirm no new `unavailable` bodies can be generated (no live
   runs bound to the still-new endpoints).
3. Drain the recorded side: every `collected` run whose body
   contains `unavailable` must reach its acknowledge or be settled
   out-of-band — an unacknowledged `unavailable` body under an old
   collector replays the parse fault without bound. In-flight
   verification at this step resolves under the current collector
   (which accepts `unavailable`); the recorded rows are durable.
4. Only then roll the collector/coordinator back — the rollback
   precondition is "no recorded collection body containing
   `unavailable` remains unacknowledged" (already-acknowledged runs
   need nothing: their result rows are durable and re-parse under
   the old code).

### 8m. Typed exit-code contract (#854)

**Invariant.** A verifier's own input/target insufficiency (exit 2) and
its verification-infrastructure failure (exit 3) are distinct
non-verdict classes from an invariant violation (exit 1), from a
requested-signal/timeout/spawn/refusal `Inconclusive`, and from `Pass`
(exit 0). Only `Pass` satisfies `proof.mechanical`; neither new class
is ever a violation or an auto-pass.

**Opt-in grammar.** A declared verification argv opts in iff its exact
first element is `taisan-verify-exit-contract=v1`. The element is
stripped before execution on both runners (local contained/hygiene and
endpoint verifier, before any bwrap/relay wrapping); the declared argv
including the marker stays verbatim in the spec slot, command-set and
argv digests, proof requirement binding, `VerifyTaskV1.argv`,
`VerifyResultV1.results[].argv`, and `FailedEvidenceBody` /
`VerificationEvidenceBody`. Every argv without the exact leading marker
keeps the legacy contract (`0` → `Pass`, any nonzero → `Fail`). A task
whose marker is the only element is refused `verify_task.invalid`; a
direct local call records `Inconclusive`.

| Declared contract | Exit 0 | Exit 1 | Exit 2 | Exit 3 | Other nonzero | Signal/timeout/spawn/refusal |
| --- | --- | --- | --- | --- | --- | --- |
| Legacy (no marker) | `Pass` | `Fail` | `Fail` | `Fail` | `Fail` | `Inconclusive` |
| Typed v1 (leading marker) | `Pass` | `Fail` | `Insufficient` | `InfrastructureError` | `Inconclusive` | `Inconclusive` |

**Storage/wire.** `VerificationOutcome` adds `Insufficient` and
`InfrastructureError` (snake_case `insufficient` / `infrastructure_error`).
They are *non-verdicts* and hold no terminal finality over their
`(artifact_id, requirement, argv, produced)` binding: the guarded
`record_verification_result` write treats only `Pass`/`Fail` as
terminal verdicts, so an incoming typed non-verdict never dislodges a
recorded verdict (`Preserved`), a recorded typed row is superseded by
a later verdict under the same binding (the operator repairs, the
re-verification lands), and a same-binding contradiction among
verdicts still contests the slot (`sequence`/binding checks
unchanged). The drives' settled checks (`requirement_settled`,
remote `settled_row`) likewise settle only verdicts and conflict
markers, so a typed slot is re-run rather than stranded. The
endpoint `VerifyCommandEvidence.outcome` closed set adds the same two
tokens; the collector maps them to the enum under the resolved
`environment_digest` (`unavailable` still maps to `Inconclusive` under
`bound-marker-v1:operational:`). A base-revision baseline treats
`Insufficient`/`InfrastructureError`/`Inconclusive` as unusable base
verdicts (`Degraded`) and records `known_base_failures` only for `Fail`.

**Assessment.** `mechanical_item_verdict` and the binder's
`mechanically_proven` still accept only a resolved-environment `Pass`.
`Fail` remains conclusive negative (`invariant_violation`). The
unresolved requirement lifecycle classifies newest-row
`Insufficient` → `Insufficient` → `invariant_verification_insufficient`
repair pause and `InfrastructureError` → `InfrastructureError` →
`invariant_verification_infrastructure_error` repair pause —
repair-owed **immediately**, even when remote attempts remain or a
live run awaits its acknowledge (a row under a bound marker stays
non-evidence and follows the marker lifecycle). Because the row is
not final, the repair pause is recoverable: the operator repairs and
resumes, the drive re-runs the same binding, and a later `Pass`/`Fail`
supersedes the typed row (a recorded verdict stands over an incoming
non-verdict). Precedence:
`Contested > Unavailable > InfrastructureError > Insufficient >
Unsupported > Unproven`.

**Compatibility and rollout.** Legacy argv is behavior-identical on both
peers. An old endpoint does not know the marker: it executes the marker
as argv[0], fails to spawn, and records `unavailable` — fail-closed
non-proof (never a pass, violation, or typed class), so typed semantics
require endpoints upgraded **before** a coordinator configures a typed
argv. An old collector receiving the new wire tokens refuses the body
`verify_result.invalid` and settles bounded terminal-inconclusive
markers after acknowledging the collection (§8j) — safe, no fabricated
verdict; upgrade coordinator/collector first or endpoints first only
with that bounded refusal accepted. Durable rows carrying the new
outcome variants are not decodable by a pre-#854 binary: rollback order
is endpoints first (stop emitting), then ensure no live/needed
`verification_results` rows carry the new variants before downgrading
the coordinator; retain the new binary if such rows must be readable.
Config rollout binding a concrete verifier argv and proof item is a
separate issue.

**Verification.** `verify_cmd.rs` settle matrix for both contracts;
`verify_result_accepts_typed_exit_contract_outcomes_and_rejects_unknown`;
`a_typed_exit_contract_marker_is_stripped_and_exit_2_3_record_distinct_outcomes`;
`typed_non_verdict_outcomes_degrade_the_base_baseline`;
`typed_exit_contract_outcomes_record_distinct_rows_on_the_collector`;
`only_a_pass_satisfies_mechanical_proof_and_new_classes_never_violate`;
`insufficient_and_infrastructure_outcomes_settle_distinct_repairs_without_violation`;
`a_taisan_generated_request_carries_the_typed_contract_to_the_recorded_result`;
`typed_non_verdict_rows_stay_re_runnable_and_never_contest_a_verdict`;
`a_repaired_typed_verification_re_drives_and_lands_the_verdict`;
`a_typed_remote_row_pauses_for_repair_with_attempts_remaining_and_converges_after_pass`;
`typed_collector_rows_are_superseded_by_a_verdict_and_contest_pass_vs_fail`.

## 9. Open dispositions and bounds

- A canonical-but-never-recorded requirement index is *unsupported*
  (§3a): the item can never satisfy proof → the lane settles
  `invariant_verification_unsupported` — never a model-settled pass
  (recorded in PR #604's security review as designed behavior;
  fail-closed).
- A mixed set with a mechanical `Fail` settles `invariant_violation`
  without dispatch — the semantic items go unjudged; the negative is
  conclusive machine evidence, and an operator decision is the
  recorded disposition.
- Pending verification is a wait on an identified event: the live run's
  terminal event, the verify drive's bounded retry, or the local
  per-pass retry. The hold ends on evidence, exhaustion, supersession,
  or cancellation — never on marker existence alone.
- The minted Assessment is Core-authored audit evidence; the gate's
  pass decision re-derives from `VerificationResult` rows at read time,
  so an unbound foreign `Assessment` fact cannot satisfy the lane.
- Bound evidence beyond `max_verification_commands` is a typed
  refusal, not a truncated mint (§8h): authoritative bound rows that
  exceed the wire bound refuse `request.body_oversize`; unrelated
  context rows still degrade to newest-first within the remaining
  slack.

## 10. #661 integration boundary — mechanical-specific contracts

Issue #661 owns the *shared* semantic-only judgements: approved-set
resolution and exact coverage, the full-positive pre-publish
judgement, valid-negative certification, the
PendingProduced/CurrentHead/Stale selection, and failure/incomplete
report handling. This record does not re-implement them; the
mechanical lane plugs into them. The mechanical-specific contracts
this work owns — and must preserve across the #661 merge — are:

1. **Machine-owned items carry neither positive nor negative
   authority.** An item whose `proof: mechanical(…)` declaration is
   bound but unresolved is machine-owned: a member claim for it is
   rejected coverage whether the machine evidence landed or not (§3,
   §8b). The model's silence on a machine-owned item is not a
   deficiency, and its claim is not evidence.
2. **A mixed set is complete only from approved semantic claims plus
   valid mechanical evidence.** `coverage_exact` requires every
   unbound approved id claimed exactly once *and* every bound id
   resolved by a bound `Pass` row on the exact produced commit (§8b);
   either side missing means the item is incomplete, never positive.
3. **No publish intent may rest on incomplete or non-positive
   semantic claims.** A judgment-status envelope over broken coverage
   records `Invalid{report.unverifiable: …}` at acceptance — the
   `Invalid│Absent` arm owns the bounded recheck, so no gate can mint
   a `PushRef` off claims the bind would reject (§8b).
4. **Outcome evidence names the records settlement actually used.**
   A `succeeded` Outcome references the lane's used `Assessment` fact
   and the `verification_result:*` rows the proof consumed (§8c).

**Required verifications on #661 integration** — these must be
re-run against the merged judgement, not assumed discharged:

- **A1's independent counterexample** (the Stage D directive's named
  integration gate): the report-authority ordering between the
  mechanical lane's settlement reads and the shared semantic
  judgement — a mechanical settlement must not be hidden by, or
  silently merged into, the semantic path's disposition.
- **M13** — semantic supporting refs: a positive semantic item still
  requires retained references to the exact artifact/source/check
  records; the mechanical evidence path must not relax that.
- **M14** — outcome evidence selection: the Outcome still names the
  assessment and verification rows settlement actually used after
  the shared judgement lands.
- **Lifecycle-read ordering** — the requirement classifier must
  still read the conflict marker as `Contested` (§8i), not fall to
  `Unproven`, and the remote arm's exhausted→None path must still
  settle the recorded row's class.

Until #661 lands, the mechanical lane stays self-contained: it
settles its own repair/pending/terminal dispositions from
`VerificationResult` rows and never publishes on mechanical evidence
alone — publication always passes through the semantic judgement's
complete-set contract.

## 11. Integration record — #661 contract-preserving merge

Integration inputs: this PR's verified head `7cb74ef0e1d794364c4712f7297f846980470535`
and `origin/main` `4ca6be7eecf937e2e322d66ec1969109d0adbc72` (which carries
#661 merged at `d759080d`). The merge is contract-preserving on both sides:
no approved contract from either PR is weakened, and overlapping judgements
collapse onto one authority per concern.

### 11a. Contract Ownership Matrix

| Surface | Owner | Disposition in the merge |
| --- | --- | --- |
| Envelope validation (`classify_report`: identity, version, byte/member bounds, malformed grammar) | #661 | Unchanged — the pure binding check, set-independent |
| Judgment-status classification (`success`/`negative`/`inconclusive` on `invariant_check`: member-derived verdict, contradiction demotion, `report.unverifiable` invalidation) | #661 | Unchanged predicate; the set it verifies against is the *semantic subset* of the bound set (§11c D2) |
| Exact coverage predicate (`invariant_coverage_exact`, `verify_invariant_claims`, `ReportBinding`) | #661 | Signature `&[String]` kept verbatim — no grammar knowledge leaks into the shared predicate |
| Subject identity and selection (`CheckSubject::{PendingProduced, CurrentHead, SupersededHead, Stale}`) | #661 | Unchanged; `Unproven` on `PendingProduced` fails terminal (adopted verbatim) |
| Per-subject bounded recheck (`recheck_invariant_lane`, `INVARIANT_RECHECK_LIMIT`) | #661 | Unchanged; the mechanical `hold` only suppresses new mints while machine evidence is pending |
| Collection fault isolation (`resolve_invariant_set_typed` → `SetResolution`, `classify_collected_report`, per-invocation sweep fault record) | #661 | Unchanged — adopted as the single classify entry at every collection surface |
| Publication preconditions (`invariant_lane_gate` ordering, `maybe_publish`) | #661 shared | The mechanical settle evaluates first (§11c D4); all subject/classification routing is #661's |
| Stamp-bound mechanical authority (`authorized_set` — approved-spec stamp gates `proof:` item semantics) | #604 | Retained at the binder; a live-config retrofit still degrades `proof:` items to semantic |
| Machine-owned evidence binding (`mechanically_proven`, bound `VerificationResult` rows on the exact produced commit) | #604 | Retained; feeds `assess_items` proven map and the gate's mechanical settle |
| Verification execution lifecycle (`requirement_row_lifecycle`, `MechanicalSettle`, contested/unavailable/unsupported/unproven precedence, conflict-marker-first ordering, exhausted→None) | #604 | Unchanged |
| Operational evidence semantics (bound-marker rows are never Positive/Negative, never terminal-final; local `operational` ≡ remote `unavailable` → `Inconclusive`) | #604 | Unchanged |
| Collection settlement (ack-first settle, post-terminal live-run drive, chunked-pull repair classify) | #604/#661 | #661's `classify_collected_report` is the classify call inside #604's settlement shapes |

### 11b. Evidence authority

- **Model (semantic) claims** are authoritative only over items the set
  declares without `proof:` — and only after the closed member grammar,
  exact coverage, and the member-derived verdict agree (the #661
  classifier contract).
- **Machine-owned items** (`proof: mechanical(…)` on a stamp-authorized
  set) are judged only by bound `VerificationResult` rows the request's
  own `verification_evidence` list names, recorded on the exact produced
  commit. A worker `conforms`/`violates`/`inconclusive` claim on one is
  rejected coverage — it invalidates the envelope (`report.unverifiable`)
  and binds nothing.
- **Mixed set**: the assessment is complete only when every semantic item
  is claimed exactly once *and* every bound item is proven; a report can
  never be `success` at ingestion and incomplete at bind because the
  binder applies the envelope's predicate verbatim (extended with the
  proven clause), and the gate cannot read an incomplete fact as
  positive.
- **Precedence**: an outstanding mechanical settlement suppresses every
  check-path disposition (`Hold`), a bound `Fail` outranks any pending
  sibling (`Violated`), and only when machine evidence has no live path
  does the named nonpositive class settle (`Nonpositive`). The semantic
  path's own precedence (`Contested > Unavailable > Unsupported >
  Unproven` in `repair_rank`; conflict-marker-first in the requirement
  classifier) is untouched.

### 11c. Integration Decision Table

| # | Decision | Choice | Rationale |
| --- | --- | --- | --- |
| D1 | Single classify entry per collection surface | `classify_collected_report` at the local out-dir read, the remote live receipt, and the remote chunked-pull repair — everywhere a report body lands | #661's shared classify is strictly richer (member-derived classes, M06 fault isolation); #604's post-classify pass duplicated its coverage half |
| D2 | How the bound set reaches the classifier | `classify_collected_report` resolves the set once, then hands `classify_report` the **semantic ids only** (`items.filter(proof none).map(id)`) | `ReportBinding`/`verify_invariant_claims` keep their `&[String]` signatures verbatim; "claims must exactly cover the semantic items and a claim on a machine-owned item is rejected" falls out of the predicate unchanged — no grammar fork inside #661's pure function |
| D3 | `enforce_invariant_coverage` | Deleted | Superseded by D1+D2: envelope coverage is the classifier's own judgement; the proven clause it added for `success` is enforced where it has authority — the lane's mechanical settle (pre-publish) and the bind's `assess_items` (post-publish) |
| D4 | Gate ordering | `mechanical_lane_settle` first, then #661's classification/subject routing | Machine-owned unresolved can never be a reason for LLM re-evaluation (D-1); an unstamped or all-resolved lane falls through to `Checker` and the #661 path runs byte-identically |
| D5 | `Invalid{report.invariant_coverage}` arm in `invariant_lane_gate` | Deleted | Dead vocabulary — the merged classifier never emits that reason; coverage-invalid reports are `Invalid{report.unverifiable: …}` and reach the existing `Invalid│Absent` bounded-recheck arm, which is the identical disposition |
| D6 | Binder set resolution | `authorized_set(stamped, request_ref, resolve_invariant_set_typed(…))` | #661's fault-isolating resolution feeds #604's stamp gate: a catalogue fault still binds `complete:false` (M06), an unstamped spec still degrades `proof:` items (M03) |
| D7 | Untyped `resolve_invariant_set` | Deleted | Its only callers were D3/D6's predecessors |
| D8 | Worker-side coverage cross-check | `taisan-worker-claude` verifies its members against the semantic subset — the same ids the coordinator's classifier will use | A worker-side reject matches the coordinator-side reject exactly; the worker's prompt already tells the model a claim on a machine-owned item is rejected |
| D9 | `ReportBinding` construction inside `classify_collected_report` | First pass keeps `invariant_set: None` to detect judgment statuses; second pass carries the semantic ids | Preserves #661's two-pass shape (envelope-first, set only when a judgment status claims one) |
| D10 | `Unproven` on `PendingProduced` | `fail_terminal("invariant_unproven")` — adopted verbatim | Settled evidence on the pending revision never authorizes its publish; rechecking re-judges the same bound revision |
| D11 | Audit-binding a coverage-invalid report's claims | Retired — an `Invalid` report binds nothing | #661's approved contract: an `invalid` report's retained bytes are evidence but never a parsed claim; minting claim-derived `AssessmentItem`s from it would re-ingress rejected claims. The machine-owned item's verdict still records through `mint_mechanical_assessment` — the authoritative channel — so no evidence is lost. **Expectation change recorded:** `a_member_claim_for_a_proven_item_is_rejected_coverage` and `an_unsatisfied_mechanical_binding_stays_unresolved` now assert the `invalid`-at-ingestion disposition (no bound fact, no `invariant_violation`, no `PushRef`) instead of a `complete:false` audit bind; the lane's bounded recheck is identical to the `incomplete` shape's routing |
| D12 | Test-fixture produced-revision tokens | The check's bound `produced` names the writer's acknowledged-handoff `produced` (`"artifact-digest"`) | #604's `durable_handoff` commits the produced revision as `"artifact-digest"`; #660's tests bind `"produced-commit"`, which on main matched the lazy handoff `record_verification_result` seeds — but `durable_handoff` pre-empts that lazy seed, so `"produced-commit"` classified `Stale`/`SupersededHead` where main saw `PendingProduced`. **Fixture change recorded (contract_commands.rs):** the check bodies in `sweep_remints_the_invariant_check_on_unjudged_conclusive_evidence`, `the_invariant_lane_does_not_remint_without_newer_conclusive_evidence`, and `an_older_unbound_conclusive_result_does_not_remint` now bind `"artifact-digest"` — the same pending-produced subject shape main exercises — so `Unproven` still settles `invariant_unproven` and unjudged conclusive evidence still remints through the intended arm |
| D13 | `SupersededHead` arm under mechanical hold | `if hold { return Ok(false) }` — symmetric with every sibling recheck arm | The final integration verification observed the arm minting `recheck_invariant_lane` without consulting `hold`: bounded (per-subject budget) and never authorizing, but at odds with the documented "the mechanical `hold` only suppresses new mints while machine evidence is pending". The guard restores the documented contract — a superseded-head check under hold waits rather than spending a bounded slot on a check the fresh machine evidence would supersede anyway. Verified by `stage_f_superseded_head_recheck_during_mechanical_hold` (contract version): no mint / no PushRef / no budget spend during hold; after the machine row lands, a check bound to the pending subject mints and the mixed set publishes |
| D14 | Effective set on an unstamped spec | `semantic_only_items` at request mint — one contract downstream | The request builder shipped the configured set's `proof:` items verbatim while `authorized_set` degraded them to semantic ids — the worker and the collection classifier judged machine-owned items the binder required semantic claims for, so a report could be `success` at ingestion and never complete at bind (r4834732840). The mint now ships the semantic-only body — the same degradation `authorized_set` applies — so worker, classifier, and binder read one contract and no proof-item capability is demanded. Scope of a request minted before this change: a request carrying `proof:` items for an unstamped spec could only have been minted by this branch's intermediate builds — the `Bound`-item grammar and the request-side configured-set mint both ship with this PR (main's `InvariantSetConfig.items` is `Vec<String>`, so no released build can mint such a body) — migration handling is out of scope by premise, not by a compatibility guarantee. For a store that did run an intermediate build, the guaranteed scope is narrower than "publishes nothing": the binder's unchanged degradation grants the shipped body's `proof:` items semantic authority only, so no machine verdict can bind for it and its publish requires the full semantic claims the degraded set demands; any check minted after this change carries the semantic-only set |
| D15 | Marker authority at bind | `mechanically_proven` excludes bound-marker `environment_digest` rows via the shared `is_bound_marker` | The gate's `mechanical_item_verdict` rejects bound-marker rows — a marker records that no environment was resolved — but the binder's proof evaluation did not, so a marker-bound `Pass` could bind a proof item `Positive` (r4834732847). The binder now applies the same exclusion: marker rows are corrupt evidence on every surface, never authority — and the gate's final refusal is not the only place the contract is enforced |

### 11d. Judgment paths

**Pre-integration (#604 alone):** `classify_report` (envelope only) →
`enforce_invariant_coverage` (success-only, stamp-gated, coverage incl.
the proven clause) → `Invalid{report.invariant_coverage}` on breakage →
gate arm minted a coverage recheck. Non-success envelopes carried no
coverage verification at acceptance.

**Post-integration:** one classify entry — envelope validation →
set resolution (fault-isolated) → member-claim verification against the
semantic subset → member-derived class. A coverage-invalid report is
`Invalid` for *every* judgment status, not only `success` (#661's richer
contract; the recheck disposition is unchanged). The proven clause lives
in the two places with verdict authority: `mechanical_lane_settle`
(suppresses/short-circuits the check path while machine evidence is
live) and `assess_items` (bind completeness). Nothing routes around
either.

**Legacy boundary:** an unstamped spec never acquires mechanical
authority — `authorized_set` degrades `proof:` items to bare ids at the
binder, and the semantic path for an all-`Id` set is the #661 predicate
verbatim. No mechanical constraint is retroactively imposed on a legacy
approval.

### 11e. Derived verification cases

From the union of both contracts, the integration must demonstrate:

1. **A1 (both forms)** — a `success` envelope whose members fail the
   semantic coverage can never mint a `PushRef`; a `violates` claim on a
   machine-owned item is rejected coverage (`Invalid`), never a
   `Negative` classification minting `invariant_violation`.
2. **M13** — semantic supporting refs: a positive semantic item's
   `refs` pass through to the bound `AssessmentItem` unchanged; the
   mechanical path adds only `verification:*` refs for proven items.
3. **M14** — outcome evidence selection: a `succeeded` Outcome still
   names the lane's used Assessment and the bound verification rows the
   proof consumed.
4. **Mixed-set exact coverage** — full positive requires semantic
   coverage AND every bound item proven; either half missing binds
   `complete:false`.
5. **Machine-owned claim refusal** — envelope and binder agree that a
   claim on a `proof:` item is rejected coverage, not a verdict.
6. **Claim envelope negative space** — missing, duplicate, unknown, and
   malformed members are `Invalid`/`Incomplete`, never a settled class.
7. **Set resolution faults** — absent body → `report.unverifiable` at
   envelope, `complete:false` at bind; corrupt/unsafe/read-fault body →
   `report.unverifiable` naming the fault; a catalogue error propagates
   (`ExecError::Store`), never a per-invocation wedge.
8. **Lifecycle-read ordering** — conflict marker reads `Contested`
   before any run-phase arm; exhausted→`None` still settles the recorded
   class (`remote_producing_driver`).
9. **L1 parity** — real relay listen failure records `unavailable`/
   `Inconclusive` on both paths; marker rows stay non-terminal and
   genuine verdicts still conflict-detect.
10. **Managed worker** — the real managed-worker serializer carries an
    invariant_check with a mixed set through binding to gate
    disposition; the reference serializer's E2E is unchanged; a worker
    without `invariant_set_proof_items` capability is refused the
    mixed-grammar request, which is a safe-refusal, not compatibility.
