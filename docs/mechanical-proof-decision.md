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
from `handoff.rs`/`remote_verify.rs` — is the only proof source. Worker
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
| Remote placement, terminal runs remain under `MAX_VERIFY_ATTEMPTS` (3) and the last run is not a deterministic refusal | **Pending** — the drive owes a bounded retry |
| Remote placement, runs exhausted (`≥ MAX_VERIFY_ATTEMPTS` or deterministic refusal) and the last run `acknowledged` | **Unproven** — means ran to exhaustion without proof |
| Remote placement, runs exhausted and the last run `refused`/`lost` | **Unavailable** — environment/custody repair owed |
| Local `Inconclusive` row with the deadline bound marker | **Unproven** — the run bound spent before verification started |
| Local `Inconclusive` row with the recomputed refused-enforcement digest | **Unavailable** — enforcement refused; toolchain/egress repair owed |
| Local `Inconclusive` row under a real resolved environment | **Unproven** — the command concluded inconclusively |
| Requirement index absent from `spec.verification_argv`, or the slot's argv is empty | **Unsupported** — no verification path can ever satisfy it |
| The assessed artifact is an adopted-head row (`adopted:`) | **Unsupported** — no verification machinery writes to adopted artifacts (D-2) |

An unresolved *item* is **Pending** when any named requirement is Pending;
otherwise it carries the class of its first unresolved requirement in
declared order. Terminal run phases are `stopping`/`collected`/
`acknowledged`/`refused`/`lost`; `prepared`/`started` are live.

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
| Any declared item Negative | Settle `invariant_violation` — the existing `pause_for_repair` + `OperatorDecision` path; the minted fact carries the negative item once the produced commit is the accepted target head, the same binding the positive settle applies | No publication; no model re-judgment of the failed item |
| Any bound item **Pending** (and none Negative / not all Positive) | **Hold**: no new `invariant_check` Invocation is minted this pass; existing recorded dispositions (negative assessment, unproven, failure-class reports) still apply; a bound `Pass`/`Fail`/`Ok(true)` evidence path stays closed. The hold's wait event is the supervisor pass that drives the verify machinery; its end conditions are evidence landing, run terminalization, attempt exhaustion, artifact supersession, or Work cancellation — never marker existence alone (Stage B, D-1) | No LLM re-evaluation minted while machine evidence is in flight; no unbounded wait on markers |
| Every bound item unresolved and none Pending, none Negative | **Named nonpositive settle, no model call**: `Unproven` → `invariant_unproven` terminal fail naming the items (#575's vocabulary, honestly-complete-but-unproven); `Unavailable` → `invariant_verification_unavailable` repair pause + `OperatorDecision`; `Unsupported` → `invariant_verification_unsupported` repair pause + `OperatorDecision`. Mixed Unproven/Unavailable/Unsupported items resolve by the first unresolved item's class in declared order | No semantic fallback; no empty check minted |
| Any declared item Semantic and no bound item Pending/Negative | **Checker path unchanged**: mint/await the check; binder merges — resolved items record machine verdicts, semantic items need exactly one claim each, unresolved bound items accept no claim | Claim on a resolved item is rejected coverage (complete:false → bounded recheck → pause) |
| No stamped set (pre-change spec) | Legacy checker path | Live config is never consulted for the gate — only the stamped set counts |
| Lane disabled | No lane work at all | Unchanged |

**Adopted works (D-2).** `adopt` refuses at admission when
`lanes.invariant_check` is on and the configured set carries any
`proof`-bound item — adopted artifacts receive no verification runs, so
such a Work can never satisfy proof (`RejectionCode::UnsupportedCapability`).
An adopted Work already approved under such a set settles
`invariant_verification_unsupported` on first gate evaluation; no
`InvariantCheck` is ever minted for it. Semantic-only adopted Works are
unchanged.

Boundaries this inherits, unchanged: `INVARIANT_RECHECK_LIMIT`,
`unjudged_conclusive_evidence` re-mint (#469), `invariant_unproven`
terminal (#575), classification routing (#653/#654), subject binding
(`CurrentHead`/`PendingProduced`/`Stale`), writer-stop and repair-pause
fences.

## 5. Freshness, supersession, replay

- The store keeps one `VerificationResult` row per `(artifact_id,
  requirement)`: a retried run upserts over the previous record
  wholesale, so the row carrying the newest `recorded_seq` is the
  evidence of record. A new produced head is a new artifact id — a
  positive proof never transfers to a post-fix head. The fix lane
  re-verifies on its own artifact; the mechanical eval binds `argv`
  and `produced` exactly.
- Terminal finality is a store-enforced write constraint (Stage B, D-5):
  every `InsertVerificationResult` site writes through one guarded
  in-transaction helper that re-reads the recorded row. The rule: a
  recorded terminal `Pass`/`Fail` for the same argv and produced commit
  is never overwritten — an identical re-delivery is idempotent
  (skipped), a non-terminal retry row against a terminal is skipped,
  and a *different* terminal for the same identity **contests the
  slot** (Stage C, §8f — superseding the Stage B `ConstraintConflict`
  surface): an `Inconclusive` row under the conflict bound marker
  names both verdicts, the contradiction stays durable and loudly
  surfaced, and nothing under that binding writes again until a new
  binding (different argv or produced commit) resets the slot.
  Non-terminal rows
  (markers/inconclusive) remain upsertable: a bound-marker row yields
  to the real row that lands over it — same slot, newer `recorded_seq`.
  Rows keyed under a different requirement, argv, or produced commit
  are different evidence slots and unconstrained. The producer-side
  duty that remains is sequencing (don't run a redundant verify); the
  finality guarantee itself no longer depends on it.
- The Core-minted fact is dedupe-keyed on `(target, set_digest, items)`;
  re-eval on restart/replay re-derives the same fact or skips minting —
  no duplicate settlement, no stale-fact authority (the completion read
  re-derives mechanically; the fact is the audit record).
- Adopted works carry no verification runs (D-2): an adopted artifact
  under a proof-bound set is *unsupported* — refused at `adopt`
  admission for new Works, settled `invariant_verification_unsupported`
  for already-approved Works. Independent adopted-head verification is
  a tracked follow-up, not a silent semantic fallback.

## 6. Precedence when conditions coincide

`Negative(mechanical) > Positive(all-resolved) > Pending(hold) >
nonpositive-blocking(Unproven/Unavailable/Unsupported) > Semantic
(checker path)`. A mechanical `Fail` outranks a sibling's pending —
the gate waits for no further evidence once conclusive negative
exists. Within the checker path, `unjudged > violation > unproven >
incomplete > positive` — unchanged. A mechanical `Fail`/`Pass` cannot
be read both ways because terminal rows are write-protected and
newest-seq decides; a contradicting model claim is rejected coverage,
never a second verdict.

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
| T7 | Bound `fail` → item Negative, refs = failing record; settle `invariant_violation`, no publish | `a_mechanical_failure_records_the_violation_and_pauses_the_lane` | exec tests |
| T8 | Multi-requirement: all-pass proves; any-fail negates; partial → unresolved | `multi_requirement_proof_resolves_conjunctively` | exec tests |
| T9 | Stale-head / foreign-artifact / argv-mismatch rows never prove | `a_stale_produced_pass_proves_nothing_and_the_stamped_set_governs` | exec tests |
| T10 | Inconclusive + placement-marker rows → unresolved — bound items stay machine-owned; lifecycle classification decides hold vs settle | `multi_requirement_proof_resolves_conjunctively` (inconclusive arm) + hold test | exec tests |
| T11 | Model-output variance: fixture reports `conforms`/`violates`/`inconclusive` on unproven items — mechanical items' verdicts identical | `a_member_claim_for_a_proven_item_is_rejected_coverage` + `multi_requirement_proof_resolves_conjunctively` | exec tests |
| T12 | All-mechanical set, all-proven: no InvariantCheck invocation minted; publish + completion settle; minted fact complete/positive/refs | `an_all_mechanical_set_settles_with_no_invariant_check_invocation` | exec tests |
| T13 | All-mechanical, bound fail → `invariant_violation` pause; no dispatch; no publish | `a_mechanical_failure_records_the_violation_and_pauses_the_lane` | exec tests |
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
| T26 | `adopt` + proof-bound set refused at admission; already-adopted settles `invariant_verification_unsupported`; semantic-only adopt unchanged (D-2) | `adopt_with_proof_bound_set_is_refused` + lane test | core/exec tests |
| T27 | `invariant_set_proof_items` capability: dispatch refuses an undeclared worker; ref adapter + contract worker declare it | `an_invariant_check_requiring_proof_items_refuses_an_undeclared_worker` | exec request tests |
| T28 | Newest-writer basis (§8a): a newer `Done` writer with `Present` facts + in-flight handoff holds completion — no `succeeded` on the older artifact | `independent_review_done_fix_with_present_artifact_waits_for_ack` (P01) | exec request tests |
| T29 | Envelope coverage (§8b): `success` with missing/duplicate/unknown/machine-owned claims never mints a publish intent; coverage-invalid reports still bind `complete:false` assessments | `independent_review_pending_mixed_checks_coverage_before_push` (P02) + `an_invariant_check_with_*` coverage tests | exec request tests |
| T30 | Outcome traceability (§8c): `succeeded` names `assessment:` + `verification_result:` refs | `a_succeeded_outcome_references_the_used_assessment_and_verification_rows` | exec request tests |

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
| Handoff `ExportStarted`/collected/unacknowledged, or artifact facts present without an acknowledged row | **Pending** — no assessable artifact | Hold: completion returns, lane settle `Hold`, no check mint, no stage minting beyond the writer's own | `succeeded` at the previous head; using the previous acknowledged handoff as the basis; a checker pass minted against the stale artifact |
| `Done` with no produce evidence (empty produce / unfulfillable) | The next older durable artifact — the successor produced nothing to supersede it | Existing requeue/refusal paths own the empty outcome | Treating the empty writer as a newer artifact |
| No producing writer (adopted Work) | The adopted-head artifact (#382) | Unchanged adopted arm | — |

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

### 8b. Invariant-report coverage at envelope acceptance (M02)

**Invariant.** An `invariant_check` report's `success` classification
is recordable only when its `invariant_items` claims cover the
request's bound set exactly — the same coverage contract the deferred
bind applies post-publish: every unbound approved id claimed exactly
once, every `proof`-bound id satisfied by bound machine evidence, no
unknown ids, no duplicates, no claim on a bound (machine-owned) item.
Coverage is judged at report acceptance — before any classification
fact can mint effects — so the gate and the binder can never disagree
on whether a `success` envelope carried authority.

| Envelope + coverage | Recorded class | Gate/binder read |
| --- | --- | --- |
| `success` + exact coverage | `Success` | PendingProduced → publish authorized; CurrentHead → binder assesses |
| `success` + broken coverage (missing / unknown / duplicate / machine-owned claim) | `Invalid{report.invariant_coverage}` | No push intent; the `incomplete` shape owns it — PendingProduced → bounded recheck (`invariant_assessment_incomplete`), CurrentHead → the binder still records the `complete:false` Assessment for the audit trail and the same bounded-recheck routing |
| `negative` / `inconclusive`-shaped envelopes | Unchanged classes | Unchanged routing |
| `absent` / `failure` / `unavailable` / grammar `invalid` | Unchanged | Unchanged |
| Bound set unresolvable at acceptance (body reclaimed, digest mismatch) | `Invalid{report.invariant_coverage}` | Success authority can never rest on unverifiable coverage |

**Shared rule.** One coverage predicate serves the acceptance-time
check and the binder's `assess_items`: same member parse, same
proven-evidence map (`verification_results` rows bound by the
request's `verification_evidence`), same approved-set resolution.

**Verification.** P02
(`independent_review_pending_mixed_checks_coverage_before_push`):
mixed set, report claims only the bound item (missing semantic claim
+ prohibited machine claim) ⇒ no `PushRef` intent minted. Missing,
unknown, duplicate, and machine-owned claims each produce `Invalid`.

### 8c. Outcome evidence traceability (M14)

**Invariant.** A `succeeded` Outcome's `evidence_refs` name the
evidence the verdict actually used: when the lane's own assessment
carried the completion judgment, its `Assessment` fact is referenced;
when proof-bound items resolved mechanically, the used
`VerificationResult` rows are referenced by their durable row ids.

**Verification.** A succeeding execution under a stamped set records
`verification_result:*` refs for the bound rows and an `assessment:*`
ref for the lane's used fact.

### 8d. Order-independent requirement aggregation (M04)

**Invariant.** An item's nonpositive disposition is a function of its
*unresolved* requirements only — a requirement whose newest bound row
is `Pass` never reaches the lifecycle classifier, so a sibling's proof
can neither overwrite nor be overwritten by another requirement's
repair need. Declaration order cannot change the verdict:
`[Unavailable, Pass]` and `[Pass, Unavailable]` classify identically.

| Requirement states (one item) | Item disposition |
| --- | --- |
| Any unresolved requirement `Pending` | `pending` — the lane holds |
| No pending; first-in-declared-order unresolved requirement is `Unavailable` | `invariant_verification_unavailable` repair |
| No pending; first is `Contested` | `invariant_verification_conflict` repair |
| No pending; first is `Unsupported` | `invariant_verification_unsupported` repair |
| No pending; first is `Unproven` | `invariant_unproven` terminal |

A requirement that resolves to no declared `verification_argv[N]`
slot, or runs on an adopted-head artifact, is `Unsupported` — never
reached by the proven-slot exclusion.

**Verification.** P03
(`independent_review_passing_sibling_does_not_hide_unavailable_requirement`):
both declaration orders of `{refused-env, Pass}` settle `Paused`, and
the refused requirement — not the proven one — names the repair.

### 8e. Typed run-evidence classes: operational vs conclusion (M06, M16)

**Invariant.** "The command ran and could not prove" and "the
machinery could not run the command" are different evidence classes
with different dispositions — persisted typed, read identically by
the drive and the gate, never aliased through an exit code.

| Producer event | Recorded class | Lifecycle |
| --- | --- | --- |
| Command exits 0 / nonzero | `Pass` / `Fail` under the real env digest | proven / negative |
| Timeout, signal kill | `Inconclusive` under the real env digest | `Unproven` (honest) |
| Enforcement never resolves (missing toolchain/cache, denied egress) | `Inconclusive` under `refused_verification_env_digest` | `Unavailable` |
| Enforcement resolved, then: spawn failure, worktree/git failure, containment refusal, egress-relay infrastructure failure (`TAISAN-RELAY-STATUS:*`) | `Inconclusive` under `bound-marker-v1:operational:` | `Unavailable` |
| Remote: endpoint per-command `outcome:"unavailable"` | `Inconclusive` under `bound-marker-v1:operational:` | `Unavailable` |
| Remote: run `refused`/`lost` | marker rows (existing) | `Unavailable` after exhaustion |
| Remote: exhausted-by-acknowledgement | row read — same as local | marker → `Unavailable`; conflict → `Contested`; real-env → `Unproven` |

The egress relay keeps its exit codes but precedes them with a typed
`TAISAN-RELAY-STATUS:<class>` stderr line; settle readers scan the
captured tail. A forged sentinel can only downgrade a genuine `Fail`
to `Inconclusive` — it can never fabricate `Pass` — so the safe
direction is the only spoofable direction.

Endpoint wire compatibility: `VerifyCommandEvidence.outcome` carries
`"unavailable"` for `SpawnFailed`/`Refused`/relay-status failures — a
member of the closed wire set (contract §6), admitted by the
validator and recorded by the collector under the operational marker.
Mixed-version peers fail closed: an older collector parses the same
format version with the narrower three-value set and refuses the body
with a typed `verify_result.invalid` — a bounded, operator-visible
refusal, never a silent read or a fabricated verdict; a newer
collector accepts everything an older endpoint emits.

### 8f. Conflicting terminal verdicts under one binding (M11)

**Invariant.** Two terminal verdicts (`Pass`/`Fail`) under one
`(artifact_id, requirement, argv, produced)` binding never reconcile
silently, and a contested slot is never usable as positive evidence —
in either direction — while the contradiction stands.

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
