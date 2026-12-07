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
not mechanical proof. `environment_digest` is retained provenance, not a
binding dimension (it may carry a placement/deadline bound marker rather
than an environment identity); the bound dimensions are work, spec,
invariant-set digest, artifact, produced commit, requirement, and argv.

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
| Every named requirement's newest bound row is `Pass` | **Positive** — refs = the proving evidence records | machine |
| Any named requirement's newest bound row is `Fail` | **Negative** — refs include the failing record | machine |
| Otherwise (inconclusive/marker/pending/absent/argv-mismatch) | **Unresolved** — machine-owned; no claim can settle it | none |

Multi-requirement coverage is conjunctive: `pass∧pass` proves, any `fail`
negates (precedence `Fail > Pass > pending`), partial evidence is
unresolved — never positive. A genuinely completed negative check is
negative evidence, distinct from toolchain/infrastructure/deadline
inconclusive rows, which are never negative and never positive.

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
| Any declared item Semantic or Unresolved | **Checker path unchanged**: mint/await the check; binder merges — resolved items record machine verdicts, semantic items need exactly one claim each, unresolved bound items accept no claim | Claim on a resolved item is rejected coverage (complete:false → bounded recheck → pause) |
| No stamped set (pre-change spec) | Legacy checker path | Live config is never consulted for the gate — only the stamped set counts |
| Lane disabled | No lane work at all | Unchanged |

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
- Terminal finality is a producer rule, not a store constraint: every
  write path re-reads the recorded row and never inserts past a
  `Pass`/`Fail` for the same argv and produced commit, so nothing
  lands after a terminal. Supersession inside an artifact: a bound-
  marker `Inconclusive` row is replaced by the terminal row the retry
  lands — same slot, newer `recorded_seq`. Later conclusive evidence
  the minted check never bound still drives
  `unjudged_conclusive_evidence` re-mints.
- The Core-minted fact is dedupe-keyed on `(target, set_digest, items)`;
  re-eval on restart/replay re-derives the same fact or skips minting —
  no duplicate settlement, no stale-fact authority (the completion read
  re-derives mechanically; the fact is the audit record).
- Adopted works carry no verification runs today → items stay
  Unresolved → checker path, byte-for-byte compatible.

## 6. Precedence when conditions coincide

`Negative(mechanical) > Positive(all-resolved) > Unresolved/Semantic
(checker path)`. Within the checker path, `unjudged > violation >
unproven > incomplete > positive` — unchanged. A mechanical
`Fail`/`Pass` cannot be read both ways because the producers never
write past a terminal row and newest-seq decides; a contradicting
model claim is rejected coverage, never a second verdict.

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
| T10 | Inconclusive + placement-marker rows → unresolved → checker path in force, bound items stay machine-owned | `multi_requirement_proof_resolves_conjunctively` (inconclusive arm) | exec tests |
| T11 | Model-output variance: fixture reports `conforms`/`violates`/`inconclusive` on unproven items — mechanical items' verdicts identical | `a_member_claim_for_a_proven_item_is_rejected_coverage` + `multi_requirement_proof_resolves_conjunctively` | exec tests |
| T12 | All-mechanical set, all-proven: no InvariantCheck invocation minted; publish + completion settle; minted fact complete/positive/refs | `an_all_mechanical_set_settles_with_no_invariant_check_invocation` | exec tests |
| T13 | All-mechanical, bound fail → `invariant_violation` pause; no dispatch; no publish | `a_mechanical_failure_records_the_violation_and_pauses_the_lane` | exec tests |
| T14 | All-mechanical, unresolved → checker minted; fallback preserved | `a_stale_produced_pass_proves_nothing_and_the_stamped_set_governs` | exec tests |
| T15 | New post-fix head: old artifact's pass does not transfer; fix-head results drive eval | `an_unpublished_proven_revision_never_completes_at_the_previous_head` | exec tests |
| T16 | Mint idempotent across restart/replay sweep — no duplicate facts, same gate outcome | `an_unpublished_proven_revision_never_completes_at_the_previous_head` (dedupe assert) | exec tests |
| T17 | Mixed set: semantic items claimed, mechanical resolved — combined complete assessment | covered by T4/T6 + new mixed gate test | exec tests |
| T18 | Pre-change spec (no stamped set) → legacy checker path unchanged | `an_invariant_check_binds_assessment_only_once_its_artifact_is_the_current_head` (unstamped rig) | exec tests |
| T19 | Request body keeps closed members — `invariant_check` member list unchanged | existing member-shape tests | workloop-core |
| T20 | Digest/upgrade: retained v0.4.0 store rows read; stamped-set spec digests differ only for new admissions | covered by T1/T3 + upgrade-path check | worker_v2 + core |
| T21 | All-proven on an unpublished produced revision: completion holds at the previous head (no `succeeded`, no unbound fact); the landed republish defers the mint and the settle to the fix head | `an_unpublished_proven_revision_never_completes_at_the_previous_head` | exec tests |

## 8. Open dispositions and bounds

- A canonical-but-never-recorded requirement index is permanently
  unresolved → the item stays machine-owned; a member claim for it is
  rejected coverage and the lane routes to the bounded-recheck/unproven
  path, never a model-settled pass (recorded in PR #604's security
  review as designed behavior; fail-closed).
- A mixed set with a mechanical `Fail` settles `invariant_violation`
  without dispatch — the semantic items go unjudged; the negative is
  conclusive machine evidence, and an operator decision is the
  recorded disposition.
- Pending verification is a wait on an identified event (the verify
  drive's own bound); no new unbounded waits are introduced.
- The minted Assessment is Core-authored audit evidence; the gate's
  pass decision re-derives from `VerificationResult` rows at read time,
  so an unbound foreign `Assessment` fact cannot satisfy the lane.
