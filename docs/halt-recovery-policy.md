# Halt diagnosis and bounded recovery policy

Status: normative design for #391 (milestone 11 — bounded automatic
halt recovery; the unit numbering is v0.5 in the issue titles). This
document changes no runtime behavior, installs no configuration, and
authorizes no implementation. It settles the model the implementing
units share: #392 (halt evidence snapshots), #393 (read-only resolver
contract and deterministic fixture), #394 (public reference resolver),
#395 (proposal revalidation and application), #396 (episode accounting
and escalation), and #397 (acceptance). The deterministic prerequisites
it composes are #320 (failure classification), #326 (marker
revalidation), #331 (mechanical disposition), #324 (capacity
accounting), #329 (maintenance bounds), and #330 (reconciler
ownership). The [recovery policy](recovery-policy.md) owns the
existing transport/correction/equivalent-failure/time bounds; the
[execution loop](execution-loop.md) owns the pass, the Invocation
accounting rule, and the `recovery_intents` scheduling mechanism this
policy rides; the [lifecycle](lifecycle.md) owns Execution states and
the [evidence gates](evidence-gates.md) own assessment and finding
disposition. Nothing here weakens those contracts. §12 records the
decisions resolved in owner design review.

This policy names one recovery owner, defines what may resolve
automatically, what may only be proposed, and what always escalates —
and bounds every automatic path. Model-assisted diagnosis is a bounded
read-only input into that owner, never a second control plane.

## 1. Model and terms

- **Halt condition** — a recorded durable state in which ordinary
  automatic progress cannot continue: a `paused`/`waiting`/`uncertain`/
  `stopping` Execution past its automatic bounds, a sealed round
  awaiting judgment, a wedge in the collection or settlement
  lifecycle, an exhausted budget, a refused admission, or a durable
  marker suppressing otherwise eligible work. A halt condition is a
  state, not an event: the pass's §6 detection legs — sweep, census,
  and Attention derivation — re-derive it from durable records every
  pass.
- **Halt class** — the detection vocabulary of §2 (H1–H7). A class
  groups observed conditions for inventory and detection; **class
  membership alone authorizes nothing**.
- **Episode** — one Work's encounter with one halt condition, keyed by
  `(work_id, halt_class, condition_digest)`. The condition digest
  binds the decision-time basis: current head, spec revision, sealed
  finding-set digests, failed stage and classifier, precondition
  states, and the recorded wait/hold identity. An identical digest
  names the same episode and replays its recorded analysis; a moved
  head, spec, finding set, or precondition mints a new episode binding
  while the cumulative Work ledger (§8) is preserved.
- **Snapshot** — the immutable, content-addressed, answerable evidence
  bundle materialized per episode (#392). Every actor — deterministic
  rules, the resolver, and the human — decides over the same bounded
  case. A snapshot that fails the answerability check cannot found a
  diagnosis or an unanswerable human wait; it escalates naming the
  missing evidence.
- **Recovery case** — the unit of recovery authority (§3): a versioned
  registry entry naming the evidence predicates that match a specific
  recoverable condition, its exclusions, its allowed typed actions,
  and its maximum automation tier. Automatic application requires a
  matched case — never merely a matching halt class.
- **Resolver** — a configuration-selected, read-only diagnostic
  adapter (#393/#394). It receives an immutable snapshot and returns a
  bounded report: anchored diagnosis, allowlisted typed proposals,
  required preconditions, unresolved questions, and an escalation
  reason. It holds no store, host, or workflow authority, and Core
  grants it no credential — whatever provider authentication the
  adapter needs it resolves through its own configuration, like the
  selector's source-read authentication, never through inherited
  environment (§6). It has no self-directed outer retry loop.
- **Diagnosis invocation** — a durably tracked, supervised resolver
  execution (§6–§7). It runs outside the tick-critical path under the
  same process-identity discipline as other managed processes; it is
  not a Worker Invocation and holds none of a Worker's capabilities.
- **Proposal** — a typed recovery action drawn from the closed set in
  §5, identified by `(episode_id, case_id, action, action_ordinal)`
  and bound in provenance to the `case_revision` and effective
  recovery policy under which it was produced. A proposal names an
  existing authoritative surface, its recorded bindings, and the
  preconditions Core must revalidate before it may apply. Free
  prose, arbitrary argv, and out-of-set operations are
  contract-invalid output, not proposals.
- **Application** — Core minting the proposed Command or durable
  record under the proposal-derived idempotency identity after live
  revalidation (§6). The action then travels the ordinary admission
  and scheduling paths; recovery introduces no bypass.
- **Escalation** — an Attention record carrying the halt class, the
  episode identity, the evidence a responder needs, the concrete
  question, and the bounded revisit path. Escalation is a recorded
  disposition, not an absence of automation.

The pipeline is fixed: **halt → episode materialization →
deterministic classification → case matching → mechanical disposition
→ bounded diagnosis → Core revalidation → typed action → fresh
verification → escalation**. Later stages never skip earlier ones:
mechanical resolution is always attempted before paid diagnosis, and
every applied action is re-verified by fresh stage evidence — no
diagnosis, verdict, or proposal declares Work complete.

## 2. Halt class inventory

Real halt classes observed across v0.3–v0.4.1 operation and the
current contract corpus, each with the recovery surface that exists
today. The classes are a detection and inventory vocabulary: they
name *what kind of condition was observed*, not *who may act on it*.
A single class can contain mechanically resolvable cases,
model-assisted cases, and cases requiring human authority — §3's
recovery cases carry the authority, §4's tiers carry the automation
permission.

| # | Halt class | Definition | Recorded cases | Current public recovery surface |
| --- | --- | --- | --- | --- |
| H1 | Stale evidence / markers | A durable park, wait, deferral, or failure marker recorded against a superseded or resolved condition that continues to suppress selection | Terminal/archived retry-successor counted equivalent-active; stale `last_failure_error` parking ready work; source-gate false `changed` hold on `updated_at` churn (#703, fixed); deferred review arms past revisit (review-arming D4); capability ledger poisoned under scoped passes (#454); intake items consumed without a begin marker (#326 — stalled runs and claims are revalidated at the gates and a recorded run is operator-releasable; a held lease with no run row under a live owner has no operator verb — it releases on thread finish, dead-owner reclaim, or restart) | `resume`, `release-judgment`; `acknowledge` clears the Attention signal only — never a resolution; operator release per #326 (run markers under proven-gone owners only); `recovery_intents` revisit |
| H2 | Review / fix failure | The bounded correction or review lane fails or exhausts its account: equivalent failures, invocation failures, review-round exhaustion | Judge crash terminalizing a review; deterministic credential failure looping as generic failure; thread-resolve permission gap blocking post-push processing (#320 motivation); deterministically-refused reviews burning the round budget (pre-#706, fixed) | `retry`, `resume`, `judge-findings`, `release-judgment`, `cancel`; equivalent-failure suppression and human handoff at `recovery.equivalent_failure_limit` |
| H3 | Environment / provider error | Worker, runtime, provider, or transport failures distinct from the Work's semantic state | `unavailable`/`provider_unavailable` invocation result at exit 0 terminalizing the invariant lane (#456); non-transport publish refusals consuming the transport budget (#455); adapter errors flattened so non-retryable provider errors reach the retry classifier (#320) | `retry`, `resume`; transient requeue through `recovery_intents` under `recovery.transport.*` bounds |
| H4 | Resource / auth condition | Capacity, cumulative budget, credential, or permission preconditions unmet | `automatic_time_exhausted` terminal with no in-band answer until #709 shipped `extend-budget` — `retry` still mints instantly-failing executions while the recorded ceiling stands; `fix_budget_exhausted` pause with no in-band answer until #769 shipped `extend-fix-budget` — `resume` re-paused on the unchanged bound; absolute `runtime_limit_seconds` killing paused executions awaiting decision (#710, fixed); `transport_exhausted` with no release until #579/#911 shipped `extend-transport-budget`; credential-denial scoped park (#320); intake failing closed on an unusable emitted id (#468) | `extend-budget` widens the recorded `automatic_time_limit_seconds`, `extend-fix-budget` the recorded `max_fix_invocations`, and `extend-transport-budget` the recorded `transport_max_retries` — additive, actor/old/new/rationale recorded; `resume`/`retry` after recorded operator repair; `release-resources` for external claims; **no** automatic budget extension, reset, or credential renewal |
| H5 | Missing information | A wait, continuation, or responder input lacks the evidence needed to answer it | `resume` carrying no instruction channel — failure detail never reaches the next writer round as first-class input (#704); detail-only waits neither an auto-judge nor a human can answer; finding waits whose answering evidence is missing or unprovable — a *provably* all-suppressed sealed round classifies H2 (the §3 `findings.all_suppressed` case), not H5 (#331 motivation) | Human judgment then `resume`; #392 snapshot materialization; #704 continuation evidence |
| H6 | Approval / spec change | The approved spec, source intent, or adoption preconditions changed, or a required human decision is outstanding | Source Issue closed mid-flight → hold for explicit decision; spec reapproval resume path (#703); `adopt` refused `unsupported_capability` when `--invariant-set` names an id the approved registry does not carry (#688) | Explicit human decision → `resume`, `submit` of a new spec revision, or `cancel`; approval is never manufactured |
| H7 | Unknown writer or remote effect | Writer liveness/stop is unproven, a host effect's outcome is unknown, or settlement is wedged | Capacity slot wedged in `waiting`/reconciliation with `retry` refused (#566); `collected` run re-sending `acknowledge` forever while the endpoint retains bodies (#667); zero-invocation `stopping` Executions that can never settle (#711); `work/w-N` branch collision across installations (#470) | `cancel` + stop/fencing proof; bounded reconciliation under `recovery.effect_reconcile_seconds` → `effect_unknown` Attention; **never** forced release |

Two cross-cutting observations belong to every class: a halt
condition's *automatic* path is always bounded by the same durable
ledger as the underlying work (§8), and a halt condition with an
unproven writer or effect is pinned, never released on a timeout or a
diagnosis claim.

## 3. Recovery cases

A halt class says what was observed; a **recovery case** says what may
be done about a specific recoverable condition. Cases are the only
source of automatic-recovery authority: an episode that matches no
case receives no automatic application regardless of how its broad
halt class is configured.

### Case specification

Cases live in a compact, versioned, Core-owned registry — the same
closed-registry pattern as the approved isolation-profile registry.
A case is code and policy, not user data; it is never loadable from
configuration, never synthesized by a resolver, and never mutated by
the recovery loop. Each entry declares:

| Field | Content | Example |
| --- | --- | --- |
| `case_id` | Stable, namespaced, immutable identifier | `provider.transient_unavailable` |
| `case_revision` | Version of this case's predicates | `1` |
| `halt_class` | The §2 class this case addresses | H3 |
| `match` | Required evidence predicates over durable records and the episode snapshot — **all** must hold | Typed transient `provider_unavailable`/`unavailable` invocation result; no recorded launch-effect doubt |
| `exclude` | Exclusion predicates — **any** hold blocks the match | Credential denial; unknown writer; unresolved conflicting effect; operator hold |
| `preconditions` | Safety preconditions re-read at apply time | Writer resolved/stopped or fenced; no unresolved effect; budget headroom |
| `actions` | Allowed typed proposals from §5, with per-member ceilings applied | `requeue` |
| `max_tier` | The strongest automation tier this case may receive | `Mechanical` |
| `bounds` | The bound keys the case's actions consume | `recovery.transport.*`, `recovery.equivalent_failure_limit` |
| `success` | The recovery success predicate | Fresh valid stage evidence from the subsequent Invocation — never the proposal's own claim |
| `escalation` | Conditions ending the case's automatic path | Retry-budget exhaustion; changed preconditions; repeated identical verdict |
| `evidence` | Regression/evaluation references | #456 |

### Matching semantics

- A case matches an episode only when **every** `match` predicate
  holds on the current snapshot and live durable state, and **no**
  `exclude` predicate holds. Predicates evaluate durable evidence
  only — never resolver claims, never absence-of-disproof.
- An exclusion always wins over a match: a single `exclude` predicate
  holding vetoes the case regardless of how many `match` predicates
  hold.
- **Ambiguity is conservative.** Exactly one eligible matching case
  may authorize automatic application. If more than one case
  matches, the episode is ambiguous: it authorizes no automatic
  application at any tier, every matching case id and revision is
  recorded, and the episode escalates through Attention with the
  matching evidence. Class-level opt-in never resolves ambiguity,
  and no priority ordering or policy composition picks a winner.
- **Unmatched is safe.** An episode matching no case is propose-only
  when diagnosis is enabled (a resolver may still record typed
  proposals for a human), and escalates otherwise. Class-level opt-in
  cannot manufacture a match.

### Case lifecycle — the operational improvement loop

Moving bounded automatic recovery ahead of resource protection
exists to establish this loop:

1. **Observation** — a real halt is recorded with its evidence
   (the §2 inventory is the seed; the anomaly census supplies
   candidates continuously).
2. **Investigation** — the condition is classified and the
   mechanically-decidable versus judgment-requiring boundary is
   established from durable evidence, not from the symptom.
3. **Case proposal** — an evidence-backed case entry is drafted with
   the fields above, including the exclusion set that keeps it safe.
4. **Regression verification** — deterministic contract tests cover
   the match, each exclusion, each pre-state change between diagnosis
   and apply, and the crash windows of §7.
5. **Controlled incorporation** — the case lands in the registry at
   a conservative `max_tier` (default `Propose-only` unless its
   predicates are mechanically decidable), behind the ordinary
   config opt-in machinery.

Promotion of a case to a stronger tier — or a class-level default —
requires regression evidence plus an owner policy decision; it is
never earned by observed success alone. Demotion and removal are
ordinary reviewed changes; a removed case's recorded applications
remain auditable history.

The registry is additive by design: this document seeds it with a
small set drawn from the confirmed inventory — it does not attempt to
enumerate every historical condition. New cases are incremental,
evidence-gated additions, not a schema migration and not a
general-purpose rule engine.

Seed entries, illustrative of the shape each confirmed class takes;
full predicate text belongs to the implementing units:

| `case_id` | Class | Match sketch | `max_tier` | Actions | Evidence |
| --- | --- | --- | --- | --- | --- |
| `provider.transient_unavailable` | H3 | Typed transient provider-unavailable invocation result | Mechanical | `requeue` | #456 |
| `findings.verified_stale` | H2 | Sealed findings proven stale against a newer bound basis | Mechanical | `dismiss_findings` | #331 |
| `findings.all_suppressed` | H2 | Sealed round whose occurrences are all suppressed | Mechanical | `dismiss_findings`, `release_judgment` | #331 |
| `marker.superseded` | H1 | Park marker whose recorded condition provably no longer holds | Mechanical | `defer`, marker release | #326 |
| `ack.collected_expired` | H7 | `collected` run past the acknowledge bound | Mechanical | `defer`, bounded `lost` transition | #667 |
| `writer.never_launched` | H7 | Request/invocation ledger proves no writer ever started | Mechanical | `defer`, settlement path | #711 |
| `execution.repair_resumed` | H5 | Paused Execution whose recorded repair precondition is revalidated | Assisted-apply | `resume` | #704 |
| `publish.transport_deferred` | H3 | Transport refusal within remaining budget, no conflicting effect | Mechanical | `defer`, `requeue` | #455 |

## 4. Automation tiers, holds, and the opt-in policy

Every recovery action resolves through exactly one of four automation
tiers. The effective tier for a `(case, action)` pair is the **more
restrictive** of the case's `max_tier` and the action's tier ceiling
(§5) — neither can be silently exceeded.

| Tier | Meaning | Default |
| --- | --- | --- |
| **Mechanical** | Deterministic disposition from durable evidence — no model involvement. Verified-stale findings, all-suppressed finding sets, repeated identical verdicts (#331); superseded/stale park-marker release under proof (#326); terminal-evidence intent retirement (F13); bounded acknowledge expiry `collected → lost` (#667 contract); transient requeue within budget | **On** once implemented — mechanical resolution is a contract behavior, not an automation privilege; explicit holds still bind |
| **Assisted-apply** | Model-assisted diagnosis proposes; Core revalidates and applies a policy-allowlisted typed action automatically | **Off** — per-class opt-in only, and only for matched cases |
| **Propose-only** | Diagnosis runs and records typed proposals with evidence; a human issues the command. Proposals are durable, deduplicated, and one-command-applicable — never a transcript to re-type | Default tier for every assisted-capable class that is not opted in, and for every unmatched episode |
| **Human-gated** | No automatic path exists at any setting; escalation is the only disposition | Fixed — not configurable |

The tier boundary is evidence, not confidence. A case carries
`max_tier: Mechanical` only where its deciding predicates are
mechanically checkable over durable records — staleness proven by a
newer sealed basis, suppression proven by the recorded disposition
set, absence of a launched writer proven by the request/invocation
ledger, retirement proven by terminal evidence. Model output cannot
manufacture staleness, suppression, human approval, or completion
(#331): where a proposal requires such a proof, Core's revalidation
demands the mechanical predicate regardless of what the resolver
asserted.

### Hold taxonomy

Four distinct concepts are often conflated as "a hold"; they are not
interchangeable. Automatic **application** consults them separately —
operator intent is never inferred from `paused`, `waiting`, or
Attention state alone.

| Concept | What it is | Effect on automation |
| --- | --- | --- |
| `operator_hold` | An **explicit recorded operator decision** on a Work (or the installation) suppressing automatic application until released. Only a durable record carrying operator authorship counts — a `paused` state, a `waiting` reason, or an Attention row is not this record | Blocks automatic application of every tier for its scope. Diagnosis may still run and record proposals; nothing applies |
| `human_authority_gate` | A precondition whose satisfaction requires genuine human authority: spec/approval change, adoption decision, permission/credential repair, budget expansion | Always escalates. Also an apply-time exclusion for every case — a gate appearing after diagnosis refuses application at revalidation |
| `system_wait` | A **system-generated, policy-resolvable** halt record: a sealed-round judgment wait, a parked marker, a deferred arm, a durable suppression | The matchable condition space of §3 — *these* are what recovery cases resolve. An outstanding judgment wait is eligible for a mechanically resolvable case; it is not evidence of operator intent |
| `attention` | The visibility/decision-surfacing record | Observability only — **never, by itself, an automation hold**. Its acknowledgement state releases nothing and blocks nothing |

The order of checks at apply time is fixed: `operator_hold` →
`human_authority_gate` exclusions → case match → action ceiling →
bounds headroom → apply.

### Opt-in policy

Automatic recovery composes from explicit configuration only:

- `diagnosis.enabled` defaults to `false`. Disabled means no resolver
  invocation at all — no paid diagnosis and **no model-generated
  propose-only output**; the recorded surface then contains only the
  deterministic dispositions and human-driven decisions. Mechanical
  dispositions are independent of this switch: they need no resolver.
- Assisted-apply is granted per halt class
  (`recovery.automation.<class>`); it widens the ceiling of *matched*
  cases only — an episode matching no case stays propose-only under
  any opt-in.
- `operator_hold` releases only by an explicit recorded release;
  holds survive restart and are never cleared by automation.
- Disabling diagnosis stops new resolver invocations and new
  diagnosis-derived applications — deterministic mechanical
  dispositions are unaffected — and drains or safely reconciles
  already-issued requests through the existing command/reconcile
  path: it never abandons a live writer or resolver invocation,
  retires recorded intents silently, erases episode evidence, or
  suspends the mandatory supervision, stopping, and
  effect-reconciliation legs (#396).
- A class whose conditions are all human-gated has no opt-in
  spelling: naming one is a load error, not a quiet widening of
  authority. In a mixed class, opt-in widens only matched-case
  ceilings — a human-gated case keeps its ceiling at any setting.

## 5. Typed recovery proposals

A proposal is a closed enum. Each member maps to exactly one existing
authoritative surface — a Core Command, a `recovery_intents`
scheduling decision, or an Attention record — all Core-owned
recorded mechanisms; recovery never mints a new authority channel.
The enum is versioned with the resolver contract (#393); an
unsupported member is an `unsupported_action` result, never a
best-effort translation.

| Proposal | Maps to | Tier ceiling | Required revalidation before apply |
| --- | --- | --- | --- |
| `dismiss_findings` | `JudgeFindings` (dismiss dispositions over the sealed round) | Mechanical | Round still sealed at the bound `set_digest`; every dismissed occurrence carries the mechanical predicate (verified-stale or suppressed) — a model rationale never substitutes; head/finding set unchanged |
| `release_judgment` | `ReleaseJudgment` | Mechanical | The bound round carries a recorded judgment; expected head still current |
| `resume` | `Resume` | Assisted-apply | Execution still `paused`; Work version matches; recorded repair precondition revalidated; remaining budgets; no operator hold |
| `requeue` | `recovery_intents` row (`kind: requeue`) | Mechanical | Existing requeue eligibility unchanged — the same paused/failed-eligible Execution re-entry the F12/F15 contract defines, no widening; equivalent-failure and transport bounds remain |
| `defer` | `recovery_intents` row (a `revisit` kind extending the closed set under the same persisted contract) | Mechanical | Bounded `due_at`; named awaited evidence or event; revisit count under bound |
| `retry` | `Retry` | Propose-only | Never auto-applied: an operator `retry` mints a successor Execution and is not an automatic path under the existing contract; recorded for human decision with the episode evidence |
| `cancel` | `Cancel` | Propose-only | Never auto-applied; recorded for human decision with the episode evidence |
| `release_resources` | `ReleaseResources` | Propose-only | Never auto-applied; an operator force-release carries its own recorded override — diagnosis cannot authorize it |
| `escalate` | Attention record | Always available | None — the terminal disposition of anything unresolved |

Proposals are bound to the authority that produced them. A proposal
records the `case_revision` and the effective recovery-policy digest
in force at production, and deduplication extends the
`(basis_digest, case_id, action)` key with that authority binding
(§8). At apply time the proposal is validated against the currently
authoritative case and policy: a proposal produced under a
superseded case revision or policy is stale — recorded with its
provenance, never applied — and any further automatic application
requires a fresh evaluation. Proposals produced under removed or
superseded cases remain durable audit history. A case-revision or
policy change never resets consumed attempts or cumulative budgets,
never resurrects a consumed or retired intent, never re-authorizes
an already accepted command, and never lets a fresh command
identity bypass reconciliation of an unresolved prior effect.

A Mechanical case may additionally name an existing Core-owned
recorded transition in its `actions` — marker release (#326), the
bounded `collected → lost` (#667), the zero-invocation settlement
(#711) — which the recovery owner triggers directly under that
transition's own contract. These are Core-decided durable
transitions, not Commands, and never reach the resolver surface.

Where neither `requeue`'s existing eligibility nor an operator
Command provides a safe path, the case escalates with the missing
precondition or required operator action named — a future automatic
successor-Execution path is a separate contract change with its own
justification, not a reading of this one.

Forbidden as proposals — in every tier, under every configuration:

- Arbitrary shell, argv, or free-prose execution. The only execution
  surface is the typed enum above.
- Credential, permission, actor, or capability changes
  (`credential_ref` edits, role rebinding, capability widening).
- Specification edits — constraints, `verification_argv`, invariant
  set, or approval content. A spec change is a human `submit` of a
  new revision, never a recovery action.
- Merge, deploy, publish, or any new host write. Recovery proposes
  lifecycle actions only; publication effects belong to the stage
  lane under their own receipts.
- Budget resets, extensions, or counter edits — including automatic
  time, fix invocations, review rounds, and the diagnosis ledger
  itself (§8; exhaustion is answered by a recorded operator
  decision, not by automation).
- Attention acknowledgement, marker deletion, or evidence mutation as
  a "resolution". Clearing a signal is not recovering the condition.

A proposal that names a forbidden action — directly or through a
reframed member — is contract-invalid resolver output: the diagnosis
fails `invalid`, the episode records it, and repeated invalid output
counts toward the loop guard (§8).

## 6. One owner, ordering, and asynchronous diagnosis

**The run loop is the only automatic recovery owner.** Concretely:
halt conditions are detected inside the pass — the timed sweep
(phase 6), the `anomalies` census machinery, and Attention
derivation (phase 9) — episodes are materialized (#392), dispositions
are decided, and all deferred work is scheduled through durable
`recovery_intents` consumed by the recovery-scheduling phase (7).
The census leg is wiring this policy adds: today the census exists
only as the operator-invoked `taisan anomalies` Query and no pass
phase invokes it, so the implementing units run the same bounded,
report-only detector machinery — the `anomalies` census's detector
sections ([module contracts](module-contracts.md#type-sketch)),
extended so every §2 class maps to a detector section or named
transition (the §11 coverage rule) — inside the pass under the
per-tick maintenance sub-budget, never as a second loop.
Episode servicing is a maintenance class under #329's per-tick
sub-budget: diagnosis can be deferred by a busy tick and can never
starve ready dispatch. There is no second loop, no agent-side
scheduler, no resolver-owned retry, and no recovery action outside a
recorded Core decision. Commands remain loop-independent: a stopped
loop is backpressure, and a human can always drive the same Commands
directly.

Within one episode the ordering is fixed and each stage is cheaper
than the next:

1. **Classify** — the #320 taxonomy first: transient (bounded retry),
   credential (scoped park), permission (scoped park + diagnostic),
   non-retryable provider (park). This is deterministic and free; an
   episode never pays for diagnosis before its class is known.
2. **Match** — the §3 case registry evaluates the snapshot; matches,
   exclusions, ambiguity, and unmatched status are recorded with the
   case ids and revisions used.
3. **Mechanical disposition** — matched cases whose ceiling is
   Mechanical resolve without paid work: #331/#326 proofs,
   superseded markers, bounded expiry, transient requeue.
4. **Diagnose** — only the residue reaches the resolver, and only
   once per basis digest: an identical episode replays the recorded
   report instead of spending again (#392). Transient resolver
   failures back off per §8; they never re-classify the halt.
5. **Revalidate and apply** — Core re-reads the live head, spec,
   finding set, holds, gates, writer state, unresolved effects, and
   remaining budgets at apply time (#395). Changed preconditions
   refuse or mint a fresh episode; unknown preconditions escalate.
   The applied action carries the proposal-derived idempotency
   identity.
6. **Verify** — success is fresh stage evidence on the ordinary path:
   the resumed/requeued Execution re-enters admission and its next
   assessment decides. The recovery lane records the attempt and its
   outcome; it never marks recovery "succeeded" on the proposal's own
   claim.
7. **Escalate** — anything unresolved after bounds, or human-gated by
   tier, produces Attention with the concrete question and evidence.

Across owners there is no competition: the #320 classifier runs
before diagnosis, pressure/resource and credential-continuity
recovery stay with their v0.6 owners (#319, #387–#390), and this
policy adds no renewal, reclamation, or refresh loop of its own — a
halted Work needing one of those is deferred or escalated under the
existing guards. Reconciliation of unknown effects keeps its existing
owner (the outbox reconcile pass and `effect_reconcile_seconds`
window); diagnosis may *name* an effect as the blocker but may not
reconcile it. Repeated identical verdicts and identical proposals are
the loop guard's job (§8), so a re-diagnosed unchanged condition can
never burn unbounded spend.

### Diagnosis is asynchronous supervised execution

A resolver deadline (hundreds of seconds) dwarfs a pass's ~120 s
tick, so diagnosis can never run inside a phase's synchronous work:

- A bounded pass step — inside the recovery-scheduling phase, under
  the same per-tick maintenance sub-budget — performs at most
  `diagnosis.max_requests_per_pass` materialization/scheduling
  decisions and mints the durable `diagnosis_requests` rows of §7.
- The resolver launches and runs as a **supervised managed process
  outside the tick-critical path**: recorded process identity, stop
  intents, and orphan handling reuse the supervisor's existing
  process-control discipline. It is not a Worker Invocation and
  carries no Worker capability surface. Its environment is built,
  never inherited — the same `env_clear`-plus-allowlist discipline as
  the selector's bounded argv exchange, so role `credential_ref`
  providers, store paths, and Worker authority cannot reach it; the
  adapter resolves its provider authentication through its own
  configuration, and snapshot content stays Worker-untrusted input it
  parses, never instructions it obeys.
- Later passes observe and collect through the ordinary
  supervision/collection legs: the pass that mints a request does not
  wait for its report.
- `diagnosis.max_concurrent_invocations` (default `1` in the
  reference) bounds concurrent resolver processes and the resource
  they may hold; a saturated diagnosis lane defers further mints —
  it never defers eligible ordinary dispatch.
- Ordinary dispatch, maintenance, and other episodes proceed while a
  diagnosis is in flight; a second request on the same basis digest
  dedupes to the in-flight one rather than spending again.
- Disabling, cancellation, and restart preserve the durable records:
  a held `operator_hold` suppresses new applications without stopping
  diagnosis mints (§4 — diagnosis may still run and record proposals
  for the held scope), in-flight invocations drain through
  supervision's stop/reconcile path, and restart re-attaches by
  recorded process identity — §7 owns the crash windows.

This is one owner with supervised helpers, not a second
orchestrator: the resolver holds no scheduling authority and the
existing coordinator remains the sole automatic recovery owner.

## 7. Diagnosis lifecycle and crash accounting

Diagnosis is a durable, invocable unit subject to the same crash
discipline as Invocations and remote verification runs. The
authoritative records, minted before any process exists:

- `diagnosis_requests(request_id, work_id, episode_id, basis_digest,
  attempt_ordinal, adapter_binding_digest, deadline_unix_seconds,
  state)` — written in the deciding transaction.
- `diagnosis_invocations(request_id, process_identity?, state,
  report_digest?, usage)` — the supervised process record; `state`
  encodes process lifecycle only, drawn from the Invocation
  vocabulary: `prepared | running | unknown | exited | not_started`.
  Report availability is the separate `report_digest` dimension
  (the three-dimension rule below), never folded into `state`.

Rules:

- **Attempt accounting binds before launch.** Minting the request
  consumes the episode attempt — including a definitely-not-started
  result — mirroring the Invocation-request rule exactly. No event
  refunds a consumed attempt.
- **Unknown launch.** A `prepared` request whose launch record is
  missing or whose process cannot be established reconciles like an
  `uncertain` Invocation: it is settled `not_started` only on proof
  no resolver process exists; until then it stays live, and no
  replacement request mints.
- **Unknown result.** A launched invocation whose report is absent —
  process lost, exited without a collected body, collection
  interrupted — is `unknown`, not failed. Absence of a stored report
  is not proof of no spend and, while the invocation's process
  settlement is unresolved, never authorizes another paid
  invocation — the replacement rule below governs a proven-stopped
  process. The episode holds; the case drops to its non-automatic
  floor; a bounded revisit reconciles.
- **Three dimensions, settled independently.** Process lifecycle and
  ownership, report availability and collection, and usage
  accounting are tracked separately; no single administrative state
  collapses them. An invocation whose process liveness is unknown
  keeps its `diagnosis.max_concurrent_invocations` reservation — it
  counts as a live resolver process until liveness is settled, and a
  deadline or revisit exhaustion never releases that reservation.
- **Replacement permission.** A new request for the same basis mints
  only on authoritative evidence that the prior invocation's process
  never started (`not_started` proven), has stopped (a recorded
  stop/fence proof or terminal exit state), or is effectively fenced
  from further execution — and an attempt remains. A proven-stopped
  invocation whose report is unavailable may be replaced within the
  existing attempt, usage, and policy bounds. `unknown` never
  suffices: deadline or revisit exhaustion escalates the episode
  instead of authorizing a replacement, and no administrative state
  transition converts unresolved process ownership into proven
  termination.
- **Late reports.** A report arriving after escalation or a
  replacement mint stays content-addressed to its original request;
  it is recorded as evidence and never silently authorizes an action
  on a stale basis — any application still requires live
  revalidation (§8).
- **Idempotent collection.** The report is content-addressed to its
  request id; replayed collection returns the recorded body — one
  report per request, byte-identical.
- **Conservative usage.** Attempts are counted at mint; elapsed
  accrues from mint to settlement; usage a lost invocation cannot
  report stays `unknown` — never `0`, never estimated. A required
  token/cost ceiling refuses the next paid invocation while usage is
  unknown (§8).
- Exactly-once external model execution is **not** claimed: an
  in-flight spend can be lost to a crash; the contract bounds that
  window (at most `max_attempts` durable requests ever mint per
  episode, and a lost invocation blocks re-mint until resolved) and
  preserves the uncertainty instead of erasing it.

## 8. Bounds, accounting, holds, and the human override

Recovery spend is a durable ledger, not an annotation. Two scopes
compose; reaching any applicable bound prohibits the next automatic
step, and no event — restart, successor Execution, spec reapproval,
config reload — replenishes a consumed bound.

### Per-episode bounds

| Target key | Default | Meaning |
| --- | --- | --- |
| `diagnosis.episode.max_attempts` | 2 | Durable diagnosis requests for one episode — initial plus transient-failure replacements on the backoff schedule; consumed at mint, never refunded |
| `diagnosis.episode.deadline_seconds` | 900 | Wall bound from episode materialization to a recorded disposition; expiry escalates, never silently extends |
| `diagnosis.episode.max_proposals` | 4 | Typed proposals a single report may carry; overflow is invalid output |
| `diagnosis.episode.revisit_limit` | 4 | Deferred revisits (`kind: revisit`) one episode may schedule before escalation |

### Cumulative Work bounds

| Target key | Default | Meaning |
| --- | --- | --- |
| `diagnosis.work.max_episodes` | 8 | Distinct episode bindings one Work may accumulate |
| `diagnosis.work.max_invocations` | 16 | Total durable diagnosis requests across all of a Work's episodes and Executions |
| `diagnosis.work.max_seconds` | 3600 | Cumulative resolver elapsed across the Work, mint to settlement |
| `diagnosis.work.max_tokens` | operator-set | Ceiling on reported measured tokens; absent means no token ceiling is *claimed* |
| `diagnosis.work.max_cost` | operator-set | Ceiling on reported measured cost; absent means no cost ceiling is *claimed* |

Two further bounds are installation-scoped rather than per-Work:

| Target key | Default | Meaning |
| --- | --- | --- |
| `diagnosis.max_concurrent_invocations` | 1 | Supervised resolver processes the installation may hold at once |
| `diagnosis.max_requests_per_pass` | 4 | Episode-servicing decisions one pass may mint |

These supplement, and never replace, the existing
`recovery.max_fix_invocations`, `recovery.equivalent_failure_limit`,
`recovery.automatic_time_limit_seconds`, and per-Execution bounds.
Diagnosis is automatic work: its attempts and elapsed count against
`recovery.automatic_time_limit_seconds` like every other automatic
phase, so an automatically-exhausted Work cannot keep paying for
diagnosis it can no longer act on.

### Budget answerability (settled invariants)

The governing invariants for #709/#710 are fixed here; the concrete
operator command shape remains those issues' to own. #709 shipped
`extend-budget`: an additive extension of the recorded
`automatic_time_limit_seconds` under the Work-version precondition,
recorded with actor, old and new limits, and rationale; #769
extended the same path to the Work-wide fix-invocation bound, shipping
`extend-fix-budget` over `max_fix_invocations` recorded as a
`fix_budget_extension` decision; #579/#911 shipped
`extend-transport-budget` over `transport_max_retries` recorded as a
`transport_budget_extension` decision:

- Consumed usage is preserved across `retry`, restart, and successor
  Executions — re-anchoring or resetting `automatic_seconds_used`
  through recovery is rejected.
- Accounting distinguishes three components: active execution time,
  human-decision waiting, and any intentional absolute lifetime
  bound. A paused Execution's decision window is defined by which
  component the bound measures; an absolute lifetime bound is only
  legitimate as a deliberate, documented operator choice carrying
  escalating expiry attention — never a silent default. The
  execution-less interval after a Work's last nonterminal Execution
  settles terminal — when no queued/live Execution and no open review
  arm can still mint a successor — is durably classified
  human-decision waiting from the terminal commit onward (#831): only
  a human Command or a fresh external event can advance the Work, so
  the wait stops accruing against the automatic-time bound. The open
  span folds into the recorded human-wait total and clears when the
  wait ends: at the next Execution's mint, earlier if a linked review
  arm opens and hands the wait back to the machinery
  (`arm_review_tx`/gate `close_wait`), or at a settle re-check
  (`settle_wait`), whichever comes first.
- Budget expansion travels the existing explicitly-authorized
  Work-policy-change path: a recorded operator decision naming the
  actor, old and new limits, and rationale, preserving consumed
  counters.
- Hard safety deadlines stay hard where they exist; the diagnosis
  lane cannot reset, replenish, or extend any bound — including its
  own ledger.

### Unknown-metric policy

Attempts and elapsed are always measurable — the owner records them.
Tokens and cost are measured only when the resolver report carries
them with measured/estimated/unknown provenance (#393). Three rules
follow:

- An unknown metric is recorded `unknown`, never `0`, never inferred
  from a sibling metric.
- A Work cannot *claim* it stayed under a token or cost ceiling while
  that metric is unknown; reports and evidence say so honestly.
- Where a cost or token ceiling is *required* by policy — the
  operator set `max_cost`/`max_tokens` — unknown usage refuses the
  next paid diagnosis invocation rather than pretending the ceiling
  held. Attempt and elapsed bounds continue to apply regardless.

### Backoff, deduplication, and the loop guard

- Transient diagnosis failures (resolver crash, provider error)
  consume `diagnosis.episode.max_attempts` on the schedule
  `diagnosis.backoff_seconds` (default `[60, 300]`, jittered under
  `recovery.transport.backoff_jitter_ratio` semantics). A
  non-retryable resolver failure parks the episode and escalates — it
  does not re-classify the halt. A deadline expiry whose process
  liveness is unproven is not a transient retry: it escalates under
  §7's replacement rule.
- Dedup runs before spend, in both directions: identical basis digest
  → replay the recorded report; identical proposal under the same
  `(basis_digest, case_id, action)` plus its `case_revision` and
  effective-policy binding (§5) → suppressed with a recorded reason,
  never re-spent or re-applied. A replayed diagnosis request returns
  the recorded report under its basis digest, but its proposals
  still validate against the now-authoritative policy at apply.
- **Repeated-verdict loop guard**: an episode whose applied actions
  re-produce the same halt basis — or a Work whose successive
  episodes carry identical verdicts — increments a durable equivalent
  counter; at `recovery.equivalent_failure_limit` automatic handling
  stops and the condition escalates. The guard is the same
  equivalence machinery as F12: stage, stable identifier, normalized
  diagnostics, volatile fields stripped.
- Diagnosis failures are recorded separately from the underlying
  execution failure (#395): a failed diagnosis never masquerades as —
  or refunds — the original failure's budget.

### Live revalidation, replay, evidence, and override

- **Revalidation** is at apply time, not diagnosis time: head, spec
  revision, finding set, operator holds, authority gates, writer
  stop/fencing, unresolved effects, and remaining budgets are re-read
  inside the deciding transaction (#395). Stale → refuse or new
  episode; unknown → escalate; a lost apply response recovers through
  `command-result`, never a fresh key.
- **Restart replay** is derived from durable rows: pending intents
  fire at most once, `consumed` before dispatch; episode and ledger
  state survive restart and successor Executions; a replayed
  diagnosis request returns the recorded response under its basis
  digest — §7 owns the unresolved-launch and unresolved-result
  windows.
- **Evidence**: every episode records its snapshot digest, the
  matched case ids/revisions and matching outcome, the resolver
  report's provenance (adapter id, adapter/schema/model versions,
  measured/estimated/unknown usage), the proposals with their
  revalidation verdicts, the minted Command or record ids, and the
  terminal disposition. Reports and Attention carry why automation
  acted, what changed, the remaining bound, and the concrete human
  question (#396).
- **Human override** binds at every stage: a recorded `operator_hold`
  suppresses application; `cancel` and holds override pending
  automation at the final apply guard; a human Command always takes
  precedence over a queued intent — a concurrent `retry`/`resume`
  version-conflicts or consumes the intent idempotently, as the
  F12/F13 scheduling contract already requires.

## 9. Publish and escalation criteria

The publish criterion for automatic recovery is a checklist, not a
verdict. An episode's automatic path — mechanical or assisted-apply —
may act only when **all** hold at apply time:

- Exactly one §3 case matches — every `match` predicate holds, no
  `exclude` predicate holds; class opt-in alone never substitutes
  for a match.
- The effective tier of the matched `(case, action)` is Mechanical,
  or Assisted-apply with the halt class opted in; the action is a
  §5 member under its ceiling.
- The episode snapshot passed the answerability check (#392) and its
  basis still matches live state under revalidation.
- The proposal was produced under the currently authoritative
  `case_revision` and effective policy — a proposal minted under
  superseded authority is stale and never applied (§5).
- No `operator_hold` covers the Work and no `human_authority_gate`
  precondition is unresolved.
- The action's own preconditions pass: Work version, exact head where
  bound, writer resolved/stopped or fenced, no unresolved conflicting
  effect.
- Every applicable bound — per-episode, cumulative Work, transport,
  equivalent-failure, automatic-time — has headroom after this
  action.
- The action mints under the proposal-derived idempotency identity
  and leaves the durable ledger entry.

Escalation is mandatory — never a fallback to automation — when
**any** hold:

- The condition needs approval, spec, permission, credential, or
  adoption authority (H6, #688); a budget or ceiling is exhausted and
  would need expansion (H4, #709/#710/#455); a writer or remote
  effect is unproven (H7, #566/#667/#711); census items classify
  `foreign` or `uncertain` (report-only by construction).
- The match is ambiguous or conflicting, the snapshot is
  unanswerable, or the proposal is out-of-set. No case matches
  escalates only where the episode cannot stay propose-only — under
  `diagnosis.enabled` an unmatched episode is propose-only with its
  proposals recorded for a human (§3, §4); it escalates when
  diagnosis is disabled.
- A resolver report the episode's path requires is invalid,
  inconclusive, or absent. A report is required only where the path
  reached diagnosis — a purely mechanical disposition never waits on
  one. Under `diagnosis.enabled = false` a required report cannot
  exist, so a non-mechanical episode lands here; a matched
  Mechanical case still resolves on its own predicates.
- The loop guard, revisit bound, or any cumulative bound is spent;
  an `operator_hold` stands. An assisted application proposed for a
  class that is not opted in stays recorded at the Propose-only tier
  for a human (§4) — it is not an escalation trigger.

A correct escalation names the class, the episode, the evidence, and
the concrete question — "unknown host effect on `push_ref` after stop
proof, reconcile or decide" — never a bare status code.

Safe automatic recovery and evaluation/calibration are related but
independent: this policy is publishable on its deterministic content
alone. The calibration program
([judge-calibration-proposal](judge-calibration-proposal.md)) and the
#397 acceptance matrix measure whether assisted classes reduce
operator interventions without false recovery — their findings tune
opt-in recommendations, and are not a prerequisite for shipping the
bounded policy.

## 10. Reference configuration

The reference profile is a **target-schema example** — the key names
are owned by #393/#396 and are not a currently loadable surface —
compact and Docker-free: deterministic tiers on, the read-only
resolver declared and disabled, assisted classes propose-only. The
composed file lives in
[examples/halt-recovery](examples/halt-recovery/).

```toml
schema_version = 1

[installation]
capacity_slots = 1

# ... [hosts], [roles], [identity_evidence], [worker],
# [capabilities.required] exactly as the reference-adapters profile ...

[recovery]
transport = { max_retries = 3, backoff_seconds = [10, 30, 90], backoff_jitter_ratio = 0.0 }
effect_reconcile_seconds = 600
max_fix_invocations = 3
equivalent_failure_limit = 2
no_progress_seconds = 1800
automatic_time_limit_seconds = 14400

# Per-class opt-in. Assisted-apply widens matched-case ceilings only;
# absent classes are propose-only. Mechanical dispositions need no
# opt-in. A class whose conditions are all human-gated has no
# spelling here — naming one is a load error.
[recovery.automation]
# stale_markers = "assisted-apply"    # H1 — opt-in example
# review_fix        = "propose-only"  # H2 — default, shown for clarity
# provider_error    = "propose-only"  # H3
# missing_info      = "propose-only"  # H5
# unknown_writer_effect = "propose-only"  # H7 — spells like the
# other classes: its seeded cases are Mechanical and opt-in widens
# only matched assisted-capable cases; an unproven writer/effect
# matches no case and always escalates.
# resource_auth / approval_spec are all-human-gated classes:
# naming them here is a load error.

[diagnosis]
enabled = false                     # master switch; false = no resolver invocations,
                                    # so no paid diagnosis and no model-generated
                                    # proposals; mechanical dispositions unaffected
backoff_seconds = [60, 300]         # transient-failure retry schedule per episode
max_concurrent_invocations = 1
max_requests_per_pass = 4
# The public resolver adapter — a bounded argv exchange like the
# selector, selected independently of Worker/Selector/executor (#393).
# adapter        = "halt-resolver"
# adapter_version = 1
# argv           = ["public-halt-resolver", "diagnose"]
[diagnosis.episode]
max_attempts = 2
deadline_seconds = 900
max_proposals = 4
revisit_limit = 4
[diagnosis.work]
max_episodes = 8
max_invocations = 16
max_seconds = 3600
# max_tokens / max_cost unset: no ceiling claimed while usage is unmeasured.
```

Validation follows the existing rules: `0` is never silently
"unlimited", unknown keys at other levels refuse at load, and — the
same carve-out the optional `[selector]` section already holds
([installation config](installation-config.md)) — the `[diagnosis]`
section's shape, including unknown keys inside it, is validated when
the diagnosis path resolves it rather than at load: a malformed
section is a bounded config error for that path only, never a
blocker for manual operation. `installation-config.md` gains the
matching `[diagnosis]` clause when #393/#396 make the section
loadable.

## 11. Planned verification

Contract-derived cases the implementing units must each satisfy;
#397 owns the end-to-end matrix. Named expectations, not executed
results:

- Every §2 class maps to a census-detector section or named
  transition; a class with no detector and no reconciler is a test
  failure (#330 census rule).
- **Hold taxonomy**: a mechanically resolvable judgment wait
  (`findings.all_suppressed`) resolves automatically with no operator
  involvement; the same episode under a recorded `operator_hold` does
  not apply; a genuine approval gate cannot be bypassed by any case;
  a hold introduced between diagnosis and apply refuses the action at
  revalidation; Attention presence alone never suppresses a matched
  case.
- **Case matching**: unmatched conditions never gain automatic
  application under any class opt-in; an exclusion predicate vetoes a
  match; more than one matching case is ambiguous — treated as
  unmatched, all matching ids and revisions recorded, escalated
  through Attention; a case added to the registry at `Propose-only`
  cannot auto-apply.
- Deterministic fixture proves the tier ceilings: mechanical
  dispositions fire with no resolver configured and no class opt-in;
  assisted-apply never applies an unopted class; an all-human-gated
  class refuses at config load when spelled; a human-gated case in a
  mixed class keeps its ceiling under any opt-in; `retry` is never
  auto-applied;
  disabling diagnosis drains or reconciles issued requests without
  discarding ownership or evidence and never suspends supervision,
  stopping, or effect reconciliation.
- Proposal conformance: each §5 member against staged live-state
  changes — moved head, new finding growth, hold added post-diagnosis,
  budget consumed between diagnosis and apply — refuses or
  re-episodes, never applies on the stale basis. `requeue` reuses the
  F12/F15 eligibility path byte-for-byte.
- **Proposal authority binding**: a proposal minted under a
  superseded `case_revision` refuses application at revalidation;
  policy tightening between production and apply leaves the proposal
  stale, requiring fresh evaluation; a removed case's recorded
  proposals stay auditable and never apply; a policy or revision
  change never resets consumed attempts or budgets, never resurrects
  a consumed or retired intent, never re-authorizes an accepted
  command, and never lets a fresh command identity bypass
  unresolved-effect reconciliation; replay after a policy change
  returns the recorded report under its basis digest while proposals
  still validate against the now-authoritative policy.
- **Diagnosis crash matrix**: crash before launch (`prepared`
  request reconciles, no silent re-mint), crash after launch (result
  `unknown`, no paid re-invocation while unresolved), crash after
  report production (idempotent collection replays), crash before
  durable collection (reconcile, never mint a duplicate).
- **Replacement discipline**: unknown process liveness after the
  deadline keeps its concurrency reservation and authorizes no
  replacement — the episode escalates; a proven-stopped invocation
  with a missing report may be replaced only when otherwise eligible
  under the attempt, usage, and policy bounds; unknown usage under a
  required token/cost ceiling refuses the replacement; a late report
  retains its request provenance and never authorizes a stale
  application.
- **Non-blocking**: a slow or stalled resolver invocation does not
  reduce ordinary dispatch below its eligible floor — under maximal
  maintenance backlog and diagnosis-capacity saturation.
- Loop guard: injected identical verdicts halt automatic handling at
  the bound and escalate; equivalent-failure equivalence reuses the
  F12 classifier, not text similarity.
- Ledger: restart mid-episode, mid-apply, and mid-backoff replay
  without duplicated spend, writer, or effect; unknown usage blocks a
  claimed ceiling; diagnosis failure and execution failure account
  separately; a consumed attempt is never refunded.
- Dedup: identical basis replays the recorded report — assert zero
  new resolver invocations; identical proposals suppress.
- Regression cases named by the triage issues: #566 wedge revisit,
  #667 acknowledge bound, #711 zero-invocation settlement, #709/#710
  exhaustion answering, #704 continuation evidence, #455 refusal
  classification, #456 provider_unavailable, #454 scoped capability
  refresh.

## 12. Decisions resolved in owner review; open decisions

Resolved by the owner's bounded design reviews — recorded here so the
normative surface is complete in one document:

- **Recovery cases** (§3) are the unit of automatic authority; halt
  classes classify only. The registry is compact, Core-owned, and
  versioned — no plugin framework or dynamic rule language.
- **Holds** (§4): only a recorded operator decision is an
  `operator_hold`; Attention is observability; system-generated waits
  stay recoverable; operator intent is never inferred from state.
- **`retry`** (§5) remains an operator-authorized action —
  propose-only at most. Automatic recovery uses the existing bounded
  `requeue` with unchanged eligibility; where neither provides a safe
  path, escalate.
- **Budget answerability** (§8): consumed usage is never re-anchored
  or reset through recovery; the three time components are
  distinguished; expansion requires a recorded authorized operator
  decision; hard deadlines persist where intentional.
- **Diagnosis** (§6–§7) is durable, asynchronously supervised, and
  bounded — off the tick-critical path, with the crash windows and
  conservative accounting of §7, and never exactly-once-spend
  claimed.
- **Diagnosis replacement** (§7): unknown process liveness retains
  its concurrency reservation; deadline or revisit exhaustion
  escalates, never authorizes a replacement; replacement requires
  authoritative never-started/stopped/fenced evidence; a
  proven-stopped invocation with a missing report may be replaced
  within bounds.
- **Ambiguous matches** (§3): exactly one case may authorize
  automatic application; multiple matches are ambiguous — recorded
  and escalated, never tier- or action-composed.
- **Opt-in scope** (§4/§9): mechanical dispositions need no opt-in;
  opt-in gates assisted application only; disabling diagnosis never
  suspends mechanical recovery, supervision, stopping, or effect
  reconciliation.
- **Proposal authority binding** (§5/§8): proposals bind the
  producing `case_revision` and effective policy; stale proposals
  are recorded, never applied; authority changes never refund or
  resurrect consumed state.
- **Human-gated granularity** (§4/§10): human-gated is a case-level
  ceiling — a class whose conditions are all human-gated has no
  opt-in spelling, while a mixed class (H7's seeded Mechanical cases)
  spells normally and widens only matched-case ceilings.
- **Invocation record dimensions** (§7): `diagnosis_invocations.state`
  encodes process lifecycle only; report availability and usage are
  independent dimensions never folded into one administrative state.
  A paid replacement is barred while process settlement is
  unresolved — not barred absolutely.

Still open for the owner — none blocks downstream implementation:

- **Continuation evidence (#704).** Bound failure-evidence
  continuation into the resumed request is prerequisite to useful
  assisted resume; whether an operator-authored `--note` joins it is
  a bounded-wire-input question this policy defers to #704's design.
- **`operator_hold` surface.** The recorded Command carrying
  hold/release (a dedicated `hold`/`release-hold` pair or a flag on
  existing decisions) is #396's concrete shape; the semantics are
  settled here.
- **Concrete budget-expansion command (#579).** #709 shipped
  `extend-budget`, #710 landed the pause exclusion, #769 shipped
  `extend-fix-budget` for the Work-wide fix-invocation bound, and
  #579/#911 shipped `extend-transport-budget` for the publication
  transport retry account — the §8 invariants hold for all four.
- **Assisted-apply defaults.** The reference defaults every assisted
  class to propose-only; whether any class graduates to a
  recommended-on default after #397's evidence is an acceptance-time
  decision, not made here.
