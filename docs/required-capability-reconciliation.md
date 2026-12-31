# Design note — required-capability reconciliation and probe-evidence readiness (#837)

Scoped design note required by `docs/development-policy.md` §2 (change
class: authorization boundary + contract-derived check semantics +
persisted config schema). Records the required-capability audit the
issue asks for, the HC-OPT-04 disposition, the `--probe` behavior
decision, and the test-to-contract matrix before the behavior-changing
implementation lands. The normative wording that survives this change
lands in `docs/installation-config.md`; this note is the issue-scoped
audit and decision record.

Pinned basis: `origin/main` `548ea425` (v0.4.1-plus), the v0.4.1
production incident of 2026-12-21 recorded in the issue body, and the
#321 reviewer-identity preflight record
(`docs/security/reviews/issue-321-reviewer-identity-preflight-2026-12-16.md`).

## 1. The incident and the audit question

A v0.4.1 deployment carried the review lane fully configured —
`[capabilities.required].review`, `roles.review` bound to
`taisan-review[bot]` via `command:mint-review-token`, the #321
`reviewer_preflight` active — yet every review dispatch refused
`reviewer_permission_unavailable`. Three independent contract gaps
stacked and none was caught before production dispatch:

1. `taisan check --probe` stage 8 already failed: `probe identity read
   for role 'review' is unknown (not denied): credential.unresolvable`
   — evidence that existed and was never part of the deploy decision,
   because nothing in `check`'s success claim requires that a probe
   ever ran.
2. The deployment floor named `inline_comment` — a capability whose
   contract operation `post_inline_comment` has no `HostAction`
   variant (HC-OPT-04, HC-CAP-03), so no adapter can implement it and
   the launch gate must refuse it forever. The requirement was
   accepted silently by configuration validation.
3. Companion gaps in adapter review operations (issue A → #835) and
   app-token probe semantics (issue B → #836).

The audit question: where do the four "required capability" surfaces
disagree, and which of the disagreements is a defect?

## 2. Reconciliation matrix — floor vs required vs declared vs implemented

Four surfaces define what a bound identity must prove before review
dispatch. This is their reconciliation as audited:

| Surface | Locus | Content | Role |
| --- | --- | --- | --- |
| Structural floor | `workloop_core::identity::REVIEW_LANE_STRUCTURAL_FLOOR` (moved from `Supervisor::REVIEW_REQUIRED_CAPABILITIES`, #321) | `repository_read`, `branch_read`, `comment_write`, `review_feedback`, `thread_reply`, `thread_resolve` | The review lane's mechanical minimum — composed by `reviewer_preflight` for every `review`/`discussion` bound identity, undeployable |
| Profile required | `config.toml` `[capabilities.required].{publication,review,discussion}` | Deployment-declared floor, TOML | What `check --probe` stage 8 probed before this change |
| Record required | `store.config.json` `capabilities_required.{role}` | Deployment-declared floor, JSON record | What `reviewer_preflight` actually composes with the structural floor (`Installation::capability_floor`) |
| Declared surface | `GitHubAdapter::declared_capabilities()` (adapter.rs) and per-fixture equivalents | What the adapter's transport implements | The probe's support axis and the launch gate's `supports`/`implements` gate |
| Implemented surface | `HostAction` variants (store.rs) | What a lane effect can mint | The ceiling — a capability whose contract operation has no variant can never be satisfied |

### Findings

- **F-1 — Two configured floors could diverge undetected.** Stage 8
  probed the profile's `[capabilities.required]`; the launch gate
  composes the record's `capabilities_required`. The #321 record notes
  keeping them consistent "is an operator responsibility" — nothing
  checked it. A record floor the profile never declared, or vice
  versa, made `check --probe` pass over a different contract than
  dispatch demanded. Defect; this change adds the
  `capability.floor_mismatch` diagnostic and probes the union.
- **F-2 — The probe question set omitted the structural floor.** The
  gate asks `floor ∪ configured`; stage 8 asked only `configured`. A
  floor member the adapter could not satisfy passed `check --probe`
  and still refused every launch. Defect; the probe now asks the same
  union the gate composes.
- **F-3 — Unsatisfiable requirements were only probe-detectable, late,
  and never statically.** `inline_comment` (HC-OPT-04),
  `request_changes` (HC-OPT-03), and `approve` (HC-OPT-01) name
  contract operations with no `HostAction` variant — unsatisfiable on
  every transport, knowable without any remote call. They passed
  config validation (valid closed-vocabulary names) and surfaced only
  if a live probe reached the capability read. Defect; this change
  names them `capability.unsatisfiable` at check time, and the record
  refuses them at `capability_floor`/`workloop_config` read.
- **F-4 — Stage 8 stopped at the first failure.** One role's identity
  failure left every later bound role unprobed; one capability's
  failure hid the rest. The issue's "probe coverage of real production
  role bindings — every bound role" required collection semantics:
  the stage now evaluates every bound role and every required
  capability, reporting each outcome. The stage still fails closed;
  `identity_evidence` refresh still requires a fully passing run.
- **F-5 — Support and grant could collapse.** A status failing both
  axes reported only `unsupported`; the first failing capability hid
  siblings. The axes are now reported independently — a capability can
  be `capability.unsupported` AND `capability.denied` in one run —
  matching the `CapabilitySupport`/`CapabilityGrant` port contract
  ("`unsupported` never masquerades as `denied`").
- **F-6 — Deploy readiness required no probe evidence.** `init` seeds
  `identity_evidence` from explicit observed pointers; a plain `check`
  then passed stages 1–7 without any `--probe` run ever existing — the
  incident deploy proceeded exactly this way. Defect; this change adds
  the recorded-evidence gate below.
- **F-7 — `publication` has no launch-side floor consumer.** The
  record's `capabilities_required.publication` is validated at read
  but no launch gate composes it; the submit gate checks the Work's
  structural set (`required_capabilities(sources)`) against the
  record's declared `capabilities`. Accepted asymmetry: stage 8 still
  probes the publication question set so a declared-but-unprobeable
  requirement is visible; recorded here, no code change.
- **F-8 — `approve`, `request_changes`, `inline_comment` were
  declarable-but-unimplementable.** F-3's detection; the disposition
  of each is §4.

## 3. The decisions

### D-1 — `capability.unsatisfiable`: statically-detectable unsatisfiable requirements

`HostCapability::unimplemented_operation()` names the contract
operation a capability requires when that operation has no
`HostAction` variant — `approve_change`, `request_changes`,
`post_inline_comment` (host-conformance HC-CAP-03, HC-OPT-01/03/04).
Requiring one is a configuration defect knowable without any remote
read. `check` stage 1 reports `capability.unsatisfiable` per
`capabilities.required.<role>` and `capabilities_required.<role>`
entry naming one; the record's `capability_floor`/`workloop_config`
refuse the same names at read, so `run` fails at startup rather than
refusing every launch forever. This is not a requirement relaxation —
the requirement remains in force and now refuses before dispatch, as
the launch gate already did honestly at dispatch.

### D-2 — `capability.floor_mismatch`: profile floor vs record floor

`check` stage 1 compares, per role the record keys, the set declared
under `[capabilities.required]` with the record's
`capabilities_required.<role>` entry. Divergence — either direction —
is `capability.floor_mismatch` naming the role and each side's excess.
Roles without a record floor entry do not compare: an absent record —
or an absent `capabilities_required.<role>` — means no configured
floor, the gate composes the structural floor only, and there is
nothing to diverge from. Presence of the role key is what decides the
comparison, not emptiness: a role keyed with an explicitly empty list
(`review = []`) declares a floor of nothing and diverges from any
non-empty profile floor, rather than passing as an absent entry.

### D-3 — Stage-8 question set parity

The probe asks, per bound role, the structural floor (`review`/`discussion`
only) ∪ the profile's `required.<role>` ∪ the record's
`capabilities_required.<role>`. The launch gate composes the structural
floor ∪ the record's `capabilities_required.<role>` only, and only for
the lanes that have a launch-side floor consumer (`review`,
`discussion`). The two agree for a `review`/`discussion` role the
record keys — stage 1 requires the profile floor and the record floor
to agree there (D-2) — and differ when the record omits a role's floor
entry: the launch gate composes the structural floor only while the
probe still asks the profile's declared floor. The probe is then
stricter than dispatch, so a probe can hold readiness on a
profile-declared requirement the launch gate does not compose.
`publication` composes no structural floor and has no launch-side
floor consumer — its launch-side check is the submit gate's fixed
work-requirement set (F-7), so the parity statement does not apply to
it.

### D-4 — Per-role, per-capability, per-axis collection

`stage_probe` no longer returns on first failure: every bound role is
identity-read and capability-read, every required capability is
evaluated, and each failing axis yields its own diagnostic —
`capability.unsupported` (support axis), `capability.denied` (grant
axis), `capability.unknown` (either axis unknown, a capability the
probe did not answer, or a failed read). A capability can report both
`unsupported` and `denied` in the same run. `identity_evidence`
refresh still requires a fully passing run.

### D-5 — Recorded probe evidence gates readiness

`identity_evidence.<role>` gains `probe_unix_seconds` and its
configuration binding `probe_binding`, written by a
fully-passing `check --probe` refresh — and by nothing else: `init`
keeps seeding `login`/`host_instance`/`repository`/
`observed_unix_seconds` from explicit observations and does not mint
probe evidence it never ran. `probe_binding` is a tagged SHA-256 over
the role's bound actor, host adapter id, canonical host instance, the
pinned probed repository (`identity_evidence.<role>.repository`),
credential reference and
the resolved capability question set the probe asked (canonical
names, sorted — aliases share one digest). A plain `check` now
requires the marker per bound role at stage 2, reported
`identity.probe_evidence_absent`
("init observed it once; a passing `check --probe` recorded it"),
and recomputes the binding from the current configuration: a marker
whose recorded binding is absent or differs is
`identity.probe_evidence_stale` — editing the host adapter (which
routes the probe backend), the pinned probed repository, the
credential reference or
a required-capability floor after a passing probe never leaves
`check` green on an unprobed configuration. A malformed binding (not
a 64-hex digest) refuses at profile load.
Bootstrap is ordered: `--probe` exempts the marker check so the run
that produces it can pass, then subsequent plain `check` reads the
recorded evidence. A `check --probe` run that reaches the probe stage
and fails clears any recorded marker (`probe_unix_seconds` and its
`probe_binding` — observed fields stay), so stale evidence from an
earlier passing probe never
survives a probe run that just contradicted it and a later plain
`check` still refuses readiness — and the clear is never best-effort:
when the clear (or a passing run's refresh) cannot be written to the
config, the run records the contradiction durably in the state root
(`probe-evidence-invalidated.<sha256-of-canonical-config-path>.json`,
keyed by the canonical config path so a symlink or another absolute
spelling of the same config finds the same marker, the surface stage 4
validated usable in the same run) and a plain `check` refuses
readiness while it stands (`identity.probe_evidence_invalidated`;
an unreadable marker over a usable root reads as standing). A probe
run that fully maintains the evidence lifts the marker; a `--probe`
run that fails an earlier
stage never consults the adapter and leaves the recorded marker
standing (readiness is a setup-time claim the launch gate revalidates
per dispatch, D-7). A bound role whose adapter has no probe backend
fails closed — readiness cannot be claimed for it, matching the
stage-8 `capability.unknown` posture, and a requested `--probe` with no
backend also clears a stale marker.

### D-6 — HC-OPT-04 (`inline_comment`) disposition: not required by the current review lifecycle

Disposition: **not required → requirement reconciliation**. The review
lane's effects are `review_feedback`, `thread_reply`, `thread_resolve`,
and `comment_write` for advisory review comments, plus the
repository/change-request reads — the structural floor dropped
`inline_comment` under #768 because
`post_inline_comment` has no `HostAction` variant, and no lane effect
mints it. The deployment's `[capabilities.required].review` naming it
was a requirement that could never be satisfied, not a lane need. The
reconciliation is: `inline_comment` is removed from the shipped
example/fixture required lists, remains in the closed `HostCapability`
vocabulary, and stays explicitly unsupported on every adapter until
issue A (#835) lands an implementing `HostAction` — at which point a
deployment may legitimately require it. This is recorded with
rationale per the issue's "do not delete requirements just to pass
preflight": the requirement is deleted from shipped *examples* because
it was unsatisfiable-by-construction, and the production deployment's
own floor change carries the operator sign-off recorded in the PR.

### D-7 — `--probe` behavior: refreshes `identity_evidence`, does not gate intake

Decided: the probe already refreshes `identity_evidence` on a fully
passing run (kept), and now records `probe_unix_seconds` — the
readiness evidence D-5 consumes. Probe results do **not** gate intake
readiness: intake decisions consume the store's durable state, and the
launch gate revalidates the live question set per dispatch — a stale
probe never silently authorizes, and a fresh probe is a setup-time
claim, not a standing grant (`docs/installation-config.md` owner
decision). The design-note rationale: gating intake on probe recency
would couple admission to a transport read with no freshness bound;
the launch gate's per-dispatch revalidation is the honest boundary.

## 4. Deploy-vs-hold mapping

`check` remains the readiness claim: a failing stage is a hold. The
capability diagnostics map to disposition:

| Diagnostic | Meaning | Deploy vs hold |
| --- | --- | --- |
| `capability.unsatisfiable` | Required capability names a contract operation with no `HostAction` variant | Hold — no transport can satisfy it; reconcile the requirement (D-6 path) |
| `capability.floor_mismatch` | Profile `[capabilities.required]` and record `capabilities_required` diverge | Hold — the two floors must agree before either is trusted |
| `capability.unsupported` | Bound adapter does not implement the capability | Hold — re-bind an adapter that supports it or relax the requirement with recorded sign-off |
| `capability.denied` | Actor lacks the grant on the bound repository | Hold — re-grant or rebind an authorized actor |
| `capability.unknown` | Read unreachable/unanswered/unserved host | Hold — never read as denied or supported; investigate the read path |
| `identity.probe_evidence_absent` | No recorded passing `--probe` for the bound role | Hold — run `check --probe` first |
| `identity.probe_evidence_stale` | Recorded `--probe` evidence was taken for a different configuration (credential reference / capability floor / binding) | Hold — re-run `check --probe` against the current configuration |
| `identity.probe_evidence_invalidated` | A probe run could not maintain the recorded readiness evidence (durable state-root invalidation stands) | Hold — repair the config write path and re-run `check --probe` until it passes |
| `credential.actor_mismatch` / `identity.context_mismatch` | Probe observed a different identity/context | Hold — never rebind silently |

## 5. Verification plan (contract-derived)

Change class: authorization boundary + contract semantics — decision
table (§4) plus parameterized contract tests.

- `check` stage 1: `[capabilities.required].review` containing
  `inline_comment` → `capability.unsatisfiable` naming the operation;
  same for record `capabilities_required`.
- `check` stage 1: diverged profile/record floors →
  `capability.floor_mismatch` naming the role and both deltas.
- `check` stage 2: init-seeded evidence without `probe_unix_seconds` →
  `identity.probe_evidence_absent` on plain `check`; absent under
  `--probe`; satisfied after a passing scripted probe refreshes it.
- `check` stage 8 (scripted probe): a failing role's identity read
  does not suppress later roles' reads (`probe_operations` lists every
  bound role); a capability `Unsupported`+`Denied` reports both axes;
  the review role's question set is the structural floor ∪ configured
  ∪ record floor.
- Record: `capabilities_required` naming `approve`/`request_changes`/
  `inline_comment` refuses at `capability_floor`/`workloop_config`.
- Launch gate: `reviewer_preflight` composes the same floor constant —
  moved to `workloop_core::identity` as the single source — no
  behavior change expected in the supervisor suite.

## 6. Explicitly out of scope

- Issue A (#835) — implementing the missing review operations
  (`post_inline_comment` etc.). This change makes requiring them
  detectably unsatisfiable until they exist.
- Issue B (#836) — app-token probe semantics (`credential.unresolvable`
  on the review binding's `command:` provider). The probe path is
  unchanged; diagnostics now isolate per role so its failure surface
  is fully reported.
- The issue's final acceptance criterion — one cross-component
  validation pass over the production-like credential/binding/probe
  path — lands after #835 and #836.
- `DispatchRefusal::ReviewerPermissionUnavailable` splitting at the
  launch gate — the launch-side refusal taxonomy stays as #321
  defined it; this change's independence guarantee is at `check`, the
  readiness surface the incident actually lacked.
