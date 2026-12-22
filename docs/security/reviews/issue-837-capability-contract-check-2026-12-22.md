# Per-change security review — issue #837 (production review capability contract validation)

- **Reviewed head**: the `issue-837-agent` branch's working diff at
  review time; the record file itself is not covered by the pin.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md` and the `AGENTS.md` invariants,
  plus one independent review round (verdict — the self-review
  subagent pass whose findings' dispositions are recorded below).
- **Scope**: `crates/workloop-core/src/identity.rs`,
  `crates/workloop-config/src/{lib,profile,preflight}.rs`,
  `crates/workloop-cli/src/main.rs`,
  `crates/workloop-exec/src/supervisor.rs`, the contract-test updates
  under `crates/workloop-config/tests/` and
  `crates/workloop-cli/tests/`, and the normative text in
  `docs/installation-config.md`.
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `crates/workloop-exec/src/supervisor.rs` and
  `docs/installation-config.md`, both named trust-boundary surfaces.

## Invariants checked at the check/probe boundaries

- **A change that adds a check is reviewed for fail-closed behavior on
  its own error paths.** Every new diagnostic is a refusal, never a
  degraded pass: `capability.unsatisfiable` fails stage 1 before any
  adapter or credential is consulted; `capability.floor_mismatch`
  compares resolved `HostCapability` sets so a misspelling can never
  launder a divergence into agreement; `identity.probe_evidence_absent`
  fails stage 2 on plain `check` when no recorded `--probe` pass exists.
  The probe-stage rewrite preserves fail-closed semantics under
  collect-all: `refresh_identity_evidence` — the only write the stage
  performs — runs only when `diagnostics.is_empty()`, so a partially
  failed probe can never stamp readiness evidence
  (`preflight.rs` `stage_probe`; test `probe_reports_support_and_grant_
  axes_independently` asserts the collect, and the refresh gate is the
  load-bearing line of that path).
- **Support and grant stay separate axes.** The probe stage evaluates
  `status.support` and `status.grant` in independent matches —
  `unsupported` never masquerades as `denied`, an unreadable axis stays
  `unknown`, and a single answer failing both axes surfaces both
  diagnostics. This matches the contract's three-axis model
  (`docs/repository-host-contract.md`: host vocabulary, adapter
  implementation, credential grant) and never collapses a `denied`
  into an `unsupported` verdict that would misdirect the repair actor.
- **Readiness evidence is recorded, never assumed.** A plain `check`
  requires `probe_unix_seconds` per bound role; only a passing
  `check --probe` writes it (`refresh_identity_evidence`), and a failed
  or never-run probe leaves it absent so the next plain check still
  refuses. The marker carries no permission semantics — it is the
  recorded fact that the opt-in probe passed — matching the existing
  `observed_unix_seconds` evidence rule (negative values refuse at
  load, `profile.rs:835`).
- **The structural floor moved, never changed.** The review-lane
  structural floor relocated from `supervisor.rs` to
  `workloop-core::identity::REVIEW_LANE_STRUCTURAL_FLOOR` so the
  `check --probe` question set and the supervisor's launch gate read
  one source — the five capabilities are byte-identical, and the
  supervisor's gate composition (structural ∪ record floor) is
  unchanged. This is a "refactor inside a reviewed surface" per
  `review-policy.md` "Review not required", noted here for the diff
  boundary; the const move itself introduces no new behavior.
- **No new credential or secret path.** The diff adds no credential
  provider, no env passthrough, no mount, no file write outside the
  existing `refresh_identity_evidence` TOML rewrite (already the
  probe's sanctioned evidence write), and no diagnostic echoes a
  credential reference — the new diagnostics name roles, capability
  names, and config keys only.

## Findings and dispositions

- **Self-review round — `probe_question_set` deduplicated by raw
  string, so alias spellings (`mark_ready`/`ready`) could double-ask
  one logical capability** (`preflight.rs`). **Resolved** — the
  question set dedupes on the resolved `HostCapability` and reports
  the canonical spelling, matching the `floor_mismatch` comparison's
  normalization; test `probe_question_set_dedupes_alias_spellings`
  pins it.
- **Self-review round — missing per-change review record** (this
  file). **Resolved** — this record.
- **Self-review round — the negative `probe_unix_seconds` refusal had
  no dedicated test** (`profile.rs:835`). **Resolved** —
  `a_negative_probe_time_refuses_at_load` pins the load refusal.

## Accepted residues

- **`capability.unsatisfiable` is a configuration defect, not a probe
  outcome** — a required capability naming a contract operation with
  no `HostAction` variant (HC-OPT-01/03/04: `approve`,
  `request_changes`, `inline_comment`) can never be satisfied by any
  transport, so it refuses at stage 1 without consulting the adapter.
  The disposition and the operator-facing requirement change it
  implies are recorded in
  `docs/required-capability-reconciliation.md` §D-6 and carried as the
  operator sign-off in the PR description.
- **The final cross-component acceptance criterion remains deferred**
  to the follow-up pass after #835/#836 land — out of scope for this
  branch by the issue's own dependency note; no new risk is accepted,
  the verification simply has not run.
- **A record floor entry for a role keying an unknown capability is
  `config.invalid`, not `capability.unknown`** — consistent with the
  record read's own refusal at `workloop_config()`; the check never
  reaches the probe over an unparseable requirement.

## Verdict

**PASS** — the diff adds refusals at the correct boundaries, preserves
the support/grant axis separation, records readiness evidence only on
a passing probe, and introduces no new credential, mount, env, or
file-write surface. All findings are resolved in the same change.

## Follow-up round — shadow verdict 2a63b1489ef1 (e555606ca889)

The PR-branch shadow review of the landed change reported four
findings; dispositions and the fixes in this round:

- **security — a failed `check --probe` left a stale `probe_unix_seconds`
  marker** (preflight.rs). **Defect; fixed.** The refresh gate already
  refused to stamp evidence on a failing run, but a marker recorded by
  an *earlier* passing probe survived a later failing probe, so a plain
  `check` afterwards still passed readiness on contradicted evidence.
  Fix: a failing probe run (including a requested `--probe` with no
  wired backend) now clears every recorded marker via
  `clear_probe_readiness` — the same atomic, loader-validated rewrite
  path the refresh uses, marker-only (observed identity fields stay),
  no-op byte-identical when no marker exists, and a clear failure
  surfaces as `identity.evidence_refresh` without turning the failed
  run into a pass. Test
  `a_failing_probe_clears_a_stale_readiness_marker` pins the clear, the
  observed-field retention, the unavailable-backend clear, and the
  byte-identical no-op.
- **bug — a record floor entry keyed with an empty list bypassed
  `capability.floor_mismatch`** (preflight.rs). **Defect; fixed.** The
  comparison tested `record_names.is_empty()`, conflating a keyed
  `review = []` floor-of-nothing with an absent entry, so it silently
  diverged from a non-empty profile floor. Fix: presence of the role
  key decides the comparison, not emptiness. Test
  `a_keyed_empty_record_floor_diverges_from_a_non_empty_profile_floor`
  pins the divergence, the both-sides-empty agreement, and that an
  absent role key stays a non-divergence.
- **docs — stage-8 text overclaimed probe parity**
  (installation-config.md). **Defect; fixed.** The text claimed the
  probe asks "the same union the launch gate asks" and "proves exactly
  what dispatch will demand" for every bound role, contradicting the
  design note's accepted F-7 asymmetry (`publication` has no
  launch-side floor consumer). Fix: the text now states the union
  matches the launch-gate composition for the lanes that have one and
  names the F-7 asymmetry explicitly.
- **docs — walkthrough init echo bound a different actor than the
  captured transcripts** (skill-walkthrough.md). **Defect; fixed.** The
  captured setup transcripts name `matrix-publisher`; the init command
  echo bound `taisan-publisher`, breaking the verbatim single-run
  claim. Fix: the command line now binds the captured run's actor, and
  `walkthrough_init_command_binds_the_actor_the_captured_transcripts_name`
  pins the consistency so a rewritten echo fails the doc check.

No new credential, mount, env, or file-write surface is introduced by
this round: `clear_probe_readiness` writes only the installation-owned
config under the existing atomic publish path, and the new diagnostics
name roles, capabilities, and config keys only.

## Follow-up round — shadow verdict 4f527fe441d0 (e6295c5b06f0)

Two documentation findings; both fixed with no behavior change:

- **docs — stage-8 probe union overstated launch-gate parity**
  (installation-config.md stage 8, required-capability-reconciliation
  D-3, and the code doc comments that repeated the claim in
  preflight.rs / identity.rs / main.rs / supervisor.rs). **Defect;
  fixed.** The probe asks the structural floor ∪ the profile's
  `[capabilities.required].<role>` ∪ the record's
  `capabilities_required.<role>`, while the launch gate composes the
  structural floor ∪ the record floor only, and only for the lanes
  with a launch-side floor consumer (`review`/`discussion`). The two
  agree for a `review`/`discussion` role the record keys (stage 1
  requires the two configured floors to agree there) and differ when
  the record omits a role's floor entry: the probe is then stricter
  than dispatch. The text now says so.
  Behavior (probe_question_set) is unchanged.
- **docs — U7.4 evidence date stale** (evidence/u7.4.md). **Defect;
  fixed.** The "Evidence recorded (UTC)" row kept the superseded
  2026-12-16 initial capture date while the record cites #837
  fix-round commits and #837 readiness-gate transcripts; it now
  records 2026-12-21 (the readiness-gate re-capture, matching the
  #837 incident date) and notes the initial capture date.

## Follow-up round — shadow verdict e7d42e33a178 (0bae458690cc)

Two findings; both fixed. The first is a behavior change on the
probe-evidence surface, recorded here against the original round's
invariants:

- **security — the failed-probe readiness-marker clear was
  best-effort** (preflight.rs). **Defect; fixed.** When the failing
  run's `clear_probe_readiness` could not write the config (an
  unwritable config directory, for example), the stale
  `probe_unix_seconds` survived and a later plain `check` passed
  readiness on the contradicted evidence. Fix: evidence maintenance
  is never best-effort — a probe run that cannot leave the readiness
  evidence in its intended written state records the contradiction
  durably in the state root (`probe-evidence-invalidated.<config>
  .json`, named by a stable digest of the config path; bounded
  fixed-shape content — the config path and the time, no secret
  material; published by a same-directory rename), and a plain
  `check` refuses readiness per bound role while the marker stands
  (`identity.probe_evidence_invalidated`). A probe run that fully
  maintains the evidence (a passing refresh, or a failing run whose
  clear succeeded) lifts the marker; a run failing before the probe
  stage writes none. Read semantics stay stage-ordered: a marker the
  run cannot inspect because the state root itself is unusable
  (unsearchable, not a directory) defers to the paths stage's own
  refusal, while an unreadable marker over a usable root reads as
  standing. Test
  `a_failed_probe_that_cannot_clear_the_marker_invalidates_readiness_durably`
  pins the whole closure (read-only config dir → clear failure +
  named diagnostic → durable marker → plain check refuses even after
  the dir is writable again → passing probe lifts it → plain check
  passes); `a_failing_probe_clears_a_stale_readiness_marker` and
  `a_probe_run_failing_before_the_probe_stage_leaves_the_recorded_marker`
  pin that a successful clear and an early-stage failure write no
  marker. Residual: if the state root cannot be written either (disk
  full), the marker cannot be recorded — the run still fails loudly
  with `identity.evidence_refresh`.
- **docs — the shipped skill's setup sequence listed plain `check`
  before `check --probe`** (skills/taisan/SKILL.md). **Defect;
  fixed.** The setup blocks now run `check --probe` (the readiness
  bootstrap) first and show the plain `check` after it, with prose
  noting the plain check fails `identity.probe_evidence_absent`
  until the probe recorded evidence. The fenced command blocks are
  unchanged in shape, so the skill-path argument parsing in
  `skill_mapping.rs` / `u74_matrix.rs` is unaffected.

New-surface note for this round: `check` gains one write — the
bounded state-root invalidation marker, written only when the config
cannot carry the evidence update. It contains no secret material, is
bounded to a fixed shape, is published by rename, and never turns a
failing run into a pass.

## Follow-up round — shadow verdict d97a4cd83670 (76aec25c22fe)

Two findings, both fixed:

- **bug — the readiness marker was not bound to the configuration the
  probe verified** (preflight.rs, profile.rs). **Defect; fixed.** A
  plain `check` trusted any recorded `probe_unix_seconds`, so editing
  the credential reference or a required-capability floor after a
  passing probe left `check` green on an unprobed configuration. Fix:
  `identity_evidence.<role>.probe_binding` records a tagged SHA-256
  (the repo's `workloop_core::domain::sha256_hex` convention) over
  the role's bound actor, credential reference (the reference string,
  never the value), canonical host instance and the resolved
  capability question set (canonical names, sorted — alias spellings
  share one digest). A plain `check` recomputes it from the current
  configuration and refuses `identity.probe_evidence_stale` when the
  recorded binding is absent or differs; a passing refresh writes it
  alongside `probe_unix_seconds`; the failed-probe clear removes both;
  the loader refuses a malformed binding (not a 64-hex digest). The
  binding adds no secret material: the credential reference is the
  operator-declared reference, never a resolved value, and the digest
  is one-way. Tests
  `plain_check_refuses_probe_evidence_recorded_for_a_different_configuration`
  and `a_malformed_probe_binding_refuses_at_load` pin it.
- **bug — the invalidation marker was keyed by the raw config path**
  (preflight.rs). **Defect; fixed.** A symlinked or differently
  spelled absolute config path hashed to a different marker name, so
  a plain `check` could miss a standing invalidation. Fix:
  `probe_invalidation_path` keys the marker by the canonicalized
  config path (`std::fs::canonicalize`, falling back to the lexical
  absolute path when the config cannot be resolved) and uses the
  tagged SHA-256 instead of the ad-hoc FNV digest; the marker body
  records the canonical path. Test
  `the_invalidation_marker_is_keyed_by_the_canonical_config_path`
  pins the symlink spelling finding the same standing invalidation.

Residual noted: the binding covers the credential reference string
and the capability question set, not the credential value behind the
reference (which `check` never reads) — rotating the secret in place
keeps the binding, matching the same-actor-renewal rule.

## Follow-up round — shadow verdict f32ff8ec53d8 (0d673547a574)

Two findings; both fixed:

- **security — `probe_binding_digest` omitted the host adapter and the
  probed repository** (preflight.rs). **Defect; fixed.** The probe
  reads `repository` from `identity_evidence.<role>.repository` and routes
  the probe backend by `hosts.<h>.adapter` (only a `github` host gets
  `GithubProbe`), so changing either after a passing probe left `check`
  green on an unprobed configuration. Fix: the binding digest now covers
  every probe input — role, bound actor, host adapter id, canonical host
  instance, pinned probed repository, credential reference and the
  canonical sorted capability question set. The stale diagnostic names
  the adapter / pinned repository as well as the credential reference
  and floor. Tests: two new legs in
  `plain_check_refuses_probe_evidence_recorded_for_a_different_configuration`
  (adapter swap stales both roles; re-pointing the pinned repository
  stales that role only) pin it.
- **docs — the documented check-pass fixture had `probe_unix_seconds`
  without `probe_binding`** (`fixtures/v0.3-doc/profile/config.toml`).
  **Defect; fixed.** The fixture now carries `probe_binding` for all
  three roles matching `probe_binding_digest` over its own
  configuration, so a plain `check` on the documented fixture agrees
  with `out-check-pass.json`. Pinned by
  `the_v03_doc_fixture_profile_carries_matching_probe_bindings`; the
  README provenance row notes the hand-seeded readiness evidence.

No new credential, mount, env or file-write surface: the digest only
extends its canonical input string, and the fixture change is record
data.
