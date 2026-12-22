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
