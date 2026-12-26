# Per-change security review — issue #871 (invariant evidence-reference validation)

- **Reviewed head**: `438037fc46f285fb9dacacb6293f09d7fe85b643` — the branch
  commit containing all reviewed code and regression tests for #871
  (validation, decision-time re-adjudication including the bound
  approved invariant-set body, retained-body root recording,
  bound-marker exclusions, mixed-claim settle, current-head revalidation,
  relative-root resolution, current-head unsubstantiated violation
  recheck, completion-gate re-adjudication, standing suppression for
  unsubstantiated violates claims gated on a valid stored judgment
  class, the `verification_result:` constructibility clarification,
  replay idempotency across classification recomputation,
  non-destructive default root recording, the `origin/main` merge
  (`01466059`, main tip `5294e86a`), and the
  completion-gate/legacy-root/invalid-classification/missing-set-body
  regression tests). This record lands in the follow-up record-only
  commit.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, restricted to the surfaces the diff
  touches.
- **Scope**: `crates/workloop-exec/src/invariant_evidence.rs` (evidence
  resolver and digest checks), `crates/workloop-core/src/invariant_evidence.rs`
  (decision-time resolver over `ReadView`),
  `crates/workloop-core/src/store.rs` (`ReadView` retained-body reads and
  `BodyCatalog::record_body_root`), `crates/workloop-core/src/work.rs`
  (pre-publication/current-head gates, standing violations,
  unjudged-evidence scan, completion evidence, marker exclusions),
  `crates/workloop-exec/src/assessment_v2.rs` (bind-time invalid
  conforms invalidation), `crates/workloop-exec/src/request_v2.rs`
  (staged verification-evidence and Fix failed-evidence filtering),
  `crates/workloop-exec/src/bodies.rs` (body-root recording),
  `crates/workloop-exec/src/supervisor.rs` (body-root recording before
  decisions), `crates/workloop-store/src/sqlite.rs` and
  `crates/workloop-store/src/retention.rs` (managed-root persistence and
  transaction-level retained-body resolution), plus `docs/v0.3.md` §6.1.
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `crates/workloop-exec/src/supervisor.rs` and adds new retained
  body file reads over CAS paths that carry Worker-report/evidence
  inputs; normative `docs/v0.3.md` §6.1 is updated alongside.
- **Verdict**: **pass** — no trust-boundary invariant is weakened, every
  reference validation fails closed, and all shadow-review findings on
  the diff are resolved in-change.

## What the change does

Invariant members may cite `artifact:`, `verification_result:`,
`verification_evidence:`, and `invariant_set:` references (#871). Each
reference is resolved against durable evidence, its canonical bytes and
digest recomputed, and bound to the reviewed artifact revision. Invalid
or missing references adjudicate the member inconclusive; an invalid
`conforms` reference invalidates the judgment report to
`report.unverifiable`, which takes the bounded recheck rather than
pausing a violation, publishing, or settling `invariant_unproven`.
Decision-time re-adjudication ensures stale collection-time facts cannot
be trusted once evidence changes.

## Invariants checked at the settling code

- **Closed reference types, fail-closed resolution.** Both resolvers
  accept only the four closed type prefixes
  (`crates/workloop-core/src/invariant_evidence.rs:185-200`,
  `crates/workloop-exec/src/invariant_evidence.rs:166-181`); unknown
  types, fabricated digests, wrong revisions/artifacts, missing bodies,
  catalog faults, and bound-marker rows return `Invalid` and adjudicate
  the member `Inconclusive`.
- **Artifact refs check the request binding plus the owning handoff or
  adopted row**, never a manifest reinterpretation
  (`crates/workloop-core/src/invariant_evidence.rs:202-232`,
  `crates/workloop-exec/src/invariant_evidence.rs:183-212`).
- **`verification_result:` rows recompute canonical bytes**, reject
  bound-marker environment digests, and bind exact artifact/produced
  (`crates/workloop-core/src/invariant_evidence.rs:234-252`,
  `crates/workloop-exec/src/invariant_evidence.rs:214-234`).
- **`verification_evidence:` bodies must be backed by a non-marker
  current result row and match the retained body digest, work, artifact,
  evidence id, kind, and produced revision**
  (`crates/workloop-core/src/invariant_evidence.rs:254-298`,
  `crates/workloop-exec/src/invariant_evidence.rs:236-291`). Request
  construction excludes bound-marker rows from staged check evidence and
  Fix repair evidence (`crates/workloop-exec/src/request_v2.rs:893-896`,
  `:1523-1529`).
- **`invariant_set:` bodies recompute the set wire digest and bind
  exact id/revision** (`crates/workloop-core/src/invariant_evidence.rs:300-321`,
  `crates/workloop-exec/src/invariant_evidence.rs:293-316`).
- **Retained-body reads are confined to the managed state root.** The
  transaction-level reader accepts only catalogue rows in `present`
  state, rejects empty/absolute/parent-traversing paths, reads under the
  recorded `body_root`, requires exact byte length, and verifies the
  content-addressed `retained-body-cas-v1` identity
  (`crates/workloop-store/src/sqlite.rs:4231-4277`,
  `crates/workloop-core/src/store.rs:1733-1753`). The body root is
  persisted on on-disk store open, including a relative database
  basename resolved against the absolute parent
  (`crates/workloop-store/src/sqlite.rs:516-553`, `:566-575`), by the
  supervisor before reporting/binding
  (`crates/workloop-exec/src/supervisor.rs:2879`, `:7250-7265`,
  `:7278`), and on `BodyStore::retain` including the existing-present
  early return (`crates/workloop-exec/src/bodies.rs:270-283`,
  `crates/workloop-store/src/retention.rs:3554-3565`). Missing or
  corrupt roots fail closed as absent, never as authority.
- **Decision-time re-adjudication removes stale verdict trust.** The
  pending and current-head gates plus the standing-violation scope
  revalidate the retained report body/request/evidence inside the
  deciding transaction (`crates/workloop-core/src/work.rs:3042-3081`,
  `:3178-3201`, `:3247-3314`, `:11755-11946`, `:11947-12002`,
  `:14512-14538`). The request-bound approved invariant-set body itself
  is also re-resolved and verified at decision time
  (`crates/workloop-core/src/invariant_evidence.rs:48-108`, `:159-174`),
  so an unavailable or corrupted set body is `unverifiable` even when
  no member cites refs. An unavailable report body, malformed member set, or
  invalid `conforms` reference is `unverifiable` and takes the bounded
  recheck; there is no wait for a fact that may never arrive, and a
  stale accepted-head `Assessment` cannot resurrect an invalidated
  standing violation—including a `violates` claim whose refs became
  unsubstantiated. A mixed negative report with an unsubstantiated
  `violates` claim and an honest `inconclusive` sibling pauses only on
  an undisposed substantiated violation, then rechecks before the
  `invariant_unproven` settle
  (`crates/workloop-core/src/work.rs:11857-11920`). Bound-marker rows
  are ignored by the unjudged-evidence scan
  (`crates/workloop-core/src/work.rs:13551-13562`), completion evidence
  (`:14933-14940`), and mechanical proof (`:10477-10493`), so placeholders
  can never substantiate a verdict.
- **Bind-time and collection-time parity.** Collection-time
  adjudication invalidates the report to `report.unverifiable` on
  invalid `conforms` references
  (`crates/workloop-exec/src/assessment_v2.rs:654-661`); bind-time
  validation never rewrites that stored `WorkerReport` classification —
  it refuses every member verdict and emits an incomplete empty
  `Assessment` (`crates/workloop-exec/src/assessment_v2.rs:926-934`), so
  no invalid id leaks as honest unproven evidence into `Assessment`.
  Decision-time gates therefore re-adjudicate the retained report refs
  independently.
- **No credential, mount, environment, frame, or containment change.**
  The diff adds no process spawn, env passthrough, mount plan, budget
  bound, or credential resolution; all new file reads are bounded
  catalogue-resolved CAS bodies under the state root, and Worker output
  continues to be treated as untrusted data.

## Findings and dispositions

- **Shadow-review verdicts `f0c07e4a4bec`, `af23e07c584a`** — invalid
  `conforms` refs in a Negative report could leak ids into
  `inconclusive_ids` and settle `invariant_unproven`. **Resolved** —
  collection-time adjudication downgrades any judgment report with an
  invalid `conforms` ref, with regression
  `invalid_conforming_evidence_in_a_negative_report_rechecks_not_unproven`
  and `a_substantiated_violation_with_invalid_conforms_rechecks_not_pause`.
- **Shadow-review verdicts `b24410f97f31`, `eb4d93dcee02`, `f41cf252ee64`,
  `7590fbc7f9a5`, `6edf9ef8be0f`** — bind-time invalid-conforms leak
  into `Assessment`; unreachable terminal-collection adjudication;
  artifact-ref docs mismatch; bound-marker `verification_evidence`
  citation; unjudged-evidence marker rows; completion/Fix marker rows;
  accepted-head standing violations; indefinite pre-publication wait;
  stale pre-publication verdict; missing body-root on upgrade.
  **Resolved in-change** — bind-time invalidation, dead-branch removal,
  doc/table alignment, marker filtering across staging/resolver/
  unjudged/completion/Fix, decision-time revalidation, and body-root
  persistence at open/supervisor/retain/reuse, with regression tests
  `bind_time_invalid_conforms_evidence_invalidates_the_report`,
  `bound_marker_verification_rows_are_not_staged_as_evidence`,
  `a_bound_marker_verification_evidence_ref_does_not_substantiate_a_violation`,
  `pre_publication_invalid_conforms_evidence_rechecks_not_pause`,
  `pre_publication_unavailable_report_body_rechecks_not_wait`,
  `a_bound_marker_terminal_row_never_counts_as_unjudged_conclusive_evidence`,
  `a_bound_marker_failed_row_is_not_fix_repair_evidence`, and
  `bodies::tests::retain_records_body_root_when_the_body_is_already_present`.
- **Shadow-review verdict `d1246fd5b9c1`** — missing per-change review
  record; mixed unsubstantiated `violates` + honest `inconclusive`
  sibling prematurely settling `invariant_unproven`. **Resolved** — this
  record and the recheck-first mixed-claim fix with regression
  `a_mixed_unsubstantiated_violation_and_unproven_sibling_rechecks`
  (`crates/workloop-core/src/work.rs:11857-11898`).
- **Shadow-review verdict `946d1f69ad17`** — standing violations
  resurrected stale accepted-head `Assessment` items after the fresh
  adjudication rejected them; decision-time validation missing on the
  CurrentHead gate; relative database basenames skipped managed-root
  recording; review-record citations wrong. **Resolved in-change** —
  standing scope drops invalidated report/Assessment evidence, the
  CurrentHead gate re-adjudicates and rechecks on unverifiable evidence,
  relative db paths resolve their absolute parent as body root
  (`crates/workloop-store/src/sqlite.rs:516-523`), and the citations here
  are corrected. Regression tests
  `a_later_invalidated_evidence_drops_current_head_standing_violation`
  and `sqlite::tests::a_relative_db_basename_resolves_to_the_absolute_current_directory`.
- **Shadow-review verdict `6b25044967a3`** — the CurrentHead gate only
  rechecked on `unverifiable` reports, letting a stale bound Negative
  Assessment pause `invariant_violation` after its cited violation
  evidence became invalid. **Resolved in-change** — the CurrentHead arm
  re-adjudicates report evidence and rechecks unsubstantiated `violates`
  claims once no substantiated violation remains, while a genuine
  substantiated violation still pauses; regression test
  `a_later_invalid_violation_evidence_rechecks_the_current_head`.
- **Shadow-review verdict `65de7fb980a9`** — the completion gate trusted
  a stored report class and bound Assessment on observation paths that
  skipped `maybe_publish`'s CurrentHead recheck, letting invalidated
  evidence settle a Succeeded outcome. **Resolved in-change** —
  `assess_completion` re-adjudicates the retained report refs and refuses
  completion on unverifiable or unsubstantiated claims
  (`crates/workloop-core/src/work.rs:14525-14538`).
- **Shadow-review verdict `3afdc4779da7`** — stale accepted-head
  standing violations were resurrected by a bound `Assessment` when a
  `violates` claim became unsubstantiated; §6.1 overstated the
  unresolved-reference path as always pausing-free. **Resolved
  in-change** — standing suppression now covers unsubstantiated
  `violates` claims on the current head, and the §6.1 wording states
  the mixed-disposition order explicitly; regression test
  `a_later_invalidated_evidence_drops_current_head_standing_violation`
  now exercises a direct `violates` ref invalidation.
- **Shadow-review verdict `bc6d1034154a`** — §6.1/table presented
  `verification_result:<row_id>` as a Worker-citable reference although
  staged InvariantCheck inputs expose only `VerificationEvidenceBody`
  (no `environment_digest`, `recorded_seq`, or full output). **Resolved
  in-change** — the table and module docs now state that
  `verification_result:`/`verification:` is accepted for durable
  coordinator-authored rows whose full row is on record, and Workers
  cite `verification_evidence:<evidence_id>`; the regression-test
  comment names the coordinator-authored row form.
- **Shadow-review verdict `9b53497ebb02`** — several review-record
  citations pointed at shifted lines. **Resolved in-change** — the
  mechanical-proof guards cite `work.rs:10477-10493`, collection-time
  invalidation cites `assessment_v2.rs:654-661` and bind-time `:926-934`,
  and the completion gate cites `work.rs:14525-14538`.
- **Shadow-review verdict `b5bc9b6d7986`** — replaying identical
  retained report bytes after evidence changed recomputed a different
  classification and emitted a spurious `WorkerReportConflict`;
  `SqliteStore::open` overwrote an explicit bodies root with the DB
  parent; one review-record citation pointed at `write_at`. **Resolved
  in-change** — shared `report_replay_matches` replays identical
  retained bytes across classification recomputation, store open
  records the default root with `INSERT OR IGNORE`, retaining an
  explicit `BodyStore` root across reopen, and the citation now names
  `bodies.rs:270-283`. Unit tests
  `report_v2::tests::report_replay_matches_identical_bytes_across_classification_changes`
  and `sqlite::tests::reopening_a_store_preserves_its_recorded_managed_body_root`.
- **Shadow-review status verdict `4b516397375a`** (11 kept-open findings
  on `95aa47f6`) — each finding is resolved in the code at the reviewed
  head: bind-time invalid-conforms invalidation, bound-marker exclusion
  from staged/check/completion/Fix evidence and the unjudged scan,
  body-root recording at store open/supervisor/retain, standing
  violation suppression under re-adjudication, decision-time
  re-adjudication on the CurrentHead and completion gates, replay
  idempotency across classification recomputation, non-destructive
  default body-root recording, and this per-change review record.
  **Resolved in-change** — this record, the missing direct regression
  tests `a_later_invalidated_evidence_never_settles_completion`
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:22927-23090`) and
  `opening_a_legacy_store_records_the_parent_default_body_root`
  (`crates/workloop-store/src/sqlite.rs:8833-8892`), and the
  `origin/main` merge (`01466059`).
- **Shadow-review verdict `f05e5334a56b`** — `standing_violations` let
  an `invalid`/failed report's retained bytes suppress a genuine bound
  accepted-head `Assessment` violation whenever the raw report parsed
  to an unverifiable or unsubstantiated adjudication; and the review
  record overstated bind-time report invalidation as collection-time
  parity. **Resolved in-change** — report suppression now requires the
  check's stored `WorkerReport` classification to be a valid judgment
  class (`crates/workloop-core/src/work.rs:3247-3314`), with regression
  test `an_invalid_report_classification_never_suppresses_a_bound_violation`
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:23099-23255`),
  and the parity wording now distinguishes collection-time report
  invalidation from bind-time empty-Assessment refusal.
- **Shadow-review verdict `11646179ffd5`** — decision-time report
  adjudication did not re-resolve the request's approved invariant-set
  body, so a `conforms` report with empty/artifact-only refs could still
  authorize publication or completion after the set body was reclaimed
  or corrupted. **Resolved in-change** — `adjudicate_report_body` now
  fails closed `unverifiable` unless the request-bound set body still
  resolves and verifies (`crates/workloop-core/src/invariant_evidence.rs:48-108`,
  `:159-174`), with regression tests
  `a_missing_invariant_set_body_never_publishes_a_pending_revision`
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:23262-23364`) and
  `a_missing_invariant_set_body_never_settles_completion`
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:23371-23484`).
- **Residual risk**: a same-UID writer that can rewrite the state root
  or `store_meta` is outside the v0.3 trust boundary (`AGENTS.md`
  Out of scope); retained-body checks detect accidental corruption and
  catalogue/path mismatch, not a hostile local writer.
- **Residual risk**: legacy/synthetic `WorkerReport` facts with no
  retained report body and no enumerated claim ids keep the
  stored-classification path; real v2 collections retain their report
  body and always re-adjudicate.
