# Per-change security review — issue #871 (invariant evidence-reference validation)

- **Reviewed head**: `843c820ab23868c4e85da7389ccfd6060523d905` — the branch
  commit containing all reviewed code and regression tests for #871
  (validation, decision-time re-adjudication, retained-body root
  recording, bound-marker exclusions, and the mixed-claim settle fix).
  This record lands in the follow-up record-only commit.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, restricted to the surfaces the diff
  touches.
- **Scope**: `crates/workloop-exec/src/invariant_evidence.rs` (evidence
  resolver and digest checks), `crates/workloop-core/src/invariant_evidence.rs`
  (decision-time resolver over `ReadView`),
  `crates/workloop-core/src/store.rs` (`ReadView` retained-body reads and
  `BodyCatalog::record_body_root`), `crates/workloop-core/src/work.rs`
  (pre-publication gate, standing violations, unjudged-evidence scan,
  completion evidence, unrelated marker exclusions),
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
  (`crates/workloop-core/src/invariant_evidence.rs:113-127`,
  `crates/workloop-exec/src/invariant_evidence.rs:174-190`); unknown
  types, fabricated digests, wrong revisions/artifacts, missing bodies,
  catalog faults, and bound-marker rows return `Invalid` and adjudicate
  the member `Inconclusive` (`adjudicated_verdict`).
- **Artifact refs check the request binding plus the owning handoff or
  adopted row**, never a manifest reinterpretation
  (`crates/workloop-core/src/invariant_evidence.rs:181-211`,
  `crates/workloop-exec/src/invariant_evidence.rs:392-423`).
- **`verification_result:` rows recompute canonical bytes**, reject
  bound-marker environment digests, and bind exact artifact/produced
  (`crates/workloop-core/src/invariant_evidence.rs:213-231`,
  `crates/workloop-exec/src/invariant_evidence.rs:213-231`).
- **`verification_evidence:` bodies must be backed by a non-marker
  current result row and match the retained body digest, work, artifact,
  evidence id, kind, and produced revision**
  (`crates/workloop-core/src/invariant_evidence.rs:233-277`,
  `crates/workloop-exec/src/invariant_evidence.rs:231-285`). Request
  construction excludes bound-marker rows from staged check evidence and
  Fix repair evidence (`crates/workloop-exec/src/request_v2.rs:893-896`,
  `:1524-1531`).
- **`invariant_set:` bodies recompute the set wire digest and bind
  exact id/revision** (`crates/workloop-core/src/invariant_evidence.rs:279-299`,
  `crates/workloop-exec/src/invariant_evidence.rs:287-312`).
- **Retained-body reads are confined to the managed state root.** The
  transaction-level reader accepts only catalogue rows in `present`
  state, rejects empty/absolute/parent-traversing paths, reads under the
  recorded `body_root`, requires exact byte length, and verifies the
  content-addressed `retained-body-cas-v1` identity
  (`crates/workloop-store/src/sqlite.rs:4168-4258`,
  `crates/workloop-core/src/store.rs:1687-1723`). The body root is
  persisted on on-disk store open (`crates/workloop-store/src/sqlite.rs:522-538`,
  `:546-554`), by the supervisor before reporting/binding
  (`crates/workloop-exec/src/supervisor.rs:2862`, `:7236-7248`,
  `:7261`), and on `BodyStore::retain` including the existing-present
  early return (`crates/workloop-exec/src/bodies.rs:186-203`,
  `crates/workloop-store/src/retention.rs:3137-3146`). Missing or
  corrupt roots fail closed as absent, never as authority.
- **Decision-time re-adjudication removes stale verdict trust.** The
  pending gate and standing-violation scope revalidate the retained
  report body/request/evidence inside the deciding transaction
  (`crates/workloop-core/src/work.rs:3019-3060`, `:3148-3164`,
  `:11551-11573`). An unavailable report body, malformed member set, or
  invalid `conforms` reference is `unverifiable` and takes the bounded
  recheck; there is no wait for a fact that may never arrive. A mixed
  negative report with an unsubstantiated `violates` claim and an honest
  `inconclusive` sibling rechecks before the `invariant_unproven` settle
  (`crates/workloop-core/src/work.rs:11667-11705`). Bound-marker rows are
  ignored by the unjudged-evidence scan (`crates/workloop-core/src/work.rs:13290-13300`),
  completion evidence (`:14652-14662`), and mechanical proof
  (`:10264-10284`), so placeholders can never substantiate a verdict.
- **Bind-time and collection-time parity.** Both paths invalidate the
  report to `report.unverifiable` on invalid `conforms` references
  (`crates/workloop-exec/src/assessment_v2.rs:626-683`, `:889-907`),
  so no invalid id leaks as honest unproven evidence into `Assessment`.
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
  (`crates/workloop-core/src/work.rs:11667-11705`).
- **Residual risk**: a same-UID writer that can rewrite the state root
  or `store_meta` is outside the v0.3 trust boundary (`AGENTS.md`
  Out of scope); retained-body checks detect accidental corruption and
  catalogue/path mismatch, not a hostile local writer.
- **Residual risk**: legacy/synthetic `WorkerReport` facts with no
  retained report body and no enumerated claim ids keep the
  stored-classification path; real v2 collections retain their report
  body and always re-adjudicate.
