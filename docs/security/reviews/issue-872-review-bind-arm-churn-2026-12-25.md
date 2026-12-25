# Per-change security review — issue #872 (review assessment bind liveness and `binding_unresolvable` coverage decline)

- **Reviewed head**: `991d4ca9cad01d37c67599f3aeba2b077e7dc5c0` on
  `issue-872-agent` (PR #875). This record file is an uncommitted
  working-tree addition from the `shadow-verdict-fix` session and must
  be committed with PR #875; it is not covered by that code pin.
- **Review date**: 2026-12-25.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, restricted to the touched surfaces;
  machine shadow-review verdict `f1ec2ee1f89f` on `991d4ca9` (one docs
  finding) and an independent pi manifest-conformance review (two
  findings in round 1, one manifest-disclosure finding in round 2, and
  no findings in the final round), dispositioned below.
- **Scope**:
  - `crates/workloop-exec/src/supervisor.rs` (`run_once_scoped` early
    assessment bind),
  - `crates/workloop-core/src/arm.rs`
    (`binding_unresolvable_still_holds`),
  - `crates/workloop-core/src/coverage.rs` (`classify_coverage`
    `declined` branch),
  - `crates/workloop-exec/tests/request_v2_dispatch.rs` and
    `crates/workloop-store/tests/contract_review_arms.rs` regression
    tests,
  - `docs/review-arming.md` coverage-class wording.
- **Required tier**: `docs/security/review-policy.md:33-47` "Review
  required" — the diff touches
  `crates/workloop-exec/src/supervisor.rs`, a named trust-boundary
  surface. A record is kept because the tier requires it and the
  shadow review produced a finding.
- **Verdict**: **pass** — no claimed security invariant is weakened; the
  diff adds no credential, containment, mount, environment, frame,
  worker-output or host-effect path, and the one shadow-review finding
  (missing review record) is resolved by this file.

## What the change does

`Supervisor::run_once_scoped` now binds finished `InvariantCheck` /
`Review` assessment evidence at the start of each pass before any
deadline-gated loop runs (`supervisor.rs:2252-2259`); the end-of-pass
bind remains (`supervisor.rs:2284`). A finished Worker report whose
round previously stayed unsealed when the tick deadline cut every
end-of-pass bind now binds while the Execution is still nonterminal.

`classify_coverage` now classifies a newest
`dropped{binding_unresolvable}` arm as `CoverageClass::Declined` when the
binding is still unresolvable and the change is still lane-plausible
(`coverage.rs:251-275`), using the same binding-resolution predicates as
the arm gate (`arm.rs:1555-1603`). The condition is re-evaluated each
scan, so a later binding write un-declines the head.

## Invariants checked at the settling code

- **Binding still trusts no Worker claim and keeps its exact-target
  gates.** The early call invokes the same
  `bind_v2_assessments_scoped` path
  (`supervisor.rs:2863-2900`) over `nonterminal_executions()` and only
  `InvocationState::Done` `InvariantCheck`/`Review` Invocations
  (`supervisor.rs:2874-2894`), delegating to
  `crate::assessment_v2::bind` (`supervisor.rs:2895`). That bind still
  requires the validated v2 request body, accepted `WorkerReport`
  classification, exact current target/branch revision, and recorded
  acknowledged handoff base; nothing in this diff relaxes those checks
  or lets a report mark its own assessment complete.
- **The non-deferrable bind is bounded and performs no launch, signal or
  host effect.** With `deadline: None` the loop has no deadline break,
  but its work is bounded by the store's nonterminal Executions and
  their done assessment Invocations (`supervisor.rs:2874-2900`). Each
  bound fact is ingested through `self.report` (store observation
  ingest only). The launch, poll, report-collection, stop, remote-drive,
  handoff and recovery loops keep their existing deadline gates
  (`supervisor.rs:2260-2291`), so the early bind cannot extend any
  authorized worker runtime or skip a stop/protective decision.
- **Idempotent delivery prevents duplicate evidence.** `self.report`
  derives a deterministic delivery id from request id + tag + serialized
  fact (`supervisor.rs:7230-7258`; unchanged), so
  running the bind at pass start and again at pass end cannot duplicate
  `Review`/`Assessment` observations or re-seal an identical round.
- **Fail-closed binding and arm emission are unchanged.** The guard
  before `CoverageClass::Declined` requires the latest arm to be
  `Dropped` with `closed_reason == "binding_unresolvable"`
  (`coverage.rs:261-274`); any other drop still re-arms under the
  existing bounded path. `binding_unresolvable_still_holds` returns
  `false` as soon as a durable `change_binding` or `attribute_change`
  fallback resolves (`arm.rs:1593-1602`), so a resolvable binding is
  never suppressed and still re-arms (pinned by
  `contract_review_arms.rs:853-867`).
- **Declining only suppresses a doomed re-emit; it grants no authority.**
  `CoverageClass::Declined` writes only the per-head coverage evidence
  and emits no arm or host effect (`coverage.rs:269-273`,
  `coverage.rs:507-520`); the pre-existing gate would have deferred and
  dropped any re-emitted arm on the same `binding_unresolvable`
  predicate. No adoption, binding, credential, publication or PR write
  is added.
- **No credential, mount, env, frame, or `out/` surface
  changes.** The diff adds no file read/write path, subprocess, mount,
  environment passthrough, frame format, provider resolution or
  worker-output whitelist member; `docs/review-arming.md:380-390` only
  documents the new `declined` reason.
- **Regression tests cover both sides of the liveness change.**
  `a_review_report_binds_before_a_past_deadline_cuts_the_pass`
  (`request_v2_dispatch.rs:13937-13981`) asserts a pending complete
  Review binds and seals a round even when the pass deadline is already
  spent, while still reporting the deadline cut.
  `a_binding_unresolvable_drop_declines_the_unchanged_head`
  (`contract_review_arms.rs:825-868`) asserts repeated scans decline
  without minting arms and a later binding write re-arms;
  `a_binding_unresolvable_decline_lifts_on_attribute_change_fallback`
  (`contract_review_arms.rs:870-905`) covers the `attribute_change`
  fallback un-decline as well.

## Findings and dispositions

- **Shadow-review verdict `f1ec2ee1f89f` (docs) — missing per-change
  security-review record for the required-tier `supervisor.rs` diff.
  Resolved** — this record is added to the branch working tree and
  covers the `supervisor.rs` deadline exemption and the arm/coverage
  predicate changes.
- **Pi manifest review (`FIND-001`) — the manifest claimed the review
  record was in the pinned diff while the record is a working-tree
  addition. Resolved** — the manifest now states the record is to be
  committed with PR #875 and is not part of the `991d4ca9` code pin;
  this record is kept in the same working tree for that commit.
- **Pi manifest review (`FIND-002`) — the `attribute_change` fallback
  un-decline path had no regression test. Resolved** — added
  `a_binding_unresolvable_decline_lifts_on_attribute_change_fallback`
  (`contract_review_arms.rs:870-905`), which seeds a dropped
  `binding_unresolvable` arm, confirms the decline, records a
  `change_head` observation naming the Work, and asserts the next scan
  re-arms the head.
- **Pi manifest review round 2 (`FIND-001`) — the manifest listed the
  working-tree fallback regression test without disclosing it is not in
  the `991d4ca9` diff. Resolved** — the manifest `unknowns` and the
  `contract_review_arms.rs` changed-file role now disclose both the
  review record and the fallback test as working-tree additions to be
  committed with PR #875.
- **Implementer self-review — no blocking security findings.** No
  credential, launch, containment, egress, frame, or untrusted-read-back
  surface is touched; the non-deferrable bind is bounded to store
  observation ingest on nonterminal Executions' done assessment
  Invocations, and the coverage decline grants no authority and
  re-evaluates the binding each scan.

## Accepted residues

- Assessment binding at pass start with `deadline: None` can consume a
  bounded amount of a pass after the tick deadline was already reached;
  the work is store/CAS reads plus idempotent observation ingest over
  nonterminal Executions' done assessment Invocations, not worker
  launch/signal or host I/O. All deadline-gated loops still check the
  same deadline afterward (`supervisor.rs:2260-2291`).
- A change with no durable binding and no lane branch evidence remains
  lane-plausible and therefore declined rather than adopted; this matches
  the pre-existing gate's `binding_unresolvable` deferral and changes
  only regeneration volume, not the adoption decision.
