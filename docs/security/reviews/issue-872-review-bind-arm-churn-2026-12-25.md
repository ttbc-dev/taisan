# Per-change security review — issue #872 (review assessment bind liveness and `binding_unresolvable` coverage decline)

- **Reviewed heads**: `f4f72428ba3808bb1f9bc64a96c49ade1543306e` on
  `issue-872-agent` (PR #875), the commit shadow verdict
  `f2f391ca795b` reviewed, plus its child follow-up commit on PR #875,
  which carries the fixes for that verdict, the added regression tests,
  and this record revision. Line citations below refer to that
  follow-up tree.
- **Review date**: 2026-12-25.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, restricted to the touched surfaces;
  machine shadow-review verdicts `f1ec2ee1f89f` on `991d4ca9` (one docs
  finding) and `f2f391ca795b` on `f4f72428` (two bugs, one docs), plus an
  independent pi manifest-conformance review (final round no findings),
  dispositioned below.
- **Scope**:
  - `crates/workloop-exec/src/supervisor.rs` (`run_once_scoped` early
    assessment bind and its deferred error handling, end-of-pass bind),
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
  surface. A record is kept because the tier requires it and the shadow
  reviews produced findings.
- **Verdict**: **pass** — no claimed security invariant is weakened; the
  diff adds no credential, containment, mount, environment, frame,
  worker-output or host-effect path, and every shadow-review finding on
  the PR is dispositioned below.

## What the change does

`Supervisor::run_once_scoped` binds finished `InvariantCheck` /
`Review` assessment evidence at the start of each pass before any
deadline-gated loop runs (`supervisor.rs:2252-2262`); the end-of-pass
bind remains (`supervisor.rs:2288`). A finished Worker report whose
round previously stayed unsealed when the tick deadline cut every
end-of-pass bind now binds while the Execution is still nonterminal.
Both bind outcomes are captured and propagated only after the pass's
protective and recovery loops complete (`supervisor.rs:2263-2300`), so
a corrupt or unreadable assessment report can de-grade the evidence
step without skipping stop, poll, collection, remote, handoff or
recovery supervision.

`classify_coverage` classifies a newest
`dropped{binding_unresolvable}` arm as `CoverageClass::Declined` when no
binding resolves to a live Work and bound Execution (`coverage.rs:253-277`):
no durable binding and no fallback on a lane-plausible change, a binding
or fallback naming a missing Work, or a bound Work with no Execution
(`arm.rs:1583-1607`). The condition is re-evaluated each scan, so a later
binding/Work/Execution write un-declines the head.

## Invariants checked at the settling code

- **Binding still trusts no Worker claim and keeps its exact-target
  gates.** The early call invokes the same
  `bind_v2_assessments_scoped` path
  (`supervisor.rs:2872-2912`) over `nonterminal_executions()` and only
  `InvocationState::Done` `InvariantCheck`/`Review` Invocations
  (`supervisor.rs:2883-2903`), delegating to
  `crate::assessment_v2::bind` (`supervisor.rs:2904`). That bind still
  requires the validated v2 request body, accepted `WorkerReport`
  classification, exact current target/branch revision, and recorded
  acknowledged handoff base; nothing in this diff relaxes those checks
  or lets a report mark its own assessment complete.
- **The non-deferrable bind is bounded, performs no launch, signal or
  host effect, and its fault never skips protective supervision.** With
  `deadline: None` the loop has no deadline break, but its work is
  bounded by the store's nonterminal Executions and their done
  assessment Invocations (`supervisor.rs:2883-2912`). Each bound fact is
  ingested through `self.report` (store observation ingest only). The
  early bind result is captured before the pass body, and the late bind
  result is likewise captured (`supervisor.rs:2262`, `2288`); both are
  returned only after `consume_requests`, `poll_invocations`,
  `collect_deferred_reports`, `drive_stops`, `drive_remote`,
  `drive_handoffs`, `run_recovery` and the isolation/io sweeps have run
  under their existing deadline gates (`supervisor.rs:2263-2300`). A
  corrupt retained report therefore cannot wedge a stop or recovery
  decision, and the fault stays visible on return.
- **Idempotent delivery prevents duplicate evidence.** `self.report`
  derives a deterministic delivery id from request id + tag + serialized
  fact (`supervisor.rs:7230-7258`; unchanged), so running the bind at
  pass start and again at pass end cannot duplicate
  `Review`/`Assessment` observations or re-seal an identical round.
- **Fail-closed binding and arm emission are unchanged.** The guard
  before `CoverageClass::Declined` requires the latest arm to be
  `Dropped` with `closed_reason == "binding_unresolvable"`
  (`coverage.rs:263-276`); any other drop still re-arms under the
  existing bounded path. `binding_unresolvable_still_holds` mirrors every
  gate deferral cause (`arm.rs:1154-1158`, `1190-1206`): it returns
  `false` only when a durable or fallback binding resolves to a live
  Work and bound Execution (`arm.rs:1591-1607`), so those resolved
  shapes still re-arm (pinned by `contract_review_arms.rs:853-867` and
  `:870-905`), while missing-Work and no-Execution shapes stay declined
  and un-decline once the Work/Execution resolves (pinned by
  `contract_review_arms.rs:907-1033`).
- **Declining only suppresses a doomed re-emit; it grants no authority.**
  `CoverageClass::Declined` writes only the per-head coverage evidence
  and emits no arm or host effect (`coverage.rs:274-276`,
  `coverage.rs:507-520`); the pre-existing gate defers and drops a
  re-emitted arm on the same `binding_unresolvable` predicate. No
  adoption, binding, credential, publication or PR write is added.
- **No credential, mount, env, frame, or `out/` surface changes.**
  The diff adds no file read/write path, subprocess, mount, environment
  passthrough, frame format, provider resolution or worker-output
  whitelist member; `docs/review-arming.md:380-390` only documents the
  new `declined` reason.
- **Regression tests cover both the liveness and fault-containment
  edges.** `a_review_report_binds_before_a_past_deadline_cuts_the_pass`
  (`request_v2_dispatch.rs:13937-13981`) asserts a pending complete
  Review binds and seals a round even when the pass deadline is already
  spent, while still reporting the deadline cut.
  `an_assessment_bind_fault_never_skips_protective_supervision`
  (`request_v2_dispatch.rs:13983-14084`) corrupts a retained review
  report body, seeds a writerless stopping Execution, and asserts the
  pass still settles it to `failed`/`automatic_time_exhausted` while the
  bind error is returned. `a_binding_unresolvable_drop_declines_the_unchanged_head`
  (`contract_review_arms.rs:825-868`) asserts repeated scans decline
  without minting arms and a later binding write re-arms;
  `a_binding_unresolvable_decline_lifts_on_attribute_change_fallback`
  (`contract_review_arms.rs:870-905`) covers the `attribute_change`
  fallback un-decline; and
  `a_binding_unresolvable_decline_covers_missing_work_and_no_execution`
  (`contract_review_arms.rs:907-1033`) covers the missing-Work and
  no-bound-Execution gate deferral causes.

## Findings and dispositions

- **Shadow-review verdict `f1ec2ee1f89f` (docs) — missing per-change
  security-review record for the required-tier `supervisor.rs` diff.
  Resolved** — this record is present in PR #875 and covers the
  `supervisor.rs` deadline exemption and the arm/coverage predicate
  changes.
- **Pi manifest review (`FIND-001`) — the manifest claimed the review
  record was in the pinned diff while the record was initially a
  working-tree addition. Resolved** — the record was committed with
  PR #875 in `f4f72428`; the manifest distinguishes the follow-up
  revision that is pending the caller's commit from the pinned code head.
- **Pi manifest review (`FIND-002`) — the `attribute_change` fallback
  un-decline path had no regression test. Resolved** — added
  `a_binding_unresolvable_decline_lifts_on_attribute_change_fallback`
  (`contract_review_arms.rs:870-905`).
- **Pi manifest review round 2 (`FIND-001`) — the manifest listed the
  then-working-tree fallback test without disclosing it was not in the
  prior pinned diff. Resolved** — that test is now committed in
  `f4f72428`; the manifest discloses the current follow-up additions.
- **Pi manifest review on the f2f391ca795b follow-up — the manifest did
  not mark which roles/behaviors were working-tree follow-up rather
  than `f4f72428`, and described the committed fallback test as
  working-tree pending. Resolved** — every follow-up-derived role,
  behavior, risk and security entry is marked working-tree pending
  (not in `f4f72428`), and `tests.executed` distinguishes the committed
  fallback test from the two follow-up tests.
- **Pi manifest review on the f2f391ca795b follow-up (round 2) — three
  test/pin gaps: missing un-decline assertions for missing-Work/
  no-Execution shapes, late-bind fault containment masked by the
  early-bind fault test, and the review record pin lagging the follow-up
  commit. Resolved** — extended
  `a_binding_unresolvable_decline_covers_missing_work_and_no_execution`
  with un-decline assertions after restoring the Execution and repointing
  the Work binding, added
  `a_late_assessment_bind_fault_never_skips_recovery_supervision`
  (`request_v2_dispatch.rs:14086-14188`) using a clock hook to corrupt
  the report after the early bind so only the late bind faults while
  the ArtifactRecovery Execution still charges its attempt, and updated
  the Reviewed heads to include the child follow-up commit carrying
  these fixes and this record.
- **Shadow-review verdict `f2f391ca795b` (bug) — coverage's
  `binding_unresolvable` decline did not cover durable bindings naming a
  missing Work (`arm.rs:1190-1199`) or a Work with no bound Execution
  (`arm.rs:1201-1206`), so those drops still re-armed every scan.
  Resolved** — `binding_unresolvable_still_holds` now resolves the
  durable-or-fallback bound Work and returns true when the Work is
  missing or has no bound Execution (`arm.rs:1591-1607`); regression pin
  `a_binding_unresolvable_decline_covers_missing_work_and_no_execution`
  (`contract_review_arms.rs:907-1033`).
- **Shadow-review verdict `f2f391ca795b` (bug) — the early bind used `?`
  before every supervision loop, so an assessment-bind fault aborted the
  pass before poll/collect/stops/remote/handoffs and wedged protective
  supervision. Resolved** — both bind outcomes are captured and returned
  only after the pass body runs (`supervisor.rs:2262-2300`); regression
  pin `an_assessment_bind_fault_never_skips_protective_supervision`
  (`request_v2_dispatch.rs:13983-14084`).
- **Shadow-review verdict `f2f391ca795b` (docs) — the review record
  described itself as an uncommitted working-tree addition while PR head
  `f4f72428` already contained it. Resolved** — the record now pins the
  `f4f72428` code head it was reviewed against and describes the
  follow-up commit carrying the fixes and this record revision.
- **Implementer self-review — no blocking security findings.** No
  credential, launch, containment, egress, frame, or untrusted-read-back
  surface is touched; the non-deferrable bind is bounded to store
  observation ingest on nonterminal Executions' done assessment
  Invocations and cannot skip protective loops on fault, and the
  coverage decline grants no authority and re-evaluates binding/Work/
  Execution resolution each scan.

## Accepted residues

- Assessment binding at pass start with `deadline: None` can consume a
  bounded amount of a pass after the tick deadline was already reached;
  the work is store/CAS reads plus idempotent observation ingest over
  nonterminal Executions' done assessment Invocations, not worker
  launch/signal or host I/O. All deadline-gated loops still check the
  same deadline afterward (`supervisor.rs:2264-2295`), and a bind fault
  is returned only after those loops have run.
- A change with no durable binding and no lane branch evidence remains
  lane-plausible and therefore declined rather than adopted; this matches
  the pre-existing gate's `binding_unresolvable` deferral and changes
  only regeneration volume, not the adoption decision.
