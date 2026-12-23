# Host exchangeability evidence (U9.5)

Comparison of the independently implemented host fixtures — and the
live-spike column — against the unchanged U9.1 conformance matrix
(`docs/host-conformance-matrix.md`, scenarios in
`crates/workloop-github/tests/host_conformance.rs`).

**Claims boundary.** Every cell below is a *fixture* result: modeled
contract behavior produced by local tests. It supports the claim that
the shared suite is host-neutral and that the contract expresses the
fixtures' differences. It does **not** claim production-host support.
Live GitLab evidence requires the separately authorized spike tracked
by U9.4 (#80); that spike has not run, so every live row is marked
incomplete. This proof is independent of GitHub S1 — S1 is measured
against the real GitHub adapter, not these fixtures.

## Fixture differences the contract expresses

| Axis | `FixtureGithub` | `GitlabFixture` | `SparseHost` |
| --- | --- | --- | --- |
| Host IDs | Globally unique change-request IDs (`cr-N`); display numbers per repository | Per-project IID (`!N`) as both identity and display number — the same `!1` on two repositories names different change requests; only the scoped pair is stable | Globally unique change-request IDs; display numbers per repository |
| Remote head model | Head snapshotted at open; moves only by direct remote edit | Head derived from the source branch — a push to the branch moves the change-request head (`push_to_an_open_merge_requests_source_branch_surfaces_the_new_head`) | Head snapshotted at open |
| Declared capabilities | Full baseline + discussion/ready writes (15) | Baseline minus `issue_read` (10) — a source-bound Work is rejected `unsupported_capability` | Reads + `push_ref` + `change_request_create` (7) |
| Effect behavior | Absent source branch yields a synthesized head | Absent source branch is a `failed` receipt (`gitlab_fixture_open_without_source_branch_is_a_failed_receipt`) | Head-bound and discussion writes are `unsupported` receipts |
| Host binding | Optional per-instance binding (`for_host`) | Always bound to one host instance; drains only its own intents | Single-instance model |

## Coverage matrix

Every row yields exactly one outcome per fixture. A fixture whose
declared capability set covers the scenario's requirement list runs the
unchanged scenario; a fixture that does not declare one or more required
capabilities is recorded as a single explicit `unsupported` outcome
naming the first missing capability, while every missing capability is
asserted to be explicitly unsupported. There is no per-row skip path,
and no fixture is substituted. Suite runner: `run_suite` in
`host_conformance.rs`.

| Matrix row | FixtureGithub | GitlabFixture | SparseHost | Live GitLab spike |
| --- | --- | --- | --- | --- |
| HC-BASE-01/02 baseline effects | covered | covered | covered | incomplete — spike not run |
| HC-BASE-03/04 head-bound writes | covered — update applies against the recorded head, then aborts on a moved head | covered — same applied-then-aborted update | explicit unsupported (no `change_request_update`/`comment_create`) | incomplete — spike not run |
| HC-PART-01 partial receipts | covered | covered | covered | incomplete — spike not run |
| HC-SNAP-01 stale-head evidence | covered | covered | covered | incomplete — spike not run |
| HC-PERM-01 denied vs unsupported | covered | covered | covered | incomplete — spike not run |
| HC-SCOPE-01 scoped identities | covered | covered — plus `gitlab_fixture_reuses_iid_across_projects_without_aliasing` (real `!1` reuse across projects) | covered | incomplete — spike not run |
| HC-SWAP-01 binding survives config | covered | covered | covered | incomplete — spike not run |
| HC-CAP-01 admission gate | covered | covered — plus `gitlab_fixture_undeclared_issue_read_rejects_source_bound_work` | covered | incomplete — spike not run |
| HC-CAP-02 explicit unsupported | not exercised — implements every declared operation | not exercised — implements every declared operation | covered (`unsupported` receipts) | incomplete — spike not run |
| HC-CAP-03 decision writes explicit | covered — `decision_writes_stay_explicitly_unsupported` | covered — same fixture-independent, type-level check | covered — same fixture-independent, type-level check | incomplete — spike not run |
| HC-DELIV-01 duplicate delivery | covered (fixture adapter suite) | not exercised | not exercised — the adapter suite instantiates `FixtureGithub` only | incomplete — spike not run |
| HC-LIFE-01/02 deferred settlement | covered (fixture adapter suite) | not exercised | not exercised — the adapter suite instantiates `FixtureGithub` only | incomplete — spike not run |
| HC-OPT-01 `approve` | explicit unsupported — `approve_change` absent from `HostAction` | explicit unsupported — same | explicit unsupported — same | incomplete — spike not run |
| HC-OPT-02 `mark_ready` | covered — `ready_marking_applies_with_fresh_readback` | explicit unsupported — `mark_ready` refused | explicit unsupported — `mark_ready` refused | incomplete — spike not run |
| HC-OPT-03 `request_changes` | explicit unsupported — `request_changes` absent from `HostAction` | explicit unsupported — same | explicit unsupported — same | incomplete — spike not run |
| HC-OPT-04 `inline_comment` | explicit unsupported — `post_inline_comment` absent from `HostAction` | explicit unsupported — same | explicit unsupported — same | incomplete — spike not run |
| HC-OPT-05 `review_feedback` | covered — `review_feedback_applies_with_readback` | explicit unsupported — `publish_review_feedback` refused | explicit unsupported — `publish_review_feedback` refused | incomplete — spike not run |
| HC-OPT-06 `thread_reply` | covered — `thread_reply_applies_with_readback` | explicit unsupported — `thread_reply` refused | explicit unsupported — `thread_reply` refused | incomplete — spike not run |
| HC-OPT-07 `thread_resolve` | covered — `thread_resolve_applies_with_readback` | explicit unsupported — `resolve_thread` refused | explicit unsupported — `resolve_thread` refused | incomplete — spike not run |
| HC-READ-01 typed reads | covered — issue read is repository-scoped and revision-bound | explicit unsupported (`issue_read` undeclared) | explicit unsupported (`issue_read` undeclared) | incomplete — spike not run |
| HC-READ-02 typed comment reads | covered — comment read is repository- and change-scoped | covered — same repository/change scoping | explicit unsupported (`comment_read` undeclared) | incomplete — spike not run |
| HC-LIFE-03 rename/actor/restart | partial — restart via durable-store tests; rename and actor change uncovered | partial — same | partial — same | incomplete — spike not run |

HC-CAP-02 measures a fixture's own explicit-unsupported behavior; a
fixture implementing every declared operation has nothing to exercise
there, so only `SparseHost` covers the row — as `unsupported` receipts,
a class distinct from `failed`. HC-CAP-03 is a single
fixture-independent, type-level check — `approve`, `request_changes`,
and `inline_comment` exist as capability names but in no `HostAction`
variant or deserialization path, so no applied receipt is
constructible — one test covers all fixtures and any future host
implementation.

Cross-fixture selection and non-migration under a configuration swap
are exercised separately by
`host_selection.rs::config_swap_selects_host_for_new_work_and_keeps_existing_bindings`:
Work accepted before the swap keeps its binding, its unresolved effect
reconciles under the original (host, repository) pair, and intents
recorded for one host instance are never drained by an adapter bound
to another.

## Exchangeability claim

For the operations both full-baseline fixtures implement (`push_ref`,
`open_change_request`, `update_change_request`, `post_comment`, and the
read/check/review observations the suite drives), the unchanged shared
suite passes on `FixtureGithub` and `GitlabFixture` with no
Core/Command change — fixture-level exchangeability for those
operations only, with valid scenario evidence cited above. `SparseHost`
proves the runner's explicit-unsupported path for undeclared
capabilities rather than full coverage.

### Claim binding (fixture evidence only — spike not run)

Every operation named in the claim is bound below to the matrix rows
that back it on the fixture side. The live-spike side of every one of
those rows is `incomplete — spike not run`; nothing in this table
constitutes, or may be read as, live evidence.

| Claimed operation | Backing rows (fixture side) | Live gate |
| --- | --- | --- |
| `push_ref` | HC-BASE-01/02 (`baseline_effects_apply`), HC-PART-01 (`partial_receipts_stay_separate`), HC-SWAP-01 (`config_swap_keeps_recorded_binding`) | not run — incomplete |
| `open_change_request` | HC-BASE-02 (`baseline_effects_apply`), HC-PART-01 (`partial_receipts_stay_separate`) | not run — incomplete |
| `update_change_request` | HC-BASE-03 (`expected_head_mismatch_aborts_write`) | not run — incomplete |
| `post_comment` | HC-BASE-04 (`expected_head_mismatch_aborts_write`) | not run — incomplete |
| read/check/review observations | HC-SNAP-01 (`stale_head_evidence_cannot_complete`) | not run — incomplete |

## Remaining limitations

- `HC-CAP-02` is exercised only by `SparseHost` — both
  full-baseline fixtures implement every declared operation, so there is
  nothing for them to refuse (by design, not an omission), but that
  means the row carries no `FixtureGithub`/`GitlabFixture` evidence.
- `HC-BASE-03` and `HC-BASE-04` record an explicit-unsupported outcome
  on `SparseHost` because that fixture does not declare
  `change_request_update` or `comment_create`; the declared-set
  unsupported outcome is by design, but it means the row carries no
  `SparseHost` evidence (both full-baseline fixtures cover it).
- `HC-DELIV-01`, `HC-LIFE-01` and `HC-LIFE-02` are exercised only by
  `FixtureGithub` (the fixture adapter suite instantiates it only);
  `GitlabFixture` and `SparseHost` have no delivery-idempotency or
  deferred-settlement evidence.
- `HC-LIFE-03` is partial on every side — restart durability is
  exercised via durable-store tests; rename and mid-Work actor change
  are uncovered.
- No live claim: U9.4 (#80) has not run; approval/readiness semantics,
  actor eligibility, denied-permission injection, and restart
  reconciliation on a real host remain unproven — every live cell in
  the coverage matrix is `incomplete — spike not run`, with this reason.
- `approve_change` / `request_changes` / `post_inline_comment` are
  absent from the `HostAction` vocabulary — structurally unsupported,
  not yet implementable (HC-CAP-03, covered by a fixture-independent
  type-level check on all fixtures).
- `HC-READ-01` is covered by fixtures declaring `issue_read` and
  explicit-unsupported on those that do not; `HC-READ-02` is covered on
  `FixtureGithub` and `GitlabFixture` but explicit-unsupported on
  `SparseHost` (`comment_read` undeclared), so the row carries no
  `SparseHost` coverage. Thread read-model operations are not in the
  contract vocabulary, so that part of the read model remains
  uncovered.
- The optional-capability rows `HC-OPT-01`, `HC-OPT-03` and
  `HC-OPT-04` record an explicit-unsupported result on every fixture —
  the capabilities are declarable but the operations are absent from
  the `HostAction` vocabulary in this contract version.
- The optional-capability rows `HC-OPT-02`, `HC-OPT-05`, `HC-OPT-06`
  and `HC-OPT-07` are covered on `FixtureGithub` and on `adapter-real`
  (the production `GitHubAdapter` over the modeled transport, #835) —
  `GitlabFixture`
  and `SparseHost` do not declare `mark_ready`, `review_feedback`,
  `thread_reply` or `thread_resolve`, so those cells are the
  declared-set explicit-unsupported outcome and the rows carry no
  `GitlabFixture`/`SparseHost` coverage.
- Rename, mid-Work actor change, and cross-instance delivery-ID
  deduplication are unexercised (HC-LIFE-03).
- `GitlabFixture` models IID scoping and branch-following heads; a real
  GitLab adapter may still diverge in transport, pagination, diff
  positions, and approval endpoints.
