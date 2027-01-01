# Per-change security review — PR #778 / issue #329 (bounded maintenance classes)

- **Reviewed head**: base `d9d272c869032abb570ca11da75b01fabba592d9`
  to head `90a5d68e929a133b908fe880acb3e955426c6438`, plus this
  round's working-tree diff on `issue-329-agent` (snapshot-retention
  callback ordering and this record). Scope is the full PR diff, not
  only the last commit.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`; the shadow-review rounds and pi
  manifest reviews are recorded below and in the PR's findings ledger.
- **Scope / changed surfaces**:
  - normative text: `docs/installation-config.md` (`[maintenance]`
    schema + validation rule) and `docs/execution-loop.md`
    (maintenance sub-budgets, phase table);
  - loop driver: `crates/workloop-cli/src/run_loop.rs` (class
    windows, cut attribution, Attention rotation cursor durability,
    snapshot retention callback ordering);
  - adapters: `crates/workloop-github/src/adapter.rs`,
    `crates/workloop-github/src/fixture.rs` (`refresh_sources_retaining`
    invokes retention between an authoritative read and its observation
    ingest; `FixtureGithub::refresh_sources_retaining` line 2513,
    `GitHubAdapter::refresh_sources_retaining` line 1968);
  - configuration: `crates/workloop-config/src/lib.rs` (`[maintenance]`
    defaults, positive/overflow validation);
  - core/store: `crates/workloop-core/src/{arm,coverage,projection,store,work}.rs`,
    `crates/workloop-store/src/{retention,sqlite}.rs`, plus contract
    tests and fixtures in `crates/workloop-github/tests/` and
    `crates/workloop-store/tests/`.
- **Required tier**: `docs/security/review-policy.md` "Review
  required" — `docs/installation-config.md` is normative security
  text; wording only adds bounded maintenance classes and does not
  weaken a trust-boundary guarantee. `crates/workloop-cli` and
  `crates/workloop-store` are in the "Review recommended" tier and are
  covered here. No credential, mount, env passthrough, frame format,
  `out/` whitelist, isolation profile, or Worker-visible path is added
  by this PR.

## Verdict

**Approve.** Maintenance classes gain bounded, honest windows without
moving any trusted/untrusted boundary: all new bounds can only shorten
how much maintenance a pass performs, and a cut lands between complete
items with durable rotation/checkpoint state. The one ordering change
in this round strengthens the boundary — an issue snapshot is retained
before its observation becomes dispatchable material, so a cut or
retention fault can never leave an ingested observation without its
retained snapshot.

## Invariants checked at the settling code

- **A maintenance class never extends a phase past `tick.deadline`.**
  `class_deadline` (`run_loop.rs:585-597`) takes
  `min(gate_now + budget, phase_deadline)`, and escalated/scoped slots
  bypass the class cap rather than extending it. The one documented
  uncapped class is the ungated `attention_derivation` fresh slice
  (`docs/execution-loop.md:29`), explicitly stated in the config rule
  (`docs/installation-config.md:163`).
- **Source refresh bounds the whole refresh item, including snapshot
  retention.** The host adapter's new
  `refresh_sources_retaining` (`workloop-github/src/adapter.rs:1968`,
  `fixture.rs:2513`) calls the retention callback after an
  authoritative read and before emitting that read's observation;
  `run_pass` passes `retain_issue_snapshot`
  (`run_loop.rs:1005`, call site `run_loop.rs:1140-1146`) so retention
  is charged to the same item loop as the read and the class window
  check cuts the next source between complete items. The regression
  tests `source_refresh_charges_snapshot_retention_to_the_window_between_items`
  and `a_snapshot_retention_fault_aborts_before_ingesting_the_observation`
  (`run_loop.rs:5718`, `:5797`) pin the ordering and the fault path.
- **Snapshot retention never exposes credential or secret material.**
  `retain_issue_snapshot` writes only the issue snapshot envelope
  (`WireIssue`, source revision, content digest, title, body) through
  the existing `BodyStore::retain_at` CAS path with the existing
  category age horizon; no intent credential, provider output, or
  environment value enters the body. The retention callback reuses the
  same `BodyStore`/`CAS_CATEGORY` path as before, only moving the call
  site into the adapter's item loop.
- **Class windows are honest about what stopped work.**
  `cut_label`/`outbox_cut_label`/`outbox_reconcile_deadline`
  (`run_loop.rs:603-645`) attribute a reconcile-leg one-second window
  to the reconcile leg and a drain stop to the outer bound, and
  source-refresh cut labels appear only when `r.deadline_cut` is set
  (`run_loop.rs:1140-1146`). Item-bound and empty remainders stamp no
  cut (existing tests retained).
- **Durable Attention rotation cursor is unscoped state only.**
  `PhaseReport.next_cursor` is written only when `scope.is_none()`
  (`run_loop.rs:1937`), and `TickSchedule::resumed` skips any report
  with `report.scope.is_some()` before reading the cursor
  (`run_loop.rs:294`); legacy reports fall back to `deferred[0]`.
- **Configuration validation fails closed.** `MaintenanceConfig`
  defaults fill absent keys, unknown keys fail config load, and
  `maintenance_settings` (`workloop-config/src/lib.rs:1159-1186`)
  refuses zero values and values that cannot be added to a signed
  wall-clock read; no limit becomes silently unlimited.
- **Retention checkpoint and refresh rotation remain bounded.**
  The existing `retention_sweep` deadline/checkpoint machinery
  (`workloop-store/src/retention.rs`) and durable refresh service
  cursors (`workloop-github/src/fixture.rs`/`adapter.rs`) are
  unchanged from prior rounds except the source-refresh cut now
  includes retention time; prior regression tests still pass.

## Findings and dispositions

- **R19-BUG-001 — source-refresh snapshot retention was outside the
  class window** (`crates/workloop-cli/src/run_loop.rs:1149`,
  earlier `retain_issue_snapshots` post-refresh loop): a large set of
  completed issue reads retained every snapshot after the adapter
  returned, with no clock/deadline check, so retention could run past
  `maintenance.source_refresh_seconds` and `tick.deadline` before
  dispatch admission, and a retention cut/fault could leave ingested
  observations without retained snapshots. **Disposition: resolved
  in-change** — retention moved into `refresh_sources_retaining`
  (`adapter.rs:1968`, `fixture.rs:2513`; `run_pass` callback at
  `run_loop.rs:1140-1146`) before observation ingest, with the two
  regression tests named above; `docs/installation-config.md:163` and
  `docs/execution-loop.md:29,35` state the whole-item bound.
- **R19-DOC-001 — missing per-change security-review record** (shadow
  review `530c10efe853` on `90a5d68e929a`,
  `docs/installation-config.md:113`): the PR diff modifies normative
  security text without a record under `docs/security/reviews/`.
  **Disposition: resolved in-change** — this record.
- **Prior round findings (all resolved in prior commits or in this
  round's working tree; full detail in the PR findings ledger):**
  - R15-1 Attention restart cursor loss — resolved in `90a5d68e`
    (`PhaseReport.next_cursor` + `TickSchedule::resumed`), regression
    tests `a_completed_full_attention_rotation_resumes_at_its_committed_cursor`.
  - R15-2 one-second outbox window reconcile deadline rounded to
    `gate_now` — resolved in `90a5d68e`
    (`outbox_reconcile_deadline`), regression tests under
    `a_one_second_outbox_window_*`.
  - Earlier host_outbox cut-label, retention-checkpoint skip, and
    fixture per-member refresh findings — resolved in
    `fcafef17`/`740914af`/`6938b58a` and their regression tests.
  - R18 low doc/comment/test gaps — resolved in `90a5d68e` and this
    round (docs qualified to windows of two or more seconds, legacy
    cursor fallback comment, honest consume→drain test).
- **Declared non-goals / out of scope** (per `AGENTS.md`):
  no multi-tenant endpoint defense, no defense against host-local
  same-UID writers, no resource exhaustion beyond declared per-pass
  bounds, and no sandbox escape analysis; fixture profile isolation is
  unchanged.

## Verification

`cargo fmt --check`, `cargo build --workspace`, `cargo test --workspace`
(full workspace suites + doc tests) and
`cargo clippy --workspace --all-targets -- -D warnings` pass on the
final working tree, including the `HostDriver::refresh_sources`
retention-callback signature change. The focused regressions
`source_refresh_charges_snapshot_retention_to_the_window_between_items`,
`a_snapshot_retention_fault_aborts_before_ingesting_the_observation`,
`github_adapter_retains_before_ingesting_and_charges_retention_to_the_deadline`
and `github_adapter_retention_fault_aborts_before_ingesting_observation`
pass, as do all prior-round regressions.
