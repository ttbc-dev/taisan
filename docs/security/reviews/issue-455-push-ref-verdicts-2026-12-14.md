# Per-change security review — issue #455 (push-ref verdict convergence)

- **Reviewed head**: `5f36913bb589` — the commit containing all
  reviewed code including the post-refusal read propagation, the
  hold's staleness skip, and the off-`waiting` terminal park; the
  unpinned content is this record file plus the `fail_after`
  test-fixture wiring in `crates/workloop-github/tests/` (the record
  is the artifact under revision and the fixture edit lands in the
  same commit, matching the established convention).
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus independent shadow-review
  rounds on the PR (verdicts `78d79f52bf6f` on `9fdbe69`,
  `38928f6f317a` on `a0c52828`, `c08f8d5ba38d` on `9922264e`,
  `0148489d9212` on `0824c3b4`, `a7b66de6f69e` on `8148dd0`,
  `89d56299c6ff` on `87a4320`, `66cc877758d3` on `5f36913` —
  dispositions recorded below).
- **Scope**: the push-ref publish path —
  `crates/workloop-github/src/gh_cli.rs` (transport classification and
  the `--force-with-lease` write, `gh_cli.rs:565-647,1069-1112`),
  `crates/workloop-github/src/adapter.rs` (reconcile-before-write
  `adapter.rs:2938-3000` and post-refusal fresh-position reads
  `adapter.rs:3523-3607`),
  `crates/workloop-core/src/work.rs` (verdict classes
  `work.rs:5633-5683`, receipt arm `work.rs:4665-4766`, receipt-driven
  re-issue `work.rs:8419-8492`, unpublished-head hold
  `work.rs:3748-3990`, `expected_prior` derivation
  `work.rs:8727-8742`), plus the covering tests in
  `crates/workloop-github/tests/` and
  `crates/workloop-store/tests/contract_commands.rs`.
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `gh_cli.rs`, a named trust-boundary surface (credential-
  carrying `gh`/`git` invocation and its error classification).
- **Verdict**: converged — every posted finding across the review
  rounds through `66cc877758d3` is resolved in-change; accepted
  residues recorded below.

## Invariants checked at the settling code

- **Refusal reasons carry only the transport's own bounded
  diagnostic.** Classified reasons are either a fixed token
  (`stale_head`, `expected head moved`) or the host's trimmed
  stderr/stdout `detail` embedded verbatim
  (`gh api {endpoint}: {detail}` at `gh_cli.rs:636-646`,
  `git push: {detail}` at `gh_cli.rs:1088-1112`). Response body
  material CAN appear in a reason — the guarantee is bound, not
  content-scrubbing: `detail` is the retained prefix captured under
  the 64 MiB `MAX_OUTPUT` cap (`gh_cli.rs:68,413-419`), and this PR
  adds no new copying — classification only re-labels which
  `ApiError` variant an already-bounded diagnostic maps to.
- **Verdict classes are honest about effect certainty.** A definite
  no-effect verdict (`Refused`) is only minted where the transport
  answered before any effect could land or where a server policy
  refused the ref update (`adapter.rs:3523-3607`,
  `gh_cli.rs:628-647`); a response lost after the request — or any
  outcome the transport cannot classify — is `Unknown`, reconciled by
  action ID, never recorded `failed` (`adapter.rs:3609-3620`).
- **Transient HTTP statuses are never terminal.** 408, 429, and 403
  carrying "rate limit" classify `Unknown` on every surface —
  `api_status` `gh_cli.rs:571`, `classify_err` `gh_cli.rs:635`,
  `classify_push` `gh_cli.rs:1069-1085` via
  `returned_error_status`/`transient_http_status` `gh_cli.rs:1040-1060`
  — resolving through the bounded transport retry account
  (`work.rs:8465-8471`), never as a durable refusal.
- **`Failed{stale_head}` claims a fresh position that exists.** The
  adapter records the post-refusal `read_branch` result before the
  refusal receipt (`adapter.rs:3529-3560`); when that read is
  unobservable the read's own verdict is reported instead —
  `Unknown` keeps the intent outstanding for reconcile, a refused
  read stays `failed` under its own deterministic reason
  (`adapter.rs:3571-3606`). A bare `stale_head` receipt therefore
  never reaches durable state, so the free re-issue path
  (`work.rs:8457-8471,8491`) always binds observed remote truth.
- **An uncharged verdict class never parks on the charged account.**
  `stale_head` receipts are classified deterministic and never touch
  `transport_retries_used` (`work.rs:4684-4714`), so both re-issue
  sites skip the `transport_retries_used > transport_max_retries`
  gate under the same predicate — `maybe_publish`
  (`work.rs:8465-8471`) and `unpublished_produced_hold`
  (`work.rs:3895-3915`). The charged path is unchanged: a
  non-deterministic `Failed` still parks on the same `>` threshold.
  Pinned by
  `contract_commands.rs::a_stale_head_verdict_reissues_past_a_charged_transport_account`.
- **`--force-with-lease` refusal semantics are partitioned.** A
  `stale info`/exact-prior mismatch is staleness (curable: re-issue
  bound to the fresh position); non-fast-forward/fetch-first under
  the lease is reachable only after the lease check passed, so it is
  a server-policy refusal — `is_staleness_refusal` is the exact
  `stale_head` token only (`work.rs:5655-5657`) and the `git push:`
  class is deterministic terminal (`work.rs:5673-5683`).

## Findings and dispositions (independent review rounds)

- **`git push:` non-fast-forward refusals classified as staleness**
  (verdict `78d79f52bf6f`, now `work.rs:5655-5657`): the curable
  `stale_head` class covered non-ff/fetch-first strings, so a
  terminal server-policy refusal re-issued for free, unbounded.
  **Resolved** — `is_staleness_refusal` narrowed to the `stale_head`
  token; non-ff strings land in the deterministic class. Pinned by
  `contract_commands.rs::a_non_fast_forward_push_refusal_is_terminal`.
- **All HTTP 4xx mapped to `Refused`** (verdict `78d79f52bf6f`,
  `gh_cli.rs:635-646`): transient 408/429/rate-limit-403 stalled
  lanes as durable refusals. **Resolved** — `returned_error_status` /
  `transient_http_status` (`gh_cli.rs:1040-1060`) classify those
  `Unknown` across all three classification sites. Pinned by
  `gh_cli_transport.rs::transient_http_statuses_are_unknown_never_refused`
  and `git_transport_transient_http_error_is_unknown`.
- **`Failed{stale_head}` ingestible without its fresh record**
  (verdict `38928f6f317a`, `adapter.rs:3529-3560`): the post-refusal
  `read_branch` failure was swallowed by `if let Ok`, and transports
  can emit `stale_head` without performing the read (`gh_cli.rs:1075-1079`)
  — the curable receipt re-issued the identical stale guard for free,
  unbounded. **Resolved** — on `stale_head` the read's own verdict
  replaces the receipt: `Unknown` keeps the intent outstanding for
  reconcile, a refused read reports `failed` under its deterministic
  reason (`adapter.rs:3571-3606`). Pinned by
  `github_adapter.rs::a_stale_head_with_an_unobservable_fresh_position_reports_the_reads_verdict`
  and `a_stale_head_with_a_refused_fresh_read_reports_the_reads_refusal`.
- **Missing required-tier review record** (verdict `38928f6f317a`):
  `gh_cli.rs` is a required surface and no record existed.
  **Resolved** — this document.
- **Re-mint test did not establish its case** (verdict
  `38928f6f317a`):
  `a_deleted_remote_head_re_mints_against_absent` minted the first
  push with `expected_prior == None` (no recorded position), so
  deleting the `Absent` emit kept it green. **Resolved** — a live
  `At` position is recorded before the first mint and asserted as its
  bound guard; the re-mint's `expected_prior == None` is now
  derivable only from the fresh `Absent` record
  (`contract_commands.rs:13563-13679`).
- **`stale_head` re-mint parked by a counter it never charged**
  (verdict `0148489d9212`, `work.rs:3895-3915`):
  `unpublished_produced_hold`'s Failed arm let `stale_head` fall
  through the terminal branch but still gate the re-mint on
  `transport_retries_used > transport_max_retries` — a curable
  re-issue parked for an operator decision on a counter its receipt
  class never charges. **Resolved** — the usage gate is wrapped in
  the same `!is_staleness_refusal(reason)` skip `maybe_publish`
  applies (`work.rs:8465-8471`); the charged path's `>` threshold
  and park are unchanged. Pinned by
  `contract_commands.rs::a_stale_head_verdict_reissues_past_a_charged_transport_account`.
- **Record form/citation defects** (verdict `c08f8d5ba38d`, this
  file): the first revision pinned an unreproducible head (the
  adapter fix was still uncommitted), carried no explicit Verdict,
  and cited no `file:line` evidence. **Resolved** — the pin names a
  commit containing all reviewed code, a Verdict element is present,
  and every normative claim cites its settling code.
- **Overstated secrecy invariant** (verdict `c08f8d5ba38d`, this
  file): the first revision claimed no body/header material is copied
  into a reason — but `detail` (bounded trimmed stderr/stdout) is
  embedded verbatim (`gh_cli.rs:565-647,1069-1112`). **Resolved** —
  the first invariant is restated to the bound, not content-scrubbing,
  guarantee the code provides.
- **Pin and citation drift** (verdict `a7b66de6f69e`, this file): the
  second revision pinned `9922264ee91f`, predating the hold's
  staleness skip, and cited `work.rs:5646-5647` for
  `is_staleness_refusal` — the function's doc-comment range (the fn
  is at `work.rs:5655-5657`). **Resolved** — the pin names
  `8148dd0b14e0`, the hold diff is folded into scope, invariants, and
  dispositions, and every cited range was re-verified at the
  checked-out tree.
- **Terminal refusals stranded off-`waiting`** (verdict
  `89d56299c6ff`, `work.rs:4665-4714,8421-8490`): a deterministic
  non-transport refusal receipt for a non-push stage paused only
  while the Execution was `Waiting`, but the outbox drains pending
  intents in any Execution state — a receipt landing while the lane
  was parked or requeued left it `waiting` on a terminal verdict
  with no operator signal. **Resolved** — the terminal classes are
  also checked level-triggered on the publish/hold paths, so the
  lane parks on resume. Pinned by
  `contract_commands.rs::a_terminal_refusal_resolved_off_the_waiting_lane_parks_on_resume`
  and
  `contract_commands.rs::a_terminal_open_refusal_resolved_off_the_waiting_lane_parks_on_resume`.
- **`fail_after` consulted only by `read_branch`** (verdict
  `66cc877758d3`, `support/mod.rs:470-485`): the documented
  operation-keyed test control armed a failure for any named
  operation, but only `read_branch` consulted `take_later` — an arm
  on any other operation silently did nothing, letting a test assert
  behavior whose staged failure never fired. **Resolved** — every
  `ApiError`-returning operation consults `take_later`; for write
  operations the staged failure fires before the effect lands
  (consulted ahead of `lose_response`, which keeps its post-effect
  case), and on reads `lose_response` keeps its consult-first
  precedence. Pinned by
  `github_adapter.rs::a_fail_after_armed_for_a_non_read_operation_fires`.
- **Citation drift, third occurrence** (verdict `66cc877758d3`, this
  file): the off-`waiting` park commit moved the cited ranges — the
  record's `work.rs:8441-8447` had become the `effect_refused` pause
  block (the staleness skip sits at `work.rs:8465-8471`), and the
  `expected_prior` derivation sits at `work.rs:8727-8742`, not the
  cited `work.rs:8658-8672`. **Resolved** — every `file:line`
  citation in this record was re-verified against the checked-out
  tree at `5f36913bb589`.

## Accepted residues

- Reconcile-bounded `unknown` outcomes keep an intent outstanding
  until the transport answers again; the per-pass read budget bounds
  the cost. This matches the existing reconcile contract — an
  unobservable outcome is never guessed, and no new retry surface is
  added.
- Refusal reasons embed the transport's bounded stderr/stdout
  verbatim (up to the retained capture) — pre-existing behavior,
  unchanged; operators reading a Failed receipt see the host's own
  diagnostic. No credential-bearing surface is added to the strings.
- The wrapped stale_head read-failure reasons (`… (stale_head: fresh
  position unobserved)`) retain the refusal evidence in the durable
  record; classification keys on the preserved prefix/exact tokens
  only (`work.rs:5655-5683`).
- A remote that keeps moving lets `stale_head` re-mint free of the
  transport account at both re-issue sites — accepted, since the
  receipt class is uncharged and each re-mint binds a freshly
  recorded position; the per-tick outbox budget bounds the rate.
