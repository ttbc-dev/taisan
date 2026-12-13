# Per-change security review — issue #455 (push-ref verdict convergence)

- **Reviewed head**: the `issue-455-agent` branch tip at review time —
  committed `a0c52828b0f0`; the post-refusal fresh-read propagation in
  `adapter.rs` and this record itself are the review-time worktree
  contents pending the caller's commit.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus independent shadow-review
  rounds on the PR (verdicts `78d79f52bf6f` on `9fdbe69`,
  `38928f6f317a` on `a0c52828` — dispositions recorded below).
- **Scope**: the push-ref publish path —
  `crates/workloop-github/src/gh_cli.rs` (transport classification and
  the `--force-with-lease` write),
  `crates/workloop-github/src/adapter.rs` (reconcile-before-write and
  post-refusal fresh-position reads),
  `crates/workloop-core/src/work.rs` (verdict classes: curable
  staleness vs deterministic terminal refusals, the transport retry
  account, receipt-driven re-issue), plus the covering tests in
  `crates/workloop-github/tests/` and
  `crates/workloop-store/tests/contract_commands.rs`, and the test
  fakes (`tests/support/mod.rs`, `fixture.rs`, `sparse_fixture.rs`).
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `gh_cli.rs`, a named trust-boundary surface (credential-
  carrying `gh`/`git` invocation and its error classification).

## Invariants checked at the settling code

- **No credential material in refusal reasons.** Every classified
  reason is a fixed token (`stale_head`, `expected head moved`) or a
  bounded host message (`git push: …`, `gh api …: HTTP <n>`, `git
  transport …`); `returned_error_status` parses only the status digit
  run out of `gh` stderr — no header, body, or auth material is copied
  into a recorded reason.
- **Verdict classes are honest about effect certainty.** A definite
  no-effect verdict (`Refused`) is only minted where the transport
  answered before any effect could land or where a server policy
  refused the ref update; a response lost after the request — or any
  outcome the transport cannot classify — is `Unknown`, reconciled by
  action ID, never recorded `failed`.
- **Transient HTTP statuses are never terminal.** 408, 429, and 403
  carrying "rate limit" classify `Unknown` on every surface
  (`api_status`, `classify_err`, `classify_push`) — they resolve via
  the bounded transport retry account, never as a durable refusal a
  re-issue could loop on or a terminal verdict could seal
  incorrectly.
- **`Failed{stale_head}` claims a fresh position that exists.** The
  adapter records the post-refusal `read_branch` result before the
  refusal receipt; when that read is unobservable the read's own
  verdict is reported instead (`unknown` keeps the intent outstanding
  for reconcile; a refused read stays `failed` under its own
  deterministic reason). A bare `stale_head` receipt can therefore
  never re-issue against the guard that just failed — the free
  re-issue path always binds observed remote truth.
- **`--force-with-lease` refusal semantics are partitioned.** A
  `stale info`/exact-prior mismatch is staleness (curable: re-issue
  bound to the fresh position); a non-fast-forward/fetch-first
  verdict under the lease is reachable only after the lease check
  passed, so it is a server-policy refusal — deterministic and
  terminal, never charged to the transport account and never
  re-issued.

## Findings and dispositions (independent review rounds)

- **`git push:` non-fast-forward refusals classified as staleness**
  (verdict `78d79f52bf6f`, `work.rs`): the curable `stale_head` class
  covered non-ff/fetch-first strings, so a terminal server-policy
  refusal re-issued for free, unbounded. **Resolved** —
  `is_staleness_refusal` narrowed to the `stale_head` token; non-ff
  strings land in the deterministic class. Pinned by
  `a_non_fast_forward_push_refusal_is_terminal`.
- **All HTTP 4xx mapped to `Refused`** (verdict `78d79f52bf6f`,
  `gh_cli.rs`): transient 408/429/rate-limit-403 stalled lanes as
  durable refusals. **Resolved** — `returned_error_status` /
  `transient_http_status` classify those `Unknown` across all three
  classification sites. Pinned by
  `transient_http_statuses_are_unknown_never_refused` and
  `git_transport_transient_http_error_is_unknown`.
- **`Failed{stale_head}` ingestible without its fresh record**
  (verdict `38928f6f317a`, `adapter.rs`): the post-refusal
  `read_branch` failure was swallowed by `if let Ok`, and transports
  can emit `stale_head` without performing the read — the curable
  receipt re-issued the identical stale guard for free, unbounded.
  **Resolved** — on `stale_head` the read's own verdict replaces the
  receipt: `Unknown` keeps the intent outstanding for reconcile, a
  refused read reports `failed` under its deterministic reason
  (`gh api …` prefix preserved). Pinned by
  `a_stale_head_with_an_unobservable_fresh_position_reports_the_reads_verdict`
  and `a_stale_head_with_a_refused_fresh_read_reports_the_reads_refusal`.
- **Missing required-tier review record** (verdict `38928f6f317a`):
  `gh_cli.rs` is a required surface and no record existed.
  **Resolved** — this document.
- **Re-mint test did not establish its case** (verdict
  `38928f6f317a`, `contract_commands.rs`):
  `a_deleted_remote_head_re_mints_against_absent` minted the first
  push with `expected_prior == None` (no recorded position), so
  deleting the `Absent` emit kept it green. **Resolved** — a live
  `At` position is recorded before the first mint and asserted as its
  bound guard; the re-mint's `expected_prior == None` is now
  derivable only from the fresh `Absent` record.

## Accepted residues

- Reconcile-bounded `unknown` outcomes keep an intent outstanding
  until the transport answers again; the per-pass read budget bounds
  the cost. This matches the existing reconcile contract — an
  unobservable outcome is never guessed, and no new retry surface is
  added.
- The wrapped stale_head read-failure reasons (`… (stale_head: fresh
  position unobserved)`) retain the refusal evidence in the durable
  record; classification keys on the preserved prefix/exact tokens
  only.
