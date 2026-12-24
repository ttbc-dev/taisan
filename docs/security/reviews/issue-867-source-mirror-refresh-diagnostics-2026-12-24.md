# Per-change security review — issue #867 (source-mirror refresh diagnostics)

- **Reviewed head**: implementation commits `801e5e57` / `0fb93cd1`
  on `issue-867-agent`, manifest-review findings resolved in
  `964646b12c41fef2a327ada59e47064d30985ed0`, and shadow-review
  findings resolved in `967ae0228478225c76b67ef63035e8867372630b` /
  `44c7b9cb3e009faea0040a8bdf16125c4cc01b03`, the second shadow
  review resolved in `d23dc2a1d0d686280e63ee49197353d753a6cae9`, plus
  this record.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus an independent pi
  manifest-conformance review (packet-only, model default) whose
  findings and dispositions are recorded below.
- **Review date**: 2026-12-24.
- **Verdict**: no blocking findings from the implementer self-review.
- **Scope**: `crates/workloop-exec/src/bounded.rs` (diagnostic stderr
  capture path), `crates/workloop-exec/src/workspace.rs` (refresh
  stage diagnostics, redaction/bounds, staging import detail), the
  regression tests in `crates/workloop-exec/tests/` and the workspace
  unit tests, and the normative wording updates in
  `docs/worker-protocol.md` + operator docs.
- **Required tier**: `docs/security/review-policy.md` — the diff
  touches `crates/workloop-exec/src/bounded.rs`, a named trust-boundary
  surface, and the normative fetch-boundary paragraph in
  `docs/worker-protocol.md`.

## Invariants checked at the settling code

- **Bounded stderr excerpt, never a credential.** The selector
  `exchange` path keeps `keep_stderr = false` and never retains stderr
  content (`bounded.rs:344-347`, `bounded.rs:214-231`); only the
  operator-side `exchange_capturing_stderr` opts in
  (`bounded.rs:235-253`). The retained prefix is re-rendered to one
  line and at most 200 bytes by
  `bounded_git_excerpt` (`workspace.rs:1511-1529`,
  `REFRESH_DIAGNOSTIC_EXCERPT_BYTES` at `workspace.rs:110`), flattening
  control/format characters through the shared #580 renderer
  (`adapter.rs` `single_line_bounded`). `redact_git_diagnostic`
  (`workspace.rs:1465-1509`) redacts the mirror's configured origin URL
  **and its path component**, URL-shaped tokens (`://`), and
  userinfo/scp-shaped tokens (`@` + `:`) before rendering. The failing
  refresh fixture (`workspace_preparation.rs:1793-1843`) carries a
  secret-shaped origin path and asserts the refusal neither echoes the
  token nor exceeds the bound; the unit test at
  `workspace.rs:2627-2689` pins URL, slashless-path and userinfo
  redaction, control-character flattening and the 200-byte bound;
  `workspace.rs:2691-2720` pins stderr-overflow classification and
  `workspace.rs:2722-2743` pins the staging-import failure excerpt.
- **Stage and outcome are never swallowed into generic detail.** Every
  refresh branch sets a typed diagnostic: lock wait expiry
  (`workspace.rs:1637-1648`), unconfigured/failed origin read
  (`workspace.rs:1657-1672`, `source_origin` at `workspace.rs:1320-1337`),
  nonzero fetch/timeout/overflow/launch (`workspace.rs:1674-1725`,
  `RefreshFetchFailure` at `workspace.rs:1392-1451`), or genuine
  absence after successful fetches (`RefreshDiagnostic::absent`). The
  diagnostic is appended to every `MissingBase` arm in
  `validate_git_gate` (`workspace.rs:1736-1824`) and therefore reaches
  the durable `LaunchRefused` observation reason (`supervisor.rs:4664`,
  `refuse_launch` at `supervisor.rs:5114`). Staging import fetch
  failures also carry a bounded git excerpt through `git_import`
  (`workspace.rs:1572-1594`, `build_staging`/import call sites
  `workspace.rs:1899`, `:1950`, `:1984`, `:2022`) instead of a bare
  "could not be imported". Pinned by
  `workspace.rs:2565-2743` and the v2 durable-observation test
  `request_v2_dispatch.rs:1762-1825`.
- **Bounds and fail-closed behavior are unchanged.** The refresh pass
  still shares one 30 s ceiling, 45 s per-mirror lock wait, 5 s local
  checks and one advertised-ref fetch + raw-object fallback with no
  retry loop (`workspace.rs:92-110`, `:1592-1725`). A failed/skipped or
  genuinely absent object still refuses with `MissingBase` before any
  staging tree exists; the existing #848 refresh tests and all
  `workspace_preparation` contract tests are green. The lock
  contention unit test (`workspace.rs:2565-2590`) pins the skip stage,
  and expired-deadline test (`workspace.rs:2594-2624`) pins the fetch
  stage.
- **Refresh argv stays object-id only and subprocess-hardened.** The
  `is_hex_sha1` gate remains before any fetch argv is built
  (`workspace.rs:1625-1634`); `SOURCE_REFRESH_GIT_CONFIG_ARGS` and the
  allowlisted environment are unchanged (`workspace.rs:150-203`). The
  diagnostic capture reuses the same `bounded::exchange_core` process
  group, deadline, and drain bounds (`bounded.rs:261-...`), so the
  excerpt does not add an unbounded read or process lifetime.
- **Diagnostic facts drive no authority.** The refresh diagnostic is
  plain text in the existing `PreparationError` → `LaunchRefused`
  observation path; no new observation variant, prompt input, or
  decision classifier trusts it. `assess` still parks a refusal on the
  existing operator repair path (`work.rs:7057-7107`).
- **Charged-attempt accounting is intentional and documented.** A
  workspace-preparation refusal resolves through `LaunchRefused`;
  `refund_refused_attempt` restores role-scoped accounts/`next_role`/
  `resume_note` while `invocations_used` stays charged so request ids
  never repeat (`work.rs:9092-9114`, `docs/lifecycle.md:170`). Pinned by
  `request_v2_dispatch.rs:1829-1886` and
  `workloop-store/tests/contract_commands.rs:7812-7908`.
- **On-demand refresh rationale recorded.** No periodic/startup loop is
  added; `docs/v0.3-installation.md:128-139` and
  `docs/worker-protocol.md` document that on-demand refresh is the only
  bound-object correctness requirement and mirror head freshness stays
  the operator's responsibility.

## Findings and dispositions

- **Implementer self-review — no blocking findings.** Accepted
  residues: cross-process mirror contention still relies on git's own
  locks and fails closed; non-URL remote prose in git stderr is bounded
  and line-sanitized but not a general secret scrubber; the real 30 s
  timeout arm is exercised through the expired-deadline unit path
  rather than a 30 s wait.
- **Independent pi manifest-conformance review on `0fb93cd1` — seven
  findings, all resolved in `964646b12c41fef2a327ada59e47064d30985ed0`:**
  - *FIND-001 (medium) — diagnostic runner failure-classification not
    documented/tested*: manifest now records that the capture path
    keeps the bounded-exchange deadline/overflow/Unknown classes, and
    `issue_867_stderr_overflow_is_a_bounded_fetch_failure` pins the
    overflow stage render. No new bound or process-lifetime was added.
  - *FIND-002 (medium) — staging-import excerpt had no test*:
    `issue_867_staging_import_fetch_failure_carries_bounded_git_excerpt`
    drives `import_conflict_target` to failure and asserts the
    `could not be imported: exit ...` excerpt and bound
    (`workspace.rs:2722-2743`), with the call sites at
    `workspace.rs:1891`, `:1943`, `:1978`, `:2017`.
  - *FIND-003 (low) — selector nonzero-exit classification changed*:
    `exchange_core` now returns the old `ExchangeError::Exit`
    classification for selector callers (`keep_stderr = false`) before
    inspecting drains (`bounded.rs:442-467`), preserving selector
    behavior exactly; diagnostic callers still collect the bounded
    stderr prefix.
  - *FIND-004 (low) — unit tests missing from manifest*: all five
    added workspace unit tests now appear in `tests.added`.
  - *FIND-005 (low) — INV-007 grep was case-sensitive*: verification
    command is `grep -ni 'on-demand' docs/v0.3-installation.md` and its
    match was recorded in the manifest execution list.
  - *FIND-006 (low) — INV-006 fix-account refund not pinned*: added
    `issue_867_workspace_preparation_refusal_refunds_the_fix_account_once_and_mints_a_new_request_id`
    in the store contract suite, asserting invocations_used stays
    charged, the Fix account refunds exactly once, and resume mints a
    fresh request id under the re-armed Fix role.
  - *FIND-007 (low) — redaction test was vacuous for slashless path*:
    `redact_git_diagnostic` now also redacts the leading-slash-stripped
    origin path, and the unit test puts the secret paths inside the
    first 200 bytes so the redaction assertion is non-vacuous.
- **Shadow review on `b1295b3f` — four findings, all resolved in
  `967ae022` / `44c7b9cb`:**
  - *bug — unbounded substring replacement of a short origin path
    corrupted ordinary diagnostic words* (`/app` rewriting `appear`,
    `/git` rewriting `git`): redaction is now token-scoped
    (`workspace.rs:1465-1509`); a path fragment matches only a whole
    token or a path-boundary suffix, single-component bare fragments
    are never globally replaced, and the unit test pins
    `does not appear: git failed` surviving `file:///app` and
    `file:///git` (`workspace.rs:2681-2689`).
  - *other — the redaction unit test placed URL/userinfo secrets after
    80 repeats of control text, past the 200-byte excerpt bound*: the
    test now puts the URL and userinfo tokens inside the first 200
    bytes and asserts both are redacted, plus a separate slashless-path
    sample (`workspace.rs:2627-2689`).
  - *docs — operator docs claimed every skip/timeout carried a git
    stderr excerpt when skipped branches carry only a bounded reason*:
    `docs/v0.3-installation.md:129-139`,
    `docs/remote-executor-quickstart.md:487-492`, and
    `docs/worker-protocol.md:332` now say a nonzero fetch carries a
    bounded git error excerpt while a skipped refresh carries its
    bounded skip reason.
  - *docs — PR metadata language*: PR title/body retitled in English
    per repository rule.
- **Shadow review on `619bf020` — three findings, all resolved in
  `d23dc2a1`:**
  - *bug — `DiagnosticExchange.stderr_truncated` was always false and
    the truncated branch unreachable*: the dead field/branch was removed
    (`bounded.rs` DiagnosticExchange / `workspace.rs:1511-1529`);
    stderr overflow remains a typed `RefreshFetchFailure::StderrOverflow`
    rendered as `stderr overflow`, and the 200-byte excerpt clip is the
    only truncation flag (`workspace.rs:2691-2720`).
  - *security — `git_import` passed no source path to excerpt
    redaction, so staging-import failures could echo the local
    mirror/handoff path*: all four `git_import` call sites now pass the
    fetch source path and `redact_git_diagnostic` treats a plain local
    path as a redaction path (`workspace.rs:1465-1509`); the staging
    test asserts the source path is absent (`workspace.rs:2722-2743`).
  - *docs — timeout was described as skipped*: timeout/deadline is a
    failed `fetch_refs`/`fetch_object` stage, while only lock contention
    and an unconfigured origin are skipped; `docs/v0.3-installation.md`,
    `docs/remote-executor-quickstart.md`, and
    `docs/worker-protocol.md` now state that split accurately.
