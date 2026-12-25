# Per-change security review — issue #867 (source-mirror refresh diagnostics)

- **Reviewed head**: implementation commits `801e5e57` / `0fb93cd1`
  on `issue-867-agent`; manifest-review findings resolved in
  `964646b12c41fef2a327ada59e47064d30985ed0`; shadow-review findings
  resolved in `967ae0228478225c76b67ef63035e8867372630b`,
  `44c7b9cb3e009faea0040a8bdf16125c4cc01b03`,
  `d23dc2a1d0d686280e63ee49197353d753a6cae9`, and
  `35d7b845e7be49e737745bfed391f7102f9505d7`, plus this record.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus independent pi
  manifest-conformance review and machine shadow-review rounds whose
  findings and dispositions are recorded below.
- **Review date**: 2026-12-24.
- **Verdict**: no blocking findings remain; all external review
  findings were resolved in the same change.
- **Scope**: `crates/workloop-exec/src/bounded.rs` (diagnostic stderr
  capture path), `crates/workloop-exec/src/workspace.rs` (refresh
  stage diagnostics, redaction/bounds, staging import detail), the
  regression tests in `crates/workloop-exec/tests/` and workspace unit
  tests, and the normative wording updates in `docs/worker-protocol.md`
  plus operator docs.
- **Required tier**: `docs/security/review-policy.md` — the diff
  touches `crates/workloop-exec/src/bounded.rs`, a named trust-boundary
  surface, and the normative fetch-boundary paragraph in
  `docs/worker-protocol.md`.

## Invariants checked at the settling code

- **Bounded stderr excerpt, never a credential.** Selector `exchange`
  keeps `keep_stderr = false` and never retains stderr content
  (`bounded.rs:344-347`, `bounded.rs:214-231`); only the operator-side
  `exchange_capturing_stderr` opts in (`bounded.rs:235-253`). Stderr
  exceeding the drain bound remains a typed
  `Err(ExchangeError::StderrOverflow)` with no partial content
  (`bounded.rs:473-480`); `DiagnosticExchange` carries only a bounded
  non-overflow prefix (`bounded.rs:69-78`). `bounded_git_excerpt`
  (`workspace.rs:1585-1601`) renders one line and at most
  `REFRESH_DIAGNOSTIC_EXCERPT_BYTES` = 200 rendered bytes
  (`workspace.rs:110`), flattening control/format characters through
  the shared #580 renderer. `redact_git_diagnostic`
  (`workspace.rs:1513-1583`) uses boundary-matched known-path/URL
  replacement via `redact_known` (`workspace.rs:1467-1511`,
  `is_path_char` at `workspace.rs:1460-1465`) plus token-level
  URL/userinfo redaction: origin/source URL and path (including
  slashless multi-component fragments), whitespace-containing paths,
  trailing-slash/subpath continuations, `://` tokens, and userinfo
  tokens become `<origin>`; short single-component paths (`/app`,
  `/git`) cannot rewrite ordinary diagnostic words or longer path
  components. Tests: fixture `workspace_preparation.rs:1793-1843`,
  unit test `workspace.rs:2701-2784`, and staging-import unit test
  `workspace.rs:2817-2845`.
- **Stage and outcome are never swallowed into generic detail.** Every
  refresh branch sets a typed diagnostic: lock wait expiry
  (`workspace.rs:1707-1718`), unconfigured/failed origin read
  (`workspace.rs:1727-1740`, `source_origin` at
  `workspace.rs:1320-1337`), nonzero fetch/timeout/overflow/launch
  (`workspace.rs:1742-1795`, `RefreshFetchFailure` at
  `workspace.rs:1405-1452`), or genuine absence after successful
  fetches (`RefreshDiagnostic::absent`, `workspace.rs:1364-1371`). The
  diagnostic is appended to every `MissingBase` arm in
  `validate_git_gate` (`workspace.rs:1806-1894`) and therefore reaches
  the durable `LaunchRefused` observation reason
  (`supervisor.rs:4664`, `refuse_launch` at `supervisor.rs:5114`).
  Staging import fetch failures carry a bounded git excerpt and redact
  their source path through `git_import` (`workspace.rs:1636-1658`,
  call sites `workspace.rs:1966`, `:2017`, `:2051`, `:2089`). Pinned by
  `workspace.rs:2639-2845` and the v2 durable-observation test
  `request_v2_dispatch.rs:1762-1825`.
- **Bounds and fail-closed behavior are unchanged.** The refresh pass
  still shares one 30 s ceiling, 45 s per-mirror lock wait, 5 s local
  checks and one advertised-ref fetch + raw-object fallback with no
  retry loop (`workspace.rs:92-110`, `:1660-1795`). A failed/skipped or
  genuinely absent object still refuses with `MissingBase` before any
  staging tree exists; existing #848 refresh tests and all
  `workspace_preparation` contract tests are green. Lock contention
  (`workspace.rs:2639-2666`) and expired-deadline
  (`workspace.rs:2668-2699`) unit tests pin the stage diagnostics;
  stderr overflow is a typed failed fetch rendered `stderr overflow`
  (`workspace.rs:2786-2815`).
- **Refresh argv stays object-id only and subprocess-hardened.** The
  `is_hex_sha1` gate remains before any fetch argv is built
  (`workspace.rs:1695-1704`); `SOURCE_REFRESH_GIT_CONFIG_ARGS` and the
  allowlisted environment are unchanged (`workspace.rs:150-203`). The
  diagnostic capture reuses `bounded::exchange_core` process-group,
  deadline, and drain bounds (`bounded.rs:259-...`) and preserves
  selector nonzero-exit classification when `keep_stderr = false`
  (`bounded.rs:440-466`).
- **Diagnostic facts drive no authority.** The refresh diagnostic is
  plain text in the existing `PreparationError` → `LaunchRefused`
  observation path; no new observation variant, prompt input, or
  decision classifier trusts it. `assess` still parks a refusal on the
  existing operator repair path (`work.rs:7057-7107`).
- **Charged-attempt accounting is intentional and documented.** A
  workspace-preparation refusal resolves through `LaunchRefused`;
  `refund_refused_attempt` restores role-scoped accounts/`next_role`/
  `resume_note` while `invocations_used` stays charged so request ids
  never repeat (`work.rs:9092-9114`, `docs/lifecycle.md:170`). Pinned
  by `request_v2_dispatch.rs:1829-1886` and
  `workloop-store/tests/contract_commands.rs:7812-7908`.
- **On-demand refresh rationale recorded.** No periodic/startup loop is
  added; `docs/v0.3-installation.md:128-143` and
  `docs/worker-protocol.md:332` document that on-demand refresh is the
  only bound-object correctness requirement and mirror head freshness
  stays the operator's responsibility. Failed fetches (nonzero or
  timeout) carry a bounded git excerpt / timeout reason; skipped
  refreshes (lock contention, unconfigured origin) carry their bounded
  skip reason.

## Findings and dispositions

- **Implementer self-review — no blocking findings.** Accepted
  residues: cross-process mirror contention still relies on git's own
  locks and fails closed; non-URL remote prose in git stderr is bounded
  and line-sanitized but not a general secret scrubber; the real 30 s
  timeout arm is exercised through the expired-deadline unit path
  rather than a 30 s wait.
- **Independent pi manifest-conformance review on `0fb93cd1` — seven
  findings (FIND-001..007), all resolved in `964646b1`:**
  runner failure classes documented/tested; staging-import excerpt test
  added; selector nonzero-exit classification preserved; unit tests
  listed in the manifest; INV-007 grep made case-insensitive and
  recorded; Fix-role refund/resume-id contract test added; redaction
  test made non-vacuous with slashless path coverage.
- **Shadow review on `b1295b3f` — four findings (FIND-008..011), all
  resolved in `967ae022` / `44c7b9cb`:** token-scoped redaction for
  short paths; non-vacuous URL/userinfo redaction test; accurate docs
  skip-vs-failure wording; PR title/body rewritten in English per
  repository rule.
- **Shadow review on `619bf020` — three findings (FIND-012..014), all
  resolved in `d23dc2a1`:** removed the always-false
  `stderr_truncated` field/dead branch (overflow stays a typed failed
  fetch); staging import redacts the local source path; docs classify
  fetch timeout as failed and reserve skipped for lock contention /
  unconfigured origin.
- **Shadow review on `a2471f6b` — one new finding (FIND-015), resolved
  in `35d7b845`:** paths containing whitespace or trailing subpaths
  now match at path boundaries through `redact_known`
  (`workspace.rs:1467-1511`, `redact_git_diagnostic` at
  `workspace.rs:1513-1583`), while a longer unrelated component such
  as `/tmp/source2` against origin `/tmp/source` is left untouched;
  pinned by the whitespace/subpath/trailing-slash assertions in
  `workspace.rs:2757-2784`. The previously reported stale PR-title
  candidate is refuted by the current English PR title/body.
