# Per-change security review — issue #867 (source-mirror refresh diagnostics)

- **Reviewed head**: implementation commit on `issue-867-agent` (see PR
  head for the exact pin).
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`; independent review disposition
  recorded below once the manifest-conformance pass returns.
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
  `bounded_git_excerpt` (`workspace.rs:1501-1521`,
  `REFRESH_DIAGNOSTIC_EXCERPT_BYTES` at `workspace.rs:110`), flattening
  control/format characters through the shared #580 renderer
  (`adapter.rs` `single_line_bounded`). `redact_git_diagnostic`
  (`workspace.rs:1462-1499`) redacts the mirror's configured origin URL
  **and its path component**, URL-shaped tokens (`://`), and
  userinfo/scp-shaped tokens (`@` + `:`) before rendering. The failing
  refresh fixture (`workspace_preparation.rs:1793-1843`) carries a
  secret-shaped origin path and asserts the refusal neither echoes the
  token nor exceeds the bound; the unit test at
  `workspace.rs:2615-2639` pins URL/userinfo redaction, control-character
  flattening and the 200-byte bound.
- **Stage and outcome are never swallowed into generic detail.** Every
  refresh branch sets a typed diagnostic: lock wait expiry
  (`workspace.rs:1627-1638`), unconfigured/failed origin read
  (`workspace.rs:1647-1662`, `source_origin` at `workspace.rs:1320-1337`),
  nonzero fetch/timeout/overflow/launch (`workspace.rs:1664-1715`,
  `RefreshFetchFailure` at `workspace.rs:1392-1451`), or genuine
  absence after successful fetches (`RefreshDiagnostic::absent`). The
  diagnostic is appended to every `MissingBase` arm in
  `validate_git_gate` (`workspace.rs:1726-1814`) and therefore reaches
  the durable `LaunchRefused` observation reason (`supervisor.rs:4664`,
  `refuse_launch` at `supervisor.rs:5114`). Staging import fetch
  failures also carry a bounded git excerpt through `git_import`
  (`workspace.rs:1556-1574`, `build_staging` call sites
  `workspace.rs:1890`, `:1941`, `:1976`, `:2015`) instead of a bare
  "could not be imported". Pinned by
  `workspace.rs:2555-2613` and the v2 durable-observation test
  `request_v2_dispatch.rs:1762-1825`.
- **Bounds and fail-closed behavior are unchanged.** The refresh pass
  still shares one 30 s ceiling, 45 s per-mirror lock wait, 5 s local
  checks and one advertised-ref fetch + raw-object fallback with no
  retry loop (`workspace.rs:92-110`, `:1580-1715`). A failed/skipped or
  genuinely absent object still refuses with `MissingBase` before any
  staging tree exists; the existing #848 refresh tests and all
  `workspace_preparation` contract tests are green. The lock
  contention unit test (`workspace.rs:2555-2580`) pins the skip stage,
  and expired-deadline test (`workspace.rs:2584-2611`) pins the fetch
  stage.
- **Refresh argv stays object-id only and subprocess-hardened.** The
  `is_hex_sha1` gate remains before any fetch argv is built
  (`workspace.rs:1615-1624`); `SOURCE_REFRESH_GIT_CONFIG_ARGS` and the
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
  `request_v2_dispatch.rs:1829-1886`.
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
- **Independent review**: pending manifest-conformance pass; this
  section will record its disposition.
