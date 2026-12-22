# Per-change security review — issue #848 (bounded source-mirror refresh on missing bound objects)

- **Reviewed head**: implementation commit
  `f5204e90` on `issue-848-agent` (the wording-assertion alignment
  commit `7056bb6d` is test-only and this record itself are the only
  content not covered by that pin).
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`. An independent pi
  manifest-conformance review was attempted and blocked by the
  provider quota (`usage_limit_reached`); no independent review result
  exists, so the PR is reported as `PR_READY_WITH_BLOCKED_REVIEW`.
- **Review date**: 2026-12-22.
- **Verdict**: no blocking findings from the implementer self-review.
  The refresh path is bounded, operator-scoped, and fails closed into
  the pre-existing `MissingBase` refusal.
- **Scope**: `crates/workloop-exec/src/workspace.rs` (source-mirror
  refresh helper and `validate_git_gate`), the new regression tests in
  `crates/workloop-exec/tests/workspace_preparation.rs` and
  `crates/workloop-exec/tests/request_v2_dispatch.rs`, and the
  deployment/trust-boundary wording in `docs/v0.3-installation.md`,
  `docs/remote-executor-quickstart.md`, and `docs/worker-protocol.md`.
- **Required tier**: `review-policy.md` "Review required" — the diff
  adds a credential-adjacent subprocess path (`gh auth
  git-credential`) and touches the normative trust-boundary text in
  `docs/worker-protocol.md`.

## Invariants checked at the refresh boundary

- **The refresh is bounded and single-shot per preparation.** A
  missing bound object triggers at most one advertised-ref fetch and
  one raw-object fetch from the mirror's `origin`, sharing one 30 s
  wall-clock ceiling that starts before the in-process refresh lock
  wait; `bounded::exchange` terminates the whole process group on
  expiry. A failed or still-absent object returns the exact existing
  `MissingBase` detail and creates no workspace; no retry loop exists
  (`workspace.rs` `SourceRefresh`, `SOURCE_REFRESH_TIMEOUT`).
- **Only the operator-configured mirror and its local `origin` are
  fetched.** The fetch source is `RepositorySource.path` (the
  dispatch profile's `source_path`), never the Worker workspace; the
  remote is the mirror's repo-local `origin`, never a
  request-supplied URL. Only validated 40-lowerhex commit ids reach
  the fetch argument list (`is_hex_sha1` guard in `SourceRefresh::refresh`).
- **The refresh subprocess is hardened.** Hooks and fsmonitor are
  disabled, lower-scope credential helpers are cleared and the helper
  is pinned to `!gh auth git-credential`, only the `https` and `file`
  transports are admitted (`GIT_ALLOW_PROTOCOL=https:file` plus
  `protocol.allow=never` overrides), and the environment allowlist
  excludes `GH_TOKEN`, `GITHUB_TOKEN`, `TAISAN_*`, and role-provider
  variables. The mirror's remote URL and helper output never enter
  argv, errors, logs, or the prepared workspace; the failing-refresh
  regression asserts the refusal does not echo a secret-shaped origin
  URL.
- **Existing behavior is unchanged when no refresh is needed.** A
  present base/produced/conflict target performs no fetch; the
  existing credential-separation test (a token-bearing unreachable
  origin on a mirror whose base is present) remains green, and the
  prepared workspace still carries no remotes, hooks, or credentials.
- **Fail-closed pause is preserved.** The new
  `request_v2_dispatch` regression drives a conflict repair whose
  refresh fails, asserts the exact `workspace preparation refused:
  missing base: conflict target is not present in the source`
  `LaunchRefused` fact, feeds it through Core, and confirms the
  Execution parks `paused` with `repair: launch refused before spawn`.
- **Concurrency is serialized in-process.** A process-wide mutex
  covers the refresh fetches only (never a store transaction or the
  workspace flock); cross-process contention remains git's own lock
  and fails closed into the same refusal.

## Findings and dispositions

- **Implementer self-review — no blocking findings.** Two accepted
  residues are recorded in the impact manifest: cross-process refresh
  contention relies on git's own locks and fails closed; ssh-only
  origins and a missing operator `gh auth` session keep the existing
  manual-recovery refusal. A generic `git fetch origin` updates the
  mirror's remote-tracking refs exactly as the documented manual
  recovery did, and never changes local branches or the prepared
  workspace.
- **Independent review**: unavailable at review time (pi provider
  quota reached; not retried per the review workflow). The local
  self-review and manifest/test correspondence check stand in its
  place; any subsequent PR bot findings are tracked in the PR and
  findings ledger, and any finding that changes this surface is
  resolved in the same change and recorded here.
