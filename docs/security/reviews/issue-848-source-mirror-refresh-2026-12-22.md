# Per-change security review — issue #848 (bounded source-mirror refresh on missing bound objects)

- **Reviewed head**: implementation commit
  `ce84a20178c05364e66b4a3fe2e94cf99269293b` on `issue-848-agent`
  (the earlier implementation commit `f5204e90`, the test-only
  wording alignment `7056bb6d`, and this record itself are the only
  content not covered by that pin).
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`. An independent pi
  manifest-conformance review was attempted and blocked by the
  provider quota (`usage_limit_reached`); no independent review result
  exists, so the PR is reported as `PR_READY_WITH_BLOCKED_REVIEW`.
  A machine shadow review posted six candidate findings on the
  previous head; their dispositions are recorded below.
- **Review date**: 2026-12-22.
- **Verdict**: no blocking findings remain from the implementer
  self-review. The refresh path is bounded, operator-scoped, and fails
  closed into the pre-existing `MissingBase` refusal.
- **Scope**: `crates/workloop-exec/src/workspace.rs` (source-mirror
  refresh helper and `validate_git_gate`), the new regression tests in
  `crates/workloop-exec/tests/workspace_preparation.rs` and
  `crates/workloop-exec/tests/request_v2_dispatch.rs`, and the
  deployment/trust-boundary wording in `docs/v0.3-installation.md`,
  `docs/remote-executor-quickstart.md`, and `docs/worker-protocol.md`.
- **Required tier**: `docs/security/review-policy.md:30-40` "Review
  required" — the diff adds a credential-adjacent subprocess path
  (`gh auth git-credential`) and touches the normative trust-boundary
  text in `docs/worker-protocol.md:332`.

## Invariants checked at the refresh boundary

- **The refresh is bounded and single-pass per preparation.** A
  missing bound object triggers one bounded refresh pass: at most one
  advertised-ref fetch plus a raw-object fetch for each missing bound
  object, sharing one 30 s wall-clock ceiling
  (`crates/workloop-exec/src/workspace.rs:90-94`,
  `crates/workloop-exec/src/workspace.rs:1316-1405`).
  `bounded::exchange` terminates the whole process group on expiry
  (`crates/workloop-exec/src/workspace.rs:199-228`). A failed or
  still-absent object returns the exact existing `MissingBase` detail
  and creates no workspace; no retry loop exists
  (`crates/workloop-exec/src/workspace.rs:1407-1492`).
- **Only the operator-configured mirror and its local `origin` are
  fetched.** The fetch source is `RepositorySource.path` (the
  dispatch profile's `source_path`), never the Worker workspace; the
  remote is the mirror's repo-local `origin`, never a request-supplied
  URL (`crates/workloop-exec/src/workspace.rs:1300-1306`,
  `crates/workloop-exec/src/workspace.rs:1362-1366`). Only validated
  40-lowerhex commit ids reach the fetch argument list
  (`crates/workloop-exec/src/workspace.rs:1346-1352`).
- **The refresh subprocess is hardened.** Hooks and fsmonitor are
  disabled, lower-scope credential helpers are cleared and the helper
  is pinned to `!gh auth git-credential`, and only the `https` and
  `file` transports are admitted
  (`crates/workloop-exec/src/workspace.rs:138-154`,
  `crates/workloop-exec/src/workspace.rs:187-195`). The environment
  allowlist excludes `GH_TOKEN`, `GITHUB_TOKEN`, `TAISAN_*`, and
  role-provider variables (`crates/workloop-exec/src/workspace.rs:156-197`).
  The mirror's remote URL and helper output never enter argv, errors,
  logs, or the prepared workspace; the failing-refresh regression
  asserts the refusal does not echo a secret-shaped origin URL
  (`crates/workloop-exec/tests/workspace_preparation.rs:1633-1689`).
- **Existing behavior is unchanged when no refresh is needed.** A
  present base/produced/conflict target performs no fetch; the
  existing credential-separation test (a token-bearing unreachable
  origin on a mirror whose base is present) remains green
  (`crates/workloop-exec/tests/workspace_preparation.rs:2849-2877`),
  and the prepared workspace still carries no remotes, hooks, or
  credentials.
- **Fail-closed pause is preserved.** The new
  `request_v2_dispatch` regression drives a conflict repair whose
  refresh fails, asserts the exact `workspace preparation refused:
  missing base: conflict target is not present in the source`
  `LaunchRefused` fact, feeds it through Core, and confirms the
  Execution parks `paused` with `repair: launch refused before spawn`
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:1653-1703`).
- **Concurrency is per-mirror and bounded.** A per-mirror lock map
  serializes refreshes on one mirror without blocking an unrelated
  mirror (`crates/workloop-exec/src/workspace.rs:1257-1270`); lock
  acquisition is bounded by a 30 s try-lock wait and the fetch ceiling
  starts after the lock is held
  (`crates/workloop-exec/src/workspace.rs:1272-1290`,
  `crates/workloop-exec/src/workspace.rs:1367-1372`). The local
  `cat-file`/`remote get-url` checks under the lock carry their own
  10 s ceiling (`crates/workloop-exec/src/workspace.rs:96-100`,
  `crates/workloop-exec/src/workspace.rs:1292-1306`). Cross-process
  contention remains git's own lock and fails closed into the same
  refusal.

## Findings and dispositions

- **Implementer self-review — no blocking findings.** Accepted
  residues are recorded in the impact manifest: cross-process refresh
  contention relies on git's own locks and fails closed; ssh-only
  origins and a missing operator `gh auth` session keep the existing
  manual-recovery refusal. A generic `git fetch origin` updates the
  mirror's remote-tracking refs exactly as the documented manual
  recovery did, and never changes local branches or the prepared
  workspace.
- **Shadow review on `54025875` — six candidate findings, all
  resolved in `ce84a201` or by the PR metadata update:**
  - *Global refresh mutex / deadline consumed by lock wait*: replaced
    the process-wide lock with a per-mirror lock map, bounded the lock
    wait, moved the fetch ceiling after lock acquisition, and bounded
    the local checks (`workspace.rs:96-100`, `:1257-1306`,
    `:1367-1372`).
  - *Missing tests for Coding base and SourceObject produced/base
    branches*: added four regressions covering Coding base refresh,
    adopted produced refresh, adopted base refresh before the ancestry
    refusal, and adopted produced refusal without a refreshable origin
    (`workspace_preparation.rs:1742-1944`).
  - *Security record lacked file:line citations*: this record now cites
    the reviewed lines for every claim.
  - *Security record and deployment docs overstated the refresh as one
    fetch*: corrected to "one bounded refresh pass — an advertised-ref
    fetch plus a raw-object fetch for each missing bound object,
    sharing one 30 s ceiling" in this record,
    `docs/v0.3-installation.md:118-128`,
    `docs/remote-executor-quickstart.md:482-487`, and
    `docs/worker-protocol.md:332`.
  - *PR title/description not in English*: PR metadata updated to
    English per `AGENTS.md`.
- **Independent review**: unavailable at review time (pi provider
  quota reached; not retried per the review workflow). The local
  self-review and manifest/test correspondence check stand in its
  place; any subsequent PR bot findings are tracked in the PR and
  findings ledger, and any finding that changes this surface is
  resolved in the same change and recorded here.
