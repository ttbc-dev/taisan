# Per-change security review — issue #848 (bounded source-mirror refresh on missing bound objects)

- **Reviewed head**: implementation commit
  `d3a69b3f10b2855c125b474e022005087362e291` on `issue-848-agent`
  (earlier implementation commits `f5204e90` and `ce84a201`, the
  test-only wording alignment `7056bb6d`, and this record itself are
  the only content not covered by that pin).
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`. An independent pi
  manifest-conformance review was attempted and blocked by the
  provider quota (`usage_limit_reached`); no independent review result
  exists, so the PR is reported as `PR_READY_WITH_BLOCKED_REVIEW`.
  Machine shadow reviews posted candidate findings on earlier heads;
  their dispositions are recorded below.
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
  object, sharing one 30 s fetch ceiling
  (`crates/workloop-exec/src/workspace.rs:90-94`,
  `crates/workloop-exec/src/workspace.rs:1322-1411`).
  `bounded::exchange` terminates the whole process group on expiry
  (`crates/workloop-exec/src/workspace.rs:205-234`). A failed or
  still-absent object returns the exact existing `MissingBase` detail
  and creates no workspace; no retry loop exists
  (`crates/workloop-exec/src/workspace.rs:1413-1498`).
- **Only the operator-configured mirror and its local `origin` are
  fetched.** The fetch source is `RepositorySource.path` (the
  dispatch profile's `source_path`), never the Worker workspace; the
  remote is the mirror's repo-local `origin`, never a request-supplied
  URL (`crates/workloop-exec/src/workspace.rs:1306-1312`,
  `crates/workloop-exec/src/workspace.rs:1368-1372`). Only validated
  40-lowerhex commit ids reach the fetch argument list
  (`crates/workloop-exec/src/workspace.rs:1352-1358`).
- **The refresh subprocess is hardened.** Hooks and fsmonitor are
  disabled, lower-scope credential helpers are cleared and the helper
  is pinned to `!gh auth git-credential`, and only the `https` and
  `file` transports are admitted
  (`crates/workloop-exec/src/workspace.rs:150-166`,
  `crates/workloop-exec/src/workspace.rs:193-201`). The environment
  allowlist excludes `GH_TOKEN`, `GITHUB_TOKEN`, `TAISAN_*`, and
  role-provider variables (`crates/workloop-exec/src/workspace.rs:167-203`).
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
  mirror (`crates/workloop-exec/src/workspace.rs:1263-1276`); lock
  acquisition is bounded by a 45 s try-lock wait that exceeds the
  holder's worst-case hold time (two 5 s local checks plus the 30 s
  fetch ceiling = 40 s), and the fetch ceiling starts after the lock is
  held (`crates/workloop-exec/src/workspace.rs:102-106`,
  `crates/workloop-exec/src/workspace.rs:1278-1296`,
  `crates/workloop-exec/src/workspace.rs:1373-1378`). The local
  `cat-file`/`remote get-url` checks under the lock carry their own
  5 s ceiling (`crates/workloop-exec/src/workspace.rs:96-100`,
  `crates/workloop-exec/src/workspace.rs:1298-1312`). Cross-process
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
  resolved:**
  - *PR title/description not in English*: PR metadata updated to
    English per `AGENTS.md`.
  - *Global refresh mutex / deadline consumed by lock wait*: replaced
    the process-wide lock with a per-mirror lock map, bounded the lock
    wait, moved the fetch ceiling after lock acquisition, and bounded
    the local checks (`workspace.rs:96-106`, `:1263-1312`,
    `:1373-1378`).
  - *Missing tests for Coding base and SourceObject produced/base
    branches*: added four regressions covering Coding base refresh,
    adopted produced refresh, adopted base refresh before the ancestry
    refusal, and adopted produced refusal without a refreshable origin
    (`workspace_preparation.rs:1742-1944`).
  - *Security record lacked file:line citations*: this record now cites
    the reviewed lines for every claim.
  - *Security record overstated the refresh as one fetch*: corrected
    to "one bounded refresh pass — an advertised-ref fetch plus a
    raw-object fetch for each missing bound object, sharing one 30 s
    fetch ceiling" in this record.
  - *Deployment docs overstated the refresh as one fetch*: corrected
    in `docs/v0.3-installation.md:118-131`,
    `docs/remote-executor-quickstart.md:482-488`, and
    `docs/worker-protocol.md:332`.
- **Shadow review on `4d85b29d` — three candidate findings, all
  resolved in `d3a69b3f`:**
  - *Lock wait shorter than holder worst-case hold time*: raised the
    lock wait to 45 s (above the 40 s holder worst case) and lowered
    the local-check ceiling to 5 s
    (`workspace.rs:96-106`, `:1278-1296`).
  - *Security record said six findings but dispositioned five*: this
    record now lists all six prior findings separately above.
  - *Docs understated worst-case refresh latency*: the deployment docs
    now state the 30 s fetch ceiling, 45 s lock wait, and 5 s local
    check ceilings (`docs/v0.3-installation.md:118-131`,
    `docs/remote-executor-quickstart.md:482-488`,
    `docs/worker-protocol.md:332`).
- **Independent review**: unavailable at review time (pi provider
  quota reached; not retried per the review workflow). The local
  self-review and manifest/test correspondence check stand in its
  place; any subsequent PR bot findings are tracked in the PR and
  findings ledger, and any finding that changes this surface is
  resolved in the same change and recorded here.
