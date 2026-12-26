# Per-change security review — issue #869 (resolve the Coding workspace base from the refreshed target ref)

- **Date**: 2026-12-25
- **Scope**: `crates/workloop-exec/src/workspace.rs` (target-ref
  refresh, Coding base resolution, mirror `HEAD` alignment, staged
  base verification), `crates/workloop-exec/src/request_v2.rs`
  (Coding base resolution folded into `build_request_body`),
  regression coverage in
  `crates/workloop-exec/tests/request_v2_dispatch.rs`, and the
  normative prose in `docs/worker-protocol.md`,
  `docs/v0.3-installation.md`, `docs/v0.3.md`, and
  `docs/remote-executor-quickstart.md`. The change replaces the
  Coding base read of the mirror's mutable `HEAD` with an explicit
  target-ref resolution frozen in the durable request body.
- **Verdict**: no blocking findings. The new fetch path reuses the
  already-reviewed #848 hardening, fails closed on every refresh or
  resolution error, and never echoes remote configuration.

## Trust boundary and invariants checked

- **Only the operator-configured mirror and its own `origin` are
  touched.** The base source is `V2Dispatch::source_for`, matched to
  the Work's repository binding (`crates/workloop-exec/src/request_v2.rs:1990-1997`).
  The fetch target is the literal `origin` remote with a fixed
  refspec (`crates/workloop-exec/src/workspace.rs:1617-1644`); no
  request-supplied URL, path, refspec, or `HEAD` reaches git argv.
- **The fetch subprocess is hardened.** It uses the #848
  `SOURCE_REFRESH_GIT_CONFIG_ARGS` (hooks/fsmonitor disabled, lower
  credential helpers cleared, `gh auth git-credential` pinned,
  only `https`/`file` transports admitted) and the allowlisted
  `SOURCE_REFRESH_ENV_PASSTHROUGH` without `GH_TOKEN`/`GITHUB_TOKEN`/
  `TAISAN_*` (`crates/workloop-exec/src/workspace.rs:168-223`,
  `crates/workloop-exec/src/workspace.rs:1631-1644`). The Worker never
  sees the mirror, its remote URL, or helper output.
- **Diagnostics are bounded and non-leaking.** Every refusal uses a
  fixed short stage/prefix (`source target ref refresh failed: ...`,
  `source target ref is not resolvable`, `source mirror HEAD ...`) plus
  at most a bounded redacted git error excerpt; raw stderr and the
  remote URL never enter the error
  (`crates/workloop-exec/src/workspace.rs:1465-1816`). The
  failing-refresh regression asserts the refusal stays under 700 bytes
  with a redacted excerpt and never echoes a secret-shaped origin URL
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:2339-2394`).
- **Fail-closed, never a stale fallback.** With `origin` configured,
  the fetch must exit zero within the 30 s ceiling; any non-zero
  exit, timeout, missing status, or launch failure refuses
  `request.base_unavailable` before the request body is frozen
  (`crates/workloop-exec/src/workspace.rs:1617-1644`,
  `crates/workloop-exec/src/request_v2.rs:2003-2016`). Every origin,
  branch, and ref probe distinguishes its documented absent answer
  from a git execution/probe failure, and a probe failure refuses with
  a fixed bounded diagnostic instead of reading as "no origin" or
  falling back to another branch. The test
  verifies the cached old remote ref is not silently chosen, no
  workspace is created, and the mirror `HEAD` stays unadvanced
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:2339-2394`).
  An explicitly supplied target branch (adopted binding/hint path)
  deleted from `origin` is also refused: the refresh's `--prune` drops
  the cached remote-tracking ref instead of pinning its last commit
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:3242-3284`, which
  exercises the explicit `Some("main")` hint path). Without a hint,
  resolution falls through the normal `origin/HEAD`, checked-out, or
  unambiguous candidate selection rather than treating that deleted
  hinted branch as authoritative.
- **The base is immutable once recorded.** The resolved 40-hex commit
  is frozen into the durable `WorkerRequestV2` body, prepared
  workspace reuse binds the body's base, and `build_staging` verifies
  `refs/heads/taisan-base` equals the pinned base
  (`crates/workloop-exec/src/workspace.rs:2690-2705`). Only the
  Work's first Coding request resolves the target; later Coding
  requests for the same Work (retry, resume, empty-produce re-drive)
  reuse the recorded base, so a later target move changes only the
  resolution for a new Work and the existing Work's body and workspace
  stay at the old commit
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:2400-2455`).
  Restart replays the recorded body without re-resolving
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:2461-2525`).
- **Mirror `HEAD` advance is explicit, verified, and preserves the
  branch hint.** The resolved commit is checked as a commit via
  `rev-parse --verify <ref>^{commit}` (`crates/workloop-exec/src/workspace.rs:1485-1508`).
  When `HEAD` is attached to the resolved target branch,
  `source_align_head` advances that branch ref so `HEAD` stays
  symbolic and the checked-out-branch hint survives for later
  resolutions; otherwise it moves `HEAD` with `update-ref --no-deref`
  (`crates/workloop-exec/src/workspace.rs:1651-1754`). The readback
  refuses any mismatch. Neither path rewrites an existing Work's
  recorded body or workspace, and the mirror's worktree/index is not
  rewritten; the mirror is trusted installation state, not
  Worker-writable space. The attached-mirror regression covers a
  mirror without `origin/HEAD`, multiple remote branches, and
  repeated resolutions as the target branch advances
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:3107-3170`).
- **Concurrency is per-mirror and bounded.** Resolution runs under
  the existing per-mirror lock (`crates/workloop-exec/src/workspace.rs:1316-1463`).
  Every git invocation under the lock is bounded either by the 30 s
  fetch ceiling (`SOURCE_REFRESH_TIMEOUT`) or the 5 s local-check
  ceiling (`SOURCE_LOCAL_CHECK_TIMEOUT`), including ref-format
  validation now routed through `source_local_run`
  (`crates/workloop-exec/src/workspace.rs:92-119`,
  `crates/workloop-exec/src/workspace.rs:342-359`,
  `crates/workloop-exec/src/workspace.rs:1485-1508`,
  `crates/workloop-exec/src/workspace.rs:1651-1754`). The resolution
  path runs at most 13 local git checks; each bounded exchange can
  additionally spend two sequential 2 s `DRAIN_GRACE` teardown waits
  after its deadline, so the holder worst case is (30 + 2×2) +
  13×(5 + 2×2) = 151 s, below the 160 s per-mirror lock wait;
  the constant-bound test and the real-path invocation-count test
  (thread-local counter over the longest branch path, bounded by the
  declared under-lock checks plus the one pre-lock probe) pin that
  relation (`crates/workloop-exec/src/workspace.rs:4031-4039`,
  `crates/workloop-exec/src/workspace.rs:4060-4134`). The lock spans
  processes, not just threads: the in-process mutex plus an exclusive
  `flock` on `taisan-source-refresh.lock` in the mirror's git dir share
  the same 160 s deadline, opened `O_NOFOLLOW` and refusing a symlink
  lock path (`crates/workloop-exec/src/workspace.rs:1316-1463`).
  `source_git_dir` resolves a gitfile checkout (linked worktree,
  submodule, or `--separate-git-dir`) to its real git dir instead of
  assuming `.git` is a directory, `source_common_git_dir` follows its
  `commondir` pointer, and
  `source_refresh_lock_path_resolves_a_gitfile_checkout` covers locking
  the shared common git dir so all worktree views of one mirror share
  one lock (`crates/workloop-exec/src/workspace.rs:1326-1376`,
  `crates/workloop-exec/src/workspace.rs:3821-3864`). The
  cross-process regression spawns a separate process holding the flock
  and proves the second acquire times out within its bounded deadline
  and succeeds after release
  (`crates/workloop-exec/src/workspace.rs:3695-3754`). Mirror HEAD is
  observed under the lock before the fetch/resolution window and
  `update-ref` compare-and-swaps against that pre-resolution value, so
  an external advancement during the window or outside the lock refuses
  instead of last-writer-wins regressing HEAD. `source_observed_head`
  treats only `rev-parse --verify --quiet HEAD` exit 1 as an unborn
  HEAD (other statuses/errors refuse), and an unborn detached HEAD that
  has no comparable old object refuses alignment rather than issuing an
  unguarded `update-ref`
  (`crates/workloop-exec/src/workspace.rs:1651-1754`,
  `crates/workloop-exec/src/workspace.rs:3647-3670`,
  `crates/workloop-exec/src/workspace.rs:3867-3908`,
  `crates/workloop-exec/src/workspace.rs:3911-4028`). Concurrent
  resolutions on one mirror and a moving target pin complete target
  commits and converge on the later target
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:3062-3099`).
- **Detached stale `HEAD` cannot pin a new Work.** The target branch
  is resolved from the adopted change binding, `origin/HEAD` (only
  when its target ref resolves), the checked-out branch when a
  matching remote ref exists, or the declared branches (preferring
  `main`, else requiring exactly one); a detached mirror with no
  resolvable target fails closed
  (`crates/workloop-exec/src/workspace.rs:1567-1607`). The detached
  stale-HEAD regression pins the new base to the refreshed target
  and checks the fresh tree (`INVARIANTS.md` present)
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:2239-2279`).
  A detached mirror with no `origin/HEAD` prefers `main` among multiple
  branches and fails closed when the remaining branches are ambiguous
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:3177-3236`).
  Git-valid branch names carrying characters such as `+` or `@` are
  accepted across the hint, `origin/HEAD`, and candidate paths, and an
  unusable supplied target-branch hint fails closed rather than
  silently falling back to another branch
  (`crates/workloop-exec/src/workspace.rs`).

## Findings and dispositions

- **Implementer self-review — no blocking findings.** The new path
  adds no credential material, no new environment passthrough, and no
  Worker-visible path. The mirror `HEAD` write is inside the trusted
  operator configuration boundary; the same-UID hostile local writer
  remains out of scope per `AGENTS.md`.
- **Shadow review on `d1899d51` — two candidate findings, both real
  and resolved:**
  - *Lock wait did not bound the holder*: `resolve_coding_base`
    called `check_ref` under the lock, which used the general 120 s
    `GIT_TIMEOUT`, and the local check count was understated.
    `check_ref` now uses the 5 s `source_local_run`, `source_ref_commit`
    is one `rev-parse --verify <ref>^{commit}` invocation, and the
    95 s wait is pinned above the 90 s worst case (30 s fetch + 12 ×
    5 s local checks) by
    `source_refresh_lock_wait_exceeds_resolution_holder_bound`
    (`crates/workloop-exec/src/workspace.rs:92-119`,
    `crates/workloop-exec/src/workspace.rs:4031-4039`); the latest
    bound now includes `bounded::exchange`'s two sequential 2 s
    teardown waits per invocation, so the wait is 160 s above the
    151 s worst case (13 checks).
  - *Attached mirror branch hint lost on `HEAD` alignment*:
    `update-ref --no-deref HEAD` detached an attached mirror and
    dropped the checked-out branch hint used when `origin/HEAD` is
    absent, so a later dispatch could switch to `main` or fail closed.
    `source_align_head` now advances the local branch ref when `HEAD`
    is attached to the resolved target branch (keeping `HEAD`
    symbolic) and detaches only otherwise; the attached-mirror
    regression resolves twice across target movement
    (`crates/workloop-exec/src/workspace.rs:1651-1754`,
    `crates/workloop-exec/tests/request_v2_dispatch.rs:3107-3170`).
- **Pi invariant review round on the shadow-fix working tree — three
  candidate findings, all real coverage gaps and resolved:**
  - *Lock-wait test only compared constants*: added a cfg(test)
    thread-local call counter on the single `source_local_run` path
    and a fixture exercising the longest resolver branch path;
    the test asserts actual calls stay within the declared under-lock
    bound plus the one pre-lock probe
    (`crates/workloop-exec/src/workspace.rs:1478-1559`,
    `crates/workloop-exec/src/workspace.rs:4060-4134`).
  - *Detached candidate-resolution branches untested*: added the
    detached no-origin/HEAD regression covering main preference and
    ambiguous fail-closed
    (`crates/workloop-exec/tests/request_v2_dispatch.rs:3177-3236`).
  - *Deleted target branch prune path untested*: added the deleted
    target-branch regression proving `--prune` drops the cached
    remote ref and the resolver refuses
    (`crates/workloop-exec/tests/request_v2_dispatch.rs:3242-3284`),
    and recorded `--prune` in the manifest behavior changes.
- **Shadow review on `71bd860d` — two candidate findings, both real
  and resolved:**
  - *Retried Coding request re-resolved the moved target*: every Coding
    request called `resolve_coding_base`, so a retry/re-admission of an
    existing Work after target movement froze a different base than the
    live `ws-<work>` receipt and `workspace::prepare` refused
    `WorkspaceConflict`. `build_request_body` now reads the newest prior
    Coding request body for the Work and reuses its recorded base; only
    the Work's first Coding request resolves the target fresh
    (`crates/workloop-exec/src/request_v2.rs`; regression
    `a_retried_coding_request_reuses_the_existing_works_frozen_base`).
  - *Target-branch hint silently discarded*: `source_target_branch`
    validated hints with the stricter wire predicate, dropping valid
    adopted branch names such as `release+1` and falling back to
    `origin/HEAD`/`main`; an unusable hint now fails closed and
    git-valid branch-name grammar is honored across hint, symbolic, and
    candidate paths (`crates/workloop-exec/src/workspace.rs`; regression
    `a_target_branch_hint_is_never_silently_discarded`).
- **Pi invariant review round 2 — CONVERGED.** No findings; the
  remaining "needs context" notes were checked against the local tree
  (the wait bound covers one holder; the call-count test bounds the
  real path; `build_request_body` and the missing-object refresh path
  keep their existing transaction/timeout placement; no stale 45 s
  doc references remain).
- **Pi invariant review round 3 — four findings (one critical, three
  consider), all real and resolved:**
  - *Origin probe failure read as "no origin"* (`INV-003`):
    `source_origin_configured` mapped every error/non-zero exit of
    `git remote get-url origin` to `false`, skipping the required fetch
    and resolving a stale local ref on a mirror whose probe failed.
    It now reads `remote.origin.url` via `git config --get`, treats only
    exit 1 as an absent remote, and refuses every other status or
    execution error as `source origin probe failed`
    (`crates/workloop-exec/src/workspace.rs`; unit regression
    `source_origin_probe_failure_refuses_and_absent_origin_is_distinct`).
  - *Branch/ref probe failures fell through to another branch*
    (`INV-003`): `source_symbolic_branch`, `source_ref_commit`, and
    `source_branch_candidates` collapsed `Err` and unexpected exit
    statuses into `None`/empty, allowing a timed-out `origin/HEAD`
    probe to pin `HEAD` or `main` instead. Each now propagates a bounded
    `MissingBase` refusal and treats only its documented absent status
    (`symbolic-ref`/`rev-parse --quiet` exit 1) as absent
    (`crates/workloop-exec/src/workspace.rs`; unit regression
    `source_probe_failures_propagate_instead_of_falling_back`).
  - *Prior Coding base selection relied on iteration order and skipped
    shadowing bodyless invocations* (`INV-005`): `prior_coding_base`
    now sorts executions by durable `ordinal` and reads each
    execution's requests newest-first via the committed-order
    `requests_for_execution`; a newer invoked Coding request with no v2
    body over an older v2 body faults instead of resurrecting the stale
    pin or re-resolving, while a Work whose only Coding invocations are
    bodyless legacy v1 rows still resolves its first v2 base fresh
    (`crates/workloop-exec/src/request_v2.rs`; regression
    `a_prior_coding_base_prefers_the_newest_body_and_faults_on_bodyless_shadowing`).
  - *Target-branch grammar coverage gaps* (`INV-006`): added `@` hint,
    detached candidate, and probe-failure coverage to the branch-hint
    regression (`a_target_branch_hint_is_never_silently_discarded`).
- **Shadow review on `a0336dcc` — one candidate finding, real and
  resolved:**
  - *Probe failure read as unborn HEAD and unguarded detached update*
    (`INV-007`): `source_observed_head` collapsed every non-zero
    `rev-parse` status into `Ok(None)`, so a failed probe looked like an
    unborn HEAD; with HEAD symbolic to a different unborn branch,
    `source_align_head_update_args` omitted the expected-old value and
    issued an unguarded `update-ref --no-deref HEAD` that could
    overwrite a concurrent advancement. It now uses
    `rev-parse --verify --quiet HEAD` and maps only exit 1 to
    `Ok(None)` while every other status/error refuses
    (`crates/workloop-exec/src/workspace.rs:1682-1705`; regression
    `source_observed_head_distinguishes_unborn_from_probe_failure`).
    The update-argument builder now returns `None` for a non-attached
    update with no old object, and `source_align_head` refuses that
    unborn detached case instead of emitting an unguarded update
    (`crates/workloop-exec/src/workspace.rs:1651-1680`,
    `crates/workloop-exec/src/workspace.rs:1714-1754`; regression
    `source_align_head_refuses_an_unguarded_unborn_symbolic_head`).
- **Shadow review on `f6080ff4` — two candidate findings, both real
  and resolved:**
  - *Gitfile mirror checkout lock path* (`INV-007`): `source_refresh_lock_path`
    assumed `.git` is a directory or the checkout itself is bare, so a
    gitfile checkout (linked worktree, submodule, or
    `--separate-git-dir`) opened `<dir>/.git/taisan-source-refresh.lock`
    under a regular file and failed with ENOTDIR, faulting every Coding
    base resolution and missing-object refresh. It now resolves `gitdir:`
    from the `.git` file (`source_git_dir`) before forming the lock path
    (`crates/workloop-exec/src/workspace.rs:1326-1376`; regression
    `source_refresh_lock_path_resolves_a_gitfile_checkout`).
  - *Compare-and-swap old value read after the resolution window*
    (`INV-007`): `source_align_head` read the expected old value only
    after the fetch/resolve step, so an external operator git command
    advancing HEAD/branch during that window was accepted as the
    expected old and overwritten by the older resolved commit.
    `resolve_coding_base` now observes HEAD under the lock before the
    fetch/resolution window (`source_observed_head`) and passes that
    pre-resolution value to the `update-ref` compare-and-swap; a stale
    expected old refuses instead of regressing HEAD
    (`crates/workloop-exec/src/workspace.rs:1682-1754`; regression
    `source_align_head_refuses_a_stale_observed_head_compare_and_swap`).
- **Shadow review on `22a8df9f` — two candidate findings, both real
  and resolved:**
  - *Cross-process mirror lock and unconditional `update-ref`* (`INV-007`):
    the mirror refresh lock was only an in-process mutex, so separate
    coordinator processes on one mirror could both acquire it and
    last-writer-wins regress `HEAD` via `update-ref` without an
    expected-old value — contradicting the review's accepted-risk
    claim. Resolution now also takes an exclusive cross-process `flock`
    on a lock file in the mirror's git dir under the same 160 s bounded
    wait, and `source_align_head` passes the observed old value to
    `update-ref` so any outside advancement refuses
    (`crates/workloop-exec/src/workspace.rs:1316-1463`,
    `crates/workloop-exec/src/workspace.rs:1651-1754`; regressions
    `cross_process_refresh_lock_contention_fails_closed_within_the_wait`
    and `source_align_head_update_args_carry_the_expected_old_value`).
  - *Stale security-review code locators*: refreshed every file:line
    locator in this record against the final tree (source checks,
    staged `taisan-base` check, tests, lock range, and helper ranges)
    so owner-verifiable evidence points at the claimed code.
- **Shadow review on `0f4414e6` — one security finding, real and
  resolved:**
  - *Raw origin URL skipped `url.*.insteadOf` expansion for redaction*
    (`INV-003`): `source_origin` read raw `remote.origin.url` via
    `git config --get`, while `git fetch origin` applies
    `url.*.insteadOf`, so an alias could expand to a secret-bearing
    path unknown to `redact_git_diagnostic` and reach the durable
    refusal. `source_origin` again uses `git remote get-url origin`
    (the expanded fetch URL), treats a configured-but-unusable remote
    (empty/missing URL, fallback remote name, or exit 2 with
    `remote.origin.*` keys) as `Failed`, classifies only a truly
    unconfigured remote as `Absent`, and the unit regression configures
    an `insteadOf` alias and asserts the expanded URL is returned before
    empty/fetch-only/malformed configurations yield `Failed`
    (`crates/workloop-exec/src/workspace.rs:1827-1902`;
    `source_origin_probe_failure_refuses_and_absent_origin_is_distinct`).
- **Shadow review on `8f8b60ff` — two candidate findings, both real and
  resolved:**
  - *Bodyless legacy v1 Coding rows resolved a moved target fresh*
    (`INV-005`): when a Work's only prior Coding invocations were
    bodyless legacy v1 rows, `prior_coding_base` returned `Ok(None)` and
    the first v2 retry froze a freshly resolved target SHA, which
    contradicted the live `ws-<work>` receipt pin. It now reuses the
    live prepare receipt's base (via `V2Dispatch::workspace_root` and
    `workspace::live_receipt_base`) when a receipt exists, otherwise the
    newest acknowledged handoff base; when neither records a base and a
    non-empty or unreadable managed ws-<work> exists it fails closed
    `request.base_unavailable`, and only with no recorded base plus
    absent or empty workspace content (or an unavailable workspace root)
    does the first v2 base resolve fresh — it never resolves fresh over
    an existing non-empty workspace
    (`crates/workloop-exec/src/request_v2.rs:793-881`,
    `crates/workloop-exec/src/workspace.rs:3071-3101`; regressions
    `a_bodyless_legacy_coding_row_reuses_the_live_workspace_receipt_base`
    and
    `a_bodyless_legacy_coding_row_without_recorded_base_fails_closed`).
  - *Lock wait ignored bounded-exchange teardown grace* (`INV-001`):
    the 95 s wait covered 30 s fetch + 12×5 s local checks but not the
    two sequential 2 s `DRAIN_GRACE` waits each timed-out invocation
    can spend; the holder worst case is now 151 s over 13 checks
    (including the second `remote.origin.url` probe).
    `SOURCE_REFRESH_LOCK_WAIT` is now 160 s and the bound test reads
    `bounded::DRAIN_GRACE`
    directly; normative docs and installation notes were updated
    (`crates/workloop-exec/src/workspace.rs:92-119`,
    `crates/workloop-exec/src/workspace.rs:4031-4039`).
- **Pi invariant review round 7 — no critical findings; four consider
  and three minor items, all addressed:**
  - *Git-valid branch grammar gaps* (`INV-006`): removed the leading `-`
    and `refs/…` exclusions from `valid_source_branch_name`; every
    caller adds the literal `refs/heads/` or `refs/remotes/origin/`
    prefix before git argv, and the target-branch regression now covers
    an `origin/HEAD` branch named `refs/alias`
    (`crates/workloop-exec/src/workspace.rs:325-340`,
    `crates/workloop-exec/tests/request_v2_dispatch.rs:3291-3419`).
  - *Manifest test evidence mismatch*: `cargo test -p
    workloop-exec --test request_v2_dispatch` was run (281 passed) and
    recorded in `tests.executed`; `--lib` count corrected to 227.
  - *Lock error classification and mislabeled check-ref failures*
    (`INV-003`): `resolve_coding_base` maps a symlink/IO lock failure to
    a bounded `source refresh lock is unavailable` MissingBase refusal
    and distinguishes `InvalidRequest` from probe failure on `check_ref`
    (`crates/workloop-exec/src/workspace.rs:1766-1816`; regression
    `resolve_coding_base_maps_a_symlinked_refresh_lock_to_unavailable`).
  - *Worktree lock sharing* (`INV-007`): lock path now uses the git
    common dir via `commondir`, so linked worktrees sharing refs share
    one lock (`crates/workloop-exec/src/workspace.rs:1355-1376`; gitfile
    regression asserts the canonical common-dir parent).
  - *Minor*: fixed the duplicated whitespace in the prior-base fault
    message, renamed the unborn-head regression to
    `source_align_head_refuses_an_unguarded_unborn_symbolic_head`, and
    recorded the child-holder helper in `tests.added`.
- **Pi invariant review round 8 — no critical findings; two consider
  and two minor items, all addressed:**
  - *Missing explicit execution-ordinal regression* (`INV-005`): added
    `a_prior_coding_base_prefers_the_newer_execution_ordinal`, which
    records divergent Coding bodies on two Executions and proves the
    higher-ordinal Execution's base wins
    (`crates/workloop-exec/tests/request_v2_dispatch.rs:2965-3054`).
  - *Dash-leading and refs-looking branch coverage* (`INV-006`): the
    target-branch regression now exercises a `-topic` hint, a
    `refs/alias` hint and `origin/HEAD`, and candidate resolution over
    `topic+x`, `-solo`, and `refs/cand`
    (`crates/workloop-exec/tests/request_v2_dispatch.rs:3291-3419`).
  - *Minor*: manifest `unknowns` test count aligned to 227; normative
    `docs/worker-protocol.md` and `docs/v0.3-installation.md` now name
    the resolved common git dir (`gitdir:` plus `commondir`).
  - *Context note resolved*: `check_ref` now maps only exit 1 to
    `InvalidRequest` and other statuses/errors to a probe failure
    (`crates/workloop-exec/src/workspace.rs:342-359`), with the probe
    failure covered in
    `source_probe_failures_propagate_instead_of_falling_back`.
- **Shadow reviews on `45733bfc`–`a7a804fb` — follow-up findings,
  all real and resolved:**
  - Stale legacy-retry comment, fail-closed wording (non-empty *or
    unreadable* managed workspace), deleted-branch hint caveat, and
    lock-path wording were corrected across normative docs and the
    security-review record.
  - `source_origin` now calls `source_local_run` so its probe is counted,
    and `resolve_coding_base_local_check_count_within_declared_bound`
    asserts the exact `SOURCE_RESOLVE_LOCAL_CHECKS + 1` total rather than
    an upper bound (`crates/workloop-exec/src/workspace.rs:4128-4132`).
  - `live_workspace_has_content` now maps only `NotFound` to "no
    content" and propagates every other metadata error;
    `prior_coding_base` maps receipt and content probe I/O failures to
    the bounded `request.base_unavailable` refusal instead of resolving
    fresh (`crates/workloop-exec/src/workspace.rs:3088-3101`,
    `crates/workloop-exec/src/request_v2.rs:842-879`; regressions
    `live_workspace_content_probe_propagates_non_notfound_errors` and
    `a_bodyless_legacy_coding_row_without_recorded_base_fails_closed`).
- **Shadow review on `94cafcca` — two candidate findings, both real
  and resolved:**
  - *External base resolution ran before deadline check and final
    validation* (`INV-003`): the deadline/budget check moved before any
    input/body work, and a fresh Coding wire now carries a valid 40-hex
    placeholder for preflight `WorkerRequestV2` validation before the
    source probe/resolution; the resolved commit replaces the
    placeholder with a fresh digest and final validation. Expired or
    invalid requests now return their deterministic `request.invalid`
    refusal without fetching or mutating the mirror
    (`crates/workloop-exec/src/request_v2.rs:1246-1279`,
    `crates/workloop-exec/src/request_v2.rs:1397-1424`,
    `crates/workloop-exec/src/request_v2.rs:1984-2020`; regressions
    `a_deadline_elapsed_coding_dispatch_refuses_before_refresh_or_head_mutation`
    and `an_invalid_coding_request_refuses_before_refresh_or_head_mutation`).
  - *Configured-but-unusable origin read as absent* (`INV-003`):
    `source_origin` now fails closed on an empty URL, verifies the
    `get-url` remote-name fallback against the configured
    `remote.origin.url` (empty/missing URL is `Failed`), and on exit 2
    checks `remote.origin.*` keys so only a truly unconfigured remote is
    `Absent`; `resolve_coding_base` therefore never skips the required
    fetch and resolves stale local refs
    (`crates/workloop-exec/src/workspace.rs:1827-1902`; regressions
    `source_origin_probe_failure_refuses_and_absent_origin_is_distinct`
    and
    `a_configured_unusable_origin_refuses_instead_of_resolving_the_stale_local_ref`).
- **Shadow review on `aed98d7a` — one concurrency finding, real and
  resolved:**
  - *Lock wait undercounted the literal-`origin` second probe*
    (`INV-001`): `source_origin` can run both `remote get-url origin`
    and the `remote.origin.url` confirmation when `get-url` returns the
    literal remote name `origin`, then continue full resolution — 13
    under-lock local invocations, worst-case holder
    (30 + 2×2) + 13×(5 + 2×2) = 151 s above the 150 s wait. The
    declared check bound is now 13 and `SOURCE_REFRESH_LOCK_WAIT` is
    160 s; the longest-path fixture configures the literal `origin`
    URL (with a relative origin symlink so the fetch succeeds) and
    asserts the exact pre-lock + 13 count, while the bound test keeps
    reading `bounded::DRAIN_GRACE` (`crates/workloop-exec/src/workspace.rs:102-120`,
    `crates/workloop-exec/src/workspace.rs:1827-1902`,
    `crates/workloop-exec/src/workspace.rs:4030-4040`,
    `crates/workloop-exec/src/workspace.rs:4104-4132`).
- **Shadow review on `0a6185e5` — two docs findings, both real and
  resolved:**
  - `docs/remote-executor-quickstart.md` now states the 160 s
    per-mirror lock wait, matching the implementation and normative
    docs (`docs/remote-executor-quickstart.md:486-487`).
  - The security-review record's `request_v2.rs` locators now point at
    the actual source lookup and fail-closed resolution blocks
    (`crates/workloop-exec/src/request_v2.rs:1990-1997`,
    `crates/workloop-exec/src/request_v2.rs:2003-2016`,
    `crates/workloop-exec/src/request_v2.rs:1397-1424`).
- **Shadow review on `8f1aaefc` — one bug finding, real and resolved:**
  - *Same-SHA foreign branch skipped HEAD alignment* (`INV-007`):
    `source_align_head` skipped all alignment when the observed HEAD
    commit already equalled the resolved target SHA, so a mirror
    checked out on another branch at that commit kept a stale branch
    hint for later no-hint resolutions. The early skip is removed:
    alignment always checks whether HEAD is attached to the target
    branch and either updates that branch or moves HEAD with
    `--no-deref` (compare-and-swap against the observed old), which
    detaches a foreign branch at the same commit. The regression
    `source_align_head_moves_a_foreign_branch_at_the_target_commit`
    asserts HEAD becomes non-symbolic and resolves the base
    (`crates/workloop-exec/src/workspace.rs:1714-1754`,
    `crates/workloop-exec/src/workspace.rs:3757-3818`).
- **Shadow review on `7911f526` — one bug finding, real and resolved:**
  - *Expired/invalid request side effects before refusal* (`INV-003`):
    the execution pre-read and deadline/budget check moved ahead of
    `gather` and `mint_adopted_artifact`, the workspace receipt probe
    moved out of `gather` until after a new
    `prevalidate_request_envelope` (work_id grammar,
    `verification_argv` bound, duplicate issue identity) mirrors the
    reachable closed-envelope validation checks, and only then do the
    prior-base receipt probe, `mint_adopted_artifact` source-manifest
    read/row insert, source probe and resolution run. Invalid envelope
    therefore wins before source availability too; an expired legacy
    Coding request with an unreadable receipt now returns the
    deterministic deadline refusal
    (`crates/workloop-exec/src/request_v2.rs:1180-1224`,
    `crates/workloop-exec/src/request_v2.rs:1246-1306`,
    `crates/workloop-exec/src/request_v2.rs:1984-2020`; regressions
    extend
    `a_bodyless_legacy_coding_row_without_recorded_base_fails_closed`
    and
    `an_invalid_coding_request_refuses_before_refresh_or_head_mutation`).
- **Accepted residual risks.** Cross-process contention between
  coordinator processes on one mirror is serialized by the
  `taisan-source-refresh.lock` `flock` under the same 160 s per-waiter
  wait; more concurrent waiters than one holder's duration can still
  time out and fail closed rather than queue indefinitely. An external
  operator git command that advances `HEAD` outside the lock is caught
  by the `update-ref` expected-old compare-and-swap (observed under the
  lock before the refresh/resolution window) and fails closed rather
  than regressing `HEAD`; an unborn detached HEAD with no comparable old
  object refuses alignment instead of issuing an unguarded update. An
  external advancement before the lock is acquired becomes the observed
  old value and is aligned to the target resolved under the lock; only
  advancements after observation fail the compare-and-swap. Advancing
  an attached target branch ref does not update the mirror's
  worktree/index; the mirror is only read as an object/ref source by
  workspace preparation, which fetches by object id. The production
  acceptance check (fresh checkout contains `INVARIANTS.md` and
  `verify:shadow-read-only`) requires deployment and is deferred to the
  release owner.
