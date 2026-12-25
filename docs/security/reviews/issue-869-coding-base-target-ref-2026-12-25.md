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
  the Work's repository binding (`crates/workloop-exec/src/request_v2.rs:1191-1202`).
  The fetch target is the literal `origin` remote with a fixed
  refspec (`crates/workloop-exec/src/workspace.rs:1396-1422`); no
  request-supplied URL, path, refspec, or `HEAD` reaches git argv.
- **The fetch subprocess is hardened.** It uses the #848
  `SOURCE_REFRESH_GIT_CONFIG_ARGS` (hooks/fsmonitor disabled, lower
  credential helpers cleared, `gh auth git-credential` pinned,
  only `https`/`file` transports admitted) and the allowlisted
  `SOURCE_REFRESH_ENV_PASSTHROUGH` without `GH_TOKEN`/`GITHUB_TOKEN`/
  `TAISAN_*` (`crates/workloop-exec/src/workspace.rs:152-201`,
  `crates/workloop-exec/src/workspace.rs:1402-1406`). The Worker never
  sees the mirror, its remote URL, or helper output.
- **Diagnostics are bounded and non-leaking.** Every refusal uses a
  fixed short string (`source target ref refresh failed: ...`,
  `source target ref is not resolvable`, `source mirror HEAD ...`);
  stderr and the remote URL never enter the error
  (`crates/workloop-exec/src/workspace.rs:1396-1510`). The
  failing-refresh regression asserts the refusal stays under 200
  bytes and never echoes a secret-shaped origin URL
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:1946-2001`).
- **Fail-closed, never a stale fallback.** With `origin` configured,
  the fetch must exit zero within the 30 s ceiling; any non-zero
  exit, timeout, missing status, or launch failure refuses
  `request.base_unavailable` before the request body is frozen
  (`crates/workloop-exec/src/workspace.rs:1396-1422`,
  `crates/workloop-exec/src/request_v2.rs:1193-1207`). The test
  verifies the cached old remote ref is not silently chosen, no
  workspace is created, and the mirror `HEAD` stays unadvanced
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:1961-2000`).
- **The base is immutable once recorded.** The resolved 40-hex commit
  is frozen into the durable `WorkerRequestV2` body, prepared
  workspace reuse binds the body's base, and `build_staging` verifies
  `refs/heads/taisan-base` equals the pinned base
  (`crates/workloop-exec/src/workspace.rs:1919-1923`). A later target
  move changes only the resolution for a new Work; the existing
  Work's body and workspace stay at the old commit
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:2007-2066`).
  Restart replays the recorded body without re-resolving
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:2068-2138`).
- **Mirror `HEAD` advance is explicit and verified.** The resolved
  commit — already checked present and of type `commit` — is written
  to `HEAD` with `update-ref --no-deref` and read back; an unreadable
  mismatch refuses (`crates/workloop-exec/src/workspace.rs:1429-1456`).
  Local branch refs and the mirror's worktree are not rewritten, and
  the mirror is trusted installation state, not Worker-writable
  space. The aligned `HEAD` is the post-refresh revision, not a
  substitute for the frozen request base.
- **Concurrency is per-mirror and bounded.** Resolution runs under
  the existing per-mirror lock (`crates/workloop-exec/src/workspace.rs:1468-1506`).
  The wait bound is raised to 95 s so it exceeds the worst-case
  holder: one 30 s fetch ceiling plus the bounded 5 s local git checks
  in the resolution path
  (`crates/workloop-exec/src/workspace.rs:95-108`). Concurrent
  resolutions on one mirror and a moving target pin complete target
  commits and converge on the later target
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:2140-2177`).
- **Detached stale `HEAD` cannot pin a new Work.** The target branch
  is resolved from the adopted change binding, `origin/HEAD` (only
  when its target ref resolves), the checked-out branch when a
  matching remote ref exists, or the declared branches (preferring
  `main`, else requiring exactly one); a detached mirror with no
  resolvable target fails closed
  (`crates/workloop-exec/src/workspace.rs:1354-1386`). The detached
  stale-HEAD regression pins the new base to the refreshed target
  and checks the fresh tree (`INVARIANTS.md` present)
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:1846-1889`).

## Findings and dispositions

- **Implementer self-review — no blocking findings.** The new path
  adds no credential material, no new environment passthrough, and no
  Worker-visible path. The mirror `HEAD` write is inside the trusted
  operator configuration boundary; the same-UID hostile local writer
  remains out of scope per `AGENTS.md`.
- **Accepted residual risks.** Cross-process contention on one
  mirror relies on git's own ref locks and fails closed into the same
  refusal. Advancing an attached mirror `HEAD` detaches it to the
  immutable target without updating its worktree/index; the mirror is
  only read as an object/ref source by workspace preparation, which
  fetches by object id. The production acceptance check (fresh
  checkout contains `INVARIANTS.md` and `verify:shadow-read-only`)
  requires deployment and is deferred to the release owner.
