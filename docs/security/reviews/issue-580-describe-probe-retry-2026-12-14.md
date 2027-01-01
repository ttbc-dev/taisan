# Per-change security review — issue #580 (describe-probe retry + bounded stderr in refusals)

- **Reviewed head**: PR #747 head `f3fe4b288c7dd033305f260f7a3ea382e7f8e39e`
  plus this round's amendments (the Unicode-14 Arabic Cf marks in
  `forges_line_shape`, the latency-disposition corrections in this
  record). This record's approval covers the head carrying those
  amendments.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus seven machine review
  rounds — the manifest cross-check (3 context requests, 1 real
  defect), the shadow-review rounds on `c49ba708` (verdict
  `0a5597864c57`, 2 findings), `db048448`/`4428d6c0` (5 findings
  across the two heads), `fd7e2656` (verdict `e2e9118b6558`, 3
  findings), `ecbc5df9` (verdict `531a9b4e3468`, 3 findings),
  `fe465167` (4 findings), `666eeaa3` (verdict `f47c97313e22`, 2
  findings), `3e007ad5` (verdict `d527c128eb3c`, 3 findings), and
  `f3fe4b28` (verdict `896a4126cafb`, 2 findings) — dispositions
  recorded below.
- **Scope**: `crates/workloop-exec/src/supervisor.rs` (probe stderr
  pipe + `drain_probe_stderr`), `crates/workloop-exec/src/adapter.rs`
  (describe-probe retry loop and refusal detail rendering),
  `crates/workloop-core/src/ports.rs` (`ProbeOutcome::Exited`
  extension), and the adjacent construction-site updates in
  `crates/workloop-exec/src/{containment.rs,scripted.rs}` and the
  contract-test mocks.
- **Required tier**: `review-policy.md` "Review required" —
  `workloop-exec/src/supervisor.rs` is a named trust-boundary surface
  (launch/process control), and the change carries worker-controlled
  stderr into the durable `launch_refused` record.

## Verdict

**Approve.** No claimed invariant weakens. The diff adds a bounded
retry over an already-bounded probe and routes worker stderr — already
untrusted — into the refusal record only after bounding, single-line
rendering, and truncation flagging. Every new failure path is
fail-closed: an unreadable, clipped, or straggler-held capture reports
truncated, never clean.

## Claims checked at the settling code

- **Worker stderr is bounded at capture and at record.** The drain
  retains at most `PROBE_STDERR_KEEP` (4096) bytes
  (`supervisor.rs:623,645-650`) and keeps reading to EOF past the cap,
  so a chatty probe can neither grow memory nor stall on a full pipe
  (`supervisor.rs:637-661`). Into the durable reason only a
  rendered-`DESCRIBE_STDERR_DETAIL_BYTES` (200) excerpt lands
  (`adapter.rs:198,289-295`) — the bound applies to rendered bytes, so
  the marker (wider than the character it replaces) cannot inflate
  past it (`adapter.rs:311-321`). Forging characters — `Cc` controls,
  the `Zl`/`Zp` line/paragraph separators, and the Unicode 16 `Cf`
  format table (bidi, invisible, tag) — are flattened to `�`
  (`adapter.rs:323-358`): `is_control` alone missed the separators and
  bidi controls, a gap the `fd7e2656` round found (below).
- **An incomplete capture is never reported clean — and never throws
  away captured bytes.** The drain marks truncated on retained-prefix
  clip and on read error (`supervisor.rs:648-656`); a same-group
  straggler holding the pipe past `PROBE_STDERR_DRAIN_GRACE` (2s) is
  signalled and the drain abandoned — but the receiver then waits
  `PROBE_STDERR_DRAIN_SETTLE` (500ms) so the drain's already-retained
  prefix is collected and reported `(retained, true)`, not discarded
  (`supervisor.rs:1284-1291`). The detail emits `[stderr truncated]`
  whenever the capture was incomplete *or* the excerpt was clipped —
  including the empty-retained case (`adapter.rs:287-296`), which the
  first converge round had silently rendered clean (finding below).
- **A straggler cannot pin the drain thread or its fd.** Past the
  grace the probe's surviving group members are signalled through the
  same identity-verified path the bound arm uses
  (`signal_probe_bound`, `supervisor.rs:604-617`): the leader is
  already reaped so the plan resolves `GroupOnly`, and the pid-reuse
  guards that protect the bound path protect this one — a recycled
  or unverifiable pid signals nothing. A straggler that escaped the
  group (`setsid`) is beyond that sweep (`bounded.rs:461-463`
  documents the same limit), so the drain itself is abandoned: each
  read is polled on `PROBE_DRAIN_TICK_MS` (100ms) and the `abandon`
  flag is set on every path that stops consuming the capture —
  grace lapse, wait error, bound elapsed — releasing the thread and
  its fd within one tick (`supervisor.rs:638-698,1242-1313`).
  Pinned by
  `an_exited_probes_stderr_straggler_is_signalled_past_the_grace`
  (same-group signal) and `drain_probe_stderr_abandon_releases_a_blocked_read`
  (escaped-holder release). *Residual*: an escaped straggler holding
  *stdout* can still pin the `wait_with_output` waiter thread past
  the bound — pre-existing exposure shared with `bounded.rs`'s own
  drains and unchanged by this diff.
- **The reported exit status is proven.** `exit_code` is
  `output.status.code()` — `None` (signal death) renders as
  `no proven exit status`, never an invented code
  (`adapter.rs:280-284`, `supervisor.rs:1220`).
- **`ProbeOutcome::Bounded` still trusts no partial output.** The
  bound-elapsed arm is unchanged (`supervisor.rs:1238-1262`): it
  re-verifies leader identity before signalling and contributes no
  stderr detail. A bound-elapsed probe consumes the whole caller
  bound, so it exhausts as a single failure and
  `describe_attempts_exhausted` returns that failure verbatim — a
  pure timeout refusal carries no attempt count; only multi-attempt
  sequences name the spent budget (`adapter.rs:269-286`).
- **The retry cannot extend the probe bound — per attempt or in
  aggregate.** `run_probe_argv` anchors one deadline at
  `Instant::now() + timeout` and every attempt gets the budget that
  remains (`adapter.rs:216-262`): a retry re-asks within the same
  bound, never a replenished one, matching the v0.3 contract's "no
  bound is replenished by a retry". A bound-consuming attempt leaves
  nothing to retry with — aggregate probe *runtime* stays `timeout`,
  never `ATTEMPTS × timeout` — and a retry only runs while the
  remainder still exceeds the 200ms delay. Inside `run_probe` the
  post-exit drain wait is likewise capped by the probe's own deadline
  (`supervisor.rs:1262-1272`), so a straggler-held pipe can never push
  the return past `timeout`. Additive slack is only bounded,
  post-signal teardown: the bound-elapsed arm's post-signal reap,
  `PROBE_BOUND_REAP_GRACE` (2s, `supervisor.rs:633-638,1314`) —
  `Bounded` promises the leader reaped at return — and the exited
  arm's post-abandon settle, `PROBE_STDERR_DRAIN_SETTLE` (500ms,
  `supervisor.rs:645-651,1287-1290`), which only collects bytes the
  leader already produced after the group is dead. Either can outlive
  `timeout` once, never per attempt. Pinned by
  `a_bound_consuming_attempt_is_not_retried` (calls + shrinking
  per-attempt budgets) and the existing
  `a_wedged_describe_is_bounded_and_not_selectable`.
- **No synthetic declaration is ever compared.** Retry exhaustion
  returns the rendered failure string (`adapter.rs:247-248`), keeping
  the `adapter.declaration_unavailable` class upstream of
  `launch_refused`; an answered-but-unparseable body refuses on the
  first attempt — content failures are not retried
  (`adapter.rs:942-961` test).
- **The resolved credential never enters the describe probe's
  sandbox — and is never staged for one.** A contained probe's grant
  skips credential staging entirely: `boundary.ensure_without_staging`
  resolves the reference and validates the provider contract but
  writes no `runtime-auth.*` file (`boundary.rs:229-247,288-291`), so
  no consumerless copy of the secret is materialized on disk, and
  `contained_exec` only ever binds `plan.runtime_auth` for launches —
  `/taisan/runtime-auth` never exists under `worker describe`
  (`supervisor.rs:1660-1700,1787`). A mounted or staged credential
  would have ridden the bounded stderr excerpt back into the durable
  refusal record (shadow-review findings below). The rest of the
  grant (provider config, proxy, relay-wrap, source masking) still
  applies; pinned by `contained_probe_never_mounts_the_session_credential`
  (argv + staging-dir assertions) and
  `a_nonstaging_grant_resolves_but_writes_no_credential_file`. The
  `credential_ref` no-echo rule and env allowlist are untouched:
  the probe runs under the caller's `WorkerEnv` exactly as before
  (`adapter.rs` passes `env` through unchanged), no credential-bearing
  name joins any passthrough, and the refusal echo is bounded worker
  output only.
- **The policy's enumerated additions list is empty.** No new mount
  destination, env passthrough name, `out/` whitelist member, frame
  format, or file read/write path over Worker-visible or
  credential-adjacent trees is introduced.
- **Non-declaration `run_probe` consumers are unchanged.**
  `containment.rs` gate-battery probes call `port.run_probe` directly
  (`containment.rs:1279,1331`) and do not gain retry or stderr
  surfacing; the `Exited` extension is additive, so every existing
  match arm keeps its semantics.

## Findings and dispositions (manifest cross-check, pre-push)

- **BUG — rendered excerpt could exceed the detail bound**
  (`adapter.rs`, `single_line_bounded`): the bound applied to input
  bytes while each 1-byte control char rendered as a 3-byte marker, so
  a control-heavy stream could render ~3x the 200-byte convention.
  **Resolved** — the bound now applies to rendered output; regression
  pinned in `describe_exit_detail_is_bounded_and_single_line`
  (control-heavy stream case).
- **Manifest accuracy — latency understated**: the risk figure omitted
  the per-attempt drain grace. **Resolved** — corrected to ~21s worst
  case at the time; *superseded* by the `ecbc5df9`-round aggregate
  deadline, which caps the whole attempt sequence at `timeout` plus
  bounded post-signal teardown — see the aggregate-bound claim above.
- **Context confirmation — gate probes bypass retry**: verified at
  `containment.rs:1279,1331`; no change needed.

## Findings and dispositions (shadow-review round on `c49ba708`)

- **BUG — incomplete empty capture rendered clean** (`adapter.rs:287`):
  `[stderr truncated]` was emitted only inside the non-empty-stderr
  guard, so the drain-grace path `(Vec::new(), true)` produced a clean
  empty stderr; the excerpt clip was likewise unflagged.
  **Resolved** — the marker is emitted whenever the capture is
  incomplete or the excerpt clipped; pinned by the
  `describe_exit_detail_is_bounded_and_single_line` drained-empty and
  clipped-only cases.
- **DOCS — missing per-change security-review record**: the diff
  touches a `Review required` surface (`supervisor.rs`) and carries
  worker-controlled bytes into a durable record with no record under
  `docs/security/reviews/`. **Resolved** — this record.

## Findings and dispositions (shadow-review round on `db048448`)

- **CONCURRENCY — straggler could pin the abandoned drain thread**
  (`supervisor.rs:1213`): on the exited path a same-group straggler
  holding stderr past the drain grace left the drain thread blocked in
  `read` for the straggler's lifetime — an unbounded thread/fd
  accumulation under the new retry that did not exist when stderr was
  `Stdio::null()`. **Resolved** — grace expiry now runs the same
  identity-verified group signal the bound arm uses
  (`signal_probe_bound`); pinned by
  `an_exited_probes_stderr_straggler_is_signalled_past_the_grace`.
- **DOCS — retry doc-comment understated worst-case latency**
  (`adapter.rs:210`): the comment quoted
  `(ATTEMPTS - 1) * (timeout + DELAY)` (~10.4s) without the
  per-attempt drain grace, contradicting this record's ~21s figure.
  **Resolved** — the comment was corrected at the time; *superseded*
  by the `ecbc5df9`-round aggregate deadline, which replaced the
  per-attempt bound entirely — the comment and this record now state
  `timeout` plus bounded post-signal teardown (see the aggregate-bound
  claim).

## Findings and dispositions (shadow-review round on `4428d6c0`)

- **SECURITY — a contained describe probe mounted the resolved
  runtime credential** (`adapter.rs:292` → `supervisor.rs:1636`):
  `contained_probe` reuses `contained_exec`, which bound
  `grant.credential_file` read-only at `/taisan/runtime-auth`. A
  worker echoing that file to stderr would have placed up to the
  200-byte rendered excerpt of resolved credential material into the
  durable `launch_refused` record and coordinator diagnostics — a
  leak path this record's credential claim had missed.
  **Resolved** — `contained_exec` takes `mount_runtime_auth`;
  `contained_probe` passes `false` so the resolved credential never
  enters a describe probe's sandbox at all (provider config, proxy,
  and relay-wrap are unchanged — they carry no resolved credential
  material). Pinned by
  `contained_probe_never_mounts_the_session_credential`.
- **CONCURRENCY — a `setsid`-escaped straggler still pinned the
  drain thread** (`supervisor.rs:1215`): the round-2 group signal
  only reaches same-group members; an escapee holding stderr open
  kept the drain blocked in `read` for its lifetime — one thread + fd
  per attempt, multiplied by the new retry. This record's claim that
  a straggler "cannot pin" the drain was overbroad for escapees.
  **Resolved** — the drain now polls the pipe on
  `PROBE_DRAIN_TICK_MS` (100ms) and observes an `abandon` flag set on
  every path that stops consuming the capture; a blocked drain
  releases within one tick and reports truncated. Pinned by
  `drain_probe_stderr_abandon_releases_a_blocked_read`. Residual
  exposure for an escapee holding *stdout* against the waiter thread
  is pre-existing (shared with `bounded.rs`'s drains, which document
  the same limit) and unchanged by this diff.
- **DOCS — the verdict's "no invariant weakens" claim never checked
  the probe sandbox contents**: the earlier credential claim relied
  on the env allowlist and missed the `/taisan/runtime-auth` bind.
  **Resolved** — the security finding above is fixed at the source
  (the mount no longer exists for probes) and the credential claim
  rewritten to cover the sandbox contents, not just argv/env.

## Findings and dispositions (shadow-review round on `fd7e2656`)

- **SECURITY — forging characters beyond `Cc` passed through**
  (`adapter.rs:309`): `single_line_bounded` replaced only
  `char::is_control()` characters — U+2028/U+2029 (honored as line
  breaks) and the `Cf` format controls (bidi marks, invisible
  characters, tag characters) passed into the record raw, so the
  "can never forge additional log lines" promise was incomplete.
  **Resolved** — `forges_line_shape` now flattens `Cc`, the `Zl`/`Zp`
  separators, and the full `Cf` table to `�`; pinned by the
  forged-input case in `describe_exit_detail_is_bounded_and_single_line`
  (ordinary multibyte text still renders unchanged).
- **DOCS — stale probe-containment comments** (`supervisor.rs:3852`):
  the v2 dispatch comment still promised the probe gets the "runtime
  credential and egress profile included" and the v1 comment said
  "the same runtime boundary" — both contradicted by
  `mount_runtime_auth=false`. **Resolved** — both comments now say
  the probe shares the boundary minus the session credential.
- **DOCS — published contract still bound the credential into
  describe probes** (`docs/runtime-bindings.md:69`,
  `docs/v0.3-installation.md:79`): both stated the credential is
  resolved/staged and bound at `/taisan/runtime-auth` for every
  `describe` probe. **Resolved** — both now state a probe resolves
  the grant but never mounts the credential; the
  `runtime_bindings_contract.rs` fixed-mount-surface test was updated
  to pin the probe surface (no `runtime-auth` anywhere in the argv).

## Findings and dispositions (shadow-review round on `ecbc5df9`)

- **CONCURRENCY — retries replenished the probe bound** (`adapter.rs:216`):
  each attempt got the caller's full `timeout` plus the drain grace, so
  one wedged worker could hold a dispatch pass ~21s against the
  process-control contract's "a wedged probe can never hold a dispatch
  pass open" and v0.3's "no bound is replenished by a retry".
  **Resolved** — `run_probe_argv` anchors a single
  `Instant::now() + timeout` deadline; every attempt is called with
  the remaining budget and a retry only runs while the remainder
  exceeds the delay, so the aggregate stays `timeout`. Pinned by
  `a_bound_consuming_attempt_is_not_retried`.
- **CONCURRENCY — post-exit drain grace outlived the bound**
  (`supervisor.rs:1259`): the exited arm waited the full
  `PROBE_STDERR_DRAIN_GRACE` (2s) after the leader exited, so
  `run_probe` could return up to `timeout + 2s` when a straggler held
  the pipe. **Resolved** — the drain wait is capped by
  `min(GRACE, deadline - now)`; a leader exiting near the bound leaves
  the straggler case to the signal + abandon path immediately.
- **DATA — a probe grant still staged the credential to disk**
  (`docs/runtime-bindings.md:82`): `boundary.ensure` ran
  `stage_credential` for every grant, so each probe wrote a fresh
  `0600` copy of the secret that nothing ever mounted — live until
  the retention sweep. **Resolved** — `ensure_without_staging` skips
  the stage while still resolving (source masking + provider-config
  validation unchanged); `contained_exec` drives it from
  `mount_runtime_auth`, so a describe probe materializes no
  credential file at all. Pinned by
  `a_nonstaging_grant_resolves_but_writes_no_credential_file` and the
  staging-dir assertion in
  `contained_probe_never_mounts_the_session_credential`; the
  published docs now say "never stages or mounts".

## Findings and dispositions (shadow-review round on `fe465167`)

- **CONCURRENCY — the bound claim ignored the post-signal reap**
  (`adapter.rs:212`): the doc and this record claimed aggregate probe
  latency stays `timeout`, but the bound-elapsed arm's
  `receiver.recv_timeout(2s)` after the deadline lets a wedged probe
  return up to `timeout + 2s`. **Resolved** — the reap wait is now the
  named `PROBE_BOUND_REAP_GRACE` and both claims state the real
  envelope: aggregate probe runtime stays `timeout` plus at most one
  bounded teardown (the `Bounded` outcome must report the leader
  reaped, so the wait is kept rather than removed — it is teardown
  after the probe is signalled, not probe runtime).
- **DOCS — "per attempt" overstated probe grant freshness**
  (`docs/runtime-bindings.md:71`): the grant resolves once per probe
  in `contained_probe`; retries reuse it. The following "Each grant
  stages" sentence also read as covering probe grants. **Resolved** —
  "once per probe", and "Each launch grant stages".
- **DOCS — §14.3 mount-set parity claim went stale**
  (`docs/v0.3.md:942`): the bullet still said `describe` and `run`
  share the mount set except writable workspace/out, missing the
  runtime-auth carve-out. **Resolved** — the bullet now names the
  `/taisan/runtime-auth` exclusion and its resolve-but-never-stage
  grant shape.
- **DOCS — worker-protocol mount table presented runtime-auth as
  fixed** (`docs/worker-protocol.md:76`): the normative table carried
  no describe-probe carve-out. **Resolved** — the row now states the
  probe's grant never stages or mounts it.

## Findings and dispositions (shadow-review round on `666eeaa3`)

- **DATA — the handoff/verification sweep still staged a credential
  it never mounts** (`supervisor.rs:2155`): the sweep's
  `boundary_grant(true)` wrote a fresh `runtime-auth.*` file each
  pass while only reading `credential_source` for masking — the same
  consumerless on-disk copy the probe path just stopped making.
  **Resolved** — the sweep now takes the non-staging grant
  (`boundary_grant(false)`); resolve + source masking unchanged.
- **DOCS — "timeout refusals gain the attempt count" contradicted
  the code** (this record): a bound-elapsed probe exhausts as a
  single failure, and `describe_attempts_exhausted` returns a lone
  failure verbatim — no count. **Resolved** — the claim now states a
  pure timeout refusal carries no attempt count; only multi-attempt
  sequences name the spent budget.

## Findings and dispositions (shadow-review round on `3e007ad5`)

- **BUG — the abandon path discarded the drain's retained prefix**
  (`supervisor.rs:1276`): on drain-grace lapse the exited arm
  signalled the group, set `abandon`, and returned
  `(Vec::new(), true)` without receiving the drain's report — the
  leader's complete stderr, the diagnostic this change exists to
  surface, was dropped for a bare `[stderr truncated]`.
  **Resolved** — after signal + abandon the receiver waits
  `PROBE_STDERR_DRAIN_SETTLE` (500ms) so the abandoned drain reports
  `(retained, true)`; if the straggler's death EOFs the pipe first,
  the drain completes naturally and the prefix reports as a clean
  capture. The settle is post-signal teardown like the reap grace —
  never probe runtime. The straggler test now pins the retained
  prefix surviving to the outcome.
- **DATA — the lost-launch rebind staged a consumerless credential**
  (`supervisor.rs:5103`): the signature-reconstruction path called
  `contained_exec(..., true)`, writing a fresh `0600 runtime-auth.*`
  file purely to mint the staging-shaped argv token
  `normalize_signature` folds to `runtime-auth.*`. **Resolved** — the
  rebind now binds `boundary.staging_placeholder()` (a staging-shaped
  name that is never written) and calls `contained_exec(..., false)`:
  the rebuilt signature keeps the `--ro-bind <staged>
  /taisan/runtime-auth` tokens the match requires while no second
  credential file is materialized. Pinned by the
  `a_lost_contained_launch_rebinds_past_the_rotating_staged_name`
  staging-count assertion.
- **DOCS — the reviewed head was stale** (this record): the header
  named `ecbc5df9` while later rounds were documented below.
  **Resolved** — the header names `3e007ad5` plus this round's
  amendments and states that approval covers the head carrying them.

## Findings and dispositions (shadow-review round on `f3fe4b28`)

- **DOCS — the `Cf` table was not the full table** (`adapter.rs:347`):
  `forges_line_shape` claimed "the Unicode `Cf` table" but omitted
  U+0890–U+0891 (Arabic pound/piastre marks, Unicode 14), so those
  invisible characters rendered raw into the record. **Resolved** —
  the range is added and the claim is pinned to the Unicode 16 `Cf`
  table; `13430..=1345F` already overcovers the Egyptian format
  additions, and U+0890 joins the forged-input regression test.
- **DOCS — the latency dispositions contradicted the shipped
  bound** (this record): the pre-push and `db048448` dispositions
  still cited ~21s / the per-attempt `ATTEMPTS * (timeout + grace)`
  formula, both superseded by the `ecbc5df9`-round aggregate
  deadline. **Resolved** — both entries are annotated as superseded
  and point at the aggregate-bound claim.
