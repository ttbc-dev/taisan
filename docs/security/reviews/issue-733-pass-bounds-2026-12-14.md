# Per-change security review — issue #733 (bounded per-pass store scans)

- **Reviewed head**: PR #734 head `09cf6ba67fe8d8f1af8b6d980b698ce55cf3750f`
  — the `origin/main...09cf6ba6` diff — plus the same converge round's
  additions: this record and the `schema.sql` version-header correction
  (v28 → v29). Neither alters a reviewed security surface, so the pin
  covers every claim below except this record's own content.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus the machine shadow-review
  round on `09cf6ba6` (verdict `ceec9ed3af19`, 2 findings) —
  dispositions recorded below.
- **Scope**: `crates/workloop-exec/src/supervisor.rs` (tick
  clock/deadline threaded into `drive_remote_bounded`),
  `crates/workloop-exec/src/egress.rs` (ConnectProxy accept loop),
  `crates/workloop-executor/src/service.rs` (`serve_unix` accept loop),
  plus the adjacent execution surfaces the same mechanism touches:
  `crates/workloop-exec/src/remote_reconcile.rs`,
  `crates/workloop-exec/src/remote_driver.rs`,
  `crates/workloop-core/src/executor.rs` (`ExecutorReconcile.settled`),
  and the recommended-tier store changes in
  `crates/workloop-store/src/{schema.sql,sqlite.rs}`.
- **Required tier**: `review-policy.md` "Review required" —
  `workloop-exec/src/supervisor.rs` and `egress.rs`, and
  `workloop-executor/src/service.rs` are all named trust-boundary
  surfaces. The `workloop-store` changes fall under "Review
  recommended" and are covered in the same record.

## Verdict

**Approve.** No claimed invariant weakens; the diff only re-times work
that already ran — it changes *when* the pass reads durable state and
*when* the accept loops wake, never what a peer can make the process
do. The single semantic change (a `settled` reconcile cursor skipping
the operation ledger) is fail-closed in both directions: a settled
request can never re-enter replay because durable bindings are
immutable per `request_id`, and the one writer that must keep running —
the `RemoteFence` fact repair — clears `settled` on every emission.

## Claims checked at the settling code

- **Accept loops still cannot spin, and still cannot stall shutdown.**
  Both loops keep nonblocking `accept`/`accept4`; on `WouldBlock` they
  now `libc::poll` the listener fd for `POLLIN` (250 ms in
  `ConnectProxy`, `crates/workloop-exec/src/egress.rs:197-208`; 200 ms
  in `serve_unix`, `crates/workloop-executor/src/service.rs:2270-2281`)
  instead of sleeping a fixed slice. The stop flag is still checked on
  every loop turn, so a signal wakes within one poll timeout. Errors
  other than `WouldBlock` keep their prior disposition
  (`Err(_) => break` / `return Err`). No new fd, path, or credential
  enters the loop; the listener is `as_raw_fd()`-borrowed, never
  duplicated or exposed.
- **The handshake and frame contract are untouched.** The poll wait
  sits in front of `accept`, before any stream exists; session auth,
  framed-channel bounds, and per-command binding checks are downstream
  and unchanged.
- **Tick deadlines only shorten a pass, never extend a run.**
  `remote_sweep_scoped` (`supervisor.rs:4624-4634`) forwards the pass's
  own measured clock and absolute deadline to `drive_remote_bounded`
  (`remote_driver.rs:1146-1211`); a reached deadline appends the
  unreached `request_id` to `report.deferred` and the binding's durable
  state resumes next pass — no binding loses work, and no execution
  gains runtime beyond what reconcile/sweep already enforced (the
  deadline invariant's conservative direction: enforcement can only
  consume authorized time).
- **`settled` never silences a request that could still act.** Settle
  fires only on the terminal-adoption path when the pass produced no
  work (`remote_reconcile.rs:1003-1012`), i.e. after the
  bound-incarnation terminal receipt is durable. Re-binding is not a
  bypass: `InsertExecutorBinding` refuses a different launch identity
  for a recorded `request_id` (`remote_driver.rs:708-713`) and a
  different responder incarnation under a recorded binding is fenced
  (`remote_driver.rs:730-736`), so a settled request_id can never mint
  a new ledger for reconcile to miss. A fenced request never settles
  (`remote_reconcile.rs:1007-1011`), and `emit_fence` writes
  `settled: false` (`remote_reconcile.rs:1965-1968`), so the
  `RemoteFence` fact's at-least-once repair duty is preserved.
- **Backoff is bookkeeping, not a new trust decision.** The persisted
  gate (`fenced_class.is_none() && now < next_attempt_unix_ms`) moved
  ahead of the ledger read in `reconcile_one_inner`
  (`remote_reconcile.rs:932-943`) and `drive_collection`
  (`remote_driver.rs:1402-1408`) with identical predicates; a bound
  terminal proof landing mid-window waits out the bounded remainder —
  the receipt is durable, the window is finite.
- **Index expressions expose no payload.** The three new indexes key
  `json_extract(fact,'$.kind')`, `(repository, change_request)` across
  `$.change`/`$.subject.change`/`$.target.change`, and
  `subject_work_id` (`schema.sql:258-286`) — stable identity scalars
  only; no fact payload path (review bodies, subject content) is
  indexed. The host half of the change identity is deliberately absent
  from the key because pre-unification rows carry raw endpoint
  spellings; callers keep the canonicalized parsed-fact comparison.
- **The v29 upgrade is additive and idempotent.** `settled` arrives via
  existence-guarded `ALTER` (`sqlite.rs:1166-1180`) and the fresh
  `CREATE TABLE` carries the same `NOT NULL DEFAULT 0` column
  (`schema.sql:625-636`); indexes are `CREATE INDEX IF NOT EXISTS`
  through the normal SCHEMA batch. No existing row is rewritten;
  `EXECUTOR_RECONCILE_COLS` reads the new column only after the column
  provably exists in the same migration transaction.
- **`remote_slot_busy` fails closed on store error.** The new settled
  filter (`remote_reconcile.rs:231-236`) treats an unreadable cursor
  as unsettled — the request's ops are still scanned for a live
  writer, so an error widens the check rather than skipping it.
- **No credential, mount, env, or frame surface moved.** Nothing in the
  diff touches provider resolution, `ENV_PASSTHROUGH`, mount plans,
  `out/` whitelists, frame formats, or `credential_ref` handling; the
  policy's enumerated additions list is empty for this change.

## Findings and dispositions (shadow-review round on `09cf6ba6`)

- **DOCS — schema.sql version header stale** (`schema.sql:1-3,36-52`):
  the header still declared `workloop v28` / `PRAGMA user_version = 28`
  and the version history ended at v28 while `FORMAT_VERSION` is 29.
  **Resolved** — header re-declared as v29 with the v29 entry naming
  the three observations indexes and `executor_reconcile.settled`.
- **DOCS — missing per-change security-review record**: the diff
  touches `Review required` surfaces (`supervisor.rs`, `egress.rs`,
  `service.rs`) with no record under `docs/security/reviews/`.
  **Resolved** — this record.
