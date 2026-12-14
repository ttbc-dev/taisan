# Per-change security review — issue #667 (bounded acknowledge / bounded collected retention)

- **Reviewed head**: branch `issue-667-agent` working diff
  (coordinator `remote_verify.rs` bound + endpoint `runner.rs`
  retention sweep), 2026-12-15.
- **Reviewer**: implementation pass self-review against the #667
  recovery contract; external manifest review pending in the PR
  round.
- **Scope**: the acknowledge leg of a `collected` remote verification
  run — `crates/workloop-exec/src/remote_verify.rs`
  (`VERIFY_ACKNOWLEDGE_BOUND_SECONDS`, the `collected` arm's
  bound-check → `lost` transition → `record_terminal_inconclusive`),
  the `collected`-record retention rule in
  `crates/workloop-executor/src/runner.rs` `enforce_deadlines`
  (`COLLECTION_RETENTION_SECONDS` → `reclaim_bodies`), and the
  normative retention text in `docs/executor-transport-contract.md`
  and `docs/remote-executor.md` §4/§4.2.
- **Required tier**: `review-policy.md` "Review required" —
  `crates/workloop-executor/src/runner.rs` is a named surface
  (staging and lifecycle) and `docs/executor-transport-contract.md`
  §2–§8 is normative security text; the diff changes both.
- **Verdict**: **approved-with-findings** — the new removal path
  inherits the same discipline the acknowledge reclaim already
  carried; the residual-risk items are the accepted remainders, each
  named with its bound.

## Invariants checked at the settling code

- **Identity before effect is preserved — no effect escapes the
  tombstone order it had.** The retention sweep removes bodies only;
  it never mints an acknowledgement tombstone, and the request
  record stays `collected`. `op_acknowledge` still computes digests
  against the durable collection record (`collection.json` is not a
  reclaimed member), so a late acknowledge digests, commits its
  tombstone, and only then reclaims — the durable-before-removal
  order is unchanged on the acknowledge path.
- **Deadline enforcement stays on the endpoint's own clock.** The
  retention rule anchors on the collection record's
  `collected_at_unix_seconds`, written by the endpoint's
  `now_seconds()` — no coordinator wall-clock or skew conversion
  enters the comparison, so skew cannot extend retention and cannot
  shorten it below the sealed timestamp's own meaning.
- **Reclaim applies to orphaned records.** The `collected` rule runs
  before the bound-incarnation check, mirroring the `prepared`
  credential release: a record whose bound incarnation is gone (the
  wedge this fixes) reaches the same removal point — retention never
  depends on a possibly-dead coordinator liveness.
- **An unverifiable timestamp fails closed.** A corrupt or absent
  `collection.json` produces no `collected_at` the seal can vouch
  for — the bodies stay, matching the sealed-records rule that
  corruption is a `Corrupt` error, never a silent absence.
- **Removal is idempotent and scoped.** The sweep calls the existing
  `reclaim_bodies` — same member list as the acknowledge path
  (`staging`, `prepared`, `workspace`, `out`, `scratch`,
  `objects.bundle`, `runtime-auth`), per-member removal that
  re-runs cleanly after a partial pass, and keeps metadata
  (binding, ops, collection record). No new delete path was
  introduced; `runtime-auth` is covered identically to the
  acknowledge path.
- **Coordinator evidence finality is unchanged.** The `lost`
  transition routes through `record_terminal_inconclusive`, which
  writes `Inconclusive` only for unsettled requirements and skips
  recorded Pass/Fail, conflict-marker, and identical marker rows —
  resolving the wedge can never rewrite settled evidence.
- **Replay still bounds before the new terminal.** Inside the window
  nothing changes — the acknowledge replays once per pass under
  persist-before-send; at the bound the run stops minting, so
  `op_counts.acknowledge` growth is finite even under a
  permanently-undeliverable answer.

## Findings and dispositions

| Finding | Disposition | Settling code |
| --- | --- | --- |
| A `collected` run replays `acknowledge` forever on `conflict`/transport-fault answers — each pass mints a fresh op id and the endpoint pins the staged set indefinitely (#667's wedge) | Resolved in-change — `VERIFY_ACKNOWLEDGE_BOUND_SECONDS` anchored on the run's sealed `deadline_unix_seconds`; past it the run settles `lost` with a note naming the undelivered acknowledge; regressions `an_undeliverable_acknowledge_settles_lost_at_the_bound`, `a_lost_collection_marks_unsettled_requirements_inconclusive` | `crates/workloop-exec/src/remote_verify.rs` `drive_run` `"collected"` arm |
| The endpoint's deadline sweep skipped `collected` records entirely (`is_live` is `started`/`live_unknown` only), so an orphaned staged collection was retained forever | Resolved in-change — `COLLECTION_RETENTION_SECONDS` anchored on `collected_at_unix_seconds`; past it the sweep `reclaim_bodies` only; regressions `a_collected_record_past_retention_reclaims_bodies_and_late_acknowledge_lands`, `a_collected_record_inside_retention_keeps_bodies` | `crates/workloop-executor/src/runner.rs` `enforce_deadlines` |
| Missing per-change security-review record for a required-tier diff | Resolved by this document | `docs/security/reviews/` |

## Residual risk

- **A coordinator partitioned longer than the bound settles `lost`
  while the endpoint was healthy** — by design: `lost` is honest
  (the run's answer is unproven), recorded evidence rows stand, and
  unsettled requirements get the bounded terminated-unproven marker
  rather than a fabricated verdict. A fresh attempt may mint under
  the existing `MAX_VERIFY_ATTEMPTS` bound.
- **A fresh (non-replayed) `op_collect` after endpoint reclaim
  re-derives `incomplete`/`invalid` instead of recollecting** — the
  same class as today's post-acknowledge collect; the coordinator's
  collect leg is already deadline-bounded and never mints a second
  collect for a `collected` run, so no new wedge shape opens.
- **Retention is a policy constant, not negotiated**: 24 h is far
  past the coordinator's own acknowledge bound (run deadline + 1 h),
  so in the ordinary wedge the coordinator's `lost` verdict lands
  first and the sweep is only the never-returns backstop — the
  ordering is documentation, not a protocol dependency.
