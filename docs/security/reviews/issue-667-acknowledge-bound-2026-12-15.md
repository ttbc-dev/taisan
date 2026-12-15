# Per-change security review — issue #667 (bounded acknowledge / bounded collected retention)

- **Reviewed head**: PR #753 head `8c8395210237a6540a32429f36edf5d30fd1e776`
  — the `origin/main...8c839521` diff (coordinator `remote_verify.rs`
  bound + endpoint `runner.rs` retention sweep), 2026-12-15. The
  first converge round (verdict `4ab72d0e` on `8c839521`) and the
  second (verdict `6f9e6458` on `d0b9337b`) touch only docs — this
  record, `docs/retention-policy.md:28`, `docs/remote-executor.md`,
  `crates/workloop-executor/src/state.rs`'s module contract, and
  `AGENTS.md`'s identity-before-effect bullet — so the pin still
  covers every claim below except this record's own content.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md` and the #667 recovery contract,
  plus the machine shadow-review rounds on `8c839521` (verdict
  `4ab72d0e`, 2 findings) and `d0b9337b` (verdict `6f9e6458`,
  3 findings) — dispositions recorded below. External
  manifest review (pi) returned no findings.
- **Scope**: the acknowledge leg of a `collected` remote verification
  run — `crates/workloop-exec/src/remote_verify.rs:101`
  (`VERIFY_ACKNOWLEDGE_BOUND_SECONDS`), the `collected` arm's
  bound-check → `lost` transition → `record_terminal_inconclusive`
  at `crates/workloop-exec/src/remote_verify.rs:1965-2013,2996`,
  the `collected`-record retention rule in
  `crates/workloop-executor/src/runner.rs:92,2421-2450`
  (`COLLECTION_RETENTION_SECONDS` → `reclaim_bodies`), and the
  normative retention text in
  `docs/executor-transport-contract.md:596-604` and
  `docs/remote-executor.md:275,325-331`.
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
  record stays `collected` (`runner.rs:2426-2430,2442`).
  `op_acknowledge` still computes digests against the durable
  collection record (`collection.json` is not a reclaimed member),
  so a late acknowledge digests (`service.rs:2084-2090`), commits
  its tombstone (`service.rs:2093-2108`), and only then reclaims
  (`service.rs:2114`) — the durable-before-removal order is
  unchanged on the acknowledge path.
- **Deadline enforcement stays on the endpoint's own clock.** The
  retention rule anchors on the collection record's
  `collected_at_unix_seconds` (`runner.rs:2438-2440`), written by
  the endpoint's `now_seconds()` (`runner.rs:421,3068`) — no
  coordinator wall-clock or skew conversion enters the comparison,
  so skew cannot extend retention and cannot shorten it below the
  sealed timestamp's own meaning.
- **Reclaim applies to orphaned records.** The `collected` rule runs
  before the bound-incarnation check (`runner.rs:2434-2453`),
  mirroring the `prepared` credential release
  (`runner.rs:2417-2420`): a record whose bound incarnation is gone
  (the wedge this fixes) reaches the same removal point — retention
  never depends on a possibly-dead coordinator liveness.
- **An unverifiable timestamp fails closed.** A corrupt or absent
  `collection.json` produces no `collected_at` the seal can vouch
  for — the bodies stay (`runner.rs:2444-2447`), matching the
  sealed-records rule that corruption is a `Corrupt` error, never a
  silent absence.
- **Removal is idempotent and scoped.** The sweep calls the existing
  `reclaim_bodies` (`runner.rs:2442`) — same member list as the
  acknowledge path (`staging`, `prepared`, `workspace`, `out`,
  `scratch`, `objects.bundle`, `runtime-auth`;
  `state.rs:588-607`), per-member removal that re-runs cleanly
  after a partial pass, and keeps metadata (binding, ops,
  collection record). No new delete path was introduced;
  `runtime-auth` is covered identically to the acknowledge path.
- **Coordinator evidence finality is unchanged.** The `lost`
  transition routes through `record_terminal_inconclusive`
  (`remote_verify.rs:2004-2012,2996`), which writes `Inconclusive`
  only for unsettled requirements and skips recorded Pass/Fail,
  conflict-marker, and identical marker rows — resolving the wedge
  can never rewrite settled evidence.
- **Replay still bounds before the new terminal.** Inside the window
  nothing changes — the acknowledge replays once per pass under
  persist-before-send (`remote_verify.rs:2003,1258`); at the bound
  the run stops minting (`remote_verify.rs:1995-2000`), so
  `op_counts.acknowledge` growth is finite even under a
  permanently-undeliverable answer.

## Findings and dispositions

| Finding | Disposition | Settling code |
| --- | --- | --- |
| A `collected` run replays `acknowledge` forever on `conflict`/transport-fault answers — each pass mints a fresh op id and the endpoint pins the staged set indefinitely (#667's wedge) | Resolved in-change — `VERIFY_ACKNOWLEDGE_BOUND_SECONDS` anchored on the run's sealed `deadline_unix_seconds`; past it the run settles `lost` with a note naming the undelivered acknowledge; regressions `an_undeliverable_acknowledge_settles_lost_at_the_bound` (`crates/workloop-exec/tests/remote_verify_driver.rs:1858`), `a_lost_collection_marks_unsettled_requirements_inconclusive` (`crates/workloop-exec/tests/remote_verify_driver.rs:1938`) | `crates/workloop-exec/src/remote_verify.rs:1965-2013` |
| The endpoint's deadline sweep skipped `collected` records entirely (`is_live` is `started`/`live_unknown` only), so an orphaned staged collection was retained forever | Resolved in-change — `COLLECTION_RETENTION_SECONDS` anchored on `collected_at_unix_seconds`; past it the sweep `reclaim_bodies` only; regressions `a_collected_record_past_retention_reclaims_bodies_and_late_acknowledge_lands` (`crates/workloop-executor/tests/contract.rs:2276`), `a_collected_record_inside_retention_keeps_bodies` (`crates/workloop-executor/tests/contract.rs:2351`) | `crates/workloop-executor/src/runner.rs:92,2421-2450` |
| Missing per-change security-review record for a required-tier diff | Resolved by this document | `docs/security/reviews/` |
| Shadow review round on `8c839521` (verdict `4ab72d0e`): this record did not pin a reviewed commit SHA and cited no `file:line` locations | Resolved in the converge round — head pinned above; every claim now cites `file:line` actually read | `docs/security/review-policy.md:126-130` |
| Shadow review round on `8c839521` (verdict `4ab72d0e`): `docs/retention-policy.md:28` still gated remote body reclaim on a durable ACK only, contradicting the bounded-retention sweep | Resolved in the converge round — the bullet now names both retention exits: durable acknowledge tombstone or `collected_at` + endpoint retention bound on the endpoint's clock, with the late-acknowledge path preserved | `docs/retention-policy.md:28`; `docs/executor-transport-contract.md:596-604` |
|| Shadow review round on `d0b9337b` (verdict `6f9e6458`): the retention sweep reclaims staged bodies without an acknowledgement tombstone while `AGENTS.md`'s identity-before-effect invariant still states "acknowledgement tombstone before body reclaim" unconditionally | Resolved in the converge round — the invariant now names the single tombstone-less exit (the `collected`-record retention expiry) and the decided #667 semantics that follow it; the acknowledge-path ordering is unchanged | `AGENTS.md`; `crates/workloop-executor/src/runner.rs:2421-2450` |
|| Shadow review round on `d0b9337b` (verdict `6f9e6458`): the `docs/remote-executor.md` retention bullet stated the tombstone ordering unconditionally, then carved out the sweep — internally contradictory | Resolved in the converge round — the bullet now enumerates the two bounded exits up front (acknowledgement tombstone before removal; or `collected_at` + retention bound, tombstone-less) | `docs/remote-executor.md`; `docs/executor-transport-contract.md:596-604` |
|| Shadow review round on `d0b9337b` (verdict `6f9e6458`): the durable-state module contract still said WIP bodies are retained only "until a matching durable acknowledgement permits cleanup" | Resolved in the converge round — the module doc now names the retention-expiry exit for `collected` records | `crates/workloop-executor/src/state.rs:1-10` |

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
