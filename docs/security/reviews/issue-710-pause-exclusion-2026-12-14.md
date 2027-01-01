# Per-change security review — issue #710 (paused time excluded from the runtime bound)

- **Reviewed head**: `5f40805cbbd088e2fe9b91348a4d46ef1725123f` —
  the pinned commit this record attests, matching the verdict
  `5fda6f617575` snapshot. The independently reviewed tree was
  `0d9c14b66131a54c110ca119c1045e1352bde112`; every delta over it is
  a named commit, itemized and re-verified against the invariants
  below: `304fb12d` (the first shadow-verdict fix sites — `work.rs`
  first-dispatch anchor, `domain.rs` field docs,
  `contract_commands.rs` regression test, `evidence-gates.md` /
  `lifecycle.md` normative wording — plus the first version of this
  record), `561c7b92` (the verdict `1c11a780` boundary-settle fix —
  `domain.rs` `runtime_spent`, the `paused_exhausted_limit` and
  `admit_queued` settle seams, two regression tests, the
  `halt-recovery-policy.md` marker, and this record's per-round
  dispositions), `1b1d312d` (the verdict `689f9a46` record fix —
  this file only: pinned head, explicit verdict, docs-only landing
  declaration), `b89f787b` (the verdict `557ed9cc` migration-comment
  fix — the `sqlite.rs` legacy-row wording scoped to closed
  pre-field spans, plus this record's round section), the
  `eb3b59ea` merge of post-#733 `main` — which moved
  `paused_seconds_total` to the v29→v30 migration after #733 took
  store format v29: the same guarded ALTER and the same
  decode-to-zero legacy rule, re-verified at the landing tree —
  `f5f852b2` (the preflight header gate tracks the v30 stamp), and
  `5f40805c` (the current-format test assertions move 29→30). The
  anchor reset tightened the bound the review below claims; the
  boundary fix widens the *settle* seam to the refusal boundary, so
  the claims hold on the reviewed tree. The commit landing this
  round's update changes only `docs/security/reviews/` — a
  docs-only delta over the pinned head that alters no behavior —
  so pinning it does not weaken the attestation.
- **Verdict**: **pass** — every finding across the seven verdict
  rounds on this PR is resolved with a code fix plus regression pin
  or a doc correction; the residues below are declared and
  accepted, not silent.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus the machine shadow-review
  rounds on `c9d6bdb885cd` (verdict `8a02778d`, 2 findings),
  `0d9c14b66131` (verdicts `93b73998` and `b7c87ce2`),
  `304fb12d3720` (verdict `1c11a780`), `561c7b92bc46` (verdict
  `689f9a46`), `1b1d312dee9c` (verdict `557ed9cc`), and
  `5f40805cbbd0` (verdict `5fda6f617575`) — dispositions recorded
  below.
- **Scope**: `crates/workloop-core/src/domain.rs`
  (`paused_seconds_total`, `runtime_deadline_unix_seconds`,
  `close_pause_span`, `over_runtime`, `runtime_spent`),
  `crates/workloop-core/src/work.rs`
  (pause entries/exits, `paused_exhausted_limit`, the `admit_queued`
  settle gate, the first-dispatch anchor),
  `crates/workloop-exec/src/request_v2.rs` (wire
  `budget.deadline_unix_seconds` derivation),
  `crates/workloop-exec/src/supervisor.rs` (executor binding deadline
  read from the recorded request body), `crates/workloop-core/src/
  projection.rs` (`supervision` reports the active-time bound),
  `crates/workloop-store` (v30 `executions.paused_seconds_total`
  column), `docs/lifecycle.md` + `docs/evidence-gates.md` (normative
  wording).
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `supervisor.rs`, a named trust-boundary surface;
  `workloop-store` adds the recommended tier. A record is kept because
  the tier requires it and findings were produced.

## Invariants checked at the settling code

- **The exclusion ledger is coordinator-side durable state; a Worker
  cannot inflate its own bound.** `paused_seconds_total` is written
  only inside Core's command/recovery paths — `paused_requeue_effects`
  (work.rs resume + recovery-intent requeue), the `release_judgment`
  requeue, and `paused_limit_effects` — each through `close_pause_span`
  under an `UpdateExecution` `expected_state` compare-and-set
  (`work.rs:2384`, `work.rs:3215`, `work.rs:2315`,
  `domain.rs:1259-1265`). No Worker-writable surface (stdout, `out/`,
  `handoff.json`) reaches the `executions` row; the span values come
  from the operator-driven `paused` lifecycle, so the deadline shift
  a resume produces is authorized human-decision waiting, never
  attacker-granted runtime.
- **The anchor reset closes the pre-dispatch extension — verified at
  the write, not the call graph.** `started` is written once, only
  inside `admit_queued_role` under `started_seq.is_none()`
  (`work.rs:3725-3729`); the same commit clears
  `paused_seconds_total`, so the ledger a first dispatch inherits is
  exactly the post-anchor spans — zero. Every other writer path keeps
  `started_seq` set and never clears (re-admissions, `paused` →
  `queued` requeues all run while `started` is anchored or leave it
  `None`; the two states are never mixed inside one fold).
- **The recorded-body deadline is fail-closed and replay-identical.**
  The binding deadline is `WorkerRequestV2::parse(&body.
  canonical_body)`'s `budget.deadline_unix_seconds`
  (`supervisor.rs:3476-3484`): a durable record that fails to parse is
  a typed `ExecError::Fault` — the launch faults rather than
  improvising a deadline — and a replayed dispatch re-derives the
  identical instant from the same durable body, so §8's "restart
  never refunds runtime" holds literally, not just approximately.
- **Deadline refusal stays fail-closed.** `build_request_body`
  derives the wire deadline from `runtime_deadline_unix_seconds(now)`
  and still refuses `deadline <= now` (`request_v2.rs:1479-1485`) — a
  resumed Execution inside its active bound dispatches; a spent bound
  still refuses. The pause shift only ever moves the wall instant
  later against durably recorded pause time; it cannot borrow against
  a bound that was not spent.
- **Arithmetic is bounded and the degenerate direction is
  conservative.** Every addend uses `saturating_add`; the open-span
  term clamps `(now - paused_since)` at zero (`domain.rs:1200-1206`,
  `close_pause_span`), so a backward clock yields a *smaller*
  exclusion — an earlier deadline, never a later one. Legacy rows and
  pre-field records decode `paused_seconds_total = 0` (the guarded
  additive v30 ALTER, `sqlite.rs:1358-1371`): zero exclusion is the
  conservative side.
- **The settle seam and the refusal surface read one boundary.** The
  requeue/admission settle (`paused_exhausted_limit`, `admit_queued`)
  uses `runtime_spent` — `deadline <= now`, the exact instant
  `build_request_body` refuses — while the timed sweep and
  `over_runtime` keep the strict `>` a live worker is entitled to.
  At exact equality the open pause span makes the derived deadline
  slide with `now`, so a strict-`>` settle check could never fire:
  admit minted a request the builder refused, the refusal re-parked
  the row, and the cycle never reached `runtime_budget_exhausted`.
  The two rules now differ only by who asks: a worker still inside
  the lane gets its deadline instant; a `queued`/`paused` row with
  nothing left to grant settles instead of minting a doomed request.
  `runtime_spent` adds no second bound — it reads
  `runtime_deadline_unix_seconds`, so refusal and settle can never
  diverge again.
- **Honest accounting boundary preserved.** The anchor reset discards
  only the bound-relative ledger; the same closed span still charges
  `WorkUsage.human_wait_seconds_total` through `close_pause_effects`
  (`work.rs:2412-2426`), so the wait remains on the Work's usage
  ledger — the two accounts measure different quantities (operator
  waiting vs bound exclusion) and now disagree only where the
  contract says they must.

## Findings and dispositions (shadow-review round on `c9d6bdb885cd`)

- **BUG — `build_request_body` refused a resumed Execution**
  (`request_v2.rs:1479`): the wire deadline was `started +
  runtime_limit` wall clock, ignoring the recorded exclusion, so a
  pause spanning the old instant stranded the dispatch. **Resolved** —
  the body now derives from `runtime_deadline_unix_seconds`, the same
  active-time bound `over_runtime` enforces; pinned by
  `a_resumed_request_deadline_excludes_recorded_pause_time`
  (`request_v2_dispatch.rs`).
- **BUG — executor binding/supervision deadline not pause-shifted**
  (`supervisor.rs:3172`, `projection::supervision`): **resolved** —
  the binding deadline is read verbatim from the durable wire body
  (fail-closed, replay-identical above) and `supervision(now)` reports
  the same bound including the still-open span; pinned by
  `the_supervision_deadline_excludes_recorded_pause_time`
  (`supervisor_contract.rs`).

## Findings and dispositions (shadow-review rounds on `0d9c14b66131`)

- **BUG — pre-first-dispatch pause folds extend the bound**
  (`domain.rs:1197`; pause entries `work.rs:4075` queued repair pause,
  `work.rs:5294` paused successor): with `started` unset the requeue's
  `close_pause_span` folded the whole parked span into
  `paused_seconds_total`, and once the first admission anchored
  `started`, `runtime_deadline_unix_seconds` returned `started +
  runtime_limit + <pre-dispatch pause>` — the first dispatch was
  granted `runtime_limit` plus every day the row had parked `paused`
  before ever running, violating "queue time before first dispatch
  does not start it". **Resolved** — the anchor resets the exclusion
  ledger in the same commit that writes `started` (`work.rs:3599-3603`);
  the fold itself is kept so `human_wait` still records the wait.
  Regression pin:
  `the_first_dispatch_anchor_does_not_inherit_pre_dispatch_pause_time`
  (`contract_commands.rs`) — a `paused`-before-dispatch row parked
  `4 × runtime_limit` resumes, folds, and dispatches under
  `started + limit` with the ledger at zero.
- **DOCS — `evidence-gates.md` claimed "resume never moves its
  deadline"** (`evidence-gates.md:462`): stale — resume folds the span
  and the derived wall-clock deadline instant shifts by it.
  **Resolved** — the Execution-runtime row now describes the derived
  active-time bound and the shift; `lifecycle.md`'s "Resume retains
  the original counters and deadline" was corrected the same way and
  now records that pre-dispatch `paused` time neither consumes nor
  extends the budget.
- **SECURITY/DOCS — missing per-change review record**:
  `supervisor.rs` is a named review-required surface and the diff
  carried no `docs/security/reviews/` entry. **Resolved** — this file
  is the record.

## Findings and dispositions (shadow-review round on `304fb12d3720`, verdict `1c11a780`)

- **BUG — exact-equality fixed point wedged the bound**
  (`domain.rs:1233`): `over_runtime` uses strict `now > deadline`
  while `build_request_body` refuses `deadline <= now`. An Execution
  paused at the instant its active clock reached the limit had the
  folded ledger pin the derived deadline to the resume instant
  forever: admission admitted (`now > deadline` false), the builder
  refused (`deadline <= now`), the refusal re-paused the row, and the
  next resume repeated instead of settling
  `runtime_budget_exhausted`. **Resolved** — the requeue/admission
  seams (`paused_exhausted_limit` shared by `resume` and
  recovery-intent firing; the `admit_queued` gate) now settle on
  `runtime_spent` (`deadline <= now`), the same boundary the builder
  refuses; `over_runtime` and the sweep keep the strict `>` the
  pinned contract requires. Regression pins:
  `resume_fails_a_paused_execution_at_exactly_its_runtime_deadline`
  and `admission_fails_an_execution_at_exactly_its_runtime_deadline`
  (`contract_commands.rs`) — boundary-parked rows settle
  `runtime_budget_exhausted` while the sweep still leaves the
  uncrossed row alone.
- **DOCS — `halt-recovery-policy.md` H4 row listed #710 as a live
  halt cause** (`halt-recovery-policy.md:115`): the table's
  convention marks resolved recorded cases `(fixed)` and the #710
  entry lacked it. **Resolved** — the entry now reads `(#710, fixed)`.
- **DOCS — the review record named a non-landing reviewed head**:
  the record attested `0d9c14b6…` while the landing tree moved.
  **Resolved** — the head statement above attests the landing tree
  and itemizes each delta over the independently reviewed tree; this
  section records the round's dispositions.

## Findings and dispositions (shadow-review round on `561c7b92bc46`, verdict `689f9a46`)

- **DOCS — the record pinned no reviewed tree and stated no
  verdict** (`issue-710-pause-exclusion-2026-12-14.md:3`): the head
  statement named `304fb12d` plus an unspecified in-flight fix, and
  the record carried no explicit verdict, while
  `review-policy.md`'s record-keeping requires a reviewed tree at a
  pinned commit with scope, verdict, findings, and dispositions.
  **Resolved** — the head statement above now pins the full
  reviewed commit `561c7b92bc46e335890d9b5a382d975a45729435` with
  every delta over the independently reviewed tree itemized by
  named commit, declares the record's own landing a docs-only delta
  over that pinned tree, and states an explicit verdict.

## Findings and dispositions (shadow-review round on `1b1d312dee9c`, verdict `557ed9cc`)

- **DOCS — the v29 migration comment overstated the legacy-row
  bound** (`sqlite.rs:1308`): the comment claimed pre-field rows
  measure the full wall clock, but a row still paused at migration
  keeps its open `paused_since` span excluded — it is revived on
  resume rather than settled for unrecorded time. **Resolved** —
  the comment now scopes "full wall clock" to closed pre-field
  spans and states the open span stays excluded.
- **DOCS — stale code citations in this record**
  (`issue-710-pause-exclusion-2026-12-14.md:60`): the invariants
  section's `file:line` cites drifted as the code moved across fix
  rounds (`review-policy.md` requires every claim cite a real line
  actually read). **Resolved** — every present-tense citation was
  re-verified against the pinned head and updated
  (`close_pause_span` calls `work.rs:2384/3215/2315`, definition
  `domain.rs:1259-1265`, anchor reset `work.rs:3725-3729`, binding
  parse `supervisor.rs:3476-3484`, deadline refusal
  `request_v2.rs:1479-1485`, open-span clamp `domain.rs:1200-1206`,
  guarded ALTER `sqlite.rs:1358-1371`, `close_pause_effects`
  `work.rs:2412-2426`). Past-tense citations inside the per-round
  findings sections are evidence locators for the code as it stood
  at that round's head and are intentionally left unchanged.

## Findings and dispositions (shadow-review round on `5f40805cbbd0`, verdict `5fda6f617575`)

- **DOCS — the record named the migration as v29** (scope list and
  the guarded-ALTER citation): the column lands via the v29→v30
  migration after #733 took store format v29 — `FORMAT_VERSION` is
  30 and `schema.sql` stamps the v30 format, so an audit following
  the record would inspect the wrong migration. **Resolved** — the
  scope entry and the guarded-ALTER citation now say v30;
  past-tense round sections keep their historical version per this
  record's citation convention.
- **DOCS — stale code citations recurred**
  (`issue-710-pause-exclusion-2026-12-14.md:63`): the post-#733
  merge and the v30 move drifted the invariants section's
  `file:line` cites a second time. **Resolved** — every
  present-tense citation was re-verified against the pinned head
  (the same updated values listed in the previous section), and the
  head statement re-pins to `5f40805cbbd0…` with the
  post-`1b1d312d` deltas itemized — `b89f787b`, the `eb3b59ea` main
  merge, `f5f852b2`, `5f40805c` — since the delta over the previous
  pin was no longer docs-only.

## Accepted residues

- `paused_seconds_total` transiently holds pre-anchor folds between a
  requeue commit and the first admission: inert — the deadline is
  `None` while `started` is unset — and cleared at the anchor. The
  span remains honestly recorded on the human-wait ledger throughout.
- While a pause stays open, the supervision deadline slides forward
  with `now` — intentional: it names the instant the bound would fire
  if the pause closed now, and the sweep enforces on that same
  derived instant.
- A `paused` → `cancel` row keeps its open span unfolded by design
  (pinned by
  `a_cancelled_paused_execution_keeps_its_open_pause_span_unfolded`):
  a terminal row is never swept, so the marker cannot leak into a
  later bound check.
- If a future path anchors `started` outside `admit_queued_role`, the
  reset must be mirrored — today the `started_seq.is_none()` block is
  the only writer, greppable by `started_unix_seconds = Some`.
