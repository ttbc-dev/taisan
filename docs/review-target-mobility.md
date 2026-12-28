# Review target mobility and reassessment (#893)

Status: implementation note for #893. Normative budget/evidence text lives in
[lifecycle.md](lifecycle.md), [evidence-gates.md](evidence-gates.md), and
[adapter-boundaries.md](adapter-boundaries.md).

A review binds an exact `(change, head, target_revision)` diff target. Head,
change, or target-branch movement supersedes that binding: a stale review
result remains historical evidence for its own target and is never accepted as
a seal for the current target. The lane must nevertheless make bounded
progress to a fresh round for the current target.

## Reconstruction

### w-192: target movement during a running review

1. The review ran on `(h1, r1)`. While it ran, the target branch moved to `r2`.
2. `assessment_v2::bind_review` rejected the superseded target and emitted no
   `Review` fact; no round sealed. The stale result is discarded correctly,
   but the review admission had already completed and no reassessment intent
   existed.
3. The Execution stayed `waiting|reconciliation`. `assess_completion` only had
   the sealed-round (#860) path, which requires a complete round on the old
   target; an unsealed stale review has no round to find. The Execution waited
   until its runtime budget expired (7h04m54s on w-192; the review itself took
   10m20s).

### w-202: gen3 pass through gen6 target movement

| round | target identity | outcome | disposition |
| --- | --- | --- | --- |
| gen3 | `h1 / r1` | complete clean pass | sealed history |
| base moves `r1 -> r2` | `h1 / r2` | gen4 finding `cli.ts:493` | legitimate re-review: the target revision changed, so the gen3 seal is stale and **not** reused |
| fix produces `h2` | `h2 / r2` | gen5 finding `cli.ts:482` | normal head-driven review; charges a round |
| fix abandoned (no new head), base moves `r2 -> r3` | `h2 / r3` | gen6 finding `docs/...` | legitimate target-move re-review of the current target |
| base moves `r3 -> r4` | `h2 / r4` | ninth round owed | previously `review_budget_exhausted` at 8/8 even though the head never moved |

`gen4` and `gen6` are legitimate reassessments, not duplicate regeneration:
the exact target changed, so accepting the earlier seal would accept stale
evidence. Unnecessary regeneration is a mint for an identical target that
already has a covering complete round (#773), a pending or in-flight Review
for that target, or a mechanically resolved stale seal (#784); #860/#893
suppress those duplicates. Finding counts (`3 -> 3 -> 2 -> 0`) are not
protocol convergence.

### Finding identity: semantic and protocol convergence

Protocol convergence is target-bound: the current diff target has a complete
sealed round and its judgment/verdict settles the lane. Its identity is the
immutable round target plus `set_digest`.

Semantic convergence is target-independent: occurrence identity is the source
key plus content digest (never prose similarity), and the reassessment record
carries a `finding-identity-v1` digest over the sorted, deduplicated
`(source_key, content_digest)` set. A finding set that recurs under different
target revisions therefore keeps one semantic identity while the stale rounds
keep distinct protocol identities. Counts alone never prove either.

## Decision table

| State | Action | Bound / refusal |
| --- | --- | --- |
| Current target has a complete round | Keep it; no reassessment mint | Identical-target duplicate suppressed (#773/#784) |
| Pending or in-flight Review owns the obligation | Wait for that result | No duplicate Review minted; an unconsumed pending Review request already proven refused for that request id (`DispatchRefused` or an Abandoned invocation) does not own the obligation, while a non-Abandoned invocation for the same unique request id takes precedence over stale refusal evidence |
| Current-bound Review with transient failure | Existing bounded retry path | `recovery.unavailable_retries` |
| No current-target round; a completed stale same-head Review result or a sealed complete same-head round on an old target revision exists | Record `review_target_moved_reassessment` with old/new revision (the old revision observed latest in the target-branch timeline among stale evidence), stale round/protocol digest, and finding identity digest; admit one fresh Review for the current target | Reassessment replaces the stale round's charge (`max_review_rounds` unchanged); automatic count per change bounded by `recovery.max_review_arms_per_change` |
| Reassessment bound spent | Pause `review_target_moved_reassessment` with `operator_decision` and a Review continuation; resuming it admits one fresh Review replacing the stale charge, including at `max_review_rounds` | No silent wedge and no budget-exhaustion failure caused solely by target movement |
| Head/change superseded rather than target-only | Do not fabricate a review for an unaccepted head | Normal handoff/produce path owns the new head |
| Explicit operator decision releases a target-move Review hold (bound-spent pause, #860 moved-target disposition gate, post-refusal Review resume) | Record a queueing-scoped operator authorization; admit one credited fresh Review for the current target | No automatic requeue path carries this authorization; automatic continuations remain bound by `recovery.max_review_arms_per_change`, and the operator-authorized decision records `OperatorDecision` so it consumes no automatic reassessment slot |
| Fresh Execution (`review_rounds_used == 0`) with Work-level stale rounds | Derive the reassessment context from the Work's rounds and evaluated target; record the reassessment decision (credit false, first round charged normally) and enforce the current change's automatic bound; an operator-authorized admission records `OperatorDecision` and consumes no automatic slot | No bypass of `max_review_arms_per_change` or missing reassessment decision on a zero-round Execution |

Old-revision ranking across stale evidence shares `current_target`'s target
branch and timeline observation resolution: the applied open receipt and
Work-scoped observations for lane Works, and the durable `change_bindings` row
(whose embedded `change_binding` column is NULL) plus host-wide branch-state
observations for adopted review-only Works.

## Verification

- `review_target_move_during_review_reassesses_without_exhausting_round_budget`
  (`crates/workloop-store/tests/contract_commands.rs`): w-192 sequence, stale
  result rejects, one fresh Review mints, `max_review_rounds = 1` already spent
  does not fail terminally.
- `review_target_move_gen3_to_gen6_reassesses_credited_and_records_finding_identity`
  (`crates/workloop-store/tests/contract_commands.rs`): w-202 gen3->gen6->next
  sequence, stale seals retained as history and never cover the current
  target, budget stays at the charged maximum, protocol digests differ across
  targets while semantic finding identity stays equal for the same finding set.
- `dispatch_refused_after_credited_reassessment_keeps_the_stale_round_charge`:
  a pre-spawn refusal of a credited reassessment refunds no round it never
  charged and the resumed Review still admits on the credited obligation.
- `operator_resume_after_reassessment_bound_grants_credited_review_at_max_budget`:
  resuming the bound-spent pause at `max_review_rounds` admits the fresh Review
  for the current target without a `review_budget_exhausted` terminal failure.
- `target_move_reassessment_bound_is_per_change_not_per_work`: a Work that spent
  its automatic reassessment slot on an earlier change still has the full
  automatic budget when its current target is a different change; the same
  native `change_request` id in another repository or host instance does not
  consume that change's bound, the new decision records the current change
  identity, and only that change's next move pauses at its spent bound.
- `target_move_reassessment_bound_ignores_missing_or_malformed_change_identity`:
  automatic reassessment decisions with an absent, missing-`change`, or
  malformed-change signature consume no change's automatic bound; the current
  change still admits its own automatic reassessment and records a valid
  change identity.
- `automatic_requeue_target_move_reassessment_respects_bound_at_admission`:
  an `AutomaticRequeue` continuation from the moved-target disposition pause
  reaches queued admission and still pauses when the per-change reassessment
  bound is spent, minting no Review and recording no new admitted decision;
  the operator resume authorization admits once and does not leak into the
  next automatic queueing.
- `reassessment_bound_pause_does_not_preempt_terminal_invocation_budget`,
  `reassessment_bound_pause_does_not_preempt_terminal_runtime_budget`, and
  `reassessment_bound_pause_does_not_preempt_terminal_automatic_time_budget`: terminal
  invocation/runtime/automatic-time budget gates run before the
  reassessment-bound pause on both the queued admission and waiting
  assess-completion reassessment paths, so an already exhausted Execution fails
  terminally instead of pausing for an operator decision.
- `review_target_move_reassessment_names_newest_superseded_revision` and
  `review_target_move_reassessment_names_newest_sealed_round_revision`: when a
  stale completed Review result and a complete moved-target round are both
  superseded, the admitted decision names the target revision observed latest
  in the target-branch timeline regardless of which evidence kind is newer and
  retains the other evidence as history when available; the bound-spent pause
  names the same old/new revisions, head, and bound without repeating that
  history.
- `review_target_move_reassessment_ranks_adopted_work_target_timeline`: a
  review-arm adopted Work (provenance Adopted, NULL embedded binding column)
  resolves the target branch from the durable `change_bindings` row and ranks
  the observed timeline the same way, naming r2 over an older stale r1 Review
  result in both the admitted decision and the bound-spent pause.
- `refused_pending_review_request_does_not_skip_moved_target_disposition_gate`
  and `abandoned_review_invocation_does_not_skip_moved_target_disposition_gate`:
  an unconsumed `DispatchRefused` Review request or an Abandoned invocation
  bound to the current target no longer skips the moved-target disposition
  pause; a stale moved-target round with an undispositioned finding pauses
  `review_target_moved` with `OperatorDecision` and mints no fresh Review.
- `refused_pending_review_request_does_not_suppress_fresh_reassessment_mint`
  and `live_review_invocation_keeps_pending_request_owned_despite_refusal_observation`:
  a disposition-clear refused pending request still admits one fresh credited
  Review beside the retained refused row, while a non-Abandoned invocation for
  the same unique request id takes precedence over stale refusal evidence and
  keeps the pending request owned (no duplicate mint).
- `a_review_binds_only_to_the_dispatch_time_target_revision` (`workloop-exec`):
  requires the fresh reassessment Review fact and exactly one sealed round for
  the current `r_b` target, so the superseded-target assertions cannot pass on
  an empty round list.
- Existing #860 moved-target tests remain green; `bind_review` still returns
  no gate fact for a superseded target.
