# Per-change security review — issue #758 (dead-incarnation executor-binding settlement)

- **Reviewed head**: `4089219115200155cb498c2ac420d02cb0338683`,
  which carries every code disposition through round 13. The
  round-14 code disposition (the reset-cursor residue clear, the
  fail-closed observe/stop sealed-proof reads, and the boot-time
  settlement sweep, in `remote_reconcile.rs`, `runner.rs`,
  `service.rs` plus their regression tests) was uncommitted at this
  pin and lands in the commit carrying this record's own updates —
  auditors should read it as committed alongside this file's text.
  Only the post-round-13 code changes, this record file's own text,
  and any review-round findings after that head sit outside the
  pin. **Process note**: because each round's code lands in the
  same commit as this record's own update, the pin re-points at the
  commit carrying each round's dispositions as soon as that hash
  exists — the pin is re-set on every round that adds code, never
  left trailing.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus fourteen independent
  shadow-review rounds (verdicts `fff483d98c06`, `109f237338eb`,
  `aa3786d4aca6`, `80bebe9b3ae5`, `6ef344588b93`, `676f74dac41e`,
  `554384c77754`, `35449f0eb858`, `b2ac7bc19cc3`, `474bf3d13a17`,
  `3d2324acff97`, `61016ed5ade2`, `ea305cc2e279`, `58944fbca703`) —
  every finding's disposition is recorded below.
- **Scope**: `crates/workloop-executor/src/{runner,service,state}.rs`,
  `crates/workloop-executor/tests/contract.rs`,
  `crates/workloop-exec/src/{supervisor,remote_reconcile}.rs`,
  `crates/workloop-exec/tests/placement_dispatch.rs`,
  `crates/workloop-cli/tests/executor_interchange.rs`, and the
  normative text in `docs/executor-transport-contract.md` §4–§8.
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `runner.rs`, `service.rs`, `state.rs`, `supervisor.rs`, and
  normative contract sections, all named trust-boundary surfaces.

## What the change does

The endpoint gains a dead-incarnation settlement sweep
(`runner.rs:settle_dead_incarnation`): a binding whose
`bound_incarnation_id` is not the serving incarnation is re-evaluated
for custody on each deadline pass and closed to a durable `stopped`
proof only when termination or never-started is provable from the
endpoint's own durable records and the process table — never on
pid-absence, elapsed time, or incarnation identity alone. Proofs are
manner-typed (`never_started`/`exit`/`swept`), replay across
incarnations, and replay-safe repair the release tail a torn pass
could lose. The coordinator side (`remote_reconcile`,
`remote_driver`, `supervisor`) resends pending starts under the dead
incarnation, classifies the manner-appropriate verdict, adopts bound
stop proofs onto recorded Observe receipts, and consumes pending
requests whose recorded binding can never dispatch again.

## Invariants checked at the settling code

- **Settle requires proof, never absence-shaped evidence.**
  `settle_dead_incarnation` proves `prepared` records never-started
  via durable stop intent plus the never-committed start intent
  (start intent commits before spawn — a `prepared` record can never
  have launched, and the dead incarnation can never launch it).
  Recorded-identity custody inspects the recorded leader and every
  recorded identity (`settle_dead_incarnation_process`). Unrecorded
  custody requires a complete empty enumeration that has *stood* for
  `UNIDENTIFIED_LAUNCH_ABSENT_SECONDS`, anchored on a durable
  `sweep_observed` marker — the same bound the coordinator's
  unresolved-launch resolution imposes — over all three custody
  surfaces: the bound incarnation's committed launch signatures, the
  request's directory tree, and the sandbox workspace root when the
  bound launch could have run contained (`runner.rs:2641-2730`).
  An occupant, a signature match, or an incomplete scan stays
  fail-closed.
- **Custody evidence is the bound incarnation's, never the serving
  one's.** Launch signatures and `launch_contained_possible` are
  committed on the record at start-intent time so a re-bind between
  incarnations cannot swap `worker_argv`/`profile`/`verification` —
  evidence rebuilt from serving configuration would sign a launch
  that never ran while missing the one that did
  (`runner.rs:2659-2669`, contract §8).
- **The durable proof is the commit point.** `finalize_proof` lands
  `put_stop_proof` first, then runs the idempotent release tail
  (staged credential, egress proxy, record advance) keyed on the
  durable proof's presence — a torn tail is repaired by the next
  read, and a failed proof write releases nothing
  (`runner.rs:finalize_proof`; regression tests
  `a_finalize_commit_runs_the_proofs_release_tail`,
  `a_bound_proofs_replay_repairs_the_torn_tail`,
  `a_finalize_write_failure_releases_nothing`).
- **Corruption is a `Corrupt` error, never a silent absence.** The
  settlement sweep's sealed-state reads (`stop_proof`, `stop_intent`,
  `process`, `collection`) fail closed on `Err`: no fresh intent or
  proof is written over an unreadable record, no grants release, no
  record advances — the pass re-reads next sweep
  (`runner.rs:2527-2571`; test
  `a_settle_pass_never_writes_over_corrupt_sealed_state`).
- **A settled binding's start replay answers the manner-appropriate
  verdict.** `refused:incarnation_mismatch` is the only answer the
  coordinator may adopt as never-started proof, so it is reserved for
  a `never_started`-manner proof; every other manner answers
  `unknown` naming `incarnation_mismatch` — possibly-live — so the
  follow-on probe adopts the durable proof instead of fabricating a
  never-started verdict (service.rs `op_start`/`resume` settled
  fences; contract §8). The gate is the durable proof OR a record
  state only a proof can produce, and a proof that no longer reads
  back fails closed to the non-`never_started` verdict.
- **The coordinator consumes terminal residue, never parks on it.**
  A pending request whose recorded start cannot be proven
  never-started is consumed as `request.placement_unavailable` once a
  bound `stopped`+proof receipt exists — the detail names the adopted
  proof's manner honestly: `never_started` reports "never ran",
  every other manner reports "may have run"
  (`supervisor.rs:3707-3753`). Possibly-live residue keeps the
  `IncarnationDrift` park — only durable bound terminal evidence
  consumes.

## Findings and dispositions (independent review rounds)

- **Verdict `fff483d98c06` — unrecorded-spawn sweep treated an empty
  `processes_in_directory` as proof of absence though the scan only
  sees cwd-bound processes; the durable-proof repair path advanced
  the record without releasing staged grants** (`runner.rs`).
  **Resolved** — the custody enumeration spans signature match,
  directory occupancy, and the sandbox workspace root, and the proof
  replay repairs the full release tail, `e7b4eae0`.
- **Verdict `109f237338eb` — the dead-incarnation resend branch sat
  after the process-record lookup, so a settled `stopped` record
  replayed `started` from the stale record** (`service.rs`).
  **Resolved** — the settled-verdict check runs before the
  process-record consult, `3f46548b`.
- **Verdict `aa3786d4aca6` — a replayed start on a settled binding
  answered `refused:incarnation_mismatch` regardless of proof manner,
  letting the coordinator adopt an `exit`/`swept` writer as
  never-started** (`service.rs`). **Resolved** — the verdict splits
  on manner: `never_started` earns the refusal, all other manners
  answer `unknown`, `1bef7b86`.
- **Verdict `80bebe9b3ae5` — the sweep proved `swept` on the first
  complete-looking enumeration with no spawn-to-visible window, so a
  writer still inside the fork-exec gap read as absent**
  (`runner.rs`). **Resolved** — `swept` requires a durable
  `sweep_observed` marker older than `UNIDENTIFIED_LAUNCH_ABSENT_SECONDS`
  with the current pass again empty, `4a7bee27`.
- **Verdict `6ef344588b93` — the custody check rebuilt signatures from
  serving-incarnation configuration, and the absence window anchored
  on `binding.json` mtime which predates the unbounded pre-spawn
  sequence** (`runner.rs`). **Resolved** — signatures and the
  containment flag are committed on the record at start-intent time,
  and the window anchors on observed absence instead of intent age,
  `cce4ae09`.
- **Verdict `676f74dac41e` — resuming an unanswered request_stop
  returned a sweep-created proof without finalizing its empty
  `proving_operation_id`; `prove_unrecorded` ignored a failed proof
  write while still releasing grants** (`service.rs`, `runner.rs`).
  **Resolved** — proofs bind themselves on replay via
  `finalize_proof`, and the release tail is keyed on the durable
  proof write, `b5bad9bb`.
- **Verdict `554384c77754` — the observe and request_stop dispatch
  paths advanced the record before the proof was durable**
  (`runner.rs`). **Resolved** — the stopped answer is gated on the
  durable proof binding, `7e9cd58a`.
- **Verdict `35449f0eb858` — `prove_*` early-returned on
  `put_stop_proof` failure, so a finalize retry committed a durable
  proof with a permanently torn release tail; the settled verdict
  guard matched only `state == "stopped"` so collect/acknowledge
  replays fell through to stale `started`** (`runner.rs`,
  `service.rs`). **Resolved** — the release tail keys on durable
  `stop_proof` presence (repairing torn bound-proof tails), and the
  gate covers any post-live non-`prepared` record or durable proof,
  failing closed on unreadable proofs, `15f23819`.
- **Verdict `b2ac7bc19cc3` — a pending dead-incarnation start settled
  to a `swept` proof was never consumed: the resend path consumed
  only `never_started` refusals, the adopted terminal proof left the
  pending row in place, and dispatch parked on `IncarnationDrift`
  forever** (`remote_reconcile.rs`, `supervisor.rs`). **Resolved** —
  the consume gate recognizes a recorded start plus any bound
  terminal receipt and refuses `placement_unavailable`, `13ee891b`.
- **Verdict `474bf3d13a17` — the consume detail claimed "may have
  run" for a `never_started`-manner proof; the settlement sweep read
  `stop_proof`/`stop_intent` via `.ok().flatten()`, masking `Corrupt`
  as absent and writing over sealed state; this review record was
  missing** (`supervisor.rs`, `runner.rs`, docs). **Resolved** — the
  detail names the manner's terminal class, sealed-state reads fail
  closed on `Err`, and this file is the record, in the commit
  carrying it. A fourth finding — same-incarnation stopped bindings
  replaying `started` from the retained ProcessRecord — is
  dispositioned **not-a-defect**: contract §4 requires a second start
  to return the recorded start state and pins that a `started`
  receipt is operation evidence, not a liveness claim; a
  same-incarnation proof without stop intent can only be an
  `exit`-manner proof, so the writer genuinely ran and `started` is
  the true recorded verdict, while `unknown`/`refused` answers would
  fault or fence a converging drive path.
- **Verdict `3d2324acff97` — the dead-incarnation start fences in
  `resume` and `start_command` read `stop_proof` via
  `.ok().flatten()`, so a torn settle that committed the proof but
  lost the record advance (`started`/`live_unknown`) plus a corrupted
  `stop_proof.json` fell through to the retained ProcessRecord's
  `started`** (`service.rs`). **Resolved** — both fences treat an
  `Err` read like a readable proof and answer the settled
  `unknown:incarnation_mismatch` verdict — sealed-state corruption is
  never a silent absence (test
  `a_live_record_with_a_corrupt_proof_still_answers_the_settled_verdict`).
  The second finding — this record's pinned head predating the
  commit carrying the round-10 code — is resolved by re-pinning the
  record to `4bcec9b2`, the head that carries those dispositions;
  the round-11 fix itself landed in `abe5c17e`, the commit carrying
  this record's round-11 update.
- **Verdict `61016ed5ade2` — the settlement sweep's recorded-identity
  arm enumerated a dead leader's process group without the recycled-
  pgid owner check the supervisor applies, and `stop_escalation`'s
  `signal_group` (a bare `killpg`) ran unconditionally: a foreign
  group recycled onto the recorded pgid could be counted live and
  then TERM/KILLed by the autonomous sweep; `finalize_proof`'s
  release tail keyed on any readable proof, so an unbound durable
  proof plus a failed binding write still released grants and
  advanced the record while answering `unknown`** (`runner.rs`).
  **Resolved** — the owner slot attributes the group: a verifiably
  foreign owner skips the whole enumeration and suppresses
  `signal_group`, while an absent owner (straggler-held group of
  ours) keeps both, matching the supervisor's convention (tests
  `a_recycled_group_owner_never_counts_or_signals_foreign_members`,
  `an_unbound_proofs_failed_binding_leaves_the_record_provable`);
  the finalize tail now keys on a committed *bound* proof per
  contract §4. The third finding — this record's pin again
  predating the round-11 commit — is resolved by re-pinning to
  `abe5c17e`, with the round-12 code named in the pin clause above.
- **Verdict `ea305cc2e279` — a pending request under a dead
  incarnation fenced on its first non-adoptable bound probe, before
  the endpoint's own settle sweep could mature the stop proof the
  contract's follow-on-probe path adopts: the durable fence froze
  every later mint, so the adopted-terminal consume gate was
  unreachable and the request parked forever on a named Attention
  a self-resolving answer could have spared** (`remote_reconcile.rs`).
  **Resolved** — for a request with no Invocation the
  non-adoptable probe now defers one shared
  `UNIDENTIFIED_LAUNCH_ABSENT_SECONDS` window per attempt
  (`defer_pending_probe`), so three probes span the two serial
  bounds the endpoint's own settle can need in full plus pass
  latency, and only a fourth non-adoptable answer lands the
  `incarnation_changed` fence: a `swept`-manner proof lands
  inside the probe window, and the adopted receipt then settles
  the cursor the consume gate reads. The spent-probe ordinal
  rides the defer slot's sub-second residue as a negative offset
  (`pending_probes_spent` reads `next_attempt_unix_ms` back);
  every other cursor writer — `count_fault`, `reset_cursor`,
  the operator's lift row — produces a whole-milliseconds value
  whose residue is zero, so wire-fault or restart history can
  restart the window in full but never shorten it below the
  endpoint's own settle bound. The defer preserves
  `consecutive_faults` rather than spending it — the transport
  retry budget bounds wire faults only, so pacing can never
  shrink the window through the budget check either. A probe the
  wire faults
  instead goes through the generic replay arm and can exhaust
  there as `transport_exhausted` — the fence class names the
  drive that spent the budget, so the operator-visible class
  forks between an unreachable endpoint and one that keeps
  answering without the proof. The resend arm's ambiguous-verdict
  fall-through
  (`refused:request_identity_mismatch` above all — durable stop
  intent answers before the record is consulted, yet the record can
  still mature the bound proof) delegates to the same probe path
  rather than fencing on the verdict pass (tests
  `a_dead_incarnation_pending_start_adopts_a_late_bound_proof`,
  `a_dead_incarnation_pending_start_with_stop_intent_adopts_a_late_bound_proof`,
  `a_dead_incarnation_pending_start_probe_is_paced_by_the_shared_window`,
  `a_lifted_incarnation_fence_rearms_the_pending_probe_and_adopts`,
  `a_dead_incarnation_pending_probe_window_restarts_after_transport_faults`,
  `a_dead_incarnation_pending_start_adopts_on_the_final_probe_before_the_fence`;
  the one-probe-then-fence pending tests updated to assert the
  bounded budget). A live Invocation keeps the immediate fence —
  an unresolved writer's custody question is never deferred.
- **Verdict `58944fbca703` — `reset_cursor`'s no-op fast path
  checked only `consecutive_faults == 0`, so a cursor still
  carrying the defer's spent ordinal in `next_attempt`'s residue
  survived a productive reset and could shorten the next probe
  window; `observe`/`stop` read the sealed `stop_proof` via
  `if let Ok(Some)`, so a `Corrupt` error fell through to the
  prove paths and could write fresh evidence over the unreadable
  record; the settlement sweep ran on `handle()` and the serve
  ticker but not at boot, behind contract §8's "on boot"**
  (`remote_reconcile.rs`, `runner.rs`, `service.rs`). **Resolved** —
  the fast path now requires both counters clean
  (`consecutive_faults == 0 && next_attempt_unix_ms == 0`), so the
  every-non-defer-writer-produces-whole-ms invariant holds there too
  (test `a_productive_reset_clears_the_probe_residue`); `observe`
  and `stop` match the sealed read and fail closed on `Err` as an
  `unknown` naming the unreadable proof — no prove pass, no grant
  release — the same line the sweep runs (test
  `observe_and_stop_fail_closed_on_a_corrupt_sealed_proof`); and
  `boot`/`boot_with_port` run `enforce_deadlines` during
  construction — replay-safe by design — so dead-incarnation
  residue settles before the first command rather than at it (test
  `the_sweep_settles_dead_incarnation_residue_at_boot`).

## Accepted residues

- An ownerless group is attributed to the recorded launch: a
  recycled group whose own foreign leader has also exited leaves
  foreign members indistinguishable from our stragglers, so
  `signal_group` can still reach them — the same documented
  boundary the supervisor's group attribution carries
  (`supervisor.rs` owner-slot comment: "an absent owner is a
  straggler-held group of ours (or, at the documented harness
  boundary, a recycled group whose own leader already exited)").
- The `op_request_stop` committed arm can roll a `collected` record
  back to `stopped` (pre-existing `origin/main` shape, out of this
  diff's scope).
- A dead-incarnation binding whose custody enumeration can never
  complete (persistent inconclusive inspection) keeps the slot
  fail-closed — deliberate: the sweep never releases on ambiguous
  evidence.
- Settlement work is sweep-pass paced; a dead binding's slot is
  released on proof, not on incarnation turnover, so residue can hold
  the slot for one bounded observation window plus pass latency.
- The pending-request probe window is three shared
  `UNIDENTIFIED_LAUNCH_ABSENT_SECONDS` bounds — probes pace one
  window apart (`defer_pending_probe`), so the fourth non-adoptable
  answer lands the fence after ~90s, past the two serial bounds a
  `swept` proof can need (the intent-age gate, then the
  `sweep_observed` marker; worst ~60s+ from a young binding). The
  window's spent count is the defer slot's own sub-second residue,
  so a transport-faulted pass arriving through the generic replay
  arm clears the mark and restarts the window rather than
  shortening it — a fail-slower skew, never a fail-closed
  regression. An
  endpoint whose settle outlasts even that window still fences
  first — the named Attention then owns the resolution as the
  contract's fenced-park terminal (`docs/remote-executor.md`), and
  lifting the fence — the operator's row write clearing
  `fenced_class` and the probe marks; there is no in-tree lift
  command — re-arms the probe (test
  `a_lifted_incarnation_fence_rearms_the_pending_probe_and_adopts`).
  The recorded-exit and proof-already-durable shapes converge
  inside the window.
