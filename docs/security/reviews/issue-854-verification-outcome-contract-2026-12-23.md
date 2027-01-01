# Per-change security review — verification outcome contract (#854)

- **Scope**: working diff on top of `origin/main` merge-base `ea141ec1`
  — `VerificationOutcome` and the closed wire outcome extension
  (`crates/workloop-core/src/domain.rs:1673-1699`,
  `crates/workloop-core/src/executor.rs:1643-1669`,
  `crates/workloop-exec/src/remote_verify.rs:2917-2938`), the typed
  exit-contract argv splitting and arg marking
  (`crates/workloop-core/src/domain.rs:1713-1736`), the guarded
  `record_verification_result` write path
  (`crates/workloop-core/src/work.rs:9532-9610`), the requirement
  lifecycle and settle
  (`crates/workloop-core/src/work.rs:9924-10055`,
  `crates/workloop-core/src/work.rs:10387-10720`), the local + endpoint
  runners (`crates/workloop-exec/src/handoff.rs:2616-2850`,
  `crates/workloop-exec/src/verify_cmd.rs:124-170`,
  `crates/workloop-executor/src/verify_run.rs:477-565`), the drives'
  settled checks (`crates/workloop-exec/src/handoff.rs:565-573`,
  `crates/workloop-exec/src/remote_verify.rs:480-492`,
  `crates/workloop-exec/src/remote_verify.rs:2957-2975`), evidence
  token rendering (`crates/workloop-exec/src/request_v2.rs:74-75`,
  `crates/workloop-store/src/evidence.rs:1713-1714`), the reference
  worker shim's claimed-check runner
  (`crates/taisan-worker-claude/src/main.rs:2334-2345`,
  `crates/taisan-worker-claude/src/main.rs:2347-2500`), and the
  normative text (`docs/executor-transport-contract.md:611-625`,
  `docs/mechanical-proof-decision.md` §5/§6/§8e/§8f/§8m,
  `docs/evidence-gates.md:110-112`, `docs/worker-protocol.md:388`).
- **Required tier**: `docs/worker-protocol.md` and
  `docs/executor-transport-contract.md` §2–§8 are normative security
  text and `crates/workloop-executor/src/verify_run.rs` changes the
  verifier's outcome classification; the diff touches no credential,
  mount, env, transport-auth, or frame-bound path.

## Invariants checked at the settling code

- **The reserved argv marker can never become a program.** Only the
  exact first element `taisan-verify-exit-contract=v1`
  (`domain.rs:1713`) opts in; the split helper (`domain.rs:1728-1736`)
  strips it before every spawned runner: local hygiene and contained
  (`handoff.rs:2701`, `handoff.rs:2793`), endpoint verifier
  (`verify_run.rs:384`, `verify_run.rs:503-533`), and the reference
  shim (`taisan-worker-claude/src/main.rs:2334-2339`). A marker-only
  argv is refused `verify_task.invalid` at parse
  (`executor.rs:1541-1551`) and recorded `Inconclusive` locally
  (`handoff.rs:2632-2638`). The declared argv (marker included) stays
  verbatim in the task, argv/command-set digests, proof binding and
  evidence.
- **Only `Pass` under a resolved environment satisfies proof.**
  `VerificationOutcome::satisfies_proof` (`domain.rs:1703-1706`) is
  `Pass` only; `mechanical_item_verdict` and the binder read the
  bound newest row and suppress `Pass` under a bound marker
  (`work.rs:9655-9710`). A typed class is never proof and never a
  violation.
- **Typed exit classes are non-verdicts with no binding finality.**
  `is_terminal` (`domain.rs:1683-1685`) is `Pass|Fail`;
  `is_typed_non_verdict` (`domain.rs:1696-1698`) is
  `Insufficient|InfrastructureError`. The guarded write
  (`work.rs:9566-9596`) supersedes a recorded typed row with a later
  verdict under the same binding, preserves a recorded verdict over an
  incoming non-verdict, and still contests verdict-vs-verdict. The
  drives' settled checks settle only verdicts/conflict markers
  (`handoff.rs:565-573`, `handoff.rs:661-664`,
  `remote_verify.rs:480-492`, `remote_verify.rs:1347-1351`,
  `remote_verify.rs:2957-2975`, `remote_verify.rs:3062-3066`), so a
  typed slot re-runs and the post-repair verdict lands.
- **A typed row pauses for repair immediately and converges.**
  `mechanical_requirement_lifecycle`
  (`work.rs:9924-9952`) classifies a newest typed row repair-owed
  even with remote attempts remaining; `mechanical_lane_settle`
  (`work.rs:10663-10699`) records `invariant_verification_insufficient`
  / `invariant_verification_infrastructure_error` with
  `OperatorDecision`; after the operator repairs, the drive re-runs
  and a `Pass` supersedes the typed row, so the resumed Execution
  converges.
- **The wire closed set fails closed.** `VerifyResultV1::validate`
  (`executor.rs:1789-1800`) admits six tokens and refuses any other
  as `verify_result.invalid`; the collector maps the two new tokens to
  the enum under the parsed resolved `environment_digest`
  (`remote_verify.rs:2917-2938`, never the operational marker). A
  forged `unavailable` can still only downgrade; unknown tokens stay
  parse refusals.
- **The reference shim's advisory checks are honest.** Typed argv
  records a pass/fail claim only for exit 0/1; exit 2/3, out-of-contract
  exits, signal kill, spawn failure, timeout record no claim; marker-only
  slots record no entry; legacy argv keeps its byte-for-byte mapping
  (`taisan-worker-claude/src/main.rs:2347-2500`, test at
  `taisan-worker-claude/src/main.rs:2620-2712`).

## Findings and dispositions

Concrete failure scenarios each finding names:

- **FIND-001 — typed terminal rows had no regression coverage**
  (pi manifest review). Failure scenario: a later refactor of
  `record_verification_result` or `record_evidence` drops the typed
  variants from the guard and an incoming `Inconclusive` overwrites a
  recorded `Insufficient`, or a contradicting `Pass` fails to contest.
  **Disposition: resolved in-change** — covered by
  `crates/workloop-exec/tests/request_v2_dispatch.rs::typed_non_verdict_rows_stay_re_runnable_and_never_contest_a_verdict`,
  `crates/workloop-exec/tests/remote_verify_driver.rs::typed_collector_rows_are_superseded_by_a_verdict_and_contest_pass_vs_fail`,
  plus `typed_non_verdict_outcomes_degrade_the_base_baseline`
  (`crates/workloop-exec/tests/handoff_contract.rs:820-960`).
- **FIND-002 — claimed-check runner spawned the marker as argv[0]**
  (shadow review `24d0954fe2fe`, `main.rs:2346`). Failure scenario: an
  uncontained local Coding/Fix run spawns
  `taisan-verify-exit-contract=v1` as the program, the spawn fails
  ENOENT, and the shim records false failed checks and can emit a
  negative `checks_failed` report instead of running the wrapped
  command. **Disposition: resolved in-change** — the shim reuses
  `domain::verification_outcome_contract` (`main.rs:2334-2339`); test
  `main.rs::claimed_checks_strip_the_typed_exit_contract_marker_and_keep_legacy_argv_verbatim`
  (`main.rs:2620-2712`).
- **FIND-003 — transport contract §6 declared the four-value outcome
  set** (shadow review `24d0954fe2fe`,
  `docs/executor-transport-contract.md:611`). Failure scenario: a peer
  reading §6 concludes `insufficient`/`infrastructure_error` are
  outside the closed set and refuses valid evidence, or omits the
  marker-stripping rule. **Disposition: resolved in-change** — §6 now
  names the six-value set, marker stripping, marker-only refusal, and
  fail-closed mixed-version refusal
  (`docs/executor-transport-contract.md:611-625`).
- **FIND-004 — design note §5/§6/§8e/§8f were stale** (shadow review
  `24d0954fe2fe`, `docs/mechanical-proof-decision.md:184,212,422,460`).
  Failure scenario: an implementer reading §5/§8f treats typed classes
  as terminal verdicts and strands them. **Disposition: resolved
  in-change** — §5 (`docs/mechanical-proof-decision.md:184-197`),
  §6 (`:212-228`), §8e (`:433`), §8f (`:469-480`), and §8m
  (`:715-795`) now state the two-verdict terminal set + non-verdict
  supersession.
- **FIND-005 — claimed-check spawn failure / timeout still recorded
  `failed`** (pi manifest review round 2). Failure scenario: typed argv
  whose command is missing from the scrubbed PATH records
  `status:"failed"` while the authoritative runner records
  `Inconclusive`, so the advisory report claims a violation the
  contract defines as a non-verdict. **Disposition: resolved
  in-change** — the no-claim rule now covers spawn failure and timeout
  uniformly (`main.rs:2347-2500`), tested in the same test
  (`main.rs:2674-2705`).
- **FIND-006 — review-record base ambiguity** (pi manifest review
  round 3). Failure scenario: the record cited `base_sha dba17dca`
  without naming the merge-base, so a re-verifier cannot reproduce
  which diff was reviewed. **Disposition: resolved in-change** — the
  Scope section names both `ea141ec1` (merge-base) and the
  `main`-tip delta.
- **FIND-007 — typed non-verdict rows were permanently terminal**
  (shadow review `34685af33c0c`, `work.rs:9933`). Failure scenario:
  the verifier exits 2/3 on an artifact; `requirement_settled` /
  `settled_row` (
  `handoff.rs:565-573`, `remote_verify.rs:480-492`) skip the slot,
  `mechanical_requirement_lifecycle` returns the same repair class
  before retry, and a `resume` re-drives nothing — the artifact (a
  stable adopted id especially) is stranded with no re-verification
  path after the operator repairs the verifier. **Disposition:
  resolved in-change** — terminal finality scoped to verdicts,
  typed rows re-runnable (`domain.rs:1683-1699`,
  `work.rs:9566-9596`, `handoff.rs:565-573`,
  `remote_verify.rs:480-492`, `remote_verify.rs:1347-1351`,
  `remote_verify.rs:2957-2975`, `remote_verify.rs:3062-3066`); tests
  `request_v2_dispatch.rs::typed_non_verdict_rows_stay_re_runnable_and_never_contest_a_verdict`,
  `request_v2_dispatch.rs::a_typed_remote_row_pauses_for_repair_with_attempts_remaining_and_converges_after_pass`,
  `handoff_contract.rs::a_repaired_typed_verification_re_drives_and_lands_the_verdict`,
  `remote_verify_driver.rs::typed_collector_rows_are_superseded_by_a_verdict_and_contest_pass_vs_fail`.
- **FIND-008 — the per-change record lacked file:line citations and
  failure scenarios** (shadow review `34685af33c0c`,
  `docs/security/reviews/issue-854-verification-outcome-contract-2026-12-23.md:25`).
  Failure scenario: the record asserts "no unresolved security
  findings" without citing the settling line numbers or a concrete
  attack/failure path, so a reviewer cannot re-verify it, contrary to
  `docs/security/review-policy.md:126-131`. **Disposition: resolved
  in-change** — this rewritten record cites the settling lines and
  names a concrete failure scenario per finding.

## Residual risks

- A coordinator whose verifier keeps exiting 2/3 on the same binding
  re-drives the slot on each supervisor sweep until the operator
  repairs the verifier or its input; the Execution remains in the
  recorded repair pause (`OperatorDecision`), so the retry is bounded
  by sweep cadence, not unbounded redispatch. Accepted: the alternative
  (permanent stranding) is the FIND-007 bug.
- Durable `verification_results` rows carrying the new outcome variants
  are not decodable by a pre-#854 binary; rollback ordering (stop
  endpoint first, confirm no new-variant rows needed, then downgrade)
  is documented in `docs/mechanical-proof-decision.md` §8m.
- Live endpoint deployment / mixed-version execution was not performed;
  mixed-version behavior is derived from the closed parsers
  (`executor.rs:1789-1800`, `remote_verify.rs:2917-2938`) and recorded
  as an open item on the PR.
