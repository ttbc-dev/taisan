# Per-change security review — verification outcome contract (#854)

- **Scope**: working diff on top of `origin/main` merge-base `ea141ec1`
  (the tip of `origin/main` when the review ran; the impact manifest's
  `base_sha` `dba17dca` is the later `origin/main` tip, whose only
  advance past the merge-base is unrelated PR #856) —
  `VerificationOutcome` and closed wire outcome extension
  (`crates/workloop-core/src/domain.rs`, `executor.rs`, `work.rs`),
  typed exit-contract argv splitting and local/remote runner handling
  (`crates/workloop-exec/src/verify_cmd.rs`, `handoff.rs`,
  `remote_verify.rs`, `crates/workloop-executor/src/verify_run.rs`),
  evidence token rendering (`crates/workloop-exec/src/request_v2.rs`,
  `crates/workloop-store/src/evidence.rs`), and normative text in
  `docs/worker-protocol.md`, `docs/mechanical-proof-decision.md`, and
  `docs/evidence-gates.md`; plus the shadow-review round-1 surfaces:
  the reference worker shim's claimed-check runner
  (`crates/taisan-worker-claude/src/main.rs`) and the normative
  transport contract text (`docs/executor-transport-contract.md` §6,
  `docs/mechanical-proof-decision.md` §5/§6/§8d/§8e/§8f).
- **Required tier**: `docs/worker-protocol.md` and
  `docs/executor-transport-contract.md` §2–§8 are normative security
  text and `crates/workloop-executor/src/verify_run.rs` changes the
  verifier's outcome classification; the diff touches no credential,
  mount, env, transport-auth, or frame-bound path.
- **Verdict**: no unresolved security findings. The reserved argv marker
  is stripped before execution on all three declared-argv runners (local,
  endpoint verifier, reference shim claimed-check runner — the shim
  reuses the one `workloop_core::domain::verification_outcome_contract`
  helper) and cannot become a program (marker-only
  tasks are refused `verify_task.invalid`; local marker-only records
  `Inconclusive`), declared argv remains digest- and proof-bound verbatim,
  only `Pass` under a resolved environment satisfies `proof.mechanical`,
  new `Insufficient`/`InfrastructureError` classes are terminal
  non-verdicts that never fabricate a pass or a violation, the shim's
  advisory claimed checks record no pass/fail claim for typed
  non-verdict exits (2/3, out-of-contract, spawn failure/timeout) so the
  report cannot claim a violation the contract defines as a non-verdict,
  and existing
  binding/digest/terminal-contest guards still apply. The transport
  contract §6 wording extends the closed outcome set without weakening a
  guarantee (the new tokens can only downgrade a slot; unknown tokens
  remain parse refusals; mixed-version peers fail closed).
- **Authorship note**: written by the implementing session per
  `docs/security/review-policy.md`; independent manifest review via
  `review-request-to-pi` was run and its finding (missing regression
  coverage for new terminal-row guard paths) was fixed with two added
  tests (FIND-001 in the agent-side findings ledger). Shadow-review
  round 1 (`24d0954fe2fe`) added the shim claimed-check marker stripping
  and the normative doc alignment; a second `review-request-to-pi` pass
  found the typed spawn-failure/timeout claimed-check inconsistency,
  fixed with the same no-claim rule and covered in the shim regression
  test (FIND-005 in the agent-side findings ledger).
