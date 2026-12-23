# Per-change security review — verification outcome contract (#854)

- **Scope**: working diff on top of `origin/main` `ea141ec1` —
  `VerificationOutcome` and closed wire outcome extension
  (`crates/workloop-core/src/domain.rs`, `executor.rs`, `work.rs`),
  typed exit-contract argv splitting and local/remote runner handling
  (`crates/workloop-exec/src/verify_cmd.rs`, `handoff.rs`,
  `remote_verify.rs`, `crates/workloop-executor/src/verify_run.rs`),
  evidence token rendering (`crates/workloop-exec/src/request_v2.rs`,
  `crates/workloop-store/src/evidence.rs`), and normative text in
  `docs/worker-protocol.md`, `docs/mechanical-proof-decision.md`, and
  `docs/evidence-gates.md`.
- **Required tier**: `docs/worker-protocol.md` is normative security text
  and `crates/workloop-executor/src/verify_run.rs` changes the verifier's
  outcome classification; the diff touches no credential, mount, env,
  transport-auth, or frame-bound path.
- **Verdict**: no unresolved security findings. The reserved argv marker
  is stripped before execution and cannot become a program (marker-only
  tasks are refused `verify_task.invalid`; local marker-only records
  `Inconclusive`), declared argv remains digest- and proof-bound verbatim,
  only `Pass` under a resolved environment satisfies `proof.mechanical`,
  new `Insufficient`/`InfrastructureError` classes are terminal
  non-verdicts that never fabricate a pass or a violation, and existing
  binding/digest/terminal-contest guards still apply.
- **Authorship note**: written by the implementing session per
  `docs/security/review-policy.md`; independent manifest review via
  `review-request-to-pi` was run and its finding (missing regression
  coverage for new terminal-row guard paths) was fixed with two added
  tests (FIND-001 in the agent-side findings ledger).
