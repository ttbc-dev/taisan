# Per-change security review — PR #917 / issue #913 (bounded failure-identity evidence)

- **Reviewed head**: `233568e832f7d595eae09a17a4f2ccb3c7a76b5a` plus the
  working-tree corrections for shadow verdict `0a255b908786` recorded below.
- **Verdict**: **pass after in-change corrections** — self-review against
  `docs/security/audit-checklist.md` found one surviving trust-boundary
  defect (unbounded log scan over untrusted verification output),
  resolved in this change with bounded, no-follow regular-file reads and
  regression tests.
- **Reviewer**: implementer self-review (independent pi review timed out and
  was recorded as blocked; local invariant/manifest self-check completed).
- **Scope**: `crates/workloop-core/src/verification_output.rs`,
  `crates/workloop-core/src/executor.rs`,
  `crates/workloop-exec/src/verify_cmd.rs`,
  `crates/workloop-exec/src/request_v2.rs`,
  `crates/workloop-exec/src/handoff.rs`,
  `crates/workloop-executor/src/verify_run.rs`,
  `crates/taisan-worker-claude/src/main.rs`,
  `docs/executor-transport-contract.md` §6, and their focused tests.
- **Required tier**: `docs/security/review-policy.md` "Review required" —
  the diff modifies `crates/workloop-core/src/executor.rs` bounds
  documentation, normative `docs/executor-transport-contract.md` §6, and
  adds a new file read over Worker-produced verification output. This record
  is kept because the required tier applies and a finding was raised.

## What the change does

Verification command output is artifact-controlled text. The endpoint
verifier retains a bounded excerpt of that output as evidence, preserving
failure identities (`not ok` TAP lines, nonzero `# fail` summaries, lint /
compiler diagnostics) ahead of the trailing window so later fix prompts and
InvariantCheck evidence keep the failing test identity within
`MAX_VERIFY_RESULT_BYTES`. A shared `workloop-core::verification_output`
helper owns identity extraction, excerpt composition, and suffix cutting;
`request_v2` preserves identities in its 64 KiB evidence trim, and
`taisan-worker-claude` renders the bounded identity list before the 2,000-char
prompt tail. Proof-bound gate semantics are unchanged: only `Pass` satisfies
`checks-pass`.

## Invariants checked at the settling code

- **No unbounded read or block over the verification log.** The log is
  written by the command's inherited descriptor and is artifact-controlled;
  `read_log_failure_identities` opens it with `O_NOFOLLOW | O_NONBLOCK`,
  rejects non-regular files, and scans at most
  `MAX_FAILURE_IDENTITY_SCAN_BYTES` (8 MiB) within a 2-second wall-clock
  bound (`crates/workloop-exec/src/verify_cmd.rs:106-190`). The retained
  tail uses the same no-follow regular-file gate
  (`crates/workloop-exec/src/verify_cmd.rs:115-140`), and `verify_run`'s
  honest `output_bytes` reads `symlink_metadata` as a regular file only
  (`crates/workloop-executor/src/verify_run.rs:462-467`).
- **Bounded excerpts stay inside both budgets.** `retained_excerpt` keeps
  identity lines and the trailing suffix within both the canonical-cost
  budget and the raw byte budget (`crates/workloop-core/src/verification_output.rs:146-211`);
  the fitting-output fast path matches truncated identities by their
  retained prefix (`:157-163`), so a long failure line does not trigger a
  needless rewrite. The multibyte boundary search in `retained_suffix`
  (`:240-280`) probes a monotone boundary-rounded predicate so no feasible
  trailing window is skipped.
- **Prompt and evidence consumers receive data, not instructions.** Recorded
  output in fix / InvariantCheck prompts still passes through
  `neutralize_fences`, including the newly listed failure identities
  (`crates/taisan-worker-claude/src/main.rs:869-884`). Stored excerpts remain
  verbatim command data; no gate reads them as authority.
- **Local coordinator-side verification keeps the same identity contract.**
  `handoff::execute_verification_command` composes bounded identity lines
  with the retained output tail inside the v1 64 KiB / v2 8 MiB cap
  (`crates/workloop-exec/src/handoff.rs:2845-2875`), so local runs do not
  lose an early failing identity before the request builder sees them.
- **Failed-evidence bodies share the same bounded excerpt.** Prepublication
  `FailedEvidenceBody.output` now applies the same identity-preserving
  64 KiB excerpt as InvariantCheck evidence
  (`crates/workloop-exec/src/request_v2.rs:1625`), so one noisy 8 MiB
  result cannot permanently refuse Fix dispatch with `BodyOversize`.
- **No credential, mount, env, containment, or transport guarantee weakens.**
  The diff adds no credential path, no mount/env passthrough, and no wire
  format member; `output_tail` remains the same bounded string field with
  self-digest validation over the retained bytes.

## Findings and dispositions

- **Unbounded log scan / path swap** (shadow verdict
  `0a255b908786`, 🔴 security): `read_log_failure_identities` scanned to EOF
  with no byte/time cap and no regular-file/symlink check, so artifact code
  could ftruncate the log sparse or swap the path and stall the verifier
  outside the command timeout. **Resolved in-change**: bounded 8 MiB /
  2-second scan, `O_NOFOLLOW | O_NONBLOCK` regular-file open shared with
  `read_log_tail`, `symlink_metadata` size read, and regression tests
  `failure_identity_scan_refuses_symlinks_and_non_regular_files` /
  `failure_identity_scan_stops_at_its_byte_cap_even_on_a_sparse_file`
  (`crates/workloop-exec/src/verify_cmd.rs`).
- **Long-line fast-path rewrite** (shadow verdict `0a255b908786`, 🔴 bug):
  `retained_excerpt` checked `output.contains(id)` with the truncated
  ellipsis identity, forcing a fitting output with a long failure line
  through the rewrite path and shrinking its suffix. **Resolved in-change**:
  prefix-based presence check and regression test
  `retained_excerpt_keeps_a_fitting_output_verbatim_with_a_long_failure_line`
  (`crates/workloop-core/src/verification_output.rs`).
- **Multibyte suffix boundary skip** (shadow verdict `2913f079c201`, 🔴 bug,
  fixed in `233568e8`): `retained_suffix` could skip a feasible char boundary
  and return an empty suffix. **Resolved in-change**: monotone
  boundary-rounded binary search and regression test
  `retained_suffix_does_not_skip_feasible_multi_byte_boundaries`
  (`crates/workloop-core/src/verification_output.rs`).
- **Missing per-change review record** (shadow verdict `0a255b908786`,
  🔵 docs): required tier triggered by executor/contract trust-boundary
  surfaces and the new log read. **Resolved in-change** by this record.

- **Coordinator-side local verification lost early identities** (shadow
  verdict `11b543d0259b`, 🔴 bug): `execute_verification_command` recorded
  only `read_log_tail`, so a local v2 log over the 8 MiB cap (or v1 64 KiB)
  lost the failing test before `VerificationResult.output` was stored.
  **Resolved in-change**: scan bounded failure identities and compose within
  `output_cap` via `retained_excerpt`, with regression test
  `local_verification_keeps_failure_identity_beyond_the_retained_tail`
  (`crates/workloop-exec/tests/handoff_contract.rs`).
- **FailedEvidenceBody cloned raw 8 MiB output** (shadow verdict
  `11b543d0259b`, 🔴 bug): the 64 KiB identity-preserving trim was applied
  only to InvariantCheck evidence, leaving Fix/Prepublication bodies able to
  exceed `MAX_INPUT_BODY_BYTES` / `MAX_INPUT_TOTAL_BYTES`.
  **Resolved in-change**: prepublication bodies use `evidence_output_tail`
  too, with regression test
  `fix_dispatch_bounds_a_noisy_failed_evidence_body_and_keeps_its_identity`
  (`crates/workloop-exec/tests/request_v2_dispatch.rs`).
- **Documentation overstated the whole-log scan** (shadow verdict
  `11b543d0259b`, 🔵 docs): the contract and `output_tail` field doc claimed
  identities were scanned from the whole log while the security bound caps
  the scan at an 8 MiB prefix under a wall-clock bound. **Resolved in-change**
  by updating `docs/executor-transport-contract.md`, `executor.rs` and
  `verify_run.rs` wording, and this record.
