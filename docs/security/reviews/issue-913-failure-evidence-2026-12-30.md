# Per-change security review — PR #917 / issue #913 (bounded failure-identity evidence)

- **Reviewed head**: `b3c6f1840d0f6444b5b8f8445d320473c22f26a7` plus the
  working-tree correction for shadow verdict `649adb6c98a4` recorded below.
- **Verdict**: **pass after in-change corrections** — self-review against
  `docs/security/audit-checklist.md` and independent pi invariant reviews
  found trust-boundary defects (unbounded log scan, per-command cap bypass,
  artifact synthetic-diagnostic lookalike escaping the excerpt bound),
  resolved in this change with bounded, no-follow regular-file reads,
  strict synthetic-diagnostic forms and regression tests.
- **Reviewer**: implementer self-review + independent pi manifest review
  (3 rounds; final round reported no findings).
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
  `min(negotiated output_cap, MAX_FAILURE_IDENTITY_SCAN_BYTES)` — at
  most 8 MiB — within a 2-second wall-clock bound
  (`crates/workloop-exec/src/verify_cmd.rs`). The retained
  tail uses the same no-follow regular-file gate
  (`read_log_tail` in `crates/workloop-exec/src/verify_cmd.rs`), and `verify_run`'s
  honest `output_bytes` reads `symlink_metadata` as a regular file only
  (`crates/workloop-executor/src/verify_run.rs`).
- **Bounded excerpts stay inside both budgets.** `retained_excerpt` keeps
  identity lines and the trailing suffix within both the canonical-cost
  budget and the raw byte budget (`retained_excerpt` in
  `crates/workloop-core/src/verification_output.rs`);
  the fitting-output fast path matches truncated identities by their
  retained prefix, so a long failure line does not trigger a
  needless rewrite. The multibyte boundary search in `retained_suffix`
  (`retained_suffix`) probes a monotone boundary-rounded predicate so no feasible
  trailing window is skipped.
- **Prompt and evidence consumers receive data, not instructions.** Recorded
  output in fix / InvariantCheck prompts still passes through
  `neutralize_fences`, including the newly listed failure identities
  (`push_recorded_output` in `crates/taisan-worker-claude/src/main.rs`). Stored excerpts remain
  verbatim command data; no gate reads them as authority.
- **Local coordinator-side verification keeps the same identity contract.**
  `handoff::execute_verification_command` composes bounded identity lines
  with the retained output tail inside the v1 64 KiB / v2 8 MiB cap
  (`handoff::execute_verification_command`), so local runs do not
  lose an early failing identity before the request builder sees them.
- **Failed-evidence bodies share the same bounded excerpt.** Prepublication
  `FailedEvidenceBody.output` now applies the same identity-preserving
  64 KiB excerpt as InvariantCheck evidence
  (`request_v2::evidence_output_tail`), so one noisy 8 MiB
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
- **Long diagnostics classified after truncation** (shadow verdict
  `98167c23eaad`, 🔴 bug): `FailureIdentityCollector::push_line` bounded the
  line before classifying it, so a TypeScript/ESLint/compiler marker past the
  240-character prefix was never recognised. **Resolved in-change**: classify
  the trimmed line first and bound only the retained identity, with regression
  test `recognizes_a_long_diagnostics_marker_beyond_the_character_bound`
  (`crates/workloop-core/src/verification_output.rs`).
- **Local inconclusive output lost its synthetic diagnostic** (shadow verdict
  `98167c23eaad`, 🔴 bug): `handoff::execute_verification_command` applied
  `retained_excerpt` to the already-prefixed `settle_outcome` string, so
  trimming the head could drop `runner exceeded …` or the out-of-contract exit
  line. **Resolved in-change**: split the synthetic diagnostic ahead of the
  captured body in local verification and in `request_v2`'s evidence trim,
  keeping it inside the same output budget, with regression tests
  `local_inconclusive_verification_keeps_its_synthetic_diagnostic_in_the_excerpt`
  (`crates/workloop-exec/tests/handoff_contract.rs`) and
  `evidence_output_tail_keeps_a_local_synthetic_diagnostic_ahead_of_the_trim`
  (`crates/workloop-exec/src/request_v2.rs`).
- **Identity scan ignored the negotiated output cap** (shadow verdict
  `98167c23eaad`, 🔴 security): the endpoint verifier called
  `read_log_failure_identities` without its `output_cap_bytes` and the helper
  hardcoded an 8 MiB scan, letting a 64 KiB-cap task read and inject
  identities from up to 8 MiB per command. **Resolved in-change**: the scanner
  takes the caller's cap and reads at most
  `min(scan_cap, MAX_FAILURE_IDENTITY_SCAN_BYTES)`; both endpoint and local
  callers pass their output cap, with regression tests
  `failure_identity_scan_honors_a_smaller_caller_output_cap`
  (`crates/workloop-exec/src/verify_cmd.rs`) and
  `failure_identity_scan_stays_inside_the_negotiated_output_cap`
  (`crates/workloop-executor/src/verify_run.rs`).
- **Remaining whole-log wording** (shadow verdict `98167c23eaad`, 🔵 docs):
  the `identity_lists` comment still said `full log` while the scan is a
  bounded prefix, and the contract wording did not tie the cap to the
  negotiated `output_cap`. **Resolved in-change** by updating the comment,
  `docs/executor-transport-contract.md` §6, `executor.rs`, and this record.
- **Artifact lookalike escaped the excerpt bound via the synthetic-diagnostic
  splitter** (pi review FIND-001, high): the loose prefix sniff could treat a
  long artifact-controlled first line as a preserved synthetic diagnostic and
  return it outside the 64 KiB evidence bound. **Resolved in-change**: the
  splitter accepts only the exact short settle forms
  (`runner exceeded <digits>s` / out-of-contract exit line, <=128 bytes) and
  the evidence budget subtracts the prefix, with regression tests
  `synthetic_diagnostic_split_accepts_only_short_exact_forms` and
  `evidence_output_tail_bounds_a_long_artifact_synthetic_lookalike_first_line`.
- **Long diagnostic marker lost on re-extraction** (pi review FIND-002,
  medium): bounding took the first 240 characters, dropping a marker past the
  window so downstream re-classification lost the identity. **Resolved
  in-change**: `bound_identity` keeps a bounded window starting at the
  diagnostic marker (idempotent, marker retained), with regression tests
  `long_diagnostic_identity_survives_a_second_excerpt_trim` and
  `evidence_output_tail_preserves_a_long_diagnostic_identity`.
- **Synthetic diagnostic not rendered in the fix prompt** (pi review FIND-003,
  low): the prompt only drew failure identities and the 2,000-char tail.
  **Resolved in-change**: `push_recorded_output` renders the fence-neutralized
  run diagnostic ahead of identities and tail, covered by
  `fix_failed_evidence_prompt_keeps_failure_identities_beyond_the_tail`.
- **Diagnostic marker straddling the bound and losing its path hint**
  (pi review round 2 FIND-001/FIND-003): `bound_identity` only shifted the
  window when the marker started past the cut, and the shifted identity
  dropped the file path. **Resolved in-change**: the bound keeps an 80-char
  path head plus the marker window within 240 chars, and switches windows
  whenever the prefix-cut rendering no longer classifies as a diagnostic,
  with regression tests `long_diag_marker_straddling_the_prefix_cut_survives_bounding_and_reclassification`
  and `long_diagnostic_identity_keeps_a_bounded_path_hint`.
- **Streaming line cap hid late markers** (pi review round 2 FIND-002): the
  8 KiB per-line buffer dropped a marker later in a long log line.
  **Resolved in-change**: the line buffer is bounded by the scan cap
  (<=8 MiB) so the whole scanned prefix is classified, covered by
  `streaming_scan_keeps_a_diagnostic_marker_beyond_a_long_line`.
- **Endpoint millisecond timeout diagnostic was dropped by the splitter**
  (shadow verdict `649adb6c98a4`, 🔴 bug): `split_synthetic_diagnostic` only
  recognised `runner exceeded <digits>s`, while the endpoint verifier emits
  `runner exceeded <digits>ms`; noisy remote timeout evidence lost its
  timeout line when `request_v2::evidence_output_tail` trimmed to 64 KiB.
  **Resolved in-change**: the splitter recognises both exact bounded forms
  (`s` and `ms`), with regression tests
  `synthetic_diagnostic_split_accepts_only_short_exact_forms`,
  `evidence_output_tail_keeps_a_remote_timeout_diagnostic_ahead_of_the_trim`
  and `fix_failed_evidence_prompt_keeps_failure_identities_beyond_the_tail`.
- **Reused local verification log leaked stale identities on retry**
  (shadow verdict `ec33f8d66b6b`, 🔴 blocker): `execute_verification_command`
  scanned the tag-derived log path for every non-pass outcome, including a
  refusal or pre-log spawn failure that never truncated the prior attempt's
  file. **Resolved in-change**: clear the reused log path before each
  attempt (removing a link itself, never following it), and only read
  captured bytes / identities from a log this attempt actually produced
  (`Finished` or `TimedOut`), with regression test
  `local_verification_does_not_read_a_prior_attempts_log`
  (`crates/workloop-exec/tests/handoff_contract.rs`).
- **Local output budget skipped when no identity was found** (shadow
  verdict `ec33f8d66b6b`, 🔴 bug): the output-budget composition was guarded
  by a non-empty identity list, so a local timeout or out-of-contract exit
  with no matching identity returned the synthetic diagnostic plus the full
  captured tail beyond the selected v1/v2 cap. **Resolved in-change**: apply
  the budget unconditionally on non-pass outcomes while keeping the
  synthetic result diagnostic ahead of the excerpt, with regression tests
  `local_timeout_without_a_failure_identity_stays_inside_the_output_cap`
  and `local_out_of_contract_exit_without_an_identity_stays_inside_the_output_cap`
  (`crates/workloop-exec/tests/handoff_contract.rs`).
- **Endpoint verifier attributed a prior attempt's log to a failed
  command** (shadow verdict `3ef8fec457e6`, 🔴 blocker/security):
  `verify_run` never cleared the reused `verify-cmd-{i}.log`, and a
  contained command can fchmod its inherited log fd read-only so a
  re-driven attempt's `File::create` fails while the stale regular log
  stays readable; the unconditional read then recorded prior output and
  failure identities as current evidence. **Resolved in-change**: clear
  the per-command log path before each attempt (remove the entry itself,
  never following a link) and only read `output_bytes` / `output_tail` /
  identities from a log this attempt actually produced (`Finished` or
  `TimedOut`), with regression tests
  `a_redriven_attempt_never_attributes_a_prior_log_to_this_command` and
  `a_spawn_failure_after_a_prior_log_records_no_stale_evidence`
  (`crates/workloop-executor/src/verify_run.rs`).
- **Passing local verification output bypassed the output cap** (shadow
  verdict `3ef8fec457e6`, 🔴 bug): `handoff::execute_verification_command`
  returned the passing `read_log_tail` string untrimmed, so lossy UTF-8
  decoding of invalid bytes could persist up to roughly 3x the selected
  v1 64 KiB / v2 8 MiB cap. **Resolved in-change**: apply the
  output-budget composition unconditionally, including pass outcomes,
  with regression test
  `local_passing_verification_output_stays_inside_the_output_cap`
  (`crates/workloop-exec/tests/handoff_contract.rs`).
