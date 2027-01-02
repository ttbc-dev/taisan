# Per-change security review — v2 verification per-command timeout 60 min

- **Scope**: working diff on top of `origin/main` merge-base `f85fb7a1` —
  the v2 verification profile timeout constant and its comments
  (`crates/workloop-exec/src/handoff.rs:1832-1836`, `:2324-2338`), the
  contract assertions that pin the v2 and adopted-head bounds
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:14787-14790`,
  `:22491-22529`; `crates/workloop-exec/tests/remote_verify_driver.rs:2658`,
  `:2758-2781`), and the normative protocol/design text
  (`docs/worker-protocol.md:26`, `:622`; `docs/v0.3.md:112`, `:887`, `:939`,
  `:987`, `:1035`, `:1152-1166`).
- **Required tier**: `docs/worker-protocol.md` and `docs/v0.3.md` §14.5 are
  normative security/contract text, and the diff widens a resource bound
  (30 min → 60 min per verification command for the v2 profile). The owner
  approved the raise on 2027-01-02 after the VPS full verification suite
  exceeded 30 min twice consecutively (30-minute coordinator pass stalls at
  w-234 `verify-baseline-14 degraded`, `verification.baseline_inconclusive`).
- **Justification for the relaxation**: the v2 profile's timeout was sized
  against the pre-#941 suite (~28 min at `fa19d257`); after #941 the full
  suite no longer fits 30 min even warm, so every artifact and baseline
  verification ends `Inconclusive`. 60 min restores headroom for the same
  bounded suite without weakening any verdict, containment, credential, or
  egress rule. The v1 300 s / 64 KiB profile is unchanged.

## Invariants checked at the settling code

- **Bounds remain durable-subject selected, never ambient configuration.**
  `handoff::verification_bounds` (`handoff.rs:2340-2392`) still reads the
  acknowledged handoff's verified `taisan.worker.request/2` body or the
  adopted-head provenance row to select v2, and keeps v1 for non-subjects;
  the timeout constant is only the v2 arm (`handoff.rs:2378-2382`). A
  corrupt request body still returns `StoreError::Internal` rather than
  downgrading to v1 (`handoff.rs:2356-2366`).
- **The Execution deadline still clamps the raised timeout.** The immutable
  wire `deadline_unix_seconds` still takes `min` against the profile
  (`handoff.rs:2383-2392`), so one command cannot outlive the request
  budget; the regression test pins the 60 min full-window value, the
  1 s remaining clamp, and the zero-spent refusal
  (`request_v2_dispatch.rs:22528-22533`).
- **Remote tasks carry the same raised bound and still fail closed on
  timeout.** The verify drive passes `verification_bounds` into
  `VerifyBounds.per_command_timeout_ms` (`remote_verify.rs:1213-1214`,
  `:1608-1611`), and the endpoint runner uses it as the bounded wall clock
  (`verify_run.rs:474-480`) mapping timeout to `inconclusive`
  (`verify_run.rs:587-589`) — never `pass`.
- **The adopted-head and v1 separation is preserved.** The adopted-head
  task assertions now pin 60 min / 8 MiB (`remote_verify_driver.rs:2764-2765`,
  `:2781`; `request_v2_dispatch.rs:14787-14790`) and the same tests still
  assert v1 stays 300 s / 64 KiB (`request_v2_dispatch.rs:14792-14798`,
  `remote_verify_driver.rs:2792-2798`). No test assertion was removed or
  weakened.
- **No credential, mount, env, egress, frame, or auth surface changed.**
  The diff is one duration constant, its contract text, and assertions that
  pin the constant; timeout evidence remains `Inconclusive` with the same
  bound-marker semantics.

## Findings

None. No resolving code change was required beyond updating the contract
references and tests for the owner-approved bound.

## Verdict

Approve. The change is an owner-authorized, bounded widening of the v2
verification per-command wall clock; no invariant is weakened and the v1
profile, containment, deadline clamp, and fail-closed timeout outcome are
retained.
