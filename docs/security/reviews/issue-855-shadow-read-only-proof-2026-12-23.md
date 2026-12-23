# Per-change security review — PR #859 (shadow-read-only proof binding, #855)

- **Reviewed head**: `27e8991c2db9` (branch `issue-855-agent`) — the
  commit that contains the shadow-review verdict `2c4cebd`
  convergence fixes, so every code surface this record's invariants
  examine is in that pin. The second-round corrections for verdict
  `1aa6e5df` land with the follow-up commit that carries this
  record: the example/doc grant alignment, this record's form, and
  the regression assertions added to
  `shadow_read_only_proof_rollout_examples_load`
  (`crates/workloop-config/tests/profile_contract.rs`) that pin the
  writable-path grant — the pin itself carries no uncommitted code
  state.
- **Reviewer**: implementation-session self-review against
  `docs/security/audit-checklist.md` scope, restricted to the surfaces
  the diff touches.
- **Scope**: `workloop-selector` (`protocol.rs` new request/task
  member and its bounds, `lib.rs` proposal identity,
  `admission.rs` submit translation, `reference.rs`),
  `workloop-config` (`lib.rs` installation-record `selector` section,
  `profile.rs` `[intake.selector]` binding and the shared
  verification-command budget check), `workloop-intake`
  (`lib.rs` request context), `workloop-cli` (`intake.rs` driver tick,
  `main.rs` manual intake boundary), `workloop-fixture-selector`
  (request parse + response emit), and docs
  (`installation-config.md`, `selector-protocol.md`,
  `selector-protocol.schema.json`, `shadow-read-only-proof-rollout.md`,
  the three checked-in example records).
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches normative security text (`docs/installation-config.md`) and
  adds a new selector wire member (`additional_verification_argv`) on
  the untrusted adapter protocol.
- **Verdict**: converged — every posted finding across the review
  rounds is resolved in-change; accepted residues recorded below.

## New attack surface introduced

1. A new selector-protocol request member (`additional_verification_argv`)
   that carries policy-chosen verification commands to the selector
   adapter and expects them echoed verbatim on every candidate task.
2. A spec's verification command list now holds up to 9 commands
   (primary slot 0 plus up to 8 additional), bound into proof-bound
   invariant items (`proof.mechanical: ["verification_argv[N]"]`).
3. Proposal identity and intake settings revision join the member only
   when declared, so replay/upgrade identity must stay byte-stable.

## Invariants checked at the settling code

- **Adapter input can never introduce or rewrite commands.** The
  config policy is the only source of verification commands; the
  adapter's task echo must equal the request's list exactly
  (`protocol.rs:711` — drop, add, rewrite, or reorder refuses the
  whole response), and a nonempty tail without a nonempty primary
  refuses (`protocol.rs:714`, `protocol.rs:1007`). The fixture adapter
  enforces the same parse rule (`workloop-fixture-selector/src/main.rs:437`).
- **Wire bounds are enforced on both sides of the exchange before any
  use.** `validate_additional_verification_argv`
  (`workloop-selector/src/protocol.rs:207`) caps at 8 commands, each
  1–64 nonempty control-free strings, 4,096 bytes per item, 16,384
  bytes per command; it runs at request preparation
  (`protocol.rs:322-327`), on the parsed request (`protocol.rs:1005-1010`),
  and on the adapter's success response (`protocol.rs:670-672`). Config
  validation applies the same per-command argv bounds
  (`workloop-config/src/profile.rs:1408`), and the submit translation
  concatenates only validated proposal fields
  (`workloop-selector/src/admission.rs:74-86`).
- **Refusals never echo command content.** `check_argv` names the key
  and index and redacts control-character values
  (`workloop-config/src/profile.rs`), matching the credential-echo
  rule; the protocol refusals are typed `Violation::Contract` names
  only.
- **The spec can never exceed the dispatch budget.**
  `WorkerRequestV2::validate` bounds the spec's verification command
  count against `budget.max_verification_commands`
  (`workloop-core/src/worker_v2.rs:1356-1363`) and the mint maps the
  refusal to a typed `DispatchRefusal::RequestInvalid`
  (`workloop-exec/src/request_v2.rs:1770-1781`) — never a silent drop
  or truncation. Because the protocol's per-member max (8 additional +
  primary = 9) can exceed a record's budget (8 in the checked-in
  rollout record), the mismatch is now refused at the configuration
  boundary before any Work is admitted: the record's own selector
  section against its `worker_dispatch` budget at the selector-run
  boundary (`workloop-config/src/lib.rs:1856-1865`), and the TOML
  `[intake.selector]` binding against the live record budget at both
  intake launch boundaries (`workloop-cli/src/intake.rs:690-700` via
  `maybe_tick`; `workloop-cli/src/main.rs:1802-1821` for manual
  intake). The check is `check_verification_command_budget`
  (`workloop-config/src/profile.rs:1453`), shared by both paths, and
  is a no-op when the record declares no `worker_dispatch`.
- **Pre-#855 compatibility is byte-stable.** Every new member emits
  only when non-empty (`workloop-selector/src/protocol.rs:369-375`,
  `workloop-selector/src/lib.rs` semantic payload,
  `workloop-intake/src/lib.rs:606-608`, fixture selector response
  emit), so a pre-#855 request, proposal key, and intake settings
  revision re-serialize byte-identically and replay instead of
  re-admitting. The budget cross-check never fires when the declaration
  fits, and the checked-in rollout examples (3 commands against budget
  8) still validate.
- **No existing guarantee weakens.** No credential, mount, env,
  containment, transport, or output-bound surface is touched; the
  change adds one bounded, echo-checked policy member and one
  config-side consistency check. The `[selector]`/`[intake.selector]`
  isolation rule holds: the record's selector mismatch is a bounded
  config error at the selector-run boundary, never a load failure that
  blocks manual submission.

## Findings and dispositions

- **Dispatch-budget gap** (shadow-review verdict `2c4cebd`, 🔴 bug):
  a selector declaration of the documented maximum (1 primary + 8
  additional = 9 commands) against a record budget of 8 was accepted
  at config/admission, and every admitted Work would fail dispatch
  with `request.invalid`. **Resolved in-change**: shared budget check
  at the record selector-run boundary and both intake launch
  boundaries, doc rule in `docs/installation-config.md`, regression
  tests `selector_verification_commands_must_fit_the_dispatch_budget`
  (`crates/workloop-config/tests/profile_contract.rs`) and
  `intake_binding_over_the_dispatch_budget_is_suppressed`
  (`crates/workloop-cli/src/intake.rs`).
- **Missing per-change review record** (shadow-review verdict
  `2c4cebd`, 🔵 docs): required tier triggered by the normative
  `docs/installation-config.md` change and the new selector wire
  member. **Resolved in-change** by this record.
- **Record form/citation defects** (shadow-review verdict `1aa6e5df`,
  🔵 docs): the first revision pinned an unreproducible reviewed head
  (`6edfdae1` plus convergence fixes "uncommitted at review time")
  and carried no explicit Verdict element, against `review-policy.md`
  Record-keeping. **Resolved in-change** — the pin names `27e8991`, a
  commit containing all reviewed code, and a Verdict element is
  present (the same record-form class issue-455's review resolved).
- **Rollout example grant disagreement** (shadow-review verdict
  `1aa6e5df`, 🔵 docs): the intake profile example declared
  `verification_writable_paths = ["dist"]` while both installation
  record examples declared `[]` on their `selector` sections, so the
  two documented admission paths for the same rollout minted specs
  with different writable grants. **Resolved in-change** — the intake
  example and the rollout doc's TOML snippet declare the same
  fail-closed read-only grant (empty, the #672 default) as the
  records; pinned by
  `shadow_read_only_proof_rollout_examples_load`
  (`crates/workloop-config/tests/profile_contract.rs`), which also
  pins the rollback record's selector grant to the read-only default.
- **Residual risk**: the TOML profile and the installation record are
  separate files, so the intake cross-check compares the two at the
  CLI boundary — the manual `intake` command reads the record budget
  per invocation, while the scheduled driver holds the bound read
  once at `run` startup (a record-side budget raise takes effect only
  after the restart the dispatch profile already requires). A record
  edited between intake admission and dispatch can still fail at
  dispatch — typed, per request (`DispatchRefusal::RequestInvalid`),
  never a silent pass.
- **Residual risk**: manual `submit --verification` command counts are
  not cross-checked against the record budget at config time — a
  pre-existing surface not introduced by #855; the dispatch mint still
  refuses over-budget specs typed.
- **Residual risk**: `selection_policy()` reads the raw
  `worker_dispatch.budget.max_verification_commands` for the
  cross-check without re-validating the section; a malformed budget
  value (e.g. `0`) surfaces in the budget error rather than the
  `worker_dispatch()` positive-integer error, and `worker_dispatch()`
  still refuses it at `run` startup.
