# Per-change security review — issue #688 (adopt under a named approved invariant set)

- **Reviewed head**: PR #731 head `189e00c7e0c5de762a7f9f2839bd432b97bbf35e`
  — the `origin/main...189e00c7` diff. The converge round that lands
  this record additionally changes the shadow-verdict fix sites
  (`crates/workloop-config/src/lib.rs` registry resolution,
  `crates/workloop-core/src/command.rs` + `work.rs` refusal surface,
  `crates/workloop-exec/tests/request_v2_dispatch.rs` and the config
  unit tests, `docs/module-contracts.md` / `installation-config.md` /
  `v0.3-installation.md` wording); the same invariants cover them.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus the machine shadow-review
  round on `189e00c7` (verdict `55dbfc5f`, 3 findings) — dispositions
  recorded below.
- **Scope**: `crates/workloop-config/src/lib.rs` (`invariant_sets`
  registry, `validate_invariant_registry`, `workloop_config`
  stamping), `crates/workloop-core/src/work.rs` (`WorkloopConfig`,
  `decide_submit`/`decide_adopt`, `admit_work` stamping),
  `crates/workloop-core/src/command.rs` (`CommandBody::Adopt`,
  `RejectionCode`), `crates/workloop-cli/src/main.rs` (`adopt
  --invariant-set`), `crates/workloop-exec/src/request_v2.rs`
  (InvariantCheck mint consuming the stamped set),
  `docs/installation-config.md`, `docs/v0.3-installation.md`,
  `docs/existing-pr-adoption.md`,
  `docs/module-contracts.md`, `docs/halt-recovery-policy.md`.
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `docs/installation-config.md`, a named normative-security
  surface, and changes an approval boundary (which invariant set a
  Work's spec binds). A record is kept because the tier requires it
  and findings were produced.

## Invariants checked at the settling code

- **The stamped set is an approval binding, never live config.**
  `admit_work` (`crates/workloop-core/src/work.rs`) writes the
  resolved `SpecInvariantSet` into `SpecPayload` at admission; the
  InvariantCheck mint (`request_v2.rs`) reads `durable.spec.payload
  .invariant_set` first and refuses `InvariantSetStale` when its
  recomputed canonical-body digest disagrees — configuration drift
  after admission can never re-scope what a check judges.
- **Named resolution is closed over the approved registry.** The
  `--invariant-set` id resolves only against the validated default
  plus validated `invariant_sets` entries; anything else is a typed
  `unsupported_capability` refusal naming the refused id, the
  approved ids, and both recovery paths — no Work is created.
- **Set ids are unambiguous.** `validate_invariant_registry`
  (`crates/workloop-config/src/lib.rs`) enforces id uniqueness
  across the default and every registry entry — a repeated id is a
  configuration error, never an ambiguous pick — and every entry
  passes the same `validate_invariant_set_section` boundary as the
  default (bounded ids, non-empty items, unique item ids, canonical
  `verification_argv[N]` requirements).
- **A malformed declaration is not "no sets".** `workloop_config`
  resolves the declarations under the same registry boundary as the
  dispatch profile and carries a failure as
  `WorkloopConfig.invariant_set_error` — the `placement` precedent
  of riding the validation outcome to its consumers. `decide_submit`
  and `decide_adopt` (`invariant_set_config_gate`,
  `crates/workloop-core/src/work.rs`) refuse it as
  `configuration_invalid` naming the bounded detail, so a spec is
  never stamped without the set the operator configured and `adopt
  --invariant-set` never misreports a configuration error as an
  unapproved id. Dispatch-side malformations (`source_path`,
  `budget`, `capabilities`, `worker_argv`) do not reach this gate:
  they gate only `taisan run`'s supervisor composition, the
  documented consumer.
- **The flag never weakens a stamped set.** A named proof-bound set
  stamps with its `proof:` bindings verbatim; the adopted head
  verifies through the sweep like a produced commit (#664), so
  selecting a bound set stays provable rather than silently
  degrading to the semantic-only path.
- **Wire compatibility is preserved.** `CommandBody::Adopt
  .invariant_set` is `Option<String>` with `serde(default,
  skip_serializing_if)` — bodies recorded before this change replay
  byte-identical instead of idempotency-conflicting on a
  materialized `null`. `RejectionCode` gains `configuration_invalid`;
  stored decisions decode it as a new refusal class only.

## Findings and dispositions

| finding | disposition |
| --- | --- |
| shadow `875ce629` — a malformed `invariant_sets` entry fails `worker_dispatch()`, `workloop_config()` swallowed it via `.ok().flatten()`, dropping the valid default too: `submit` admitted with no stamped set and `adopt --invariant-set` reported "not approved" | resolved in this round — set declarations resolve under `validate_invariant_registry` independently of the rest of the profile, the error rides `WorkloopConfig.invariant_set_error`, and `invariant_set_config_gate` refuses `submit`/`adopt` `configuration_invalid`; tests `workloop_config_carries_the_invariant_set_error`, `workloop_config_stamps_sets_despite_dispatch_side_malformation`, `a_malformed_invariant_registry_refuses_adopt`, `a_malformed_invariant_registry_refuses_submit` |
| shadow `c0768dc4` — normative text added to `docs/installation-config.md` without a `docs/security/reviews/` record | resolved — this record |
| shadow `9cc54d86` — `docs/v0.3-installation.md` claimed absent `invariant_set` refuses *every* InvariantCheck dispatch; the stamped-registry path dispatches under the named set | resolved — the bullet now scopes the refusal to specs stamping no set and names the `--invariant-set` path |

## Residual notes

- A `configuration_invalid` rejection is durable under the command's
  idempotency key: after repairing the record the operator re-issues
  under a new key — the same replay rule every refusal follows.
- The verdict was a partial-coverage pass (12 of 77 evidence targets
  examined); surfaces outside the examined set were reviewed under
  this record's scope only.
