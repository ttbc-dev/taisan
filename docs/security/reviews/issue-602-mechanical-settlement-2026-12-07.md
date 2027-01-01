# Per-change security review — mechanical lane settlement (#602, follow-up to PR #604's review)

- **Scope**: branch `issue-602-agent` — the spec-stamped approved set
  (`SpecPayload.invariant_set`, `WorkloopConfig.invariant_set`,
  `admit_work` stamping, `workloop-config` resolution), the gate-side
  mechanical resolution and Core-minted `Assessment`
  (`crates/workloop-core/src/work.rs`), the stamped-set request minting
  (`crates/workloop-exec/src/request_v2.rs`), the tightened claim
  authority and argv binding in the report binder
  (`crates/workloop-exec/src/assessment_v2.rs`), the shared
  `verification_argv[N]` grammar (`crates/workloop-core/src/domain.rs`),
  the machine-owned prompt partition
  (`crates/taisan-worker-claude/src/main.rs`), and the normative text in
  `docs/evidence-gates.md`. `crates/workloop-exec/src/supervisor.rs`
  appears in the diff only for test-literal field additions.
- **Required tier**: `docs/evidence-gates.md` wording changes are within
  the policy's normative-text rule, and the diff rewrites where an
  invariant `Assessment` fact originates — Core mints it — which is the
  gate-authority class of change `issue-602-mechanical-proof-2026-12-04.md`
  reviewed at the binder layer.
- **Verdict**: no unresolved security findings. The mechanical settle
  derives verdicts only from durable `VerificationResult` rows a Worker
  cannot write, binds them to the stamped spec's argv and the exact
  produced commit, and the minted `Assessment` is an audit record the
  gate re-derives at read time — it grants no authority an unbound fact
  could borrow.

## Assessment

- **The approved set is the binding, never live configuration**
  (`work.rs` `mechanical_lane_resolution`, `request_v2.rs`): admission
  stamps `(id, revision, digest, items)` into the immutable spec
  snapshot; the gate resolves that stamp and request minting recomputes
  the canonical-body digest against it — a mismatch is
  `DispatchRefusal::InvariantSetStale`, fail-closed. Post-approval
  configuration drift cannot re-scope what a check judges, and a
  pre-stamp spec keeps the configured-set fallback unchanged.
- **Worker cannot mint or borrow the Core fact**: the settle path
  inserts `ObservationFact::Assessment` only through `Effect::InsertObservation`
  inside the gate transaction (`work.rs` `mint_mechanical_assessment`),
  with `invocation_id: None` — the inverse of worker claim surface, not
  an extension of it. The fact binds `target.head == artifact.produced`
  before it records, the same deferred-bind rule the report binder
  enforces, so a pending produced revision never earns a pre-bound fact.
- **Binding is exact on every dimension the issue names**
  (`work.rs` `newest_result_for`): requirement name, the stamped spec's
  `verification_argv[N]` argv (via the shared
  `verification_requirement_index` grammar — one definition across
  config boundary, gate, and binder), produced commit, and artifact-scoped
  row set. A superseded-commit or foreign-argv `pass` is ignored
  evidence; terminal rows supersede bound markers by `recorded_seq`;
  `environment_digest` stays provenance, not a bind dimension, because
  bound-marker rows reuse the field. `Fix` heads are new produced
  commits — no stale positive transfers.
- **Precedence fails closed**: mechanical settlement runs before report
  classification; a bound `Fail` is conclusive negative evidence earning
  the same `invariant_violation` → `OperatorDecision` pause a negative
  report gets. Unresolved bound requirements are lifecycle-classified
  (Stage B): live evidence **holds** every check mint, and
  exhausted/unavailable/unsupported paths settle the named nonpositive
  disposition — machine-owned unresolved never triggers model
  re-evaluation; only proof-free items keep the checker path with
  `INVARIANT_RECHECK_LIMIT`, `unjudged_conclusive_evidence`,
  and the bounded-recheck tail in force. A model claim on a bound item
  is rejected coverage in `assess_items` whether or not machine evidence
  landed: the model has no authority over machine-owned items in either
  direction.
- **Replay/restart safety**: minting is content-deduplicated on
  `(target, set_digest, complete, items)` and the delivery id is a
  SHA-256 over `work_id + canonical fact` — deterministic across
  restarts, so a re-driven pass cannot double-record, and a foreign
  `invocation_id: None` fact cannot substitute for the derived one.
- **No new worker-visible surface**: the checker prompt now lists
  bound-but-unproven ids as machine-owned instead of claimable — input
  the worker already received (the declared set and staged evidence);
  no new file read, env name, mount, or frame format crosses the
  boundary.

## Findings and dispositions

| Finding | Disposition | Evidence |
| --- | --- | --- |
| bug: the gate and binder resolved `verification_argv[N]` requirements by name and produced commit only — a `pass` row recorded under a different argv (a spec revision that changed the slot's command) could satisfy proof the approved spec never declared | Resolved in-change — `argv` is a bind dimension in both `newest_result_for` and `mechanically_proven`; the index resolves against the stamped spec's `verification_argv` and an undeclared slot can never satisfy | `crates/workloop-core/src/work.rs` `newest_result_for`/`mechanical_item_verdict`; `crates/workloop-exec/src/assessment_v2.rs` `mechanically_proven`; test `a_stale_produced_pass_proves_nothing_and_the_stamped_set_governs` (foreign-argv case) |
| hygiene: `verification_requirement_index` existed only inside `workloop-config` while two new consumers needed the same grammar | Resolved in-change — the single definition moved to `workloop_core::domain`; config, gate, and binder share it | `crates/workloop-core/src/domain.rs`; `crates/workloop-config/src/lib.rs` |
| docs: PR #604's claim-rejection rule left a gap — a model claim on a bound-but-unproven item still counted as coverage | Resolved in-change — `assess_items` requires `item.proof().is_none()` for a claim to fill a slot; claims on bound items are dropped outright | `crates/workloop-exec/src/assessment_v2.rs` `assess_items`; test `a_member_claim_for_a_proven_item_is_rejected_coverage` (`ic-mech-fail-claimed` variant) |

## Residual risk

- The worker-side prompt's `proven` computation does not re-verify argv
  — it only shapes which ids the prompt asks the model to judge; Core's
  binder and gate re-derive authority independently, so a prompt-side
  mislabel can alter which items the worker *attempts* but never what
  the gate *accepts*. A bound item mislabeled proven is still
  machine-owned and excluded from required claims either way.
- An adopted Work under a proof-bound set is now handled explicitly
  (#602 Stage B, D-2): `adopt` refuses the combination at admission,
  and an already-approved adopted Work resolves its bound items as
  `invariant_verification_unsupported` — a repair pause, never the
  degraded checker path this record originally assumed. Adopted-head
  verification remains tracked follow-up.
- A pre-stamp spec (`invariant_set: None`) keeps the legacy checker path
  with the configured-set fallback at request minting — unchanged from
  PR #604 and documented as the compatibility surface.
