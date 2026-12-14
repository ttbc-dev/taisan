# Per-change security review — issue #664 (adopted-head verification)

- **Reviewed head**: PR #720 head `a0a6d4e6ade93f1e6db9202cd07a89782fe093b0`
  — the `origin/main...a0a6d4e6` diff. The same converge round that
  lands this record additionally changes the shadow-verdict fix sites
  (`preflight_contract.rs`, `schema.sql` header comment,
  `request_v2_dispatch.rs` test, `mechanical-proof-decision.md`
  citation); none alter the reviewed security surfaces, so the pin
  still covers every claim below except this record's own content.
  A second converge round (verdict `fe3088be` on `86d767800f32`) adds
  `uploadpack.allowAnySHA1InWant` to the handoff module git profile —
  the declared allowance the custody invariant already assumed — and
  corrects the residue wording below; the invariant's behavioral
  claims are unchanged. A third converge round (verdict `6323343748`
  on `02ad82ccd2cd`) merges `origin/main` — re-expressing the #713
  auto-requeue gate's adopted-head test as the `adopted/` artifact-id
  prefix check, the union test the lane classifier already uses — and
  narrows the mechanism wording below to the scopes actually
  stripped; the `remote_export.rs` `GIT_CONFIG` comment's propagation
  claim is corrected the same way. The invariants' behavioral claims
  remain unchanged.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus the machine shadow-review
  rounds on `a0a6d4e6` (verdict `d36fec71`, 4 findings),
  `86d767800f32` (verdict `fe3088be`, 2 findings), and `02ad82ccd2cd`
  (verdict `6323343748`, 2 findings) — dispositions
  recorded below.
- **Scope**: `crates/workloop-exec/src/supervisor.rs` (adopted-head
  verification sweep), `crates/workloop-exec/src/handoff.rs`
  (`VerifySubject`/`VerifySpec` generalization, `ensure_adopted_custody`,
  `out_dir_for`, `verify_with_timeout`), `crates/workloop-exec/src/
  remote_verify.rs` (drive/mint/deferral over `VerifySubject`),
  `crates/workloop-exec/src/request_v2.rs` (`adopted_predecessor`
  field), `crates/workloop-core/src/domain.rs` (`AdoptedArtifact.
  verification_placement`, `adopted_artifact_work_id`),
  `crates/workloop-core/src/store.rs` (`UpdateAdoptedArtifactPlacement`),
  `crates/workloop-core/src/work.rs` (D-2 lift, lane classifier),
  `crates/workloop-store/src/schema.sql` + `sqlite.rs` (v28 migration,
  write-path union gates), `crates/workloop-config/src/preflight.rs`
  (`KNOWN_STORE_FORMAT_MAX` mirror).
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `supervisor.rs`, a named trust-boundary surface;
  `workloop-store` adds the recommended tier. A record is kept
  because the tier requires it and findings were produced.

## Invariants checked at the settling code

- **The verification-subject union is enforced at the write path,
  fail-closed.** The schema drops `REFERENCES artifact_handoffs` from
  `verification_results`/`verification_runs` (`schema.sql`), so the
  store layer carries the check the FK used to. `InsertVerificationResult`
  (`crates/workloop-store/src/sqlite.rs:6416`) admits exactly: an
  `artifact_handoffs` row, an `adopted_artifacts` row, or a
  well-formed `adopted/<work>/<head>` id naming a live Work — parsed
  by `adopted_artifact_work_id` (`crates/workloop-core/src/domain.rs:1054`),
  which is fail-closed on a bare prefix, empty segments, or a `produced`
  containing `/`. `UpsertVerificationRun` (`sqlite.rs:5276`) is
  stricter — an actual handoff or adopted row must exist — so a run
  never records against a subject that cannot be named. Anything else
  is a `ConstraintConflict`, never an insert.
- **The placement pin is write-once under compare-and-set.**
  `UpdateAdoptedArtifactPlacement` (`sqlite.rs:4775`) applies only
  when the stored pin is NULL and `recorded_seq` equals the
  `expected_seq` the writer read; an already-pinned row or a
  concurrent advance is a `ConstraintConflict`, never an overwrite.
  `persist_subject_pin` (`crates/workloop-exec/src/handoff.rs:543`)
  routes adopted rows through that gate — the same contract
  `persist_pin`/`UpsertHandoff` holds for handoffs — and the sweep
  treats a lost CAS as retryable next pass, not a fault
  (`crates/workloop-exec/src/supervisor.rs:2240-2248`, the
  `ConstraintConflict` arm of `drive_adopted_subject`).
- **Custody is object-id bound and verified after the fetch.**
  `ensure_adopted_custody` (`handoff.rs:2838`) is a no-op when
  `artifact_ref(artifact_id)` already resolves to `produced` and
  `base` is a commit; otherwise one `git fetch --no-tags
  --no-write-fetch-head -- <source> +<produced>:<ref> +<base>` lands
  head and fork-point closure together — argv only, no shell, and
  both object ids come from the Work's recorded binding / provenance
  row (`mint_adopted_row`, `supervisor.rs:2268`, derives `produced`
  from an id whose last segment was a validated `CommitRevision`).
  Post-fetch, `rev-parse --verify` must equal `produced` and
  `cat-file -t base` must be `commit`; a mismatch is a typed
  `Transport` error — never a partially correct ref trusted anyway.
  `artifact_ref` (`domain.rs:1535`) namespaces under
  `refs/taisan/artifacts/`; the `adopted/` prefix cannot collide with
  a handoff id, so the forced `+` update can only ever rewrite the
  adopted subject's own ref.
- **Custody failure is a typed marker, never silent pending.** A
  pre-pin mint failure records the executor-free operational marker
  per unsettled requirement (`record_adopted_custody_failure`,
  `supervisor.rs:2328`) — honest: no executor is named before one is
  pinned. A pinned remote row's runner records the marker it owns —
  local `operational`, remote `artifact_unavailable`/`pin_mismatch`/
  `drive_unwired` bound to the *pinned* executor
  (`remote_verify.rs:325-382`) — and a live run bound to a different
  endpoint than the configured drive refuses retargeting under the
  same `pin_mismatch` class (`remote_verify.rs:368-382`). Terminal
  rows and contested slots are never overwritten by a marker
  (`record_deferral`, `remote_verify.rs:1108-1119`).
- **Scratch paths cannot traverse.** Adopted verify scratch is
  `out_root/adopted-verification/<sanitize_key(artifact_id)>`
  (`handoff.rs:149-156`); `sanitize_key`
  (`crates/workloop-exec/src/isolation.rs:209`) maps every byte that
  is not `[A-Za-z0-9_-]` to `-`, so the `/` separators and any `..`
  in an artifact id can never escape `out_root`.
- **Declared capability surfaces stay honest.** The adopted
  `VerifySpec` (`handoff.rs:1216-1245`) sets `verification_egress_hosts`
  to empty — an adopted Work carries no request-body
  `required_capabilities` to inherit, so the honest declaration is
  none — and forwards `verification_writable_paths` from the
  *approved spec payload* (`supervisor.rs:2125-2140`), never live
  configuration. Contained launches resolve those paths against the
  produced tree via `verify_mounts::check_writable_paths`, identical
  to the handoff path (`handoff.rs:737-764`); a remote mint declares
  `required_capabilities`/`workspace_grant` under the same shape the
  handoff drive emits (`remote_verify.rs:830-845`).
- **Bounds fall back to recorded defaults, never widen.**
  `verification_bounds` (`handoff.rs:2315`) keys on the handoff row's
  request body; an adopted subject has none, so it reads the v1
  `(timeout, output_cap)` constants with no wire deadline — the same
  recorded defaults a v1 artifact gets. `request_anchor`
  (`remote_verify.rs:938-975`) binds the adopted subject's repository
  identity to `work.binding.repository` — the recorded binding, not
  live config.
- **A head move can never inherit evidence.** The artifact id embeds
  the produced object id; a moved head mints `adopted/<work>/<new>`
  and results classify only when `r.produced == artifact.produced`
  (`work.rs:7471+`, `mechanical_requirement_lifecycle`), so the old
  head's `Pass` cannot settle the new head's requirements.
- **Live runs keep their acknowledge after supersession.** The sweep
  collects `live_verification_runs()` filtered to `adopted/` ids
  before appending the current target (`supervisor.rs:2100-2150`), so
  a run in flight when the head moves is still driven next pass —
  the adopted twin of #602 Stage D R3. Regression-pinned by
  `a_live_run_on_a_superseded_adopted_head_is_still_driven`
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:8139`).
- **The v28 migration is additive, guarded, and restartable.** The
  fence is detected by `sqlite_master` SQL probes and the fenced
  tables rename aside before `SCHEMA` recreates the current shape
  (`sqlite.rs:920-950`); the run table's index is dropped with the
  rename so `CREATE INDEX IF NOT EXISTS` recreates it on the new
  table rather than no-opping on the old; `adopted_artifacts` gains
  `verification_placement` by existence-guarded `ALTER`
  (`sqlite.rs:1119`); carryover is `INSERT OR IGNORE` then
  `DROP TABLE` (`sqlite.rs:1315-1360`), so a crash mid-copy re-runs
  cleanly with the stamp unset.
- **The lane classifier reads durable state.** `lane_assessed_artifact`
  (`work.rs:7166-7220`) takes `base`/`remote_verify` from the
  provenance row — an unminted row reads local/unpinned, i.e. honest
  pending, never assumed-remote.

## Findings and dispositions (shadow-review round on `a0a6d4e6`)

- **BUG — stale store-format boundary assertion**
  (`crates/workloop-config/tests/preflight_contract.rs:1969`): the
  `KNOWN_STORE_FORMAT_MAX` 27→28 bump left `header(1, 28)` asserted as
  the refused "newer format" and `header(1, 27)` as "current format";
  the test now fails. **Resolved** — the boundary moved to the live
  edge: `header(1, 29)` is the refused case, `header(1, 28)` the
  accepted current format.
- **DOCS — `schema.sql` header documents v27**: resolved — header
  reads "workloop v28 store" / `user_version = 28` and the version
  history carries the v28 entry describing the #664 reshape.
- **DOCS — T26 cites a nonexistent test**: `docs/mechanical-proof-
  decision.md` T26 named `adopted_head_verifies_like_a_lane_artifact`,
  which does not exist; the row's superseded-head live-run claim had
  no covering test. **Resolved** — the row now cites the six real
  test names, and the uncovered claim gained the regression test
  `a_live_run_on_a_superseded_adopted_head_is_still_driven`.
- **DOCS — missing review record**: this file is the record.

## Findings and dispositions (this review)

- **`InsertVerificationResult` admits a well-formed adopted id before
  the provenance row exists** (`sqlite.rs:6419-6445`): deliberate —
  `record_adopted_custody_failure` must write the custody-deferral
  marker exactly when `mint_adopted_row` cannot produce the row.
  Bounded: the third arm still requires a live Work named by the id,
  the writers are coordinator-side code paths (never Worker-writable
  input), and a result only classifies as evidence when its
  `produced` matches the subject row's own `produced` — a row on a
  bogus produced value is inert noise, not forged proof. **Accepted
  by design.**
- **Adopted subjects run under v1 recorded bounds** (no request body
  to bind `VERIFICATION_TIMEOUT_V2`/wire deadline): the same defaults
  a v1 artifact carries; the remote mint substitutes
  per-command-bounds-plus-margin for the absent wire deadline.
  **Accepted residue.**
- **`ensure_adopted_custody` fetches `+base` as a bare object id**:
  the custody fetch declares the same
  `uploadpack.allowAnySHA1InWant` allowance the workspace
  `SourceObject` gate and the export profile carry (`handoff.rs`
  `GIT_CONFIG`) — a declared contract, not a guaranteed one: verified
  on git 2.54.0 (`GIT_TRACE` shows the spawn's `unset` list), a
  locally-spawned `git-upload-pack` runs with both
  `GIT_CONFIG_PARAMETERS` (the `-c` scope) and `GIT_CONFIG_COUNT`
  (the inline env scope) stripped from its environment, so neither
  client scope reaches the server. What does reach it is file-path
  env config (`GIT_CONFIG_GLOBAL`) and the serving repository's own
  config, and the negotiated protocol v2 serves any object the
  mirror holds anyway. On a mirror or transport that applies none of
  these and refuses the want, custody is unmet and the typed marker
  records — fail-closed. **Accepted residue.**
- **Sweep cost is O(works) per pass** (`supervisor.rs:2107`): the
  same shape as the handoff sweep; each item honors
  `deadline_reached` so a large work set degrades to bounded
  progress, never an unbounded pass. **No finding.**

## Findings and dispositions (shadow-review round on `86d767800f32`)

- **BUG — custody fetch lacked the declared by-sha allowance**
  (`handoff.rs`, `ensure_adopted_custody`): the module git profile
  carried no `uploadpack.allowAnySHA1InWant`, unlike the workspace
  `SourceObject` gate and the export profile. The claimed refusal
  does not occur under the negotiated protocol v2 — a local
  upload-pack serves any object it holds, verified on git 2.54
  (an unreachable sha fetched with `allowAnySHA1InWant=false`
  configured) and in `upload-pack.c`'s v2 `parse_want`, which checks
  existence only — but the asymmetry was real: the declared contract
  every other by-sha site carries was absent here, and this record
  asserted it applies. **Resolved** — `GIT_CONFIG` declares the
  allowance; `handoff_git_carries_fetch_by_unadvertised_sha_capability`
  pins the literal.
- **DOCS — accepted-residue rationale did not hold**: the residue
  entry above asserted the `SourceObject` allowance applies to the
  custody fetch. **Resolved** — the entry now states the actual
  mechanism.

## Findings and dispositions (shadow-review round on `02ad82ccd2cd`)

- **BUG — `LaneArtifact.adopted` removed while `origin/main` gained a
  use** (`work.rs`): #713 added `!artifact.adopted` to the
  `invariant_violation` pause gate after this branch's merge-base;
  this change removed the field, so the textually-clean merge no
  longer compiled (E0609). **Resolved** — `origin/main` merged; the
  gate re-expresses the adopted-head test as the
  `ADOPTED_ARTIFACT_PREFIX` check on `artifact_id`, the union test
  the post-#664 model already uses: the removed field was true
  exactly on the adopted-provenance arm that mints `adopted/` ids,
  and a handoff id can never carry the prefix.
- **DOCS — mechanism rationale inaccurate on env scope**: the residue
  entry's umbrella `-c`/env-scope wording and the
  `remote_export.rs` `GIT_CONFIG` comment's claim that `-c`
  propagates through `GIT_CONFIG_PARAMETERS` did not state the
  verified mechanism. **Resolved** — verified on git 2.54.0: both
  `GIT_CONFIG_PARAMETERS` and `GIT_CONFIG_COUNT` are stripped from a
  locally-spawned upload-pack's environment (a v0 want for an
  unadvertised object is refused under either client scope), while
  file-path env config (`GIT_CONFIG_GLOBAL`) and the serving
  repository's own config still apply; protocol v2 serves any object
  the source holds. Both texts now say that.

## Accepted residues

- The `live` adopted-run collection reads all live runs then filters
  by `adopted/` prefix and per-work `adopted/<work_id>/` — the
  trailing slash in the per-work prefix prevents `w1`/`w1x` bleed.
- `mint_adopted_row` trusts the artifact id's last segment as
  `produced`; for live-run-driven subjects a row necessarily exists
  (`UpsertVerificationRun` requires it), so the derivation only runs
  for the current-target id whose tail is a validated
  `CommitRevision` object id.
