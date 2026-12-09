# Per-change security review — PR #675 (verification_writable_paths, #672)

- **Reviewed head**: `728db830` (branch `issue-672-verify-writable-paths`).
- **Reviewer**: implementation-session self-review against
  `docs/security/audit-checklist.md` scope, restricted to the surfaces
  the diff touches.
- **Scope**: `workloop-core` (`domain.rs` grammar + `SpecPayload`,
  `executor.rs` wire members, `work.rs` admission/mint, `command.rs`,
  `worker_v2.rs`), `workloop-exec` (`verify_mounts.rs` new shared
  machinery, `containment.rs` `MountPlan::tree_binds`, `handoff.rs`
  local verify runner, `remote_verify.rs`, `remote_reconcile.rs`,
  `supervisor.rs`), `workloop-executor` (`runner.rs` verify launch,
  `verify_run.rs` verifier, `service.rs` capability, `config.rs`
  endpoint `verification_dependency_mounts`,
  `examples/mint_verify_spec.rs`), `workloop-config`
  (`verification_dependency_mounts`), `workloop-cli` intake/submit
  plumbing, `workloop-selector` request-spec member.
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `executor.rs` envelope formats/bounds/digests,
  `containment.rs` mount plans, `runner.rs` launch staging,
  `service.rs` dispatch, and `handoff.rs`/`supervisor.rs`
  credential-adjacent launch surfaces; it also adds mount destinations
  (`tree_binds`) and a new env-report member set.

## New attack surface introduced

1. A declaration (`verification_writable_paths`) that turns sandbox
   paths writable — the first member that *grants* write reach under
   the produced tree.
2. Config-declared host directories bound into the command sandbox
   (`verification_dependency_mounts.source_root/<key>/<tree_path>`).
3. Per-command host scratch directories bound writable
   (`verify-scratch-<i>` / `verify-env/cmd-<i>`).
4. Per-command mount-plan variants (`SandboxSpec.argv_prefixes`).

## Invariants checked at the settling code

- **Tracked inputs stay read-only and unshadowed — by the git tree,
  not filesystem existence.** `check_writable_paths` /
  `resolve_dependency_mounts` evaluate every declared destination
  against `git ls-tree -r -t` of the *produced commit*: a path that is
  tracked, is a proper ancestor of a tracked path, descends from a
  tracked file, or passes through a mode-120000 symlink refuses
  (`verify_mounts.rs::check_against_tree`). Workspace binds stay
  `ro`; the only new write reach is a fresh empty host dir per
  command per declared path. Real-bwrap probe: `echo >> src/index.ts`
  → `Read-only file system`, host tree clean.
- **Grammar is fail-closed at every re-check.** Absolute, empty,
  `.`/`..`, unnormalized, NUL, `.git`, >512 B, >8 entries, duplicates,
  and nesting refuse — at admission (`decide_submit` →
  `invalid_request`), at task parse (`VerifyTaskV1::validate`), and
  again at plan time. A spec recorded before the member exists
  re-serializes byte-identically (conditional emit);
  `RequiredCapabilities`/`VerifyTaskEnvironment`/command bodies keep
  the same rule.
- **The grant is negotiated, never silently degraded.** Capability
  `verify_writable_paths` is declared only when the endpoint config
  has `[verification]` *and* the profile carries a sandbox primitive
  (honest-capability rule); `required_capabilities` carries it when
  the seed declares paths; `mint_run` refuses deterministically when
  the endpoint lacks it; a hygiene launch refuses
  `writable_paths_uncontained`. A spec carrying `argv_prefixes` met by
  a pre-#672 verifier falls back to the shared *read-only* prefix —
  permissions never widen.
- **Writable areas never shadow each other, mounts, or evidence.**
  Writable↔dep-mount nesting refuses; dep↔dep nesting refuses; each
  `tree_bind.dest` must sit strictly beneath `SANDBOX_WORKSPACE` or a
  supervised bind (`plan_denial`), so a declaration can never map a
  host dir over `/taisan`, evidence paths, or system surfaces. Dep
  sources are additionally refused when they lie *inside* a writable
  scratch area (insane-installation guard).
- **Per-command independence is mechanical.** `argv_prefixes[i]` binds
  command i's own `verify-scratch-i` + `cmd-i` out dir; the verifier
  refuses a spec whose prefixes don't cover the whole task; both
  runners wipe the scratch dirs before bind assembly so a re-driven
  attempt can't inherit a torn attempt's outputs. HOME/TMPDIR are
  per-command (hygiene) or the per-launch tmpfs (contained). Probe:
  cmd0's `dist/leak` invisible to cmd1.
- **Dependency sources are installation-bound, never submission- or
  argv-derived.** `source_root` is config-side; the selector is the
  commit's `key_file` content (`git show`, not a filesystem read — a
  planted file or symlink can't redirect the key); the provisioned
  subtree must be a real dir (symlink refused), gets the `plan_denial`
  deep-walk (special files/fifos refuse), and binds read-only. Its
  `content_digest` + `key_sha256` ride `VerifyEnvironmentReport` so
  evidence binds what the commands actually read; a dep-cache write
  inside the sandbox → EROFS (probed).
- **Evidence stays supervisor-owned.** The spec's plan mounts no
  staged task, no evidence dir; commands see only `SANDBOX_OUT` =
  their own scratch. A forged `verification.json` written by a command
  landed only in `verify-env/cmd-0/` (probed); collect-time checks
  reject an env report whose `writable_paths` drift from the sealed
  task's declaration.
- **No existing bound weakens.** Egress, relay, mask_roots,
  masked_files, credential shadowing, output caps, per-command
  timeout, process-group kill, sealed `ExecutorLimits`, chunked
  prepare/collect — unchanged; new members only add plan entries.
  `plan_denial` coverage was extended, not relaxed (tree_bind dests
  constrained to granted roots; hosts get root/home/special-file and
  bounded-walk certification).
- **Resource bounds stay finite.** ≤8 writable paths × per-command
  scratch dirs inside the invocation's own out dir; scratch lifetime
  follows the existing invoke/acknowledge reclaim; no new unbounded
  host reads (dep-subtree digest is the existing bounded
  `verification_path_digest` walk: 65,536 entries / 1 MiB per
  file — entry overflow is a refusal, never a truncated measurement).

## Findings and dispositions

- **Cross-attempt scratch staleness** (found in-review): a torn
  attempt's `verify-scratch-i`/`cmd-i` leftovers under the same
  invocation out dir would have been re-bound for a re-driven run,
  violating the "fresh per-command" rule. **Resolved in-change** —
  both runners wipe `scratch_i`/`command_out` before bind assembly;
  removal is ordered after the prior attempt's custody (plan assembly
  only runs on a new launch).
- **`src/x`-class acceptance is intentional**: a declared path under a
  tracked directory but covering no tracked entry is admitted — it
  shadows nothing and the parent tree stays read-only. Verified by
  probe and recorded so the rule isn't mistaken for a gap.
- **`plan_denial` and `tree_bind` sources** *(corrected at the
  second review round)*: the tree binds' hosts now take the
  declared-class deep checks — the bounded special-file scan covers
  them (a provisioned subtree carrying sockets/FIFOs refuses), and
  their destinations join the masked-file shadow mapping (a dep
  source containing a masked path cannot expose it at the mount
  point). The initial review recorded tree binds as supervised-class;
  that classification predates the round-2 fix and no longer
  describes the shipped plan.
- **Residual risk**: `plan_denial`'s bounded walk tolerates symlinks
  inside dep-mount trees (they resolve inside the sandbox — a symlink
  pointing at an unbound path fails harmlessly; a symlink pointing at
  a bound ro path reads only ro content). A provisioned cache containing
  a symlink to a credential under a *bound* prefix would be readable —
  mitigation is the existing `masked_files` shadowing plus the
  installation-trust boundary (config is trusted input); noted as
  accepted within the §Out-of-scope "operator environment trusted"
  rule.
- **Residual risk**: `content_digest` of a large provisioned tree is
  bounded by the digest walk's entry/file caps; a tree past the caps
  errors (provisioning refusal), never mounts uncertified.

## Addendum — review round 2 (shadow-review follow-up commit)

A second thorough review of pinned head `a6aa43ed` produced 21
confirmed findings; the security-relevant resolutions:

- **Collision authority widened** (M04/M05/M09/M17): `tree_bind`
  sources join the special-file scan and masked-dest mapping; staged
  workspace-item inputs join the tracked tree as a collision
  authority (`check_against_staged`); dep-source paths are walked
  component-wise against `source_root` so an intermediate symlink
  cannot bind an outside-the-root host directory.
- **Environment evidence reconciled at collect** (M18): the collector
  now compares `environment.writable_paths` against the sealed task
  and `environment.dependency_mounts` against the launch-durable
  `verify-sandbox.json`; drift is `collection_invalid`, so a report
  claiming mounts that were never bound can no longer be collected.
- **Measured identity strengthened** (M11): `verification_path_digest`
  hashes file contents (bounded) and records symlink targets; the
  entry bound rose to 65,536 and overflow errors rather than
  truncating the measurement.
- **Verdict integrity** (M06/M15/M19): a declared environment with no
  per-command plan refuses instead of silently running read-only;
  `bwrap:` setup failures record `unavailable`/Inconclusive, never a
  `fail` verdict; the deadline is re-checked immediately before spawn
  so a slow prepare cannot push a launch past the bound.
- **Failure-semantics symmetry** (M08/M10): every pre-spawn failure in
  `launch_verify` is `KnownNotStarted`; the local runner's scratch-wipe
  failure is a refusal, matching the remote path.
- **Wire compatibility** (M01/M14/M20): every new member serializes
  only when non-empty — pre-#672 bodies re-serialize byte-identical
  and `deny_unknown_fields` peers never see the member.

Residual risks recorded above are unchanged: dep-mount trees still
tolerate internal symlinks (sandbox-bound resolution, installation
trust boundary); the earlier note's supervised-class claim for tree
binds is superseded by the declared-class treatment recorded in the
correction above.
