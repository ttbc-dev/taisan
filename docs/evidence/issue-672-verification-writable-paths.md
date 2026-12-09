# #672 — verification_writable_paths design, decision table, and verification evidence

Owner-approved design candidate A (`verification_writable_paths`) for the
v0.4.1 release blocker: the verify sandbox mounted the produced workspace
read-only with no writable output area, so any verify argv needing build
outputs (`npm run lint`/`npm test` on a TypeScript project) structurally
failed (`tsc: not found`, exit 127). Observed live on w-54 / inv-93
(`verify/inv-93/artifact.json`), root-caused to
`workloop-executor/src/runner.rs::verify_command_plan` hardcoding the
workspace bind read-only, and the matching local-runner gap in
`workloop-exec/src/handoff.rs::run_verification_contained`.

## Implemented contract

- `verification_writable_paths`: optional finite list of normalized
  relative in-tree paths on the approved spec. Absent ⇒ the recorded
  read-only behavior is unchanged (byte-identical wire bodies).
- Each declared path becomes a **supervisor-created fresh directory**
  bound read-write over that workspace-relative mount point, **per
  command** — argv slot i never sees slot j's outputs.
- The workspace stays read-only; tracked inputs cannot be written,
  shadowed, or shadow-mounted at runtime.
- Installation-owned dependency mounts: endpoint/coordinator config
  declares `{tree_path, key_file, source_root}` rules; the runner keys
  the provisioned subtree by `sha256(workspace[key_file])` and binds it
  read-only at `workspace/<tree_path>`. The rule grammar is generic; no
  Node/package-manager logic enters core.
- Old executors fail closed: the environment member rides the closed
  `verify-task/1` member set (parse refusal), and the new
  `verify_writable_paths` capability is required at launch-config
  negotiation and checked at coordinator mint.

## Binding chain (Spec → Request → Task → Environment → Evidence)

| Layer | Member | Binding |
| --- | --- | --- |
| Spec | `SpecPayload.verification_writable_paths` (Option) | `spec-v1` digest over canonical payload; stamped at admission |
| Command | `CommandBody::Submit/Adopt.verification_writable_paths` (default []) | command envelope digest |
| Request | `RequiredCapabilities.verification_writable_paths` (default, skip-if-empty) | request `request_digest` over canonical body |
| Seed | `HandoffSeed.verification_writable_paths` | derived from the durable request (v2) or spec (v1) |
| Verify task | `VerifyTaskEnvironment.writable_paths` (default, skip-if-empty) | `taisan.executor.verify-task.v1` digest |
| Environment report | `VerifyEnvironmentReport.writable_paths` + `dependency_mounts[]` | `verify_environment_digest`; collect-time equality check vs task |
| Local evidence | `VerificationResult.environment_digest` | boundary identity JSON gains `writable_paths` + applied `dependency_mounts` |

## Decision table — declared-path validation

Authority: the produced commit's `git ls-tree -r -t` (tracked files,
tracked dirs, mode-120000 symlinks), not filesystem existence alone.
Grammar is checked at admission (spec) and again at task parse/plan;
tree checks run only at verify-plan time against the exact commit.

| Case | Rule | Outcome |
| --- | --- | --- |
| absolute path | grammar | refuse at validation |
| empty, `.`, `..`, `a//b`, `a/./b`, `a/../b`, trailing `/` | grammar | refuse |
| `.git` or any component `.git` | grammar | refuse |
| NUL, >512 bytes, >8 declared paths | grammar/bounds | refuse |
| duplicate or nested declared paths | set check | refuse |
| path == tracked file/dir/symlink | git tree | refuse (shadow of tracked input) |
| path is a proper ancestor of a tracked path | git tree | refuse (mount would shadow tracked content) |
| a proper ancestor of path is a tracked file | git tree | refuse |
| any path component resolves through a tracked symlink | git tree | refuse |
| writable dest vs dependency dest: equal or nested either way | set check | refuse |
| dep dest vs tracked path (same rules as writable) | git tree | refuse |
| dep `key_file` absent from workspace | resolution | mount skipped (nothing declared for this artifact) |
| dep `key_file` present but `source_root/<sha>/<tree_path>` missing | resolution | typed refusal — provisioning failure, non-verdict |
| hygiene/uncontained launch + declared writable paths | gate | refuse `capability_missing` — safety contract unenforceable |
| old executor + task carrying `writable_paths` | wire | parse refusal (closed member set) + `capability_missing` at prepare |

## Decision table — failure semantics

| Event | Recorded class |
| --- | --- |
| invalid declaration (grammar/tree collision) | typed refusal → `unavailable`/Inconclusive marker, never a verdict |
| dependency provisioning failure | typed refusal → `unavailable` |
| mount setup failure | `unavailable` |
| genuine nonzero verify command exit | `fail` (unchanged) |
| timeout/signal | `inconclusive` (unchanged) |
| scratch reuse before stop proof | impossible — fresh per-command dirs under the run's scratch root, removed only at acknowledged cleanup |

## Design notes

- Remote runner keeps one workspace per verify request, now provably
  safe: commands cannot mutate it (read-only bind), and every writable
  area is per-command-fresh. This satisfies the per-command
  independence contract without per-command checkouts.
- The mount-plan extension (`MountPlan::tree_binds`) is shared
  machinery in `workloop-exec`; both runners render through it so a
  declaration cannot resolve to different permissions locally vs
  remotely.
- `taisan.verify-sandbox/1` gains an optional `argv_prefixes` member
  (per-command prefixes, emitted only when tree binds exist); the
  shared `argv_prefix` always renders the tree-bind-free read-only
  plan, so a pre-#672 reader falls back to the same read-only
  environment it always ran — permissions can never widen on a
  mixed-version pair. A spec whose `argv_prefixes` does not cover the
  whole command set refuses at the verifier, and a
  `writable_paths`-declaring task under a hygiene runner records
  `refused` rather than a degraded run.
- Dep-mount sources live outside the workspace (`source_root` config);
  spec/argv can never name a host path.

## Real Linux/bwrap proof — FAIL-before / PASS-after (taisan-vps)

Host: `taisan-vps` (bubblewrap 0.9.0, node v24.12.0, npm 11.6.2).
Trees: `~/i672/old` = base `8b59bd05` (pre-#672), `~/i672/new` = this
branch. Both built `taisan-verifier`; the new tree also builds
`crates/workloop-executor/examples/mint_verify_spec` — an evidence tool
that mints `taisan.verify-sandbox/1` through the same code the launch
path uses (`verify_mounts::{check_writable_paths,
resolve_dependency_mounts, materialize_mountpoints}`,
`Runner::verify_command_plan`, `containment::{plan_denial,
bwrap_args}`), so the run exercises the real mount-plan shape rather
than a hand-written approximation.

Fixture: TypeScript package (`typescript@5.6.3`), `lint = tsc --noEmit`,
`test = tsc && node dist/run.js`; produced commit
`3c1ac895…` / `f2f06837…` (tracked: package.json, package-lock.json,
tsconfig.json, src/; untracked: node_modules, dist). Dependency cache
provisioned at `prov/<sha256("verify-dep-key:"+lockfile)>/node_modules`.

| Probe | Result |
| --- | --- |
| **FAIL-before**: pre-#672 verifier + legacy spec (argv_prefix only) + produced commit | both commands `fail exit 127` — `sh: 1: tsc: not found` — exact w-54/inv-93 reproduction |
| **PASS-after**: patched verifier, `writable_paths:["dist"]`, dep mount `node_modules` | `npm run lint` pass 0; `npm test` pass 0 (`verify-ok`); `dist/` outputs landed in cmd-1's own host-side scratch |
| Per-command independence | cmd0 wrote `dist/leak` → landed in `verify-scratch-0`; cmd1 `test ! -e dist/leak` passed — sibling outputs invisible |
| Tracked source write (`echo >> src/index.ts`) | EROFS — `Read-only file system`, host tree clean |
| Dependency cache write (`> node_modules/evil.js`) | EROFS — `Read-only file system`, prov dir clean |
| Evidence forgery (`> /taisan/out/verification.json`) | landed only in the command's own scratch `verify-env/cmd-0/`; real evidence file supervisor-authored |
| Host path read (`cat /etc/shadow`) | not present inside the sandbox (outside every bind) |
| Refusals: `src` (tracked dir), `dist/..`, `/abs`, `.git`, `dist/.`, `dist//x` | all refused at declaration resolution — before any command |
| Dep mount onto tracked `src` / `package.json` | refused: "collides with a tracked input" |
| Unprovisioned dep key | typed refusal (provisioning failure, non-verdict) |
| Genuine negative (`TS2322` in produced commit) | `fail exit 2` with the real compiler diagnostic under the correct environment |
| Hygiene + declared writable paths | `refused` — `verification.writable_paths_uncontained` |
| Writable path under a tracked dir (`src/x`, untracked) | accepted — shadows nothing, contract-conformant |

Log: `taisan-vps:~/i672/proof-run.log`; refutation driver:
`docs/evidence/issue-672/proof.sh` (mirrored verbatim from the run).
