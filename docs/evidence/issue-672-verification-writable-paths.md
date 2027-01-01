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

## Review round 2 — shadow-review findings and dispositions

A second thorough review against pinned head `a6aa43ed` (3 independent
runs, 41 candidates clustered to 21, each re-verified against the code)
confirmed 20 major + 1 minor findings. All were resolved in the
follow-up commit; this table records finding → resolution.

| ID | Finding | Resolution |
| --- | --- | --- |
| M01 | `CommandBody::Submit/Adopt` emitted `verification_writable_paths:[]` unconditionally — a pre-#672 replayed body no longer re-serialized byte-identical | `skip_serializing_if = "Vec::is_empty"`; byte-stability test added |
| M02 | Provisioning doc hashed working-tree bytes; the code hashes `git show` blob bytes — `core.autocrlf`/attributes would diverge | proof + docs key on `git show <commit>:<key_file>` output |
| M03 | `key_file` `git show` failure was treated as "absent key ⇒ no mounts", and a symlink `key_file` hashed the link target string | `key_file` is classified against the tracked tree: blob → `git show` (failure is a typed provisioning refusal), symlink/dir → typed refusal, absent → mount skipped |
| M04 | The bind-source special-file scan skipped `tree_binds` — a dep source containing sockets/FIFOs would bind unchecked | `tree_bind` hosts joined the deep scan as `declared` sources |
| M05 | `masked_file_dests` ignored `tree_binds` — a dep source containing a masked file would expose it at the mount destination | `tree_bind` destinations join the masked-dest mapping (`dest/<rel>`) |
| M06 | A contained spec with empty `argv_prefixes` fell back to the shared read-only prefix while the report claimed the declared environment | verifier refuses a declared writable/dep-mount environment without per-command prefixes; hygiene + declaration refuses |
| M08 | Pre-spawn failures in `launch_verify` (dep resolution, scratch reset, plan assembly) returned `Unknown` and held the slot to the deadline | all six pre-spawn sites return `KnownNotStarted` (typed codes: `unavailable`/`input_invalid`/`limit_exceeded`) |
| M09 | The tracked tree was the only collision authority — staged workspace-item overlay inputs under a declared dest were silently shadowed | `build_verify_workspace` returns staged relpaths; `check_against_staged` applies the same rules → `input_invalid` refusal |
| M10 | The local runner ignored a scratch-wipe failure and re-bound a possibly stale directory | wipe failure is now a refusal (symlink → `remove_file`, dir → `remove_dir_all`); remote wipe gained matching symlink handling |
| M11 | `verification_path_digest` was a name/kind/size/mtime manifest — no content hash, symlinks unrecorded | per-file content digests (capped), hashed symlink targets, special-file records; entry bound raised to 65,536 with overflow = error |
| M12 | proof.sh read `r.get("commands")` (real member is `results`) and printed without asserting — the FAIL/PASS table was not re-verifiable | proof.sh asserts each expected outcome against `results` |
| M13 | The dep-mount-onto-tracked test never provisioned the `dist` subtree, so "absent" preempted the collision check | test provisions the keyed subtree so the collision rule is the exercised refusal |
| M14 | fixture-selector emitted `verification_writable_paths:[]` unconditionally — `deny_unknown_fields` old coordinators could not read the response | member emitted only when non-empty |
| M15 | A `bwrap:` initialization failure (command never ran) recorded `fail` | `bwrap_setup_failure` helper: verify_run records `unavailable`, local handoff records operational/Inconclusive — never a verdict |
| M16 | The dep-onto-tracked probe lacked the provisioned `src` subtree; launch/collect evidence thin | probe provisions `src` so the tracked-dest collision path is exercised; per-command `rev-parse HEAD` added |
| M17 | Dep-source resolution never checked intermediate components — a symlinked `<sha>` dir could bind outside `source_root` | resolved source walked component-by-component via `symlink_metadata` from `source_root` |
| M18 | Collector never reconciled the reported environment against the sealed task + launch-resolved mounts | `gather_collection` compares `writable_paths` vs the sealed task and `dependency_mounts` vs the durable `verify-sandbox.json`; drift ⇒ `collection_invalid` (contract test added) |
| M19 | Deadline was checked once at `launch_verify` entry — a slow prepare could spawn past the bound | re-checked immediately before spawn → `KnownNotStarted limit_exceeded` |
| M20 | `IntakeSelectorBinding`/`request_context_json` emitted the member unconditionally — digest churn vs old intake bodies | conditional emit matching the proposal_key convention |
| M21 | Fixture referenced `process` without `@types/node` — `npm run lint` could not reproduce the recorded PASS | fixture rewritten to avoid ambient types |

The stale `/tmp` test-dir buildup that produced spurious "no space"
failures mid-round was environmental — 29 Gi reclaimed; the suite is
green again.

## Review round 3 — independent local review findings and dispositions

A third review against pinned head `34c28c73` (thorough, 3 independent
runs, 39 raw → 19 integrated, each re-verified) confirmed 16 real + 2
partial + 1 not_real findings: 0 critical, 1 major (M01), 9 minor, 8
nit. Dispositions under the bounded fix batch; execution evidence for
the behavioral rows lands in the Stage B record below.

| ID | Severity | Finding | Disposition |
| --- | --- | --- | --- |
| M01 | major | proof.sh refusal battery demanded `src/x` refuse while `check_against_tree` accepts an untracked path under a tracked dir — the bundled script contradicted the documented design | Fixed: `src/x` removed from the battery; `src/gen` added as a positive case that must resolve *and* accept writes into per-command scratch. The implementation contract is unchanged |
| M02 | minor | 4 normative docs lacked the new members | Fixed: `selector-protocol.md` (+schema json), `installation-config.md`, `executor-transport-contract.md`, `remote-executor-endpoint.md` updated — new fields, `verify_writable_paths` capability, env-report members, config examples |
| M03 | minor | `git ls-tree`/`git show` output read unbounded | Fixed: both reads run through `bounded::exchange` in sealed env — ls-tree 16 MiB, key_file 8 MiB; overflow is a typed refusal, the child is killable |
| M04 | minor | `check_against_staged` misclassified staged directories as files → over-refusal | Fixed: `StagedInputs{files,dirs}` — dirs feed the tree's dir set so a mount may descend beneath a staged container, never over a staged file |
| M05 | nit | Security-review record + `MountPlan::tree_binds` doc described a pre-fix scan shape | Fixed: field doc records the declared-class treatment (bounded special-file scan + masked-dest mapping); review addendum updated (65,536 figure) |
| M06 | minor | Remote `.git` read-only vs local gitdir read-write asymmetry | Accepted: the local gitdir rw bind is pre-existing design for index refresh inside the throwaway verify worktree; it cannot reach other artifacts' refs/objects. No behavioral or safety delta vs base |
| M07 | minor | Endpoint `source_root` load-time validation was `is_absolute()` only | Fixed: endpoint config refuses a symlinked `source_root` at load, matching the installation-side twin; per-launch `symlink_metadata` walk stays as defense in depth |
| M08 | minor | `contained` + no sandbox spec refused only when a declaration existed | Fixed: a contained run with no spec refuses (exit 2) regardless of writable paths — evidence never echoes `contained` for containment that was never applied |
| M09 | nit | Dep-mount staged-collision reported under `verification.writable_paths:` | Fixed: each declaration class checks under its own member name (`verification.writable_paths:` / `verification.dependency_mounts:`) |
| M10 | partial | No contained `launch_verify` execution coverage (contract tests all hygiene) | Addressed by Stage B: real Linux/bwrap probes exercise the contained endpoint launch path |
| M11 | minor | `environment.dependency_mounts` enters evidence unnegotiated — pre-#672 coordinator + mount-configured endpoint refuses every collection (fail-closed availability cliff) | Documented: upgrade order (coordinator → endpoint binary → mounts config + provisioning) recorded in `remote-executor-endpoint.md`; pairing is safe-but-degraded by design, no new negotiation machinery added |
| M12 | partial | A capability-miss refusal stood down as a terminal `deterministic_refusal`, burning `MAX_VERIFY_ATTEMPTS` | Fixed: the capability gate moved into `attempt_material` — a capability-miss stands down without consuming an attempt and re-drives when the endpoint gains it (driver test added) |
| M13 | nit | `mint_verify_spec` stale-wipe lacked the symlink branch | Fixed: parity with both runners (`symlink_metadata` → `remove_file`/`remove_dir_all`) |
| M14 | nit | CI pending at review time | Confirmed at push; see Stage D record |
| M15 | nit | Informational — residual-risk record consistent with the review doc | No action; the dep-tree symlink caveat stays an accepted risk |
| M16 | nit | Bare-file branch hashed only the first 1 MiB — no size/mtime binding | Fixed: file digest binds `len + mtime` over the capped content (`verification-path-file-v2`) |
| M17 | — | Not real (hygiene + dep-mount unreachable) | Closed as not_real, judgement kept |
| M18 | nit | `--dep` parser's double `split_once('=')` broke grammar-legal `=` in fields | Fixed: `--dep` takes three positional values |
| M19 | nit | Refusal battery wrote stderr to `/tmp/mint-err` outside `$P` | Fixed: under `$P` with the rest of the proof workspace |

## Stage B — real Linux/bwrap execution record (post-merge head)

Executed on the production VPS (`taisan-vps`, real `bwrap`) against the
merged head `a02b4573c8613cc301937c4083ec2af4ecc80dd8` (PR #675 head
`2dc0eec9` + merge), plus proof.sh fix `b3c218bb`. Earlier rows in
"Real Linux/bwrap proof" above record the pre-merge head
`34c28c73`-line runs; everything below is the post-review-round-3
code.

### B1 — bundled proof.sh

| Item | Result |
| --- | --- |
| Binaries | `taisan-verifier` + `mint_verify_spec` built on VPS from `2dc0eec9`; script from `b3c218bb` |
| Command | `docs/evidence/issue-672/proof.sh` end-to-end under real bwrap |
| Result | **PROOF PASS** — all 7 phases: PASS-after, per-command output separation, tracked-source and dep-cache write refusals, `src/gen` write+isolation positive case, declaration refusals, real tsc error → `fail`, hygiene refusal |
| Fixes needed | two script-level: mounted `tsc` invoked via `node_modules/.bin/tsc` (not ambient PATH); the hygiene run's `--out` dir created beforehand (verifier refuses to create it). Both in `b3c218bb` |

### B2 — real-runner paths (example-bypassed coverage)

Three contract tests drive the real code paths the example binary
never reaches. All PASS on the VPS under real bwrap/AF_UNIX:

| Test | Path exercised | Result |
| --- | --- | --- |
| `workloop-executor/tests/contract.rs::a_real_contained_verify_launch_refuses_a_writable_path_covering_a_staged_file` | real `launch_verify` over the endpoint service: a writable path covering a staged file refuses `input_invalid`; an unused path under a staged dir is accepted | PASS (3.9 s) |
| `workloop-exec/tests/handoff_contract.rs::contained_verification_runs_declared_mounts_under_the_real_bwrap` | local coordinator-side contained verify: declared writable path + provisioned dep mount under real bwrap; success evidence collected | PASS (3.0 s) |
| `workloop-cli/tests/executor_interchange.rs::remote_contained_verification_runs_declared_mounts_over_the_real_endpoint` | full remote path over a real unix socket: endpoint `launch_verify` → verifier execution → coordinator collect → acknowledged; writable+dep-mount environment recorded | PASS (4.6 s) |

The interchange test initially recorded no pass evidence: the seeded
Done invocation lacked an `executor_bindings` row, so the drive's
remote-bound gate skipped minting — fixed by seeding the request via
`insert_request(..., Some(ep.bound()))` plus an `ExecutorBinding`
record (same seeding pattern as `remote_reconcile_faults.rs`).

### B3 — production lane (w-55, issue #521, real coding-worker)

Deployment: coordinator + endpoint + verifier binaries at
`/opt/taisan/current → v0.4.1-a02b4573` — `taisan` sha256
`7521d56d…`, `taisan-executor` `eb14ae84…`, `taisan-verifier`
`ccf453a1…`; executor incarnation `inc-3a00f3a3`; dep mount
`node_modules` provisioned at
`/opt/taisan/verify-deps/f249a153…/node_modules` keyed by
`sha256("verify-dep-key", package-lock.json)` per the documented
recipe.

| Leg | Result |
| --- | --- |
| inv-94 (coding, first attempt) | immediate `worker_report_failure(invalid_request)` — the deployed managed-run adapter (`coding-worker` @ `42ab315`) refused `required_capabilities.verification_writable_paths` as an unknown member: the M11 mixed-version cliff observed live. Repaired with a minimal grammar patch on the worker (`/home/taisan/src/coding-worker`, local commit `15ebf3a0`, 20/20 tests green) and redeployed to `/usr/local/coding-worker/dist`; **upstream coding-worker needs the same grammar update** |
| inv-95 (coding) | real worker run, produced commit `da94550b`, report `negative/checks_failed`, handoff acknowledged, `claimed_head_check agrees:true` |
| verify/inv-95 (remote) | `status: complete`; environment records `writable_paths:["dist"]`, `dependency_mounts:[{tree_path:"node_modules", key_sha256:"f249a153…", content_digest:"99b8cf97…"}]`, `enforcement:"contained"`. Live `verify-sandbox.json` argv showed per-command `--bind …/verify-scratch-N/tree/dist /workspace/dist` (isolated writable scratch per command) + `--ro-bind …/f249a153…/node_modules /workspace/node_modules` (dep read-only). `npm run lint` pass (59 s, real strict tsc), `npm test` fail — 3342 pass / 6 fail (711 s). Collected → `acknowledged` → `paused_judgment` (designed invariant gate) |
| inv-96 (fix round 1) | produced `40ca460b` → verify/inv-96: lint pass (52 s), npm test fail 6→1 (675 s) → `paused_judgment` |
| inv-97 (fix round 2) | produced `b14fc0cf` → verify/inv-97: lint pass (48 s), npm test fail — still the same single failure (567 s) → `paused_judgment`; **run stopped per the same-failure bound** |
| Residual failure | `capturePatch with baseRef fails closed when the remote stalls past the bound` — reproduced deterministically on the **base tree without the produced diff** under this host's network shape (`git ls-files` killed by the shared abort signal when `10.255.255.1` stalls instead of refusing): a pre-existing coding-worker defect, environment-sensitive, not caused by any produced commit and not a taisan/containment defect |
| w-55 disposition | `paused_judgment` at e-66 v4 — held for operator judgment; run driver stopped; recoverable via `resume`/`cancel` |

Negative-path confirmation: genuine test failures were recorded as
`fail` (never `unavailable`/Inconclusive), collections were accepted
over the real endpoint channel, and the lane gated at
`paused_judgment` — evidence of the designed gate, not a silent pass.

## Stage D — CI on final head

| Head | Result |
| --- | --- |
| merge `a02b4573` on main | `analyze (actions)` + `analyze (rust)` (CodeQL), `checks` (Rust fmt/build/test/clippy), `gitleaks` — all success |
| `b3c218bb` + this doc/tests commit | see the follow-up PR's checks |
