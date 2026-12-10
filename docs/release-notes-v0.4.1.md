# Release notes — taisan 0.4.1

Status: **release notes for v0.4.1.** The live-tested candidate is
`f26269cd3e20af1ee154eeb7f653d7de868ebcba` (`f26269cd`); the `v0.4.1`
tag lands on the post-merge SHA of
[PR #652](https://github.com/ttbc-dev/taisan/pull/652), which adds
only the acceptance evidence and these notes on top of the tested
candidate (documentation-only diff — evidence carries over under the
release policy's carry-forward rule). Acceptance evidence:
[`docs/evidence/v0.4.1-acceptance.md`](evidence/v0.4.1-acceptance.md);
process per the [release policy](release-policy.md) and
[the v0.4.1 tracking issue](https://github.com/ttbc-dev/taisan/issues/636).

## What this release is

v0.4.1 is a **targeted acceptance** patch release: it restores the
runtime-neutral Worker substitution promised by v0.4 (a second runtime
is now selectable through configuration behind a closed adapter
contract) and lands the remote-execution and delegated-review work
needed to operate that substitution in the intended VPS + Cloud Run
topology.

## What changed since v0.4.0

1. **Runtime-adapter responsibility split** (#635/#637) — the
   reference Worker shim's per-runtime surface (launch argv,
   environment/credential mapping, stdout-line observation, neutral
   result read) lives behind a documented `RuntimeAdapter` contract
   selected by a closed `AdapterKind` registry (`--adapter`, default
   `claude`). The Claude surface is verified byte-identical to v0.4.0.
2. **Remote execution at real scale** — chunked input delivery for
   workspaces beyond the 1 MiB inline prepare bound (#642/#648),
   capability-gated chunked collection for produced output beyond the
   737,280-byte inline bound (#650/#651), and bounded settlement of
   collected terminal failed/unavailable reports instead of parked
   reconciliation (#641/#646).
3. **Cloud Run review delegation** (#644/#647) — review-role
   invocations dispatch from the coordinator's normal endpoint through
   a review Worker shim to Cloud Run, with scoped credentials and no
   local fallback; Coding/Fix/InvariantCheck stay on the configured
   local/remote Worker.
4. **Invariant lane and verification hardening** — settlement of
   resolved non-positive check reports (#653/#654), typed mechanical
   proof binding so a bound passing verification satisfies a
   mechanical invariant item without a model re-judge (#602/#604),
   remote-verify bundle staging over the chunked transfer (#658/#662),
   declared writable output areas for verification commands (#672
   family), and sealed per-endpoint transfer limits (#670/#671).
5. **Transport fixes** — the CONNECT request-head read bound that
   killed tunnels past 10 s (#655/#656), a paused-runtime deadline
   correction (#668), and bounded exchange-teardown signalling (#666).
6. **Tooling** — `taisan --version` (#663/#669); workspace version is
   `0.4.1`.

## Compatibility and upgrade

- **No storage-schema migration**: `crates/workloop-store` is
  unchanged outside tests; a v0.4.0-era store opens under the release
  binary with `user_version` identical and all records readable
  (verified on an isolated copy of the retained production store).
- **Existing config loads unchanged**: the release binary's `check`
  preflight passes every stage (config parse → identities →
  credential refs → paths → worker runtime → isolation → store)
  against the existing production `config.toml` in the upgrade test.
- `adapter_version` in the worker declaration moves to `0.4.1`: a
  worker binding minted under 0.4.0 classifies as a bounded
  `ConfigurationRepair` on the next launch — a re-issued request,
  never a silent resume.
- Distribution is unchanged: cargo-dist → GitHub Releases + the
  owner's Homebrew tap; the same five packages and four-target matrix
  as v0.4.0.

## Verification record

| Block | Result |
| --- | --- |
| Deterministic gates (candidate `f26269cd`) | CI rust + codeql + gitleaks + release-plan all success on the candidate |
| Claude launch-surface compatibility | byte-identical to the v0.4.0 shim at every observable boundary (Track A cross-version probe) |
| Track A reference-runtime arc | issue → coding → invariant → produced PR → remote review → fix judgment → republish → fresh review → **verified outcome** |
| Track B Ship (VPS + Cloud Run topology) | submit → VPS `pi` coding → verify → publish → Cloud Run review → judgment → **`succeeded`** (w-64/e-75) |
| Track B Converge | adopt → Cloud Run review (seeded defect genuinely detected) → fix → republish → re-review (defect gone) → **`succeeded`** (w-69/e-426) |
| Remote scale | 15.5 MB chunked prepare (46 chunked ops, real repository) and 15.5 MB chunked collect (48 pull ops) recorded; 1,137 s / 119-turn remote session collected intact post-#656 |
| Independent verification | supervisor-run `npm run lint` (tsc `--strict`) + `npm test` — 3,360 tests / 0 fail — on a representative project, followed by publish (verify-51/52 → `bc553ed0` → PR) |
| Release artifacts | all 20 archives (5 packages × 4 targets) built with `.sha256` sidecars; installers and Homebrew formulas resolve the v0.4.1 matrix; smoke-tested on aarch64-darwin, x86_64-darwin (Rosetta) and x86_64-linux |
| Upgrade | existing config + retained v0.4.0-era store: `check` all-stages pass, reads accepted, no migration, no committed writes |

## Known limitations

- **Ship-path Fix leg unexercised — accepted**: the Track B Ship
  outcome settled with a dismiss-only judgment; the full
  fix → republish → re-review arc is proven on the Converge path.
  The owner approved the combined Ship + Converge acceptance basis.
- **Same-PR re-adopt wedges irreversibly** (#599, duplicate #690 —
  accepted known limitation): re-adopting a moved head on the same
  change request binds the review arm to the dead work. *Workaround*:
  open a fresh change request and adopt that instead — proven. The
  fix belongs to #599's decided re-binding contract.
- **`adopt` requires a semantic-only invariant set** (#688 — accepted
  known limitation): an installation invariant set carrying
  mechanical proof-bound items refuses adoption
  `unsupported_capability`. *Workaround*: adopt with an alternate
  `--config` declaring a semantic-only invariant set; submit-path
  mechanical binding is unaffected and proven.
- **Adopt requires in-tree invariant declarations** — semantic items
  undeclared in the repository resolve `inconclusive` and fail closed
  (correct gating; observed twice during Track B).
- **aarch64-linux-gnu artifact** is built and checksummed but not
  install-smoked (no aarch64 host available at prep time).
- **Worker-environment toolchain availability**: worker-internal
  claimed checks can exit 127 when the worker runtime env lacks the
  project toolchain (observed: npm/tsc on a long remote coding
  session). This is distinct from supervisor independent
  verification, which runs its own staged environment and passed on
  a representative project — and from the upstream flaky
  `capturePatch` test assertion (private upstream issue/PR open,
  unmerged; test-only, not a taisan defect).
- The [v0.4 release notes](release-notes-v0.4.md) record the baseline
  limitations, which still apply.

## Consistency boundary

The results above apply to candidate `f26269cd`; the tagged release
adds documentation only, so the evidence carries. Post-publish
verification results (published-artifact checksums, attestations,
install-from-release smoke) are recorded in the acceptance evidence
document and the #636 completion comment.
