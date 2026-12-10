# Release notes — taisan 0.4.1 (DRAFT)

Status: **draft — no tag, no publication.** The release candidate is
`f26269cd3e20af1ee154eeb7f653d7de868ebcba` (`f26269cd`), which is
`origin/main` HEAD and the revision exercised by the Track B live
acceptance ([PR #652](https://github.com/ttbc-dev/taisan/pull/652),
[evidence](https://github.com/ttbc-dev/taisan/blob/issue-636-phase4-acceptance/docs/evidence/v0.4.1-acceptance.md)).
Final acceptance follows the [release policy](release-policy.md) and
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
| Remote scale | 15.5 MB chunked prepare (40 transfer ops) and 15.5 MB chunked collect (48 pull ops) recorded; 1,137 s / 119-turn remote session collected intact post-#656 |
| Release artifacts | all 20 archives (5 packages × 4 targets) built with `.sha256` sidecars; installers and Homebrew formulas resolve the v0.4.1 matrix; smoke-tested on aarch64-darwin, x86_64-darwin (Rosetta) and x86_64-linux |
| Upgrade | existing config + retained v0.4.0-era store: `check` all-stages pass, reads accepted, no migration, no committed writes |

## Known limitations

- **Ship-path Fix leg unexercised**: the Track B Ship outcome settled
  with a dismiss-only judgment; the full fix → republish → re-review
  arc is proven on the Converge path. Combined acceptance is an owner
  disposition.
- **Same-PR re-adopt wedges irreversibly** (#599, duplicate #690):
  re-adopting a moved head on the same change request binds the
  review arm to the dead work; adopting a *fresh* change request works
  (proven). Treated as a release-known limitation pending #599's
  decided re-binding contract.
- **`adopt` requires a semantic-only invariant set** (#688): an
  installation invariant set carrying mechanical proof-bound items
  refuses adoption `unsupported_capability`; submit-path mechanical
  binding is unaffected and proven.
- **Adopt requires in-tree invariant declarations** — semantic items
  undeclared in the repository resolve `inconclusive` and fail closed
  (correct gating; observed twice during Track B).
- **aarch64-linux-gnu artifact** is built and checksummed but not
  install-smoked (no aarch64 host available at prep time).
- **Upstream managed-worker items pending**: coding-worker #530 /
  PR #531 (flaky check-name assertion, E-6) is open and unmerged — the
  deployed worker still carries it; the inv-77 exit-127 incident was
  missing `npm`/`tsc` in the worker environment — a toolchain
  availability concern (#658 scope), not a taisan defect.
- The [v0.4 release notes](release-notes-v0.4.md) record the baseline
  limitations, which still apply.

## Consistency boundary

The results above apply to candidate `f26269cd`. Tagging, GitHub
Release creation, Homebrew tap publication, post-publish attestation
verification and production deployment all remain owner-gated
pre-release steps.
