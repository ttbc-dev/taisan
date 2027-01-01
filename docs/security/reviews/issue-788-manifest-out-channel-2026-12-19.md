# Per-change security review — issue #788 (remote manifest rides the collection channel)

- **Reviewed head**: the `issue-788-agent` branch tip at review time —
  `4c03c1d11df4` plus the committed-tree slot classification and the
  contract-worker custody port this record's round-4 dispositions
  describe; this record file itself is the only content not covered
  by the pin.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus four shadow-review rounds
  (verdicts `b1683f4aa054`, `7765416865f6`, `e3674c34b354`,
  `18a278fb2a86`) and an independent pi manifest-conformance review —
  every finding's disposition is recorded below.
- **Scope**: `crates/taisan-worker-claude/src/main.rs`,
  `crates/workloop-fixture-worker/src/main.rs`,
  `crates/workloop-contract-worker/src/main.rs`,
  `crates/workloop-exec/src/{remote_collect,remote_custody,remote_driver}.rs`,
  `crates/workloop-executor/src/runner.rs`,
  `crates/workloop-exec/tests/{remote_producing_driver,remote_transfer_contract}.rs`,
  `crates/taisan-worker-claude/tests/wire_contract.rs`,
  `crates/workloop-cli/tests/executor_interchange.rs`, and the
  normative text in `docs/executor-transport-contract.md`,
  `docs/worker-protocol.md`, `docs/handoff-manifest-custody.md`,
  `docs/retention-policy.md`.
- **Required tier**: `review-policy.md` "Review required" — the diff
  adds a new `out/` whitelist member (`artifact.json`), touches
  `runner.rs`, and edits normative contract text.

## Invariants checked at the settling code

- **A produced manifest is never committed again — and the pre-run
  HEAD tree decides the slot's class.** The produced sweep
  (`finish_remote_produced`, mirrored by the fixture and contract
  workers) drops the slot from the index whenever it carries no
  entry in the pre-run HEAD tree — captured before the runtime ran —
  or its pre-run regular-file entry is manifest-shaped
  (`format_version: taisan.worker.artifact/1`, read via
  `git cat-file` under the same 8192-byte bound, size-checked before
  the read, on a `ls-tree`-verified regular-file blob). A slot that
  started as anything else — non-manifest content or a non-file
  entry — is repository
  content and stays — the runtime-writable workspace file, the
  index, and post-run HEAD never classify the slot, so an untrusted
  runtime cannot launder tracked content into the debris class by
  staging or committing an overwrite: an overwrite rides the
  delta as its own `M` for the `Unfulfillable` collision verdict,
  and an honest `git rm` rides it as `D` real work
  (`wire_contract.rs` slot-shape and laundering tests).
- **Evidence read-back stays on the whitelist path.**
  `out/artifact.json` joins the remote out-member whitelist in both
  `runner.rs` and `remote_custody.rs`; the member body binds the
  `artifact.json` descriptor's `bytes`/`claimed_sha256`, and the
  coordinator re-verifies the descriptor against the member bytes,
  never the claim (`remote_collect.rs` `validate_produced`).
- **No new untrusted-surface reads or writes.** The slot-class probe
  checks the committed entry's `ls-tree` mode (regular-file blobs
  only), then reads the blob through `git cat-file -s` then
  `cat-file blob` under the 8192-byte bound — a committed blob is
  never buffered past the probe bound — and the member write (plus
  the workspace manifest write) goes through `write_no_follow`
  (unlink + exclusive create), so a planted symlink at
  `out/artifact.json` or the slot is replaced, never followed. These
  mirror the reference shim's primitives
  (`taisan-worker-claude/src/main.rs`).
- **Custody violation detection is member-aware.** When the
  collection carries the `artifact` member, a produced tree holding
  any entry at the reserved slot records `Unfulfillable`: a
  manifest-shaped blob (Bound or Foreign) is the custody violation,
  and any other entry — opaque blob, symlink, or non-blob type — is
  tracked repository content colliding with the slot. The member's
  own bound bytes can never excuse a produced entry (`remote_collect.rs`,
  `entry_type_at`).
- **nothing_produced covers the sweep's own delta.** A produced
  delta of nothing but `D artifact.json` against a manifest-shaped
  branch-start blob (Bound or Foreign) is the sweep's mechanical
  supersede — `nothing_produced`, member or not. A `D` against
  opaque/absent/unreadable base content, a typechange, or any other
  path remains real work; an unreadable diff or blob fails closed to
  "not a no-op" (`produced_is_manifest_only_delta`).

## Findings and dispositions (independent review rounds)

- **Verdict `b1683f4aa054` — manifest-only delta beside the member
  classified `nothing_produced` instead of `Unfulfillable`**
  (`remote_collect.rs`). **Resolved** —
  `produced_is_manifest_only_delta` takes `member_present` so the
  member-carrying manifest-only delta reaches the per-artifact check,
  `23833674`.
- **Verdict `b1683f4aa054` — fixture `manifest_shaped` buffered the
  whole workspace slot before its bound** (`workloop-fixture-worker`).
  **Resolved** — the probe reads through `read_bounded(path, 8192)`,
  `23833674`.
- **Verdict `b1683f4aa054` — fixture member write followed a planted
  symlink** (`workloop-fixture-worker`). **Resolved** — the
  `out/artifact.json` write goes through `write_no_follow`,
  `23833674`.
- **Verdict `b1683f4aa054` — normative paragraphs omitted the new
  member** (`executor-transport-contract.md`,
  `handoff-manifest-custody.md`). **Resolved** — collection-digest
  coverage and verifier-behavior text name the member, `23833674`.
- **Verdict `7765416865f6` — the sweep's mechanical `D
  artifact.json` on a manifest-shaped legacy base classified as real
  work, so a no-op Fix recorded `Present`/`Missing` instead of
  `nothing_produced`** (`remote_collect.rs`). **Resolved** — the
  manifest-only scan admits `D` on a manifest-shaped base blob
  (Bound or Foreign) under either member presence; opaque base
  content stays real work, pinned by three driver tests, in the
  commit carrying this record.
- **Verdict `7765416865f6` — no `docs/security/reviews/` record for
  the mandatory-tier change**. **Resolved** — this file is the
  record.
- **Verdict `e3674c34b354` — a produced slot entry that is not
  manifest-shaped fell through to member evidence and could record
  `Present`** (`remote_collect.rs`). **Resolved** — the member-aware
  check now keys on entry presence (`entry_type_at`), refusing
  `Unfulfillable` for opaque blobs, symlink blobs, and non-blob
  entries alike; two driver tests pin the opaque-blob and
  directory cases, in the commit carrying this record.
- **Verdict `e3674c34b354` — the fixture worker overwrote a tracked
  non-manifest slot under the remote marker, letting the strip gate
  stage a `D` of repository content** (`workloop-fixture-worker`).
  **Resolved** — the remote manifest write honors the reference
  shim's `artifact_json_tracked && !tracked_manifest_debris` gate via
  `tracked_non_manifest`; a unit test pins tracked-content refusal,
  debris supersede, and the untracked path, in the commit carrying
  this record.
- **Verdict `e3674c34b354` — `docs/retention-policy.md` omitted
  `artifact.json` from the remote out-directory unit**. **Resolved**
  — the enumeration names both `handoff.json` and `artifact.json`, in
  the commit carrying this record.
- **Verdict `18a278fb2a86` — the tracked-slot gate probed the
  runtime-writable workspace file, letting an untrusted runtime
  launder tracked repository content into the debris class**
  (`workloop-fixture-worker`; the reference shim shared the defect).
  **Resolved** — the write gate and the strip gate now classify the
  slot by the committed HEAD blob (`git cat-file` on
  `HEAD:artifact.json`, bound-checked before the read): a runtime
  overwrite of tracked non-manifest content keeps the produced slot
  entry for the `Unfulfillable` verdict, and an honest `git rm`
  stays `D` real work. Pinned by fixture unit tests, a
  `wire_contract.rs` laundering test, and a driver test rewritten to
  the honest git-rm shape, in the commit carrying this record.
- **Verdict `18a278fb2a86`, residual — post-run HEAD is still
  runtime-movable: a runtime that *commits* its manifest-shaped
  overwrite over tracked content turns the slot's HEAD entry into
  debris, so a gate that re-reads HEAD rewrites the slot and the
  sweep launders the overwrite into a silent `D` of tracked content
  with the member-carried manifest resolving `Present`**
  (`taisan-worker-claude`, `workloop-fixture-worker`,
  `workloop-contract-worker`). **Resolved** — all three workers
  classify the slot once from the HEAD tree *before* the runtime
  runs and thread that classification through the write and strip
  gates: the workspace file, the index, and post-run HEAD are all
  runtime-controlled, and only the pre-run tree is the repository's
  own word. A wire-contract regression
  (`a_committed_runtime_overwrite_never_strips_tracked_content`)
  pins the committed-overwrite attack (`M artifact.json`, never
  `D`), and the fixture unit test pins the classification split, in
  the commit carrying this record.
- **Verdict `18a278fb2a86` — `workloop-contract-worker` was never
  updated for #788: under `TAISAN_REMOTE_INVOCATION` it still
  force-added `artifact.json` into the produced commit and its
  `write_remote_handoff` never emitted `out/artifact.json`**
  (`workloop-contract-worker`). **Resolved** — the remote path now
  runs the same strip gate (drop a staged slot untracked at HEAD or
  committed manifest-shaped), gates the manifest write on committed
  non-manifest content, and emits the `out/artifact.json` member via
  `write_no_follow` beside the descriptor, in the commit carrying
  this record.
- **Pi manifest-conformance review — `head_manifest_shaped`
  classified a committed symlink as debris when its link-target text
  parsed as manifest JSON** (all three workers). Git stores a
  symlink as a blob whose body is the target path, so `cat-file
  blob` on `HEAD:artifact.json` could return manifest-shaped bytes
  for a symlink entry — the strip gate's mechanical `D` would then
  delete tracked repository content. **Resolved** — the probe now
  requires the committed tree entry to be a regular-file blob
  (`git ls-tree HEAD` mode `100644`/`100755`, path compared
  verbatim) before the bound and format checks; a fixture unit test
  commits a manifest-target symlink and pins the refusal, in the
  commit carrying this record.
- **Pi manifest-conformance review — `workloop-contract-worker`
  honors `--file` in `write_bound_manifest` but the strip gate and
  `write_remote_handoff` hardcode `artifact.json`**
  (`workloop-contract-worker`; the fixture worker's `args.file`
  shares the divergence). Under remote custody the reserved slot is
  `artifact.json` on the collection side — a non-default declared
  file would write orchestrator evidence to a path the produced
  sweep never strips and the descriptor never binds. **Resolved** —
  both workers refuse a non-default `--file` under
  `TAISAN_REMOTE_INVOCATION` before any write, in the commit
  carrying this record.
- **Pi manifest-conformance review round 5 — `cat-file -e`
  object-resolution misreports an unfetched gitlink as absent, so
  the strip gate could mechanically delete a committed submodule
  entry** (all three workers' `head_tracks`/`artifact_json_at_head`
  and the driver harness). **Resolved** — "at HEAD" is now a
  tree-entry question: `git ls-tree HEAD -- <name>` answers
  presence and mode for every entry type, so a gitlink whose
  recorded commit is unfetched is repository content that stays; a
  wire test pins the `160000` entry surviving the produced commit.
- **Pi review round 5 — the `--file` refusal's scope diverged
  between the fixture (whole run flow) and the contract worker
  (producing path only), and `./artifact.json` spellings were
  refused despite naming the same path.** **Resolved** — the
  fixture's refusal moved into the producing branch and both workers
  validate the normalized declared path before any workspace write
  (a `./` spelling names the same slot), in the commit carrying this
  record.
- **Shadow verdict `9dd585d104e4` — the pre-run slot classification
  compared git's normalized tree path against the raw `--file`
  spelling, and an uncontained local launch could classify a tracked
  manifest-shaped blob as superseded debris; the round-5 notes also
  overstated fixture `--file` normalization and pre-write refusal.**
  **Resolved** — both workers normalize `.` components before the
  tree-path comparison, gate the debris class on
  `TAISAN_REMOTE_INVOCATION`, and refuse a non-default producing
  `--file` under remote custody before writing `produced.txt`; the
  fixture's local manifest write honors the pre-run content gate so
  both bound Workers keep identical local signatures. Pinned by the
  contract-worker regression, fixture unit tests, and the shared
  role-table interchange suite, in the commit carrying this record.
- **Pi review round 5 — no shim-side regression pin for the
  manifest-target symlink scenario.** **Resolved** —
  `a_manifest_target_symlinked_slot_is_never_debris` seeds the
  committed `120000` entry whose target text parses as
  `taisan.worker.artifact/1` and pins the produced tree keeping it,
  in the commit carrying this record.

## Accepted residues

- A new shim against an old coordinator that ignores the unknown
  `artifact` member records `Missing` for the slot — a
  deployment-order caveat, documented in the PR as out of scope.
- A managed repository that tracks `artifact.json` as real content
  keeps that file and its `Unfulfillable` collision verdict
  unchanged — repository content is never rewritten.
- `docs/evidence/v0.4-acceptance.md` r6b-D1 / issue #617: manifest
  delete/regenerate-only review findings remain `dismiss`-class at
  judgment — this change narrows `nothing_produced` to cover the
  sweep's mechanical slot-drop, it does not make manifest-only fix
  requests producible.
