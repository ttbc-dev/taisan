# Per-change security review — issue #788 (remote manifest rides the collection channel)

- **Reviewed head**: the `issue-788-agent` branch tip at review time —
  `49163a97da52dad76499e1a0c91513a7c715a98a` plus the slot-collision,
  fixture write-gate, and retention-doc fixes this record's round-3
  dispositions describe; this record file itself is the only content
  not covered by the pin.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus three shadow-review rounds
  (verdicts `b1683f4aa054`, `7765416865f6`, `e3674c34b354`) and an
  independent pi manifest-conformance review — every finding's
  disposition is recorded below.
- **Scope**: `crates/taisan-worker-claude/src/main.rs`,
  `crates/workloop-fixture-worker/src/main.rs`,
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

- **A produced manifest is never committed again.** The produced
  sweep (`finish_remote_produced`, mirrored by the fixture worker)
  drops the slot from the index whenever the staged bytes are
  untracked at HEAD or manifest-shaped (`format_version:
  taisan.worker.artifact/1`, probed under the 8192-byte bound);
  tracked non-manifest content stays repository content and keeps its
  `Unfulfillable` collision verdict. A `git rm` of the slot is
  honored — re-staged manifest bytes are manifest-shaped and get
  dropped (`wire_contract.rs` slot-shape tests).
- **Evidence read-back stays on the whitelist path.**
  `out/artifact.json` joins the remote out-member whitelist in both
  `runner.rs` and `remote_custody.rs`; the member body binds the
  `artifact.json` descriptor's `bytes`/`claimed_sha256`, and the
  coordinator re-verifies the descriptor against the member bytes,
  never the claim (`remote_collect.rs` `validate_produced`).
- **No new untrusted-surface reads or writes.** The fixture's
  `manifest_shaped` probe reads through `read_bounded(path, 8192)` —
  a worker-writable file is never buffered past the probe bound — and
  the member write goes through `write_no_follow` (unlink + exclusive
  create), so a planted symlink at `out/artifact.json` is replaced,
  never followed. These mirror the reference shim's primitives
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
