# Security review — #928 shadow-review-head comment

Date: 2026-12-31
Branch: `issue-928-agent` (base `ba5ddfc7`)

## Scope

Per-change review of the diff adding the upserted hermes-compatible
`shadow-review-head` signal comment:

- `crates/workloop-core/src/shadow_review_head.rs` (new renderer)
- `crates/workloop-core/src/signal.rs` (head artifact class, supersede
  class scope, Review-role vehicle minting, settlement-blocking filter)
- `crates/workloop-store/tests/contract_review_signals.rs` and
  `crates/workloop-github/tests/fixture_adapter.rs` (contract tests)
- docs (`review-signals.md`, `github-adapter-mapping.md`)

No credential, transport-auth, containment, worker-protocol, or
installation-config surface is touched. The change posts an additional
issue comment through the existing `UpsertComment` write path.

## Trust boundary and findings

- **Untrusted data**: the head signal renders only the transition head
  SHA (typed `CommitRevision`, truncated and line-shape-neutralized at
  `shadow_review_head.rs:73-85`) and fixed taisan-controlled state/reason
  strings (`shadow_review_head.rs:45-55,193-199`); `reason` is still
  flattened, sanitized through the existing `sanitize_finding_field`,
  bounded to 300 chars (`shadow_review_head.rs:88-105`), and the marker
  JSON escapes `<`, `>`, `@`, `-` (`shadow_review_head.rs:157-190`,
  `escape_marker_json_text`). The body inputs are limited to the typed
  head, state enum, recorded publication finding count, and fixed
  inconclusive reason (`signal.rs:507-529`). A hostile reason cannot
  forge a second marker or close the HTML comment.
- **Identity/binding**: the upsert lookup binds marker + posting actor
  (`crates/workloop-github/src/adapter.rs:6099-6104`,
  `crates/workloop-github/src/api.rs:490-505`); a foreign-authored
  `shadow-review-head` comment is never adopted or patched. The vehicle
  is head-guarded by the transition head (`signal.rs:671-676`) and
  re-reads the PR head before writing
  (`crates/workloop-github/src/adapter.rs:6056-6065`; refused as
  `expected head moved` without re-issue). Head rows supersede only
  within the head class or on evidenced head moves (`signal.rs:765-787`),
  and the artifact carries the `shadow-review-head` marker
  (`signal.rs:799-805`). Head vehicles mint under the configured Review
  actor when bound; a legacy binding without one falls back to the
  Publication actor rather than stranding
  (`signal.rs:619-627`).
- **Authorization**: writes remain gated by a live `host_write`
  Execution and the host `comment_write` capability
  (`signal.rs:667-685`, `crates/workloop-core/src/work.rs:8499-8508`,
  `crates/workloop-core/src/work.rs:16159-16172`); no new capability
  is introduced. The adapter resolves the role's bound credential and
  requires it to authenticate as the intent's actor
  (`crates/workloop-github/src/adapter.rs:368-375`). A failed head
  signal is an advisory review effect (including the legacy
  Publication-role fallback) and never pauses the lane
  (`crates/workloop-core/src/work.rs:10675-10691`); head rows never
  hold terminal settlement (`signal.rs:1286-1321`).
- **Secret exposure**: no secrets or resolved credentials enter the
  body, marker, or error text; the renderer's only inputs are the typed
  head, state, finding count, and bounded reason
  (`shadow_review_head.rs:61-68,88-105,157-190`,
  `signal.rs:507-529`).

Verdict: no findings. One judgement call recorded: `inconclusive`
verdicts map to the hermes `error` state with a fixed reason rather
than manufacturing a `skipped` reason the durable publication does not
carry.
