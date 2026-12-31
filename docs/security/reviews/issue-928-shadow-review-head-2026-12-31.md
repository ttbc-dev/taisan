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
  SHA (typed `CommitRevision`) and fixed taisan-controlled state/reason
  strings; `reason` is still flattened, sanitized through the existing
  `sanitize_finding_field`, bounded to 300 chars, and the marker JSON
  escapes `<`, `>`, `@`, `-` (`escape_marker_json_text`). A hostile
  reason cannot forge a second marker or close the HTML comment.
- **Identity/binding**: the upsert lookup binds marker + posting actor;
  a foreign-authored `shadow-review-head` comment is never adopted or
  patched. The vehicle is head-guarded by the transition head and
  re-reads the PR head before writing. Head vehicles mint under the
  configured Review actor when bound; a legacy binding without one
  falls back to the Publication actor rather than stranding.
- **Authorization**: writes remain gated by a live `host_write`
  Execution and the host `comment_write` capability; no new capability
  is introduced.
- **Secret exposure**: no secrets or resolved credentials enter the
  body, marker, or error text.

Verdict: no findings. One judgement call recorded: `inconclusive`
verdicts map to the hermes `error` state with a fixed reason rather
than manufacturing a `skipped` reason the durable publication does not
carry.
