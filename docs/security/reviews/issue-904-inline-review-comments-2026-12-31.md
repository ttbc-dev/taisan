# Per-change security review — issue #904 (inline PR review comments for verdict findings)

- **Reviewed head**: branch `issue-904-agent` at the implementation commit on top of `origin/main` (`ba5ddfc7`). Line citations refer to the tree after this change.
- **Review date**: 2026-12-31.
- **Reviewer**: implementer self-review against `docs/security/audit-checklist.md`, restricted to the touched surfaces, plus the machine shadow-review / pi manifest review rounds on this PR (findings dispositioned in the PR or appended here).
- **Scope**:
  - `crates/workloop-core/src/publication.rs` — finding render split into inline comments and the summary's unanchored section; `InlineReviewComment` payload and `review_comments_digest`; `ReviewPublication.inline_comments` persisted at commit time; vehicle mint carries the comments.
  - `crates/workloop-core/src/store.rs`, `work.rs`, `observation.rs` — `PublishReviewFeedback.inline_comments` action field (elided when empty), `ReviewPublished.comments_digest` receipt binding and effect match.
  - `crates/workloop-store/src/schema.sql`, `sqlite.rs` — schema v47 additive `review_publications.inline_comments` column and row round-trip.
  - `crates/workloop-github/src/adapter.rs` — review POST passes `inline_comments`; receipt computes `comments_digest`; review-state poll filters inline findings belonging to taisan's own verdict-publication review ids out of the ingested occurrence set.
  - `crates/workloop-github/src/gh_cli.rs` — review POST sends the optional `comments` array (`path`, `line`, `side: RIGHT`, `body`) on the same head-bound review call.
  - `crates/workloop-github/src/api.rs`, `fixture.rs`, test support/fake clients, contract tests.
  - Normative docs `docs/review-publication.md`, `docs/github-adapter-mapping.md`, `docs/repository-host-contract.md`, `docs/review-signals.md`.
- **Required tier**: `docs/security/review-policy.md` "Review required" — the diff touches `crates/workloop-github/src/gh_cli.rs` (the `gh` transport carrying credentials). It also touches `crates/workloop-store`, which is review-recommended. Record kept because the required tier applies.
- **Verdict**: **pass** — no claimed security invariant is weakened. Inline comments are rendered from already-untrusted findings under the existing sanitization and count/field/byte bounds, ride the same head-guarded review POST under the existing review-role credential, are bound into the receipt digest, and are excluded from independent review evidence when polling taisan's own verdict review. No new HostAction, credential provider, mount, env passthrough, frame format, or worker-output path is added.

## What the change does

A `findings` verdict publication now splits its findings at commit time by safe `path:line` anchor: anchored findings render as `InlineReviewComment` entries (advisory heading + hermes finding entry + per-finding `<!-- shadow-review {...} -->` marker) persisted on the obligation row's new `inline_comments` JSON column, while unanchored/unsafe/over-long positions fold into the summary body under `Findings without a resolvable inline anchor:`. The review POST attaches the inline comments to the same `pulls/{n}/reviews` call (`commit_id` bound to the examined head, `event: COMMENT`, `side: RIGHT`), and the `ReviewPublished` receipt binds both the stored body digest and the inline-comments digest.

## Invariants checked at the settling code

- **Untrusted finding text stays inert and bounded in both surfaces.** The same `sanitize_finding_field` / `truncate_finding_field` / `truncate_marker_field_to` path renders every inline comment and folded entry: control/format collapse, `&<>` entity escaping, GFM backslash escaping, zero-width-space autolink/mention neutralization, 200-char visible field bound, 200-byte emitted marker field bound, safe-anchor path grammar (unsafe or over-long paths never become inline anchors), at most 20 rendered findings, shared 4000-byte combined inline+folded findings payload cap, and explicit omitted-count note. Marker JSON escapes `<`, `>`, `@`, `-` so no marker can forge CommonMark HTML comments or mentions.
- **Head binding and receipt identity cover the inline payload.** `mint_vehicle` passes the persisted `inline_comments` on `PublishReviewFeedback`; the adapter re-reads the PR head and aborts before writing if it moved, posts body + comments in one head-bound review call, and requires the returned review body, `commit_id`, and host-reported author before emitting `ReviewPublished`. `work.rs` effect matching requires both `body_digest` and (for non-empty comments) the `review-comments-v1` digest to equal the recorded intent payload, so a mutated receipt with wrong attached comments cannot settle the obligation.
- **Durability and upgrade.** `inline_comments` is committed in the same transaction as the obligation row and reissued verbatim by the bounded service pass; receipts and intents from before #904 decode with empty inline comments / no `comments_digest` and keep their existing identities. A v46 store upgrades additively with `inline_comments DEFAULT '[]'`; old rows keep their already-rendered body-only artifact untouched.
- **Own artifact is never self-ingested.** The review-state poll already skips taisan's own verdict-publication review by exact body, bound head, and bound review actor; it now also filters the polled `review_findings` rows whose `review_id` is one of those own verdict-publication reviews, so the new inline comments cannot re-enter as independent review findings on the poll head.
- **Credential and secret hygiene unchanged.** The review POST still runs under the evidence-bound review role credential in `gh_cli.rs`/adapter; inline comment bodies carry only the sanitized finding content, never credential material, and never the durable `wl-review-verdict-*` marker. `HostAction::PublishReviewFeedback` elides `inline_comments` when empty so pre-#904 payload digests and wire shapes stay identical.

## Findings and dispositions

- None at initial self-review. Automated review findings, if any, are closed in this PR (and recorded in its threads / this section) before merge.

## Residual notes

- GitHub validates inline anchor `path`/`line` against the reviewed diff; a host refusal of an invalid anchor fails the whole review vehicle (bounded retry/exhaustion). No body-only degraded fallback is implemented in this change; documented in `docs/review-publication.md` §6.
- Cross-round `verified_fixed` thread lifecycle is documented only (taisan runs no cross-round finding reconciliation); see `docs/review-publication.md` §3.
- Live GitHub posting of inline comments under the review App credential was not executed in this environment; the `gh_cli_transport` request-shape test, adapter/fixture contract tests, and store contract tests cover payload shape, head guard, digest binding, own-poll exclusion, persistence/reissue, and sanitization/bounds.
