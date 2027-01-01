# Per-change security review — issue #926 (shadow-status comment under the review bot identity and hermes wording parity)

- **Reviewed head**: the implementation commit immediately preceding this
  record; line citations below were checked against that tree.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, restricted to the surfaces the diff
  touches.
- **Scope**:
  - `crates/workloop-core/src/signal.rs` — signal vehicle role selection,
    the status renderer inputs, settlement-hold predicate, and
    unavailable-vehicle decisions.
  - `crates/workloop-core/src/shadow_status.rs` — hermes shadow-status
    body rendering (headline, Next lines, Reconciled line, snapshot
    footer) and its bounds/sanitization tests.
  - `crates/workloop-github/src/adapter.rs` — comments only (role-scoped
    `CommentWrite` probing docs).
  - `crates/workloop-store/tests/contract_review_signals.rs`,
    `crates/workloop-store/tests/contract_review_publications.rs`,
    `crates/workloop-github/tests/fixture_adapter.rs` — regression and
    actor-assertion tests.
  - `docs/review-signals.md`, `docs/installation-config.md`,
    `docs/github-adapter-mapping.md`, `fixtures/review-signals/` —
    contract wording and the hermes reference fixture.
- **Required tier**: `docs/security/review-policy.md` "Review required" —
  the diff changes normative security text in
  `docs/installation-config.md` (which role performs the status comment
  write) and moves that write across actor roles.
- **Verdict**: **pass** — the status write moves to the existing
  review-role binding and credential slot, fails closed when that role is
  unbound, never falls back to the publication actor, and preserves the
  marker/upsert author binding and untrusted-field sanitization.

## What the change does

The upserted `<!-- shadow-status -->` comment's `HostAction::UpsertComment`
vehicle is now minted under `ActorRole::Review` instead of
`ActorRole::Publication` (`signal.rs:436-470,474-494,512-537`). The review role's
bound actor authenticates the write through the existing adapter-boundary
credential gate (`crates/workloop-github/src/adapter.rs:355`, selecting the
binding by `intent.role`), so in the worker deployment the comment is
authored by `taisan-review[bot]` rather than the publication actor.
Lifecycle and resolution signal comments keep the publication role.

The status body now renders the hermes wording variants while retaining
the #902 marker and bounds: clean headline/Next merge-ready wording,
per-state Next lines, a Reconciled line from the recording publication's
`reconciled_counts` / `findings_count` with `inconclusive withheld` only
when nonzero, hermes tail ordering (table, Reconciled, Next, footer), and
the footer's 12-character snapshot digest (`shadow_status.rs:148-164,298-518`).

## Invariants checked at the settling code

- **Status writes are bound to the review role actor and credential.**
  `signal_vehicle_role` chooses `ActorRole::Review` only for
  `status:*` artifacts (`signal.rs:474-494`), `mint_vehicle` refuses to
  mint when no role actor is deliverable (`signal.rs:512-520`, returning
  `None`, never constructing a fallback publication intent), and `record_intent`
  writes the role's bound actor and requires `CommentWrite`
  (`signal.rs:536`). The adapter gate resolves the role's `credential_ref`
  at use time and requires the resolved credential to authenticate as the
  intent's actor (`crates/workloop-github/src/adapter.rs:355-417`). Pinned
  by `contract_review_signals.rs::status_vehicle_uses_review_role_actor_and_lifecycle_keeps_publication`
  and the fixture end-to-end assertion in
  `fixture_adapter.rs::a_sealed_verdicts_obligation_delivers_as_a_pr_review_through_the_fixture_outbox`
  (status author is the review actor; lifecycle comment stays publication).
- **Missing review actor fails closed and never reuses the publication
  actor.** `signal_vehicle_role` returns `None` for status artifacts when
  the binding has no review actor; `mint_vehicle` then returns `None` and
  `service_one` records `vehicle_unavailable` without inserting any
  `UpsertComment` intent (`signal.rs:1234-1239`). `settle_blocking_signals`
  counts a pending row only while its artifact's own role actor is bound
  (`signal.rs:1020-1049`). A pre-#926 pending/failed status obligation whose
  frozen binding has no review actor is recognized only when a
  publication-role `UpsertComment` intent is linked to that obligation
  (`action_id` or its minted/reissued decision reason) or by a
  pre-#926 `vehicle_unavailable` decision (`signal.rs:436-470`)
  and keeps its original publication-role upsert reissue channel, the
  #903 legacy-migration pattern; a new obligation carries neither
  marker and never falls back. Pinned by
  `contract_review_signals.rs::a_status_vehicle_without_a_review_actor_is_not_minted_or_reissued`
  and
  `contract_review_signals.rs::a_legacy_status_obligation_without_a_review_actor_reissues_through_publication_upsert`
  (which also pins a fresh post-#926 status obligation on the same
  legacy Work staying vehicle-less),
  `contract_review_signals.rs::status_pending_signal_holds_terminal_settle_only_when_its_role_actor_is_bound`,
  and `fixture_adapter.rs::publication_actor_shadow_status_comment_is_not_adopted_by_review_actor_upsert`
  (seeded publication-actor marker comment stays untouched beside the new
  review-actor comment).
- **Marker ownership and upsert behavior are unchanged.** The
  `shadow-status` marker, hidden heads marker escaping, and head guard are
  untouched (`shadow_status.rs:232-254,451`). The adapter still finds/patches only a comment whose trailing
  marker envelope matches and whose author equals `intent.actor`
  (`crates/workloop-github/src/adapter.rs:4298-4302,4810-4814,6099-6103`), so an
  existing publication-actor comment under the same marker is foreign to
  the new review-actor intent and is neither adopted nor edited; the
  adapter tests `a_shadow_status_upsert_with_identical_leading_marker_body_writes_nothing`
  and `a_shadow_status_upsert_keeps_one_marked_comment_across_states`
  still pin one-comment upsert behavior.
- **Rendered status fields add no untrusted string surface.** The new
  Reconciled line formats only recorded `u32` counters from the verdict
  publication (`shadow_status.rs:431-447`), and the footer snapshot token
  is sanitized with the same line-shape collapse/backtick replacement and
  cut to 12 characters (`shadow_status.rs:148-164`). Finding table fields
  still pass `status_field`/`table_field` with the 200-char and 20-row
  bounds and the 60000-char body cap (`shadow_status.rs:167-229,298-518`).
  Pinned by `status_fields_are_plain_text_and_markers_are_inert`,
  `table_fields_stay_bounded_after_pipe_escaping_and_use_category_icons`,
  `a_large_open_table_is_bounded_with_an_omission_note`, and
  `hermes_fixture_renders_matching_clean_status_shape`.
- **Capability grants are not widened.** `CommentWrite` was already
  probed under the publication credential when bound and every bound
  review/discussion credential (`crates/workloop-github/src/adapter.rs:1885-1904`);
  the change narrows the status write to the review binding and updates the
  normative wording to match. No new credential provider, env passthrough,
  mount, file path, or wire field is added.
- **Failure handling remains bounded and advisory.** Because the status
  intent now runs under the review role, a failed status delivery is
  classified as an advisory review side effect
  (`crates/workloop-core/src/work.rs:9261-9289,10669-10677`): it records the failure
  on the signal row, charges the advisory transport account, and retries
  through the bounded service pass
  (`max_review_publication_attempts`) rather than pausing the publication
  lane. The obligation ledger remains durable and queryable. Pinned by
  `contract_review_signals.rs::failed_status_delivery_under_review_role_is_advisory_and_does_not_pause`.

## Findings and dispositions

No security finding was raised in this self-review. Residual/out-of-scope
items:

- An existing publication-actor shadow-status comment on a live PR is not
  migrated or deleted: the marker match is author-scoped so a foreign
  actor's comment is never adopted or edited; the review-actor upsert
  creates its own marker comment and `docs/review-signals.md` documents
  the old comment as historical (operator cleanup). The fixture test
  `publication_actor_shadow_status_comment_is_not_adopted_by_review_actor_upsert`
  pins the non-adoption and unchanged old body.
- Live production PR verification of the posted author is owner-controlled
  and was not run from this worktree.

## Verification

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo build --workspace`
- `cargo test -p workloop-core`
- `cargo test -p workloop-store`
- `cargo test -p workloop-github`
- `cargo test -p workloop-cli`
