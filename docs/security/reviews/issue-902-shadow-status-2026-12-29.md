# Per-change security review — issue #902 / PR #907 (shadow-status comment rendering and gh_cli marker reconciliation)

- **Reviewed head**: the branch commit that contains this record and
  the final #902 status-refresh fixes (same-head duplicate-verdict
  re-settle, identical-set/clean-pass re-settle, and judgment-while-
  running InProgress preservation). Line citations below are checked
  against the exact tree of that commit.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, restricted to the surfaces the diff
  touches.
- **Scope**:
  - `crates/workloop-github/src/gh_cli.rs` — `comment_marker_envelope`
    and `find_comment` marker reconciliation.
  - `crates/workloop-core/src/shadow_status.rs`,
    `crates/workloop-core/src/signal.rs`,
    `crates/workloop-core/src/publication.rs`,
    `crates/workloop-core/src/work.rs` — untrusted finding/head values
    rendered into the upserted GitHub issue comment and marker lines;
    status artifact selection and marker keys; status refresh on
    judgment/head observations.
  - `crates/workloop-store/src/sqlite.rs`, `crates/workloop-core/src/store.rs`
    — publication/signal read ordering used by status selection.
  - `crates/workloop-github/tests/gh_cli_transport.rs`,
    `crates/workloop-github/tests/github_adapter.rs`,
    `crates/workloop-store/tests/contract_review_signals.rs`,
    `crates/workloop-core/src/shadow_status.rs` unit tests.
  - `docs/review-signals.md`, `docs/review-publication.md`,
    `docs/github-adapter-mapping.md` — comment-format and reconcile
    contract wording.
- **Required tier**: `review-policy.md` "Review required" — the diff
  modifies `crates/workloop-github/src/gh_cli.rs` (the `gh` transport
  and comment-marker reconciliation surface).
- **Verdict**: **pass** — no claimed invariant is weakened; the
  shadow-status renderer reuses the #882 fail-closed sanitization and
  marker escaping, the new transport behavior is strictly narrower
  (exact trailing-envelope match instead of substring), and no new
  credential, filesystem, or host-write surface is added.

## What the change does

`gh_cli::find_comment` now locates a posted comment only by the exact
trailing reconciliation envelope (`\n\n<!-- <marker> -->`) instead of a
substring match anywhere in the body, so a marker quoted inside another
comment (for example an operator-supplied resolution reason) cannot be
adopted or patched as the status comment. The review status comment body
is rendered through the existing #882 plain-text sanitizer and marker
escaping; it gains per-attempt/per-visit status artifact keys and
seed-independent commit-order publication selection so the single
upserted comment reflects the latest committed state.

## Invariants checked at the settling code

- **Trailing-envelope marker lookup cannot adopt foreign/non-status
  comments.** `comment_body` appends exactly `\n\n<!-- {marker} -->`
  (`crates/workloop-github/src/gh_cli.rs:1460-1465`),
  `comment_marker_envelope` produces that same trailing string
  (`:1467-1474`), and `find_comment` requires `body.ends_with(&envelope)`
  (`:1997-2006`) after marker validity and author filtering
  (`:1992-2013`). The author check still binds the match to the intent
  actor; `update_comment` keeps the same envelope on PATCH
  (`:2031-2057`). Pinned by
  `gh_cli_transport.rs::find_comment_ignores_an_embedded_marker_outside_the_trailing_envelope`
  (`crates/workloop-github/tests/gh_cli_transport.rs:496-524`) and the
  adapter no-op test
  `github_adapter.rs::a_shadow_status_upsert_with_identical_leading_marker_body_writes_nothing`.
- **Untrusted finding/head fields remain inert in the posted comment.**
  `sanitize_finding_field` / `truncate_finding_field`
  (`crates/workloop-core/src/publication.rs:255-318`) collapse
  control/format/line-shape characters, entity-escape HTML, escape GFM
  punctuation, insert zero-width separators at autolink/mention trigger
  points, and bound each field; `shadow_status.rs::status_field`
  (`crates/workloop-core/src/shadow_status.rs:153-177`) applies that to
  status rows, and `table_field` (`:179-201`) escapes raw table pipes
  within the 200-char rendered bound. The whole body is bounded to 20
  rows / 60000 chars with an explicit omission note
  (`shadow_status.rs:29-30, 269-284`). Hidden `shadow-status {...}`
  markers use canonical JSON with `<`, `>`, `@`, `-` unicode-escaped via
  `publication.rs::escape_marker_json_text` (`publication.rs:361-368`)
  called from `status_heads_marker` (`shadow_status.rs:218-241`), so
  field/head text cannot forge markers or a CommonMark-invalid `--`.
  Pinned by `shadow_status.rs::status_fields_are_plain_text_and_markers_are_inert`
  and `table_fields_stay_bounded_after_pipe_escaping_and_use_category_icons`.
- **Status artifact selection is deterministic and bound to committed
  evidence.** `publications_for_change`/`signals_for_change`/`signals_for_work`
  return insertion/commit order via rowid (`crates/workloop-store/src/sqlite.rs`
  queries), documented on the `ReadView` contract
  (`crates/workloop-core/src/store.rs`); `newest_verdict_publication`
  filters out superseded rows and prefers the status head's own verdict
  (`crates/workloop-core/src/signal.rs:224-247`); a duplicate same-head
  verdict publication or identical-set seal re-settles any in-progress
  status episode with a fresh `status:settled:<publication_id>:<n>` row
  (`crates/workloop-core/src/publication.rs:981-1038`, called from the
  duplicate branch in `commit_publication` and from `work.rs::seal_round`'s
  idempotent early return), and an accepted judgment while a same-head
  review is outstanding preserves `InProgress`
  (`crates/workloop-core/src/signal.rs` `shadow_status_body`). No
  untrusted input chooses the selected publication or comment id; head
  guards remain `expected_head` on every `UpsertComment`/`PostComment`
  vehicle.
- **No credential or secret path is widened.** The diff adds no new
  credential reference parsing, env passthrough, file read/write path,
  or logging of secret material. `gh_cli.rs` continues to validate
  markers (`valid_marker`) and numeric comment ids (`:2039-2050`) before
  issuing `gh api` calls. Accepted risks in AGENTS.md "Out of scope"
  (hostile local operator environment, same-UID state-root writer,
  transport confidentiality below the session) are unchanged.
- **Review-scoped findings dispositions.** The shadow-review finding on
  marker substring adoption was fixed by the exact-tail match above and
  the transport regression test; status-refresh and ordering findings
  were fixed with fail-closed refresh keys and ordering contracts, all
  pinned by `contract_review_signals.rs` (current tests include
  `head_revert_prefers_the_reverted_heads_own_verdict`,
  `late_superseded_status_does_not_hide_live_head_tracking`,
  `duplicate_same_head_verdict_after_in_progress_resettles_status`,
  `identical_clean_pass_re_review_after_in_progress_resettles_status`,
  and `accepted_judgment_while_same_head_review_running_stays_in_progress`).
  No finding from this review requires a waiver.

## Verification

- `cargo fmt --check` — PASS
- `cargo test -p workloop-core` — PASS
- `cargo test -p workloop-store --test contract_review_signals --test contract_review_publications` — PASS
- `cargo clippy --workspace --all-targets -- -D warnings` — PASS
- `cargo test -p workloop-github --test gh_cli_transport` — PASS (recorded in the #902 verification evidence)
