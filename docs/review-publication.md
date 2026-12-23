# Review-verdict publication: the durable obligation ledger

Status: normative design for #312, implemented in
`crates/workloop-core/src/publication.rs` (schema v39). Every terminal
review verdict commits a durable publication obligation in the same
transaction as the verdict itself; delivery is a bounded retried
`HostAction`, never an inline best-effort post the Execution's
termination can lose.

Date: 2026-12-20

## 1. Terms

- **Publication obligation** — one durable `review_publications` row
  asserting "this review verdict must be posted to its change
  request." It names `(repository, change_request, head, verdict,
  findings_count)`, the
  rendered artifact body, its current delivery vehicle, and a
  `pending`/`delivered`/`superseded` state. The row, not the outbox
  intent, is the obligation: intents die with their Execution, the row
  does not.
- **Vehicle** — the `HostAction::PostComment` intent the obligation
  currently delivers through. `PostComment` is the comment-write the
  GitHub adapter actually implements
  (`docs/github-adapter-mapping.md`); `PublishReviewFeedback` remains
  the unimplemented declarative action and no vehicle is minted through
  it.
- **Receipt** — the `HostActionResult` the adapter records for a
  vehicle, folded into the ledger by `reconcile_intent`'s
  `note_publication_receipt` hook.
- **Service pass** — `service_review_publications`, the bounded retry
  scan the run loop drives each pass (phase 6, alongside
  `service_review_arms`). It is the no-event fallback that re-offers
  obligations whose vehicle died unsettled.

## 2. What commits an obligation

The verdict commit and the obligation commit are one transaction — an
obligation can never be missing for a recorded verdict, and a verdict
can never be missing for its obligation:

| Terminal verdict | Commit point (`work.rs`) | Obligation |
| --- | --- | --- |
| Sealed complete round, zero occurrences | `seal_round` | `pass` |
| Sealed complete round, ≥1 occurrence | `seal_round` | `findings` with `findings_count` |
| Parked review failure (`Transient` exhausted, `Credential`, `NonRetryableProvider`) | `park_review_failure` | `inconclusive` |
| Review collection `limit_exceeded` refusal — lane and arm-vehicle settles | `assess_completion` / `assess_review_arm_discharge` | `inconclusive` |

Dedup is on `(repository, change_request, head, verdict,
findings_count)` — the rendered artifact's identity — enforced by the
`one_publication_per_verdict` unique index and mirrored in the
deterministic `publication_id`. A recommitted identical verdict — the
same round re-sealed through a replayed observation, a settle path
re-entered — addresses the existing row and mints nothing.

A verdict that *changes* on the same head is a different obligation,
not a dedup hit: same-head round growth (`findings: 1` → `findings:
2`), a pass that a later seal overturns, or an `inconclusive` arriving
behind a sealed verdict each commit a fresh row, and the newest commit
supersedes the change's other still-pending rows — `head_moved` when
the stale row's head differs, `verdict_changed` when it shares the
head. A `delivered` row is never rewritten: the posted comment is
history, and the newer verdict's own artifact posts beside it.

Head staleness is *evidenced*, never inferred from inequality: a head
is moved-past only when a `ChangeHead` observation recorded it current
and a later `ChangeHead` recorded a different one — commit SHAs carry
no ordering, and a verdict for a head newer than anything yet recorded
(the webhook path seals the round before the pull read lands the new
`ChangeHead`) is the freshest head claim, not a stale one. A verdict
committed for a moved-past head commits `superseded` itself — no
doomed vehicle is minted — and retires only siblings stale under the
same rule; the observed head's own pending obligation is never the
casualty of a stale verdict, and an unproven head's vehicle lets its
`expected_head` guard arbitrate the truth at post time.

## 3. The artifact and its vehicle

The artifact body carries the verdict spelling (`pass (no findings)` /
`findings: N` / `inconclusive`), the examined head SHA, the run
identity (the Execution whose verdict this is), the Work id, and the
sealed round id when the verdict came from a round. For a `findings`
verdict the body also carries a **bounded findings block** (#845):

- one line per finding occurrence in the round's recorded order,
  `- [severity] position: summary`, with explicit placeholders
  (`unspecified`, `(no position)`, `(no summary)`) when the occurrence
  recorded none;
- at most 20 findings listed, each rendered field truncated to 200
  chars (an ellipsis is included in the bound), and the whole findings
  block capped at 4000 bytes;
- deterministic, explicit truncation: when findings are omitted or the
  byte cap stops the list, the block ends with
  `… and N more finding(s) (see taisan store)` naming the omitted
  count;
- finding text is host/user content rendered as plain text: newlines,
  control characters, Unicode line/paragraph separators (U+2028 /
  U+2029), and the Unicode format (`Cf`) characters — bidi marks,
  embeddings and isolates, the ZWSP/ZWJ family, tag characters, BOM,
  soft hyphen — collapse to spaces; `&`, `<`, and `>` are entity-escaped so
  field text emits neither HTML entities nor elements — inline HTML such
  as `<br>` cannot fabricate rendered line breaks or elements, and
  `<!--` / `-->` cannot spoof the obligation's own
  `<!-- wl-review-verdict-<publication_id> -->` marker envelope; and the
  ASCII punctuation GFM turns into inline constructs
  (`\` `` ` `` `*` `_` `[` `]` `~` — emphasis, code spans, links, images,
  strikethrough, escape sequences) is backslash-escaped so markup
  displays literally instead of formatting the line. GitHub's autolinks
  and mentions match on the rendered text, which escapes cannot defeat,
  so a zero-width space is inserted at each trigger point — `@` before
  an alphanumeric (user mentions and email autolinks), `#` before a
  digit (issue autolinks), `:` before `//` (scheme URL autolinks), the
  `.` closing a `www.` prefix (matched case-insensitively), and `-`
  between `GH` and a digit (`GH-<n>` issue references, also matched
  case-insensitively) — keeping the visible text while
  breaking the pattern, so field text can neither link to arbitrary
  URLs or issues nor mention-notify users through the posted comment.
  The fixed `- [ ]` wrapper carries a zero-width space immediately
  after both its opening `[` and its closing `]`, so no severity value
  — a lone `x`/`X`, `x] foo`, or any other shape — can compose a GFM
  task-list checkbox, and no position value — including one beginning
  with `:` — can compose a GFM link reference definition or reference
  link with the wrapper brackets. Each field falls back to its placeholder
  (`unspecified` / `(no position)` / `(no summary)`) when it carries no
  renderable content after sanitization — a field containing only
  control or format characters does not render blank.

A `pass` or `inconclusive` verdict body carries no findings block and
is byte-identical to the pre-#845 rendering. The dedup key
`(repository, change_request, head, verdict, findings_count)` and its
`publication_id` are unchanged — the findings block is derived from the
same sealed round at commit time, never part of the key. Because the key
carries the count and not the finding text, a same-head, same-count
re-seal with different finding content addresses the existing row and
keeps the first committed body; publishing changed finding content needs
a changed count or head.

Each obligation's
idempotency marker is unique (`wl-review-verdict-<publication_id>`), so
a retried vehicle's comment can only ever be adopted as this row's own
delivery — never a duplicate post and never a foreign comment.

The vehicle is minted through `record_intent` under
`ActorRole::Publication`, gated by the binding's publication actor and
the capability report's `CommentWrite` grant, and head-guarded by
`expected_head`. At commit time the Work's live `host_write` Execution
owns the mint when one exists; the fresh pending vehicle itself counts
among `settlement_blocking_actions`, so a terminal settle that would
retire it defers until delivery resolves
(`defer_terminal_while_outstanding`). The freed row keeps the same
hold: `settle_blocking_publications` counts a `pending` obligation
whose vehicle died or was never minted as settlement-blocking exactly
while a vehicle could still deliver — attempts unspent, the Work's
latest Execution live and `host_write`-granted, a publication actor
bound, `CommentWrite` usable — so the settle cannot retire the last
Execution that could carry the re-issue. An unmintable or exhausted
row cannot defer (there is no in-flight effect to wait for, the same
rule a denied-grant pending intent follows). When no live Execution,
no publication actor, or no grant exists at commit, the row commits
`pending` vehicle-less — `vehicle_unavailable` in the decision log —
and the service pass offers it every pass, appending the
`vehicle_unavailable` decision only once per unbroken run so the
append-only log does not grow with the tick rate.

## 4. Receipts, retry, supersede, exhaustion

- `applied` → `delivered` (`delivered_seq` recorded). A late `applied`
  receipt on an already-superseded row — the artifact posted before its
  head guard could refuse — still resolves `delivered`: the ledger's
  truth is the posted comment, and the `superseded` decision stays in
  the log as why the obligation had already closed. A receipt against a
  row already terminal under the same outcome is idempotent — a
  duplicate `applied` re-entering through the terminal-intent branch
  rewrites nothing and records no second decision.
- `failed`/`unsupported`/`retired` → `delivery_failed`: the row stays
  `pending`, `last_failure` records the reason, `action_id` clears, and
  the service pass re-mints. `retire_pending_intents` on terminal
  settle is folded in the same way by the service pass's dead-vehicle
  check — the tombstone applies no `HostActionResult`, so the pass
  records the failure and re-issues.
- A pending obligation whose head the recorded `ChangeHead` evidence
  proves moved-past (observed current, then observed moved — §2) is
  `superseded` — the head-guarded artifact could never land — and a
  newer verdict's commit supersedes every stale or same-head
  still-pending obligation of the change, same-head verdict changes
  included (`verdict_changed`). Supersede retires only a
  `pending` vehicle: `unknown` is a write that may already have landed
  at the host and stays reconcilable (lifecycle.md rule 6), and its
  eventual receipt still resolves the row through the kept `action_id`.
- Re-issue is bounded by `work.policy.max_review_publication_attempts`
  (policy key `max_review_publication_attempts`, default 8; the
  validated profile surface `recovery.max_review_publication_attempts`
  mirrors it). When
  the bound is spent the row stays `pending` — queryable, with
  `attempts` and `last_failure` — and a single `exhausted` decision
  records the bound hit; nothing silently drops.

## 5. Query surface

`WorkDetailView.publications` projects each obligation's verdict, head,
state, attempts, `last_failure`, current vehicle, and marker — the
queryable per-(head, verdict) publication state the issue requires.
`publication_decisions` is the append-only audit log
(`committed`, `vehicle_minted`, `vehicle_unavailable`, `delivered`,
`delivery_failed`, `reissued`, `superseded`, `exhausted`) — every state
change names its cause.

## 6. What this deliberately does not do

- **No inline posting.** The verdict commit never calls the adapter;
  delivery is always the outbox vehicle, so a post that needs a retry
  needs no verdict re-commit.
- **No new action kind.** `PostComment` is the only comment-write the
  real adapter implements; a dedicated verdict action would be a second
  delivery contract for the same effect.
- **No cross-change dedup.** Obligations of different changes are
  independent rows; supersedure is scoped to the change the verdict
  names.
