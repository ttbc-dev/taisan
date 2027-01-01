# Review-verdict publication: the durable obligation ledger

Status: normative design for #312 (comment format aligned with the
hermes-setup shadow-review comment format for #882; summary body
aligned for #900; shadow-review marker payloads and finding entry
rendering aligned for #901; delivery channel and author identity
aligned to the PR review surface under the configured review App for
#903; anchored findings posted as inline PR review comments and
unanchored findings folded into the summary body for #904; summary
wording and live snapshot identity aligned for #927), implemented in
`crates/workloop-core/src/publication.rs` (schema v47). Every terminal
review verdict commits a durable publication
obligation in the same transaction as the verdict itself; delivery is a
bounded retried `HostAction`, never an inline best-effort post the
Execution's termination can lose.

Date: 2026-12-20 (comment format aligned with the hermes-setup
shadow-review comment format for #882 on 2026-12-26; verdict comment
body aligned to the hermes summary shape for #900 on 2026-12-29;
finding and verdict shadow-review markers aligned to the worker repo's
review-post payloads for #901 on 2026-12-29; publication delivery moved
to PR reviews under the review App identity for #903 on 2026-12-29;
to PR reviews under the review App identity for #903 on 2026-12-29;
inline finding comments and summary folding added for #904 on
2026-12-31; state-line wording, reconciled recap, and live snapshot
identity aligned to hermes for #927 on 2026-12-31)

## 1. Terms

- **Publication obligation** — one durable `review_publications` row
  asserting "this review verdict must be posted to its change
  request." It names `(repository, change_request, head, verdict,
  findings_count)`, the
  rendered artifact body, its current delivery vehicle, and a
  `pending`/`delivered`/`superseded` state. The row, not the outbox
  intent, is the obligation: intents die with their Execution, the row
  does not.
- **Vehicle** — the `HostAction::PublishReviewFeedback` intent the
  obligation currently delivers through: a PR review (`pulls/{n}/reviews`,
  `commit_id` bound to the verdict head, `event: COMMENT`) minted under
  `ActorRole::Review` — the Work binding's configured review App
  identity (for example `coding-worker-shadow-review[bot]`), never the
  publication role's issue-comment actor. The review POST may carry an
  inline `comments` array of anchored finding comments (#904). Verdict
  publication never uses `PostComment` or `UpsertComment`; the review
  head-signal surfaces in `docs/review-signals.md` use `UpsertComment`
  for the `status:*` and `head:*` comments and `PostComment` only for
  append-only lifecycle and resolution artifacts.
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
not a dedup hit: same-head round growth (a 1-finding verdict → a
2-finding verdict), a pass that a later seal overturns, or an `inconclusive` arriving
behind a sealed verdict each commit a fresh row, and the newest commit
supersedes the change's other still-pending rows — `head_moved` when
the stale row's head differs, `verdict_changed` when it shares the
head. A `delivered` row is never rewritten: the posted review is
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

The summary artifact body uses the hermes-setup shadow-review summary
format (#882/#900/#901/#927) so the review is readable on the review
stream by the hermes shadow-verdict consumers; anchored findings are
posted as inline PR review comments attached to the same head-bound
review (#904):

```text
🤖 **Shadow review** — machine-generated candidate findings (advisory; not a merge gate).

✅ clean — reviewed `<head12>`, no findings, all threads resolved
verdict `<verdict_sha12>` on `<head_sha12>` — 🔴 bug×2  🔵 docs×1.
✅ No new findings — every detected candidate was already reported or withheld as inconclusive.
reconciled: 0 still-open · 0 regressed · 0 verified-fixed · 0 kept-open · 0 already-reported.
<n> inconclusive candidate(s) withheld from inline output.

Findings without a resolvable inline anchor:

🔵 **<category>** — <claim>

evidence: <position>

<!-- shadow-review {...} -->

snapshot `live-<owner>-<repo>-pr-<n>` · snapshot_sha256 `<sha16>`

<!-- shadow-review {"snapshot_sha256":"<full>","verdict_sha256":"<full>"} -->
```

- The heading marks the review artifact as machine-generated candidate
  findings — advisory content, never a merge gate.
- The **state line** names the verdict class:
  ``✅ clean — reviewed `<head12>`, no findings, all threads resolved``
  for `pass`; `🔍 <N> finding(s) posted — converge loop running` for
  `findings`; and
  `⚠️ inconclusive verdict — no completed review verdict covers this head`
  for `inconclusive`. The clean line uses the hermes clean/merge-ready
  vocabulary; the hermes `closing N resolved thread(s)` variant is not
  emitted because publication obligations carry no per-verdict
  thread-resolution leg (#927).
- The **verdict line** carries the verdict content digest's first 12
  hex characters, the examined head's first 12 characters, and the
  category counts (`<icon> <category>×<count>` joined by two spaces, or
  `no findings`). Category icons follow the shadow-review category
  marker set defined by the worker repo's review-post module:
  `bug`/`security` → 🔴, `data`/`concurrency` → 🟡, `style`/`docs` → 🔵,
  `other` and any value outside the closed set → 🔍.
  Buckets are ordered by category name and the whole count segment is
  bounded to 1000 bytes; overflow buckets collapse to
  `+<n> more category(ies)`.
- **Optional lines** render only when they apply: a `pass` verdict (no
  findings posted) prints the hermes no-new-findings line — vacuously
  true when zero candidates were detected — and a non-zero withheld
  count prints
  `<n> inconclusive candidate(s) withheld from inline output.` after
  the reconciled line; a zero count prints no withheld line at all
  (#927). The partial-coverage and moved-head lines are not rendered:
  taisan publication obligations exist only for complete sealed
  verdicts whose target is the head they name, and a moved head retires
  the obligation `superseded` instead of posting a moved-head
  narration.
- The **reconciled line** prints the five hermes counts in the order
  `still-open · regressed · verified-fixed · kept-open ·
  already-reported` and ends with a period: `reconciled: 0 still-open ·
  0 regressed · 0 verified-fixed · 0 kept-open · 0 already-reported.`
  The counts are recorded facts from the cross-round reconciliation
  (#936): `still_open`/`verified_fixed`/`regressed`/`kept_open` reflect
  matching against the change's prior delivered findings (with positive
  diff evidence required for `verified_fixed`), and `already_reported`
  stays `0` because taisan collects no external-comment suppression.
  The separate `inconclusive
  withheld` count is never appended to the reconciled line: it counts
  the occurrences the reviewer expressly marked
  `FindingDecidability::Inconclusive` and renders only as the separate
  optional line above when non-zero (#927). Those occurrences still
  appear in taisan's rendered output (as an inline comment when
  anchored, or in the unanchored section otherwise), so the withheld
  count reports the producer's inconclusive claim rather than hiding
  the entry. These are recorded facts from the obligation, never
  invented reconciliation state.
- For a `findings` verdict with occurrences, the render splits findings
  by anchor (#845/#882/#901/#904): one entry per finding occurrence in
  the round's recorded order in the hermes finding entry shape
  `<category marker> **<category>** — <claim>` + `evidence: <position>`,
  with explicit placeholders (`unspecified`, `(no position)`,
  `(no summary)`) when the occurrence recorded none.
  - **Anchored findings** (a resolvable, safe `path:line` position whose
    path fits the 200-byte marker bound) are posted as one inline PR
    review comment per finding at that `path:line` (RIGHT side): the
    advisory heading, the finding entry, and its per-finding
    `<!-- shadow-review {...} -->` marker. They are never repeated in
    the summary body.
  - **Unanchored findings** (missing/unsafe/over-long positions) are
    folded into the summary body under the documented section heading
    `Findings without a resolvable inline anchor:`, in the same entry
    and marker shape.
- At most 20 findings are rendered, each visible field is truncated to
  200 chars (an ellipsis is included in the bound), and the combined
  rendered findings payload (all inline comment bodies plus the
  summary's unanchored section) is capped at 4000 bytes. Each entry
  carries its own hidden marker, so the byte cap can stop the list
  before 20. The marker fields are bounded on the emitted escaped JSON
  so expansion under JSON/unicode escaping (`@`, quotes, backslashes,
  hyphens) cannot consume the cap; a non-empty findings list always
  renders the first finding. Deterministic, explicit truncation: when
  findings are omitted or the byte cap stops the list, the summary body
  carries `… and N more finding(s) (see taisan store)` naming the
  omitted count.
- Each finding entry is followed by a hidden
  `<!-- shadow-review {...} -->` marker line carrying deterministic
  canonical JSON in the hermes finding payload shape (#901):
  `finding_key` (a 64-hex sha256 over the occurrence's `source_key`
  under domain `wl-shadow-finding-v1`), `category` (the rendered
  category), `head_sha` (the examined head's object id), `path` and
  `line` only when the occurrence position is a resolvable `path:line`
  anchor: a safe relative repository path (non-empty components, never
  absolute, `.`, or `..`; ASCII path characters `/ . - + ,` and `_`
  only between alphanumerics; no markup, mention, or autolink triggers
  such as `<`, `>`, `@`, `#`, `:`, `www.`, or `gh-<digit>`) followed by
  `:` and a positive decimal line number, and the exact
  path fits the marker field bound. The path is emitted verbatim
  (JSON-escaped, never Markdown-sanitized) so it still resolves to the
  reviewed file; unanchored occurrences, unsafe path text, and paths
  that would need truncation carry neither field (never a sanitized or
  truncated path with a line), `claim` (the rendered summary,
  independently bounded below), and `content_sha256` (a 64-hex plain SHA-256 over canonical
  JSON `{"claim": <rendered summary>, "evidence": [<rendered position>]}`,
  matching the worker repo's review-post display-content digest over
  the displayed claim/evidence). Like the worker repo's finding-marker
  payload, the marker `claim` string is independently bounded (200
  emitted bytes, shrinking
  further for the first finding entry), so when that bound truncates
  the claim the marker `claim` is shorter than the digest input;
  `content_sha256` stays the digest of the displayed rendered
  claim/evidence and is never recomputed from the truncated marker
  `claim`. The variable finding fields (`category`, `claim`,
  `head_sha`, and `path`) are bounded to 200 bytes of the emitted marker
  JSON after canonical JSON and unicode escaping, and `<`, `>`, `@`,
  and `-` are unicode-escaped (`\u003c`, `\u003e`, `\u0040`,
  `\u002d`). If a first entry with adversarial visible or identity
  values would still exceed 4000 bytes its marker fields are
  deterministically shrunk further so at least one finding is listed.
  Escaping every `-` leaves no literal `--` in the payload, which
  CommonMark rejects inside an HTML comment and which could otherwise
  expose the marker body as visible Markdown; the escapes also keep
  marker data from forging markup or mention-notifying on any surface
  that reads it.
- **Follow-up head re-check / verified-fixed lifecycle (#936).** A
  complete later verdict reconciles against the prior delivered `ReviewPublication`
  rows of the same change, matching findings by their existing
  `finding_key` marker identity (never claim text). Prior own markers
  are the delivered ledger's rendered markers; remote threads are acted
  on only after the adapter proves the thread's original comment is
  authored by the bound review actor and carries the active finding
  marker for that exact `finding_key`/prior head/anchor. Human-authored
  or forged-marker threads are never replied to or resolved.
  - **Positive evidence only.** A prior open finding omitted by a
    complete later verdict is classified `verified_fixed` only when the
    adapter recorded bounded prior→current head diff files
    (`ObservationFact::ReviewDiff`, fetched through the compare surface)
    that prove the anchored line was deleted/rewritten (`code_change`)
    or survives as context inside an edited hunk (`region_change`).
    Omission alone, an unmapped head, an unchanged file, or an anchor
    outside every hunk stays `kept_open` — the advisory thread stays
    open. A current finding matching an open prior is `still_open`; one
    matching a prior closure (`outdated: true` marker or lifecycle
    closure) is `regressed`; `already_reported` remains `0` because
    taisan runs no external-comment suppression.
  - **Hermes-compatible closure.** Positive evidence records the
    truthful `reconciled_counts` on the obligation (the summary and
    shadow-status lines carry the nonzero `verified-fixed` count) and
    records the deterministic lifecycle plan. Prior inline findings mint
    one durable `outdate_review_finding` action under the review role:
    the adapter re-reads the PR head (a moved head aborts with `failed`
    and records the fresh `ChangeHead`), resolves the own-authored
    thread when possible, and posts `verifiedFixedBody` (confirmed
    resolution) or `verifiedFixedUnresolvedBody` (a definite resolution
    refusal degrades to the unresolved text/marker with
    `thread_resolved: false`, never claiming a resolution). Both replies
    carry `outdated: true`, `status: "verified_fixed"`, the examined
    `head_sha`, and the `evidence` class in a bounded escaped
    `<!-- shadow-review {...} -->` marker. Prior body-only findings emit
    the hermes `outdated: true` / `status: "verified_fixed_body_only"`
    marker under `Body-only findings superseded by the current diff
    (verified-fixed via body-only marker):` in the new summary body.
  - **Idempotency and bounds.** The deterministic
    `(publication_id, finding_key, prior_head)` identity mints no
    duplicate action on re-commit/receipt/service re-issue; the reply
    tracking marker makes a lost/unknown response reconcile against the
    observed own reply and resolution state rather than blind-retrying
    (a definite refusal settles `failed` under the advisory review
    account, bounded, with no duplicate reply). The lifecycle action is
    advisory review-lane bookkeeping; it never blocks settlement.
    Adapter `GitHubApi::review_threads`/`compare_files` reads are
    bounded (thread listing truncated => indeterminate; diff files
    capped at 300 files / 128 KiB per patch / 512 KiB total).
- The **snapshot line** prints
  ``snapshot `<snapshot_id>` · snapshot_sha256 `<snapshot_sha16>` ``.
  `snapshot_sha256` is `sha256("review-snapshot-v1", canonical_json(target))`
  over the exact `DiffTarget` (`head`, `base`, `target_revision`, and
  the change identity `repository` + `change_request`; the
  presentation-only `display_number` is excluded so the digest never
  moves with metadata resolution). `snapshot_id` is the hermes live-snapshot
  identity `live-<owner>-<repo>-pr-<n>` (#927): the repository id
  (`owner/name` on GitHub) has every character outside `[A-Za-z0-9.-]`
  replaced by `-`, matching hermes `snapshotIdForLive`, and `<n>` is the
  change request's durably recorded `display_number` — resolved from
  the change's recorded evidence when a target reference omits it (an
  adopted `change_bindings` row carries no display number, while the
  change's change-scoped observations do: a direct change slot such as
  a head claim, or an applied `HostActionResult`'s normalized effect
  such as an opened-change receipt's `ChangeOpened`), and resolved at
  the publication seam so every verdict for the same change renders
  one identity regardless of which target producer supplied it; only a
  change with no recorded display number anywhere falls back to its
  sanitized opaque change-request id.
  Taisan chooses this hermes user-visible identity over the former
  `review-snapshot-<snapshot_sha12>` spelling because the snapshot line
  is read by the same hermes shadow-verdict consumers; the immutable
  content identity remains `snapshot_sha256`, which still moves with
  head, base, or target revision. The displayed id is bounded to 200
  characters inside its Markdown code span — enough for the longest
  valid GitHub repository id plus the live affixes and PR number, while
  still bounding a legacy stored or fallback value (#927). Rows
  committed before #927 keep their already-rendered body.
- Every verdict body ends with one verdict-level hidden
  `<!-- shadow-review {...} -->` marker after the snapshot line,
  carrying the hermes verdict payload shape (#901): `verdict_sha256`
  (a 64-hex digest over the verdict's snapshot binding, verdict class,
  count, and ordered occurrence content under domain
  `review-verdict-v1`) and `snapshot_sha256` (the full digest). A body
  that is degraded — the `inconclusive` verdict publication — also
  carries the degraded-body identity fields `head_sha` (the examined
  head's object id) and `verdict_result: "inconclusive"`, matching the
  hermes same-head dedupe identity. Taisan records no review-failure
  `failure_kind`/`failure_limit` on the obligation, so those optional
  hermes fields are omitted rather than fabricated. The marker carries
  no `finding_key`, so a finding inventory skips it while still reading
  the verdict identity. A `pass` or `inconclusive` verdict body carries
  only this verdict marker; a `findings` verdict body carries its folded
  finding markers (when any) plus this verdict marker, while inline
  comments carry their own finding markers.
- All summary-body data — `verdict_sha256`, `snapshot_id`,
  `snapshot_sha256`, the sorted `category_counts` buckets, and the
  `reconciled_counts` recap and verified-fixed lifecycle plan — is
  recorded on the durable `review_publications` obligation row (schema
  v44 columns, plus the rendered `inline_comments` JSON column added in
  schema v47 for #904 and the `lifecycle` JSON column added in schema
  v48 for #936)
  and the rendered body/comments are derived from those recorded fields,
  so the posted artifact and the queryable obligation never disagree.
  Rows written before v44 decode to empty/default metadata and keep
  their already-rendered body untouched; rows written before v47 decode
  to empty inline comments and keep their body-only rendering untouched. The visible summary lines and code-span tokens are
  sanitized and bounded the same way as finding fields; category text
  in the counts line is the same display-sanitized value the finding
  entries use, so untrusted severities cannot inject markers, raw HTML,
  autolinks, or mentions there either.
- finding text is host/user content rendered as plain text: newlines,
  control characters, Unicode line/paragraph separators (U+2028 /
  U+2029), and the Unicode format (`Cf`) characters — bidi marks,
  embeddings and isolates, the ZWSP/ZWJ family, tag characters, BOM,
  soft hyphen — collapse to spaces; `&`, `<`, and `>` are entity-escaped so
  field text emits neither HTML entities nor elements — inline HTML such
  as `<br>` cannot fabricate rendered line breaks or elements, and
  `<!--` / `-->` cannot spoof either the body's advisory
  `<!-- shadow-review {...} -->` markers or the durable obligation
  marker `wl-review-verdict-<publication_id>`; and the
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
  URLs or issues nor mention-notify users through the posted review.
  The visible shape uses a bold category label, never a `- [ ]`
  wrapper, so no category value — a lone `x`/`X`, `x] foo`, or any
  other shape — can compose a GFM task-list checkbox, and the escaped
  `[`/`]` fields keep a position value from composing a GFM link
  reference definition or reference link. Each field falls back to its
  placeholder (`unspecified` / `(no position)` / `(no summary)`) when it
  carries no renderable content after sanitization — a field containing
  only control or format characters does not render blank.

The `<!-- shadow-review {...} -->` markers embedded in the body are
advisory content for the hermes consumers and are never the delivery
identity. Each obligation's durable idempotency marker is unique
(`wl-review-verdict-<publication_id>`) and stays on the ledger row and
query surface. The PR-review vehicle posts the artifact body verbatim —
no transport marker envelope is appended and the renderer never embeds
`wl-review-verdict-...` in the body (finding field text cannot emit the
`<!--`/`-->` delimiters that would forge it). A legacy `PostComment`
vehicle still carries the trailing
`\n\n<!-- wl-review-verdict-<publication_id> -->` envelope, and
`find_comment` matches only that exact trailing envelope — never an
embedded marker substring elsewhere in another comment's body;
`logical_comment_body` strips exactly that tail to compare the stored
body. The GitHub reconcile path
matches the recorded body (normal or degraded body-only) on the bound
head and then binds the host-reported review author: a review is
adopted as this row's own only when body, `commit_id`, and author all
match the obligation's recorded artifact or its deterministic degraded
body and bound review actor, and the receipt's `body_digest` equals the
matched body digest with `comments_digest` derived from the inline
comments actually observed on the remote review (via the findings
surface's `review_id` + `path`/`line`/`body`) — never recomputed from
the intent. A review whose observed inline comments differ from the
payload (missing, extra, or mutated) stays indeterminate and never
settles `applied`; a degraded body must carry no inline comments. A
foreign-authored review
with the same body/head never settles `applied` (the durable ingest
records `reviewer_actor_mismatch`), multiple matching reviews stay
indeterminate and authorize no second write, and a body-identical
review on another head is not this obligation's effect. A retried
vehicle's own review is therefore adopted without a duplicate post.

The production review poll never ingests taisan's own posted
verdict-publication review as independent review evidence: a remote
review authored by the review actor bound to the Work that recorded the
matching publication — resolved through that owning Work's frozen
binding, so a review-actor replacement does not make an older Work's
artifact look independent — whose exact body and bound `commit_id` match
a recorded publication obligation for the change is skipped as an own
artifact by `ingest_review_state`, and the inline review comments
belonging to that artifact's review id are filtered out of the polled
findings set so they are never ingested as independent findings either
(a genuine review by the same actor with different content is still
ingested). Without
that exclusion, the findings-free verdict review body would be read as
a complete clean review on the same head and could seal a pass round
that supersedes an inconclusive or findings verdict. When the remote
stream holds only own verdict-publication reviews from a prior head and
the current poll head has no independent review, the poll still records
the complete-empty stream round for the current head; an own review
sitting on the poll head itself never produces a complete-empty round
*for the Work whose publication it is*. A recorded publication belonging
to a different (for example, terminal) Work on that head — a Work
re-adopted on the same head — is still excluded from independent review
evidence, but it does not suppress the new Work's complete-empty stream
round. The adapter-generated `github.reviews` complete-empty stream fact
seals for a bound reviewer identity as well, while foreign non-empty
review sources never seal.

The dedup key `(repository, change_request, head, verdict,
findings_count)` and its `publication_id` are unchanged — the
shadow-review summary rendering is derived from the same sealed round
at commit time and recorded on the obligation, never part of the key.
Because the key carries the count and not the finding text, a
same-head, same-count re-seal with different finding content addresses
the existing row and keeps the first committed body; publishing changed
finding content needs a changed count or head. A `pass` or
`inconclusive` verdict body carries no findings block, only the summary
lines, snapshot line, and its verdict-level marker.

**Reviewer identity and the watcher channel.** The review-verdict
publication is posted as a PR review authored by the configured review
App identity: the `roles.review` binding's actor and credential slot
(the worker-repo App config `github-app:coding-worker-review` — slug
`coding-worker-shadow-review` — acts as the GitHub login
`coding-worker-shadow-review[bot]`, minted through the review role's
`command:` credential slot). The hermes watcher
(`shadow_verdict_watch_lib._latest_verdict`) reads
`pulls/{n}/reviews`, filters reviews to author login
`coding-worker-shadow-review[bot]`, and parses
`verdict `<verdict_sha12>` on `<head_sha12>`` with its `VERDICT_RE`; a
taisan-posted verdict satisfies all three criteria (#900/#901 shaped the
body; #903 posts it as the review under that actor), so no hermes-side
change is needed once the deployment binds `roles.review.actor` to that
App login. Decision: the review App bot identity is the single channel
— the hermes watcher is not changed to accept the publication actor,
a taisan marker, or a second author; a deployment that configures a
different review App slug must align the watcher's author filter and
the taisan review binding (a cross-repo operator alignment, not a code
path).

The vehicle is minted through `record_intent` under `ActorRole::Review`,
gated by the binding's review actor and the capability report's
`ReviewFeedback` grant (the capability report probes `ReviewFeedback` under the review role's credential, not the publication role's), and head-guarded by the review's `head`
(`PublishReviewFeedback` binds `commit_id` to it and aborts before
writing when the head moved). A new #903 Work binding with no review
actor, or a capability report without `ReviewFeedback`, mints no
vehicle at all — there is no fallback to the publication role's comment
channel. (A pre-#903 legacy obligation whose frozen binding has no
review actor keeps its original publication-role `PostComment` channel
below so the upgrade does not strand it.) At
commit time the Work's live `host_write` Execution owns the mint when
one exists; the fresh pending vehicle itself counts among
`settlement_blocking_actions`, so a terminal settle that would retire
it defers until delivery resolves (`defer_terminal_while_outstanding`).
The freed row keeps the same hold: `settle_blocking_publications`
counts a `pending` obligation whose vehicle died or was never minted as
settlement-blocking exactly while a vehicle could still deliver —
attempts unspent, the Work's latest Execution live and
`host_write`-granted, a review actor bound, `ReviewFeedback` usable —
so the settle cannot retire the last Execution that could carry the
re-issue. An unmintable or exhausted row cannot defer (there is no
in-flight effect to wait for, the same rule a denied-grant pending
intent follows). When no live Execution, no review actor, or no grant
exists at commit, the row commits `pending` vehicle-less —
`vehicle_unavailable` in the decision log — and the service pass offers
it every pass, appending the `vehicle_unavailable` decision only once
per unbroken run so the append-only log does not grow with the tick
rate.

Pending obligations minted before #903 keep whatever vehicle their row already names: a legacy `PostComment` vehicle still pending or `unknown` settles through its own receipt (`applied` → `delivered`, absent reconcile → `failed`), and only a failed or dead legacy vehicle is reissued — through the review channel when the frozen binding names a review actor, and through its original publication-role `PostComment` channel when that binding has no review actor, so the upgrade never strands it. A legacy `unknown` vehicle reconciles before any reissue, so an upgrade cannot post both a legacy comment and a review for one obligation.

**Degraded body-only fallback.** When the host refuses the inline-comment
review POST (a definite refusal, not an unknown/lost response), the
adapter retries once with `comments: []` and a deterministic degraded
body: the recorded summary body with the inline finding entries folded
in before the snapshot line under
`Findings not posted inline (host rejected the inline anchors):`
(`publication::degraded_review_body`). The applied receipt carries
`comments_degraded: true`, the digest of that degraded body, and no
inline comments digest. Reconcile identifies either the normal body or
the degraded body (recomputed from the payload), observes the remote
review's actual inline comments, and the own-review poll exclusion
matches both bodies so a degraded self-review is never ingested as
independent evidence. Only a definite refusal triggers the fallback; an
unknown response stays outstanding and reconciles rather than risking a
duplicate post.

## 4. Receipts, retry, supersede, exhaustion

- `applied` → `delivered` (`delivered_seq` recorded). A late `applied`
  receipt on an already-superseded row — the artifact posted before its
  head guard could refuse — still resolves `delivered`: the ledger's
  truth is the posted review, and the `superseded` decision stays in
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

- **No adapter call at verdict commit and no separate inline action.**
  The verdict commit never calls the adapter; delivery is always the
  outbox vehicle, so a post that needs a retry needs no verdict
  re-commit. Anchored findings ride the same `PublishReviewFeedback`
  review POST as its `comments` array rather than adding a second
  delivery contract or a `post_inline_comment` action; `PostComment`
  remains the signal-lane comment vehicle. A definite host refusal of
  the inline-anchor review POST (for example a `path:line` outside the
  reviewed diff) degrades once to a body-only review whose body folds
  the intended inline entries under `Findings not posted inline (host
  rejected the inline anchors):` before the snapshot line; a lost
  `unknown` response is never retried blindly. If the degraded retry is
  also refused, the vehicle fails and follows the bounded reissue /
  exhaustion path. Anchor diff-membership is still validated by the
  host, not locally against a snapshot.
- **No external-comment suppression / already-reported reconciliation.**
  Cross-round verified-fixed lifecycle (#936) reconciles taisan's own
  delivered findings only; human/third-party discussion comments are not
  collected as suppression evidence, so `already_reported` stays `0`.
  GitHub's own outdated marking for moved lines remains the host's
  behavior — taisan closes matching findings through its own bounded
  diff-evidence marker/reply/resolution lifecycle, not by replacing that
  host marking.
- **No cross-change dedup.** Obligations of different changes are
  independent rows; supersedure is scoped to the change the verdict
  names.
