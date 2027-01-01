# Review head signals and the upserted status comment

Status: normative design for #334, with the upserted status comment
rendered in the hermes shadow-status format for #902 and posted under
the review role's bound actor with hermes wording parity for #926, and
the upserted hermes `shadow-review-head` signal added for #928,
implemented in `crates/workloop-core/src/signal.rs`,
`crates/workloop-core/src/shadow_status.rs`, and
`crates/workloop-core/src/shadow_review_head.rs` (schema v40), stacked
on the verdict-publication ledger of `docs/review-publication.md`
(#312).
Every head-bound review lifecycle transition — arm, launch, settle —
commits a durable signal obligation in the same transaction as the
transition itself; one upserted status comment per change request
tracks the current-head review state; halt/judgment resolutions
publish a comment carrying the decision and an evidence ref. All of
them are obligations, never fire-and-forget posts: delivery is a
bounded retried `HostAction` outbox vehicle exactly like the #312
completion artifact.

Date: 2026-12-21 (status comment format aligned with the hermes
shadow-status comment format for #902 on 2026-12-29; wording and
review-role posting aligned for #926 on 2026-12-31; shadow-review-head
comment added for #928 on 2026-12-31)

## 1. Terms

- **Signal obligation** — one durable `review_signals` row asserting
  "this review state must be posted to its change request." It names
  `(repository, change_request, head, artifact)`, the rendered body,
  its current delivery vehicle, and a `pending`/`delivered`/
  `superseded` state — the same lifecycle `review_publications`
  carries (#312), so an undelivered signal is retried by the service
  pass and is never a silent absence.
- **Artifact tag** — the `artifact` column and idempotency key:
  `armed` | `running` | `settled` for the append-only lifecycle
  signals,
  `status:armed:<arm_id>` | `status:running:<request_id>` |
  `status:settled:<publication_id>[:<n>]` | `status:judgment:<command_id>` |
  `status:head[:<n>]` for the upserted hermes shadow-status comment,
  `head:armed:<arm_id>` | `head:running:<request_id>` |
  `head:settled:<publication_id>[:<n>]` for the upserted hermes
  `shadow-review-head` comment (#928), and
  `resolution:<kind>:<command_id>` for a halt/judgment resolution
  comment. The settled status key includes the verdict
  publication id so a same-head verdict publication change (for
  example finding-count growth or a pass/findings switch) commits a
  fresh status obligation whose upsert refreshes the one comment
  instead of replaying the older verdict body. A duplicate same-head
  verdict publication (same `publication_id`, including an identical
  clean pass or identical finding set through `seal_round`'s idempotent
  early return) re-settles an in-progress comment with a fresh
  `status:settled:<publication_id>:<n>` episode, so a later same-head
  review attempt's `InProgress` state is not left behind. Because the
  `shadow-review-head` comment is one upserted comment per change shared
  across heads, the same duplicate verdict re-seal also restores it when
  the newest non-superseded `head:*` row belongs to another head or still
  renders `in_progress` (for example after a head revert whose
  `ChangeHead` refresh emits only `status:head`), minting a fresh
  `head:settled:<publication_id>:<n>` episode unless the recorded head
  evidence already moved the target head past. An accepted
  `judge-findings` decision commits `status:judgment:<command_id>` so
  the open-findings table closes dismissed/accepted rows immediately
  (a later re-decision is another command id and refreshes again).
  Each review attempt keys its in-progress status by its own identity
  (`status:armed:<arm_id>`, `status:running:<request_id>`), so a later
  review attempt on the same head mints a fresh pending status
  obligation that supersedes the pending status row and refreshes the
  single comment to the in-progress state. An
  observed `ChangeHead` for a tracked change commits `status:head[:<n>]` when
  no live status artifact already tracks that head, giving the
  new-head `Stale`/`FixPending` states a concrete emit point. A same-head
  re-seal whose verdict and findings_count are unchanged hits the
  existing verdict publication's early return and keeps its stored
  status body (the same-count limitation in
  [review-publication](review-publication.md) §3).
- **Vehicle** — the outbox intent the obligation currently delivers
  through: `HostAction::PostComment` for signal and resolution
  artifacts under the publication role, `HostAction::UpsertComment`
  (#334/#902/#928) for the status and head artifacts — find the marker
  comment, patch it when the body differs, create it when absent. The
  shadow-status and shadow-review-head comments mint under the
  configured Review actor (#926/#928): status posts under the review
  role's bound actor with the pre-#926 publication-role fallback
  preserved for already-recorded obligations only, while head mints
  under the Review actor (the identity hermes converge trusts for a
  head signal) and falls back to the publication actor only for legacy
  bindings with no Review actor.
- **Upserted status comment** — one issue comment per change request
  and posting actor, located and patched by the hermes
  `<!-- shadow-status -->` marker (transport marker `shadow-status`)
  under the review role actor (#926); each delivered status artifact
  rewrites its body to the newest lifecycle state and the latest
  verdict's shadow-status readout.
- **Upserted head comment** — one issue comment per change request,
  located and patched by the hermes `<!-- shadow-review-head {...} -->`
  marker (transport marker `shadow-review-head`); each delivered head
  artifact rewrites its body to the newest per-head automation signal
  (`in_progress`, `reviewed`, or `error`). It is a separate comment
  from the shadow-status readout and never replaces the append-only
  lifecycle comments. The per-(head, state) signal
  comments and resolution comments remain in history untouched —
  superseded heads are never edited away. Comments posted before #902
  under the legacy `wl-review-status-<change-key>` marker are
  historical and are not adopted by the new marker. A publication-actor
  `<!-- shadow-status -->` comment from before #926 is historical in
  the same way: the review-actor upsert never adopts or edits a foreign
  actor's marker comment, so an operator may remove the old comment;
  the review actor's comment is the active one after migration.

## 2. What commits an obligation

| Transition | Commit point | Artifact(s) |
| --- | --- | --- |
| Arm binds a vehicle (`Eval::Armed`) | `arm.rs::evaluate` | `armed`, `status:armed:<arm_id>`, `head:armed:<arm_id>` |
| Review Invocation reports `Running` (vehicle `ready` → `running`) | `work.rs::assess_process` | `running`, `status:running:<request_id>`, `head:running:<request_id>` |
| Terminal review verdict commits (#312 `commit_publication`) | `publication.rs::commit_publication` | `settled`, `status:settled:<publication_id>`, `head:settled:<publication_id>` |
| Accepted `judge-findings` Command | `work.rs::emit_resolution_signal` post-apply | `resolution:judge_findings:<cmd>`, `status:judgment:<cmd>` |
| Observed `ChangeHead` while status tracking exists, the latest committed status does not track that head, and the Work has a nonterminal Execution | `work.rs::assess`, `arm.rs::arm_review_tx` (direct arm head claim) | `status:head[:<n>]` |
| Accepted halt resolution Command | `work.rs::decide_attempts` post-apply | `resolution:<kind>:<cmd>` |

Dedup is on `(repository, change_request, head, artifact)`, enforced
by the `one_signal_per_artifact` unique index and mirrored in the
deterministic `signal_id`. Re-emission — a replayed observation, a
re-entered settle path, a re-attempted command attempt — addresses
the existing row and mints nothing.

The run identity each artifact carries:

- `armed`/`running`: the review Invocation request id
  (`<execution>:inv:<n>`).
- `settled`: the arm-recorded review request id for the same
  change+head when one exists — the `<execution>:inv:<n>` the
  `armed`/`running` signals carry — else the verdict's Execution id;
  the sealed round id rides `detail` when one exists.
- `resolution:<kind>:<cmd>`: the resolved Execution id for the
  resolutions that name one (`resume`/`retry`), else the Work id
  (`cancel`, `extend_budget`, `extend_fix_budget`, `extend_transport_budget`, `acknowledge`,
  `acknowledge_many`, `judge_findings`, `release_judgment`); `detail`
  carries the evidence ref — the round and judgment id for
  `judge_findings`/`release_judgment`, the acknowledged Attention
  scope and class for `acknowledge_many`, and the command id plus the
  named record (execution / attention / work) for the other halt
  resolutions. A Work-scoped `acknowledge_many` mints
  `resolution:acknowledge_many:<command_id>`; the work-less scope has
  no Work to bind an obligation to and mints none.

The run-identity lookups bind through the arm ledger, which keeps one
row per `(repository, change_request)` — a re-arm under a newer head
rewrites that row's `armed_request_id`/`resolved_head`. The lane's
single-arm-per-change rule means a live review Invocation always
finds its own arm row; a still-running Invocation whose arm row was
re-armed falls back to the caller's fallback id rather than inherit
another run's identity.

## 3. The artifacts and their vehicles

Every non-status, non-head (lifecycle signal and resolution) artifact
body carries a `head:` line (the bound head SHA), a `run:` line (the
run identity above), and a `work:` line; resolution bodies add
`decision:` and `evidence:` lines. A field-presence contract test covers
those artifact types. The `status:*` artifact uses the hermes
shadow-status body (§3.1) and the `head:*` artifact uses the hermes
shadow-review-head body (§3.2) instead; their heads travel in their
markers and visible lines, while run and work identity remain on the
`review_signals` row and the `WorkDetailView.signals` projection (the
hermes shapes carry only head/verdict/snapshot/state fields, not
run/work lines).

- **Signal artifacts** mint a head-guarded `PostComment` vehicle with
  a per-obligation marker (`wl-review-signal-<signal_id>`,
  `wl-review-resolution-<signal_id>`), the same shape the #312
  completion artifact carries, under the `publication` role's bound
  actor and credential slot. The append-only lifecycle signal comments
  (`review armed|running|settled on head ...`) and resolution comments
  keep this body and marker shape unchanged (#902).
- **Status artifacts** mint a head-guarded `UpsertComment` vehicle
  with the `shadow-status` marker — the upsert key that names the one
  status comment per PR — under the `review` role's bound actor and
  credential slot (#926, the review bot identity, so the comment is
  authored by that role rather than the publication role). A binding
  with no review actor mints no status vehicle and never falls back to
  the publication actor. A pre-#926 pending/failed status obligation
  whose frozen binding has no review actor is the upgrade exception
  (same shape as #903's legacy verdict channel): it is identified by
  a publication-role `UpsertComment` intent linked to that obligation
  (`action_id` or the obligation's minted/reissued decision reason) or
  a pre-#926 `vehicle_unavailable` decision, and reissues through its
  original publication-role upsert channel so the upgrade does not
  strand it. A new obligation on the same legacy Work carries neither
  link and still never falls back.
  The apply path reads
  `find_comment(marker, author = intent.actor)` — the marker is
  public, so the match binds the posting actor: a foreign comment
  carrying the same marker is never adopted and never patched, only
  our own marker comment counts. Identical stored body → applied
  no-op; different body → `update_comment` patch; absent (or only a
  foreign marker comment) → `comment_on_pull`; listing failure →
  `unknown`. The reconcile read settles a marker comment whose stored
  body differs from the recorded payload terminal `Failed` — the
  marker names the one shared status comment, so a different stored
  body means this obligation's write never landed (an earlier
  artifact's text survives); the failed vehicle frees the row and the
  service pass's re-issue re-patches it.

### 3.1 The hermes shadow-status body (#902)

The status artifact body is derived at commit time from the recorded
transition and the latest non-superseded verdict publication, and stored
on the signal row so retries and reissues reuse identical bytes:

```text
<!-- shadow-status -->
<!-- shadow-status {"current_head":"<sha>","verdict_head":"<sha>"} -->
🤖 **Shadow review status** — head `<sha12>` · updated <RFC3339 UTC>

**<headline>**
<explanation>

| Severity | Finding | Thread |
|---|---|---|
| <icon> <severity> | <position> — <summary> | <thread id or —> |

Reconciled: <posted> posted · <still-open> still-open · <verified-fixed> verified-fixed · <kept-open> kept-open · <already-reported> already-reported[ · <withheld> inconclusive withheld]

Next: <next>

<sub>verdict `<verdict sha12>` · snapshot `<snapshot sha12>` · latest evidence head `<current sha12>`</sub>
```

- The first line is the exact `<!-- shadow-status -->` locating
  marker; the second is the machine-readable heads marker carrying
  canonical JSON with `current_head` and (when a verdict exists)
  `verdict_head`. Both marker payloads use the same escaping as the
  verdict markers (`<`, `>`, `@`, `-` unicode-escaped) so untrusted
  values cannot forge a comment or a CommonMark-invalid `--` sequence.
- The header renders the first 12 chars of the current head and the
  commit timestamp (`updated <ts>`); the timestamp is the transition's
  recorded time and does not change on retry.
- Headline states: `✅ No open findings — merge-ready candidate`
  (clean), `🔴 N finding(s) open at this head` (open), `🟡 Findings
  addressed — re-review pending`, `⏳ Review in progress on this
  head`, `⚪ Review inconclusive on this head — retry on the next
  dispatch`, and `⚪ New head — review not yet dispatched`. The
  Next lines follow the hermes per-state wording (`nothing to chase —
  land the PR or keep working; any later finding appears as a fresh
  thread.` for clean, fresh threads for a pending re-review, and the
  matching wait/retry/dispatch lines for the other states). State
  derivation: an
  in-flight (`armed`/`running`) transition dominates — including a
  same-head re-review — and renders `⏳ Review in progress on this
  head`; otherwise an `inconclusive` verdict dominates; a completed
  verdict on the live head is clean/open by its open count; on a moved
  head addressed findings (`findings_count > 0` with zero open) render
  `FixPending`, otherwise the new-head `Stale` state. No verdict with
  no in-flight transition is the new-head state; its explanation says
  no verdict has been recorded for the head yet and never claims the
  head moved. The refreshed events make all six states reachable: a
  judged finding updates open/clean immediately; a moved head
  refreshes `Stale` (or `FixPending` when the prior verdict's findings
  are all closed); a later review attempt on the same head refreshes
  `InProgress`, and an accepted judgment while an armed/running review
  on that head is outstanding preserves `InProgress` instead of
  superseding it with the verdict readout.
- The displayed verdict is the newest non-superseded verdict
  publication for the status head when one exists (a reverted head
  shows its own valid earlier verdict); otherwise it is the newest
  non-superseded publication across the change, in commit/insertion
  order (never ranked by the mutable `recorded_seq` or by round
  presence, so a newer round-less `inconclusive` publication or a
  publication on a not-yet-observed head wins over older publications).
- The open-findings table lists the latest verdict publication's
  sealed-round occurrences whose newest recorded decision is not
  `accept` or `dismiss` (`fix`, `wait`, and undispositioned
  occurrences stay open), in recorded order. Each row renders its
  category/severity icon + text, `position — summary`, and the recorded
  `thread_id` (never a fabricated URL). Untrusted fields use the
  same plain-text sanitization as the verdict artifact (line-shape
  controls, HTML, GFM punctuation, and autolink/mention triggers are
  neutralized; raw `|` is escaped so a finding cannot break the
  table). At most 20 rows and 200 chars per rendered table field (after pipe escaping) are rendered, and
  the whole body stays within 60000 chars; omitted rows end with
  `_… N of M open-finding row(s) omitted to fit the comment size
  limit._`.
- The **Reconciled line** renders only when the status displays a
  verdict publication: `posted` maps to the publication's
  `findings_count`, the four reconciliation counters come from the
  publication's recorded `reconciled_counts`, and
  `· N inconclusive withheld` is appended only when N > 0 (a zero
  withheld count is omitted per #926). No reconciliation state is
  invented when no verdict exists.
- The footer maps hermes evidence fields onto taisan data: `verdict`
  is the first 12 hex chars of the committed publication's
  `verdict_sha256` (legacy rows without it fall back to the verdict
  artifact digest), `snapshot` is the first 12 hex chars of the
  publication's `snapshot_sha256` digest (legacy rows fall back to the
  `review-snapshot-<sha12>` id's digest part, then the sealed round
  id), and `latest evidence head` is the current head's first 12
  chars. A moved-head status with open rows notes that the rows belong
  to the older verdict's head.
- If the latest verdict is on a different head than the status
  artifact, the hidden heads marker carries both heads (`current_head`
  is the status head and `verdict_head` the verdict examined head);
  the visible header shows the current head and the moved-head note
  names the older verdict head. The status artifact remains head-guarded
  by `expected_head` (`current_head`) on its upsert vehicle, so a
  stale-head status write fails the guard instead of overwriting a
  live-head readout.

`UpsertComment` requires a comment edit: `GitHubApi::update_comment`
(`PATCH repos/{slug}/issues/comments/{id}`) joins `comment_on_pull`
and `find_comment`; the fixture adapter edits its stored
`PostedComment` in place. The capability gate is `comment_create` —
the comment-write class the host report already declares. The live
transport appends its own trailing `<!-- shadow-status -->` marker
envelope to the body; reconciliation strips exactly that tail before
comparing the stored body, so the leading locating marker in the body
is never mistaken for the envelope. Marker lookup also matches only
that exact trailing envelope: a `<!-- shadow-status -->` string quoted
inside another same-actor comment body (for example an
operator-supplied resolution reason) is never adopted or patched as
the status comment.

### 3.2 The hermes shadow-review-head body (#928)

The head artifact body is derived at commit time and stored on the
signal row so retries and reissues reuse identical bytes:

```text
🤖 **Shadow review** — machine-generated candidate findings (advisory; not a merge gate).

`<sha12>` — **reviewed**, <N> finding(s) discovered reported.

<!-- shadow-review-head {"at":"<RFC3339 UTC>","findings":<N>,"sha":"<full head>","state":"reviewed"} -->
```

- The heading is the same advisory heading as the verdict summary.
- Visible lines match coding-worker's head-signal vocabulary:
  - `in_progress`: `` `<sha12>` — **in progress**: a shadow review is
    running on this head. `` (armed and running transitions);
  - `reviewed`: `` `<sha12>` — **reviewed**, <N> finding(s) discovered
    reported. `` (settled `pass` with 0; settled `findings` with the
    recorded `findings_count`);
  - `error`: `` `<sha12>` — **error**: <reason> `` (settled
    `inconclusive`; the bounded reason states that no completed review
    verdict covers the head).
- The marker payload is canonical single-line JSON with `sha` (the
  full transition head verbatim, never truncated — `CommitRevision`
  bounds the opaque object id and exact-head automation must equate it
  to the reviewed revision), `state` (`in_progress` | `reviewed` |
  `error`), `findings` on `reviewed`, `reason` on `error`, and `at`
  (the transition's commit time as RFC3339 UTC seconds, matching the
  shadow-status header). `<`, `>`, `@`, and `-` are unicode-escaped so
  payload data cannot forge markup, mentions, or a CommonMark-invalid
  `--` sequence; the reason is sanitized and bounded to 300 chars and
  never emits a second marker or comment close.
- Decision on the existing lifecycle surfaces: the append-only
  `review armed|running|settled on head ...` comments stay as the
  operational history, the `shadow-status` comment stays the
  human-facing readout, and this comment is the hermes-compatible
  automation signal. They coexist; no existing marker/body changes.
- A settled head artifact always displays the newest non-superseded
  verdict publication for its exact head (never another head's verdict
  and never regressing to an older keyed publication when a newer
  same-head verdict exists); a keyed `head:settled:<publication_id>`
  tag keys the episode/dedup, while a bare `head:settled` tag resolves
  the same newest same-head verdict rather than falling through to
  `in_progress`. A head with no live verdict publication of its own
  renders `error`.
- Counts come from the durable verdict publication row, never from
  currently-open findings, so a later judgment never rewrites a
  `reviewed` head signal. Taisan emits no hermes `skipped` state: its
  inconclusive verdict carries no persisted failure-kind reason, so it
  maps to `error` rather than fabricating a skip reason (both states
  are non-`reviewed` to consumers). `posted`/`suppressed` are omitted
  for the same reason.
- Delivery uses `UpsertComment` with marker `shadow-review-head` under
  the configured Review actor when one is bound (else the legacy
  publication actor). Because a Review-role comment is an advisory
  review-lane effect, a pending, failed, or unknown head signal never
  holds terminal settlement: the settlement-blocking signal set excludes
  `head:*` and `settlement_blocking_actions` excludes advisory
  review-lane intents (`is_advisory_review_effect`, #320) as well as
  any `shadow-review-head`-marked upsert (covering the legacy
  publication-role fallback), so neither the obligation row nor its
  host-action intent defers the terminal outcome; the bounded service pass still retries it while a live
  Execution can carry the vehicle. On a duplicate-verdict resettle,
  the `status:*` and `head:*` classes are checked and re-settled
  independently, so a `status:head` refresh leaving one class inert
  cannot strand the other in `in_progress`. The head class inspects the
  newest non-superseded `head:*` row across the whole change (the single
  shared comment's current rendering), so an in-progress or other-head
  rendering left by another head's delivered signal is restored to the
  target verdict; a target head the recorded evidence already moved past
  is not resettled. The live transport appends its trailing
  `<!-- shadow-review-head -->` envelope; `find_comment` matches only
  that exact tail, while the body's own marker carries JSON and is
  never mistaken for the envelope. The marker lookup binds the posting
  actor, so a foreign comment with the marker is never adopted. The
  upsert vehicle is head-guarded by the artifact head; identical
  stored body is an applied no-op, a different body patches in place.
- The content is the stored artifact body; a retry or service reissue
  reuses it unchanged (including `at`).

## 4. Supersede rules

- `head_moved` — every artifact kind: recorded head evidence proving
  the row's head moved-past — a `ChangeHead` recorded it current and
  a later one recorded a different head — means the head-guarded
  vehicle can never land. Mere inequality is not staleness: an
  artifact for a head newer than anything yet recorded is the
  freshest claim, keeps `pending`, and lets the vehicle's
  `expected_head` guard arbitrate at post time, the same as #312.
  Applies at commit (moved-past siblings retire pending rows) and in
  the service pass.
- `state_moved` — upsert artifacts, within class only: a newly
  committed status artifact supersedes pending status rows of the same
  change on the same head, and a newly committed head artifact
  supersedes pending head rows on the same head — each upserted comment
  reflects only its class's newest state/verdict rendering. Status
  rows never retire head rows and head rows never retire status rows. A same-head verdict publication change
  carries a new `status:settled:<publication_id>` artifact, so it
  refreshes the comment instead of returning the older verdict's stored
  body (a same-count, same-verdict re-seal keeps the existing
  publication and body).
  Signal and resolution rows are historical artifacts: a newer
  lifecycle state never retires them.

Signals on superseded heads therefore remain in history as delivered
comments; pending ones close `superseded` — bounded and recorded,
never a silent gap. `head_moved_past` treats the latest recorded
`ChangeHead` as current, so re-observing a previously moved-past
revision and making it the latest head is not stale: its history
includes older status rows, but only the latest committed status
artifact that is not superseded counts as tracking a head (a late
stale-head status row inserted Superseded does not hide the live row),
so `status:head` refreshes the
single comment for the reverted head rather than leaving the
intermediate head rendered. Each revisit episode names a distinct
`status:head[:<n>]` artifact (`status:head` first, `status:head:2`,
`status:head:3`, … on later visits) so the `(change, head, artifact)`
dedup never replays an earlier visit's stored body.

## 5. Receipts, retry, exhaustion

`note_signal_receipt` hooks `reconcile_intent` beside
`note_publication_receipt` — `applied` → `delivered`;
`failed`/`unsupported`/`retired` → `delivery_failed` frees the row
for re-issue; a late `applied` on a superseded row still resolves
`delivered` (the posted comment is the truth). The bounded service
pass `service_review_signals` rides run-loop phase 6 after
`service_review_publications`, re-minting dead vehicles under the
Work's live `host_write` Execution bounded by
`work.policy.max_review_publication_attempts` — the same re-issue
budget the verdict artifacts debit.

## 6. Query surface

`WorkDetailView.signals` projects each obligation's artifact tag,
head, state, attempts, `last_failure`, vehicle, and marker — the
queryable pending/delivered/superseded state for every artifact
class. `review_signal_decisions` is the append-only audit log
(`committed`, `vehicle_minted`, `vehicle_unavailable`, `delivered`,
`delivery_failed`, `reissued`, `superseded`, `exhausted`).

## 7. What this deliberately does not do

- **No new remote surface.** Signals are issue comments; the status
  artifact edits a comment in place. No checks, labels, or review
  bodies.
- **Posting identity, PR review channel, inline comments.**
  The shadow-status comment posts under the bound review actor (#926)
  and the shadow-review-head comment mints under that Review actor
  (falling back to the publication actor only for legacy bindings with
  no Review actor, #928); verdict publications moved to PR reviews under
  the review role (#903) and anchored findings to inline review
  comments on the same review (#904). The hermes watcher accepting the
  taisan actor/marker is a hermes-setup cross-repo follow-up.
- **No same-count status refresh.** A same-head re-seal whose verdict
  and `findings_count` are unchanged keeps the existing verdict
  publication and stored status body (the same-count limitation in
  `docs/review-publication.md` §3).
- **No signal supersede across lifecycle states.** An undelivered
  `armed` artifact never blocks `running`: each `(head, state)`
  artifact is independently guaranteed, and out-of-order delivery is
  bounded because every artifact names its head and state.
- **No resolution fan-out.** Only accepted resolution Commands emit;
  rejections record no obligation.

## 8. Verification plan (development-policy §2)

Contract cases the tests pin:

- arm mints `armed` + `status:armed` + `head:armed` obligations bound
  to the arm's resolved head and request id; a replayed arm mints
  nothing (same `signal_id`);
- `Running` on the review Invocation mints `running` +
  `status:running` + `head:running`; a non-review Invocation mints
  nothing; a re-reported `Running` (uncertain recovery) dedupes on the
  same row;
- a sealed round mints `settled` + `status:settled:<publication_id>` +
  `head:settled:<publication_id>` with the round id in `detail`;
  inconclusive verdict paths mint `settled` too; a same-head
  verdict publication change mints a fresh publication-keyed status
  obligation and supersedes the older pending status row (a same-count
  re-seal keeps the existing publication/body);
- each accepted resolution Command mints `resolution:<kind>:<cmd>`
  carrying `decision:`/`evidence:` lines and the current-target head;
- `UpsertComment` delivery: absent → create; same body → applied
  no-op; different body → patch in place (remote keeps one comment);
  head moved → failed receipt, row supersedes `head_moved`; the status
  marker is `shadow-status` and the live adapter patches the same
  comment even though the body starts with the locating marker;
- a second status artifact supersedes the pending first
  (`state_moved`); a delivered one stays delivered; a same-head verdict
  publication change writes a fresh pending status obligation so the
  upserted comment body reflects the newer verdict;
- receipt hook: `applied` → `delivered`; `failed` → `delivery_failed`
  and the service pass re-mints, bounded by the attempt budget;
- every non-status, non-head emitted body (append-only lifecycle and
  resolution artifacts) carries `head:`/`run:`/`work:`; resolution
  bodies carry `decision:`/`evidence:` (field-presence check); the
  `status:*` and `head:*` artifacts render the hermes shapes instead;
- status artifacts render the hermes shadow-status shape with the
  two marker lines, header timestamp, headline and Next wording for
  every derived state, bounded open-findings table filtered by
  recorded accept/dismiss decisions, the Reconciled line (withheld
  only when >0), and the verdict/snapshot-digest/latest-evidence
  footer; the status vehicle mints under the review role actor and
  never falls back to publication when that role is unbound;
  untrusted fields stay plain text and the stored body is reused
  unchanged across retries; lifecycle and resolution signal comments
  keep their pre-#902 body and markers and the publication actor;
- an accepted `judge-findings` command commits a
  `status:judgment:<command_id>` refresh whose table closes the judged
  occurrences (keeping `InProgress` while a same-head review is still
  outstanding); an observed new head commits `status:head[:<n>]`,
  reaching the `Stale` and `FixPending` headlines, while a head already
  tracked by a live status artifact does not mint a duplicate refresh;
- a duplicate same-head verdict publication—including an identical
  clean pass or finding set that hits `seal_round`'s idempotent early
  return—re-settles an in-progress comment with a fresh
  `status:settled:<publication_id>:<n>` episode and a fresh
  `head:settled:<publication_id>:<n>` head episode;
- a duplicate same-head verdict re-settles the head comment even when
  only the head class was left in-progress (status already left it) or
  when the newest head-class row belongs to another head (a reverted
  head's shared comment restores this verdict), while a pending, failed,
  or unknown advisory head signal/action intent never defers terminal
  settlement (`failed_advisory_head_signal_does_not_hold_the_terminal_settle`,
  `advisory_head_intents_are_not_settlement_blocking_actions`,
  `legacy_failed_head_signal_records_advisory_warning_without_pause`);
- the shadow-review-head body renders the hermes shape for
  in_progress/reviewed (0 and N findings)/error, preserves the full head
  SHA verbatim in the marker (including long/escaped opaque ids), escapes
  and bounds untrusted fields, mints its upsert vehicle under the Review actor
  (publication fallback on legacy bindings), supersedes head rows only
  within class, skips vehicles for moved-past heads, reissues failed
  head vehicles with the stored body unchanged, and patches one
  `shadow-review-head` comment across same-head verdict changes in the
  fixture adapter.
