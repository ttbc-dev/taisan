# Review head signals and the upserted status comment

Status: normative design for #334, implemented in
`crates/workloop-core/src/signal.rs` (schema v40), stacked on the
verdict-publication ledger of `docs/review-publication.md` (#312).
Every head-bound review lifecycle transition — arm, launch, settle —
commits a durable signal obligation in the same transaction as the
transition itself; one upserted status comment per change request
tracks the current-head review state; halt/judgment resolutions
publish a comment carrying the decision and an evidence ref. All of
them are obligations, never fire-and-forget posts: delivery is a
bounded retried `HostAction` outbox vehicle exactly like the #312
completion artifact.

Date: 2026-12-21

## 1. Terms

- **Signal obligation** — one durable `review_signals` row asserting
  "this review state must be posted to its change request." It names
  `(repository, change_request, head, artifact)`, the rendered body,
  its current delivery vehicle, and a `pending`/`delivered`/
  `superseded` state — the same lifecycle `review_publications`
  carries (#312), so an undelivered signal is retried by the service
  pass and is never a silent absence.
- **Artifact tag** — the `artifact` column and idempotency key:
  `armed` | `running` | `settled` for the lifecycle signals,
  `status:armed` | `status:running` | `status:settled` for the
  upserted status comment, `resolution:<kind>:<command_id>` for a
  halt/judgment resolution comment.
- **Vehicle** — the outbox intent the obligation currently delivers
  through: `HostAction::PostComment` for signal and resolution
  artifacts, `HostAction::UpsertComment` (new, #334) for the status
  artifact — find the marker comment, patch it when the body differs,
  create it when absent.
- **Upserted status comment** — one issue comment per change request,
  marked `wl-review-status-<change-key>`; each delivered status
  artifact rewrites its body to the newest lifecycle state. The
  per-(head, state) signal comments remain in history untouched —
  superseded heads are never edited away.

## 2. What commits an obligation

| Transition | Commit point | Artifact(s) |
| --- | --- | --- |
| Arm binds a vehicle (`Eval::Armed`) | `arm.rs::evaluate` | `armed`, `status:armed` |
| Review Invocation reports `Running` (vehicle `ready` → `running`) | `work.rs::assess_process` | `running`, `status:running` |
| Terminal review verdict commits (#312 `commit_publication`) | `publication.rs::commit_publication` | `settled`, `status:settled` |
| Accepted halt/judgment resolution Command | `work.rs::decide_attempts` post-apply | `resolution:<kind>:<cmd>` |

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
  (`cancel`, `extend_budget`, `extend_fix_budget`, `acknowledge`,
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

Every artifact body carries a `head:` line (the bound head SHA), a
`run:` line (the run identity above), and a `work:` line; resolution
bodies add `decision:` and `evidence:` lines. A field-presence
contract test covers each artifact type.

- **Signal artifacts** mint a head-guarded `PostComment` vehicle with
  a per-obligation marker (`wl-review-signal-<signal_id>`,
  `wl-review-resolution-<signal_id>`), the same shape the #312
  completion artifact carries.
- **Status artifacts** mint a head-guarded `UpsertComment` vehicle
  with the per-change marker `wl-review-status-<change-key>` — the
  upsert key that names the one status comment per PR. The apply path
  reads `find_comment(marker, author = intent.actor)` — the marker is
  public, so the match binds the posting actor: a foreign comment
  carrying the same marker is never adopted and never patched, only
  our own marker comment counts. Identical stored body → applied
  no-op; different body → `update_comment` patch; absent (or only a
  foreign marker comment) → `comment_on_pull`; listing failure →
  `unknown`. The reconcile read
  settles a marker comment whose stored body differs from the
  recorded payload terminal `Failed` — the marker names the one
  shared status comment, so a different stored body means this
  obligation's write never landed (an earlier artifact's text
  survives); the failed vehicle frees the row and the service pass's
  re-issue re-patches it.

`UpsertComment` requires a comment edit: `GitHubApi::update_comment`
(`PATCH repos/{slug}/issues/comments/{id}`) joins `comment_on_pull`
and `find_comment`; the fixture adapter edits its stored
`PostedComment` in place. The capability gate is `comment_create` —
the comment-write class the host report already declares.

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
- `state_moved` — status artifacts only: a newly committed status
  artifact supersedes pending status rows of the same change under
  an older `(head, state)` — the upserted comment must reflect only
  the newest state. Signal and resolution rows are historical
  artifacts: a newer lifecycle state never retires them.

Signals on superseded heads therefore remain in history as delivered
comments; pending ones close `superseded` — bounded and recorded,
never a silent gap.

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
- **No signal supersede across lifecycle states.** An undelivered
  `armed` artifact never blocks `running`: each `(head, state)`
  artifact is independently guaranteed, and out-of-order delivery is
  bounded because every artifact names its head and state.
- **No resolution fan-out.** Only accepted resolution Commands emit;
  rejections record no obligation.

## 8. Verification plan (development-policy §2)

Contract cases the tests pin:

- arm mints `armed` + `status:armed` obligations bound to the arm's
  resolved head and request id; a replayed arm mints nothing (same
  `signal_id`);
- `Running` on the review Invocation mints `running` +
  `status:running`; a non-review Invocation mints nothing; a
  re-reported `Running` (uncertain recovery) dedupes on the same row;
- a sealed round mints `settled` + `status:settled` with the round id
  in `detail`; inconclusive verdict paths mint `settled` too;
- each accepted resolution Command mints `resolution:<kind>:<cmd>`
  carrying `decision:`/`evidence:` lines and the current-target head;
- `UpsertComment` delivery: absent → create; same body → applied
  no-op; different body → patch in place (remote keeps one comment);
  head moved → failed receipt, row supersedes `head_moved`;
- a second status artifact supersedes the pending first
  (`state_moved`); a delivered one stays delivered;
- receipt hook: `applied` → `delivered`; `failed` → `delivery_failed`
  and the service pass re-mints, bounded by the attempt budget;
- every emitted body carries `head:`/`run:`/`work:`; resolution
  bodies carry `decision:`/`evidence:` (field-presence check).
