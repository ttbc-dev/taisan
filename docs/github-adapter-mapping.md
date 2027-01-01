# GitHub adapter operation and capability mapping

Status: design mapping for the real GitHub repository-host adapter (#17)
against the neutral contract in [repository-host-contract](repository-host-contract.md)
and the executable vocabulary in `workloop-core` (`HostAction`,
`HostCapability`, `NormalizedEffectFact`). This is a mapping from official
API documentation, not evidence of working integration — a candidate
mapping is not a capability declaration, and adapter support remains
unverified until the shared suite and operation-specific live checks
establish it.

The shared conformance suite
(`crates/workloop-github/tests/host_conformance.rs`, rows in
[host-conformance-matrix](host-conformance-matrix.md)) proves modeled
behavior only; nothing here claims a live GitHub capability.

## Operation mapping

Each `HostAction` maps to a distinct GitHub effect with its own durable
action ID and receipt. Multiple API calls never merge into one atomic
effect; if a host requires multi-call execution for one operation, the
adapter must durably identify the constituent effects and preserve
partial receipts before it may advertise the operation.

| `HostAction` | GitHub surface | Required normalized receipt | Failure / unknown semantics |
| --- | --- | --- | --- |
| `push_ref { branch, produced }` | Git protocol `update refs/heads/<branch>` with an exact prior-ref/absent guard (protocol `old-oid` precondition or `--force-with-lease`); the produced head need not descend from the prior | `RefPublished { repository, branch, produced, observed, relation }` — observed ref read back after the write | Guard mismatch or rejected update → `failed`; lost response → `unknown`, reconciled by `action_id` via a fresh ref read (`ls-remote`-equivalent), never a blind retry |
| `open_change_request { source_branch, target_branch, title, body }` | `POST /repos/{owner}/{repo}/pulls` | `ChangeOpened { change, head, source_branch, target_branch }` — `change` binds the repository-scoped stable PR identity (node/database ID), not the display number; `head` is the exact source revision opened | Validation refusal → `failed`; timeout after the request may have landed → `unknown`, reconciled by listing PRs for the recorded head revision under the original binding and matching the intent's target/title/body payload — a pull's head follows its source branch, so a foreign change can reach the recorded revision, and with no recorded push the intent stays `unknown`, never adopted from the branch alone |
| `update_change_request { change, expected_head, … }` | `PATCH /repos/{owner}/{repo}/pulls/{n}` after an immediate head re-read (`GET …/pulls/{n}`) | `MetadataUpdated { change, head, fields_digest }` | Head moved since `expected_head` → abort before writing, `failed` receipt, and a fresh `ChangeHead` observation; the write never lands at a stale target |
| `post_comment { change, expected_head, marker, body }` | `POST /repos/{owner}/{repo}/issues/{n}/comments` after an immediate head re-read | `CommentPosted { change, comment_id, actor, marker, body_digest, target }` — the host's stable comment ID and the authenticated actor | Same head guard as `update_change_request`; a comment is never adopted onto a different head |
| `publish_review_feedback { change, head, body, inline_comments }` | `POST /repos/{owner}/{repo}/pulls/{n}/reviews` with `commit_id` bound to the recorded `head` and `event: COMMENT` (plus the optional `comments` array of inline review comments at `path`/`line`/`side: RIGHT`), after an immediate head re-read | `ReviewPublished { change, review_id, head, body_digest, comments_digest, comments_degraded }` — the host's stable review ID, a digest of the stored body, and a digest of the inline comments actually observed on the remote review (via the findings surface `review_id` + `path`/`line`/`body`) | Head moved → abort before writing, `failed` receipt, fresh `ChangeHead`; a returned review bound to a different `commit_id`, a response body differing from the recorded payload, an observed inline-comment set differing from the payload (missing/extra/mutated), or a missing/unattributable host-reported author → `unknown` (a foreign author records `reviewer_actor_mismatch`); a definite refusal of the inline-anchor POST degrades once to a body-only review carrying the deterministic folded body (`comments_degraded: true`, no inline comments); lost response → `unknown`, never retried blindly — reconciled by the reviews listing matching the normal or degraded body on the bound head, observing the review's actual inline comments, and rejecting comment mismatches; a body-identical review on another head, or two matching reviews, never settles the intent |
| `reply_to_thread { change, thread_id, marker, body }` | GraphQL `addPullRequestReviewThreadReply` — the posted body carries the marker as an HTML-comment envelope, exactly like `post_comment` | `ReplyPosted { change, thread_id, marker, reply_id, body_digest }` — the host's stable comment node ID | An absent thread or one belonging to another change → definite `failed` refusal (the pre-write ownership read fetches no comment page, so a long thread still accepts a reply); a write response whose stored body lacks the marker envelope or differs from the recorded payload, or whose host-reported author is missing/unattributable → `unknown` (a foreign author records `reviewer_actor_mismatch`); lost response → `unknown`, reconciled by the `node(id:)` thread read scanning for the marked reply — a marker with a different stored body or multiple marked replies stays `unknown`; a comment listing that would exceed the first page is indeterminate for a possibly-attempted effect, never a partial prefix |
| `resolve_thread { change, thread_id, head }` | GraphQL `resolveReviewThread`, after the same comment-free thread-ownership check and an immediate head re-read | `ThreadResolved { change, thread_id, target, observed, relation }` — the resolved bit and observed head read back after the write | Head moved → abort before writing, `failed` receipt, fresh `ChangeHead`; a read-back that cannot confirm `resolved` or whose host-reported `resolvedBy` is missing/unattributable → `unknown` (a foreign resolver records `reviewer_actor_mismatch`; the state read does not depend on a complete comment page); lost response → `unknown`, reconciled by the thread read plus observed-head relation |
| `outdate_review_finding { change, publication_id, head, prior_head, finding_key, path?, line?, evidence, reply_marker, resolved_body, unresolved_body }` (#936) | Lists PR review threads (`review_threads`), proves the target thread's original comment is authored by the bound review actor and carries the active finding marker for `finding_key`/`prior_head`/anchor, re-reads the PR head, then `resolveReviewThread` + `addPullRequestReviewThreadReply` on that proven thread only | `ReplyPosted { change, thread_id, marker, reply_id, body_digest }` (plus `ThreadResolved` when the resolution was confirmed under this actor) — a resolved or degraded-unresolved hermes verified-fixed reply | No proven own-authored matching thread → definite `failed`, no write (human/forged markers untouched); head moved → abort before writing, `failed`, fresh `ChangeHead`; a definite resolution refusal degrades to the unresolved reply body/marker; a lost response → `unknown`, reconciled against the thread's own tracking-marker reply and resolution state; a truncated thread listing stays indeterminate |
| `mark_ready { change, expected_head }` | GraphQL `markPullRequestReadyForReview` on the pull's node id, after an immediate head re-read | `ReadyObserved { change, head, observed, relation }` — the post-write draft bit and head a fresh read observes | Head moved → abort before writing, `failed` receipt, fresh `ChangeHead`; an unreported draft bit or missing/unattributable host-reported ready actor is indeterminate, never a guessed state (a foreign ready actor records `reviewer_actor_mismatch`); already non-draft (including a newly opened pull — `POST /pulls` omits `draft`) settles `applied` from the reconcile read with no second write; lost response → `unknown`, reconciled by the pull's draft bit |

A head read is not atomic with the subsequent write: every head-bound
operation re-reads immediately before writing and re-observes afterward.
The fixtures model exactly this guard point.

The `post_comment` body and its marker are separate layers: the body is
opaque to the transport, which appends the intent's marker as a trailing
`<!-- <marker> -->` envelope for reconciliation (`logical_comment_body`
strips exactly that tail before comparing the stored body). A
review-verdict publication is delivered through
`publish_review_feedback` (`pulls/{n}/reviews`, `commit_id` bound to the
verdict head, `event: COMMENT`, optional inline `comments` array on the
same POST) under the configured review role actor, not through
`post_comment`: its body is the hermes shadow-review summary format
(state/verdict/reconciled/snapshot lines) plus the folded
`Findings without a resolvable inline anchor:` section with advisory
`<!-- shadow-review {...} -->` markers, while anchored findings ride
the review's `comments` array as one inline review comment each at
their safe `path:line` on the RIGHT side (#904). Its durable obligation
marker `wl-review-verdict-<publication_id>` stays on the ledger row and
is never appended to the review body or comment. The review reconcile
path matches the exact recorded body on the bound head and verifies the
host-reported author equals the bound review actor (a foreign author
records `reviewer_actor_mismatch`; multiple matches stay indeterminate),
and the applied receipt's body digest and inline comments digest must
match the recorded payload and the inline comments actually observed on
the remote review. A definite refusal of the inline-anchor POST retries
once body-only with the inline findings folded into the deterministic
degraded body (`comments_degraded: true`); reconcile matches either the
normal or degraded body and requires the observed comments to match
(normal: exact payload; degraded: empty). The review-state poll skips a
remote review that matches a recorded publication obligation's exact
body or deterministic degraded body, bound head, and review actor
(taisan's own verdict artifact, not independent review evidence) and
filters that review id's inline comments out of the polled findings
set. When only own prior-head publication reviews
remain, the poll still records the complete-empty stream fact for the
current head; an own review on the poll head itself records nothing.
See [review-publication](review-publication.md) §3.

The upserted review status comment (`HostAction::UpsertComment`,
#334/#902, minted under the review role actor for #926) uses the
transport marker `shadow-status` and its body starts
with the locating `<!-- shadow-status -->` line plus the hidden
`<!-- shadow-status {...} -->` heads marker. The transport appends its
own trailing `<!-- shadow-status -->` envelope; `logical_comment_body`
strips that tail, so the body's leading locating marker keeps
`find_comment`/`update_comment` patching the one status comment per PR in
place. `find_comment` matches only that exact trailing envelope, so a
marker string embedded inside another comment's body (such as a
resolution reason quoting `<!-- shadow-status -->`) is never adopted;
see [review-signals](review-signals.md) §3.1.

The upserted hermes per-head signal (`HostAction::UpsertComment`, #928)
uses the transport marker `shadow-review-head`, mints under the Review
role actor when one is bound (#926 owns the status comment's identity),
and carries `<!-- shadow-review-head {...} -->` as an advisory marker
inside the body; the appended trailing `<!-- shadow-review-head -->`
envelope is the upsert key, so the JSON marker never collides with it
and the one comment per PR is patched in place. Its body shape and
state mapping are in [review-signals](review-signals.md) §3.2.

## Change-request payload derivation (#702)

The stage-2 `open_change_request` mint derives `title` and `body`
deterministically from the approved spec payload; no worker-report field
is consumed.

**Body** is a Markdown template built from allowlisted spec fields only:

```markdown
## Intent

<spec.payload.intent>

## Sources

- <repository> issue <#display_number (issue_id) | issue_id> @ <source_revision> (digest <content_digest>)

## Verification

- `<verification_argv joined with spaces>`

## Required checks

- <required_checks entry>

work: <work_id>
```

- Each `sources` entry renders the repository, display number (or issue
  id when no display number exists), recorded `source_revision`, and
  `content_digest`; each field is bounded to 128 characters with `…`,
  and each rendered list item (source, verification command, required
  check) is bounded to 300 bytes with `…` when longer; a verification
  command is truncated inside its code span so the closing backtick
  fence is always preserved.
- Each `verification_argv` command renders on its own line as a
  CommonMark code span (the fence grows when the command contains
  backticks).
- Empty optional lists (`sources`, `verification_argv`, `required_checks`)
  omit their section entirely; the intent and trailing `work:` line are
  always present.
- The whole body is bounded to 4000 bytes. Truncation is deterministic
  and explicit: a long intent ends with `…` plus `_(intent truncated)_`,
  and a list that cannot fit ends with a `- … (N more <noun> omitted;
  list truncated)` line.
- Fields rendered on a single line (body sections and the derived
  title) flatten embedded control characters to spaces. Only the fields
  above are rendered — no secrets, store paths, or other internal state
  appear.

**Title** is derived from the intent's first line that is non-empty
after normalization:

1. Flatten control characters to spaces, collapse whitespace runs to
   single spaces, and trim trailing sentence punctuation. A line that
   collapses to empty (control-only or punctuation-only) is skipped; if
   no line remains, the title is empty.
2. If the result is at most 70 characters, use it as-is.
3. Otherwise cut at the last whitespace within the first 70 characters
   whose prefix trims to non-empty, else hard-cut at 70, trim trailing
   punctuation, and append `…`. When the first 70 characters are only
   punctuation/whitespace, leading punctuation is skipped and the same
   rule is applied to the remaining text (cut at the last whitespace
   within 70 characters or hard-cut at 70, and append `…` when that
   remaining text still exceeds 70 characters).

The derivation is deterministic for an identical spec, so the action
payload and its `payload_digest` stay stable across re-mints; dedup,
idempotency, and reconciliation behavior are unchanged.

## Read paths

| Read | GitHub surface | Binding requirement |
| --- | --- | --- |
| Repository / branch head | `GET /repos/{owner}/{repo}` (stable `id`), `GET …/git/ref/heads/{branch}` or ls-remote | Identity keys are the repository's stable numeric/node ID; owner/name is display metadata only |
| Change request head/state | `GET /repos/{owner}/{repo}/pulls/{n}` | `head.sha` binds the exact revision; `merged`/`state` is a host fact, never a Core verdict |
| Checks | `GET …/commits/{sha}/check-runs`, commit statuses | Named check identities and conclusions bound to the exact revision examined; missing/unavailable required checks never become passing |
| Reviews / findings | `GET …/pulls/{n}/reviews`, `…/pulls/{n}/comments`, GraphQL review threads | Findings keep their review target and source availability; empty findings are meaningful only with an available source |
| Review thread | GraphQL `node(id:)` on `PullRequestReviewThread` | The thread read binds its owning pull's node id — a foreign thread is a definite absence; a comment listing past the first page is indeterminate, never a truncated prefix reported as whole |
| Issue content | `GET /repos/{owner}/{repo}/issues/{n}` | Admission input: allowlisted issue identity, content revision token (`updated_at` plus content digest), and provenance |
| Issue comments | `GET /repos/{owner}/{repo}/issues/{n}/comments` | Scoped to the repository and stable change-request identity; returns typed comment identities, stored bodies, and host-reported authors (`GitHubApi::issue_comments`, `RemoteIssueComment`) |

## Capability mapping

`HostCapability` is a closed set; an installation declares support per
capability per actor, and support is separate from authorization
(`supported`/`unsupported`/`unknown` × `allowed`/`denied`/`unknown`).
A transient outage is `unknown`, never `unsupported`; a denied mutation
leaves intents `pending`, never a fabricated failure.

| Capability | GitHub surface | Notes for the GitHub adapter |
| --- | --- | --- |
| `repository_read` | `GET /repos/{o}/{r}` | Establishes the stable repository ID used by `RepositoryRef`; rename must not change it |
| `repository_read_metadata` | same endpoint, metadata fields | Display-path/default-branch reads; never an equality key |
| `branch_read` | `GET …/git/ref/heads/{b}`, `GET …/branches/{b}` | Current head object ID for guarded writes and reconciliation |
| `push_ref` | git protocol ref update | The only write path with a compare-and-set precondition; enforce absent/exact-prior-ref at the write boundary |
| `pull_read` | `GET …/pulls/{n}` + list | Change-request reads beyond head state |
| `change_request_create` | `POST …/pulls` | Separate durable effect from `push_ref`; a failed create never overwrites a successful push receipt |
| `change_request_update` | `PATCH …/pulls/{n}` | Head-bound write; guard as above |
| `change_request_read` | `GET …/pulls/{n}` | Head-bound reads feeding `ChangeHead` observations |
| `change_request_list` | `GET …/pulls?head=…` | Reconciliation of `unknown` open effects by recorded source revision |
| `review_read` | `GET …/pulls/{n}/reviews` | Review state for the examined head only |
| `review_findings_read` | reviews + review comments + threads | Preserves old-head evidence and source availability: a complete round is claimed only after the findings surface answered (a review that requests changes counts as a finding); an unread surface records the review `unavailable`, never a clean empty round; an empty review stream with that surface answered is the complete-empty round for the head it examined |
| `comment_create` | `POST …/issues/{n}/comments` | Head-bound write; contract baseline names this `comment_write` — same operation, one mapping |
| `comment_read` | `GET …/issues/{n}/comments` | Mandatory baseline read; typed read-model row `GitHubApi::issue_comments` returning `RemoteIssueComment` rows, declared by `GitHubAdapter::declared_capabilities()`; covered by HC-READ-02 on fixtures declaring `comment_read` and on `adapter-real` |
| `review_feedback` | `POST …/pulls/{n}/reviews` event `COMMENT` with `commit_id` | Executable as `publish_review_feedback` (`HostAction::PublishReviewFeedback`); head-bound; covered by HC-OPT-05 on fixtures declaring it and on `adapter-real` |
| `thread_reply` | GraphQL `addPullRequestReviewThreadReply` | Executable as `reply_to_thread` (`HostAction::ReplyToThread`); the marker envelope reconciles a lost response; covered by HC-OPT-06 on fixtures declaring it and on `adapter-real` |
| `thread_resolve` | GraphQL `resolveReviewThread` | Executable as `resolve_thread` (`HostAction::ResolveThread`) and the verified-fixed lifecycle's `outdate_review_finding`; head-bound; covered by HC-OPT-07 on fixtures declaring it and on `adapter-real` |
| `mark_ready` (`ready`) | GraphQL `markPullRequestReadyForReview` | Executable as `mark_ready` (`HostAction::MarkReady`); head-bound, reconciled by the pull's draft bit; covered by HC-OPT-02 on fixtures declaring it and on `adapter-real` |
| `issue_read` | `GET …/issues/{n}` | Admission source reads with revision/digest provenance |
| `issue_list` | `GET …/issues` / search | Selector-facing enumeration; scoped to allowlisted repositories |
| `checks_read` | check-runs / statuses endpoints | Exact-revision evidence for readiness lanes |
| `checks_write` | `POST …/check-runs`, commit statuses | Adapter-owned status emission; not required by the S1 profile |

## Contract capabilities missing executable operations or capability names

The remaining contract capabilities without an executable counterpart
are listed below. The gap differs per row, so it is named explicitly: a
missing `HostAction` operation variant (writes cannot be authorized), a
missing `HostCapability` name (the installation cannot declare
support), or a missing typed read-model row. A capability name already
in `HostCapability` without a matching `HostAction` variant is
declarable but unusable at the effect boundary. `review_feedback`,
`thread_reply`, `thread_resolve`, and `ready`/`mark_ready` left this
table: `HostAction::{PublishReviewFeedback, ReplyToThread,
ResolveThread, MarkReady}` and the matching `HostCapability` names are
in the vocabulary, `GhCliApi` implements them (#835 — the review-lane
writes `reviewer_preflight` requires), and the `HC-OPT-*` matrix rows
cover them on fixtures that declare them and on `adapter-real` — see
the conformance matrix. `comment_read` also left this table: the
`HostCapability` name exists, the typed read-model row
`GitHubApi::issue_comments` returns `RemoteIssueComment` rows,
`GitHubAdapter::declared_capabilities()` declares it, and the
`HC-READ-02` matrix row covers it on fixtures that declare it and on
`adapter-real`; reads have no `HostAction` by design. The rows that
remain stay explicit-unsupported: an accepted Work requiring them
cannot weaken them into a comment or a review submission (HC-CAP-03).

| Contract capability | Contract set | GitHub surface | Missing executable element | Status |
| --- | --- | --- | --- | --- |
| `inline_comment` | optional extension | `POST …/pulls/{n}/comments` at a validated diff position | `HostAction` variant and `HostCapability` name | Not in vocabulary — position validation against an immutable diff snapshot belongs to the adapter that implements it; review-verdict findings ride `publish_review_feedback`'s inline `comments` array instead (#904) |
| `approve` | optional extension | `POST …/pulls/{n}/reviews` event `APPROVE` | `HostAction` variant and `HostCapability` name | Not in vocabulary — requires independently observable evidence and actor-eligibility proof |
| `request_changes` | optional extension | `POST …/pulls/{n}/reviews` event `REQUEST_CHANGES` | `HostAction` variant and `HostCapability` name | Not in vocabulary — host-native decision, not ordinary criticism |

## Identity scoping

- `RepositoryRef` = configured host instance + GitHub's stable repository
  `id` (numeric/node ID). Owner/name paths and renames are display
  metadata; Enterprise instances never collide on shared numbers.
- `ChangeRequestId` = the PR's stable node/database ID scoped to the
  repository — never the display number.
- `HostActorRef` = host instance + stable user/app-bot ID; a login rename
  is display metadata.
- Observation delivery dedup = `(host instance, adapter source, delivery
  GUID)`; the same delivery ID under a different configured source is a
  distinct identity, not a duplicate.
- A delivery event ID must be unique per distinct subject observation:
  dedupe is global per `(host instance, adapter source, event id)` and
  the observation's subject Work is not part of the key, so an ID reused
  across subjects drops the later subject's fact as a duplicate. Poll
  paths that read state shared by several Works (a target-branch head,
  a shared source issue) must scope the ID by subject — e.g.
  `branch:{work}:{branch}:{sha}` — while a single subject's unchanged
  re-poll keeps deduplicating under the same ID.
- The same SHA or review ID on another change request is not
  interchangeable evidence: every receipt and observation keeps its
  recorded repository/change binding (HC-SCOPE-01).

## What this mapping does not claim

- No live GitHub call was made for this document; it is the adapter
  author's contract checklist, not integration evidence.
- Fixture passes support modeled contract behavior only.
- Live capability claims require the separately authorized live checks
  the contract specifies; approval/readiness claims additionally require
  actor-eligibility evidence.
