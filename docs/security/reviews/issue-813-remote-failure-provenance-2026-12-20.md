# Per-change security review — issue #813 (remote failure provenance on the cloud-review lane)

- **Reviewed head**: `0fe4d715` + this commit on `issue-813-agent` —
  the `origin/main...HEAD` diff as of 2026-12-21 (the record itself
  rides the immediately following commit).
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus the machine self-review
  round (verdict `CHANGES_REQUESTED`, 1 major / 2 minor) —
  dispositions recorded below.
- **Scope**: `crates/taisan-worker-cloud-review/src/lane.rs`
  (`interpret_collected` and the new `remote_failure` classification
  helpers — `finish_cloud_review`, `terminal_failure`,
  `detail_kinds`, `note_kind`, `kind_token`, `failure_provenance`,
  `clip_field`, `text_has_auth_marker`, `contains_status_code`,
  `attempts_evidence`/`AttemptEvidence`, `event_evidence`/
  `EventEvidence`, `read_window`), and the outcome-mapping rows in
  `docs/cloud-review-shim.md`.
- **Required tier**: `review-policy.md` "Review required", final item —
  the diff adds a new file-read path over a Worker-visible tree:
  `results_dir/attempts/*/events.jsonl` (collected cloud-review
  results) is read for the first time, where only `status.json` and
  `verdict.json` were read before.

## Verdict

**Approve.** No claimed invariant weakens. The new read path applies
the repo's never-follow convention identically to the existing
`read_bounded` (`main.rs:476-494`): `symlink_metadata` plus a
regular-file gate before open, a byte bound on the read window, and
no path construction beyond the collected results directory. The
classification change itself only *narrows* which remote failures earn
a transient retry — `auth_unavailable` and `provider_refused` park
rather than re-dispatch — so the diff cannot widen any effect.

## Claims checked at the settling code

- **The events read refuses symlinks, special files, and unbounded
  bodies.** `read_window` (`lane.rs:1373-1387`) gates on
  `symlink_metadata` + `is_file()` before `File::open`, then reads at
  most `MAX_ATTEMPT_EVENTS_BYTES` (512 KiB) via `Read::take` — a
  planted symlink or FIFO contributes no evidence and is never
  followed or blocked on (covered by the symlink case in
  `attempt_events_recover_auth_provenance`). An over-cap file yields
  its first bounded window rather than an error — correct for an
  evidence scan, which needs no complete body.
- **The walk is bounded and cannot escape the results directory.**
  `attempts_evidence` enumerates `results/attempts/` entries for
  metadata only, retains just the `MAX_ATTEMPT_DIRS` (16)
  lexicographically-smallest real directories in a bounded heap, and
  reads only the fixed `events.jsonl` name inside each — no
  remote-supplied path segment is ever joined. Attempt *directories*
  are gated the same way `copy_tree` gates each level
  (`file_type().is_dir() && !is_symlink()`), so a symlinked
  intermediate is skipped, never descended.
- **Absent or unreadable evidence fails open to the *prior* class,
  never to a more privileged one.** Every `Err`/absent path in the
  scan yields `false`, which can only keep the conservative
  `provider_unavailable` transient classification — a missing
  `attempts/` tree (when `collect` does not download it) reproduces
  the pre-change behavior exactly. The `attempts` root itself is
  gated by `symlink_metadata` before `read_dir` — a symlinked root is
  never followed out of the collected tree.
- **Remote prose cannot forge log lines or smuggle unbounded
  content.** `failure_provenance` clips `status.detail`/`verdict.note`
  to `MAX_PROVENANCE_CHARS` (192) each through `clip_field`
  (`lane.rs:1083-1089`), which maps ASCII control characters to
  spaces —
  a remote cannot inject fake `runtime.log` lines into the durable
  `WorkerReport` diagnostic the log tail feeds
  (`workloop-exec/src/report_v2.rs:139-162`, bounded to
  `DETAIL_TAIL_BYTES`). The remote `outcome`/`result` strings inside
  the `what` label pass the same clip (`remote_failure`'s first
  line), so no remote string reaches the log unfiltered. Every kind
  token — from `error_class`, `failure.class`/`failure.kind`, the
  `(kinds: …)` list, and the note tail — passes `kind_token`
  (`lane.rs:1049-1057`): the closed `[A-Za-z0-9_-]` grammar under a
  64-char bound, so a control-bearing or unbounded member is dropped,
  never classified or logged; the joined kinds list is clipped to the
  same field bound and deduplicated case-insensitively.
- **Status-code provenance cannot false-positive on ordinary remote
  content — and cannot panic on it.** `contains_status_code`
  (`lane.rs:1131-1146`) requires a standalone 401/403 (alphanumeric
  neighbors on either side disqualify timestamps, SHAs, counts) whose
  *immediately preceding word* is a status keyword —
  `preceding_status_word` (`lane.rs:1150-1184`) whole-word matches
  `status`/`statuscode`/`status_code`/`code`/`errorcode`/`error_code`/
  `http`/`error`/`response_code`/`responsecode` so "error on line 401",
  "barcode 401", "https 403", and "session_error" cannot satisfy the
  gate, while "statusCode":401, "status_code: 401", "error_code=401",
  "error: 401", and "HTTP 401" all match. "unauthorized" counts only
  as a quoted type value — it is absent from the status-keyword list,
  so an unquoted `unauthorized 401` ordering cannot satisfy the gate
  either. Matching indexes only at `match_indices`/
  `chars` boundaries — arbitrary remote UTF-8 cannot fault the lane.
- **The attempt scan is deterministic and O(cap)-bounded.**
  `attempts_evidence` keeps the `MAX_ATTEMPT_DIRS`
  lexicographically-smallest real directories in a bounded max-heap —
  non-directory and symlinked entries are filtered by
  `DirEntry::file_type` (no link traversal) before selection, memory
  never grows with the remote entry count, and the chosen subset is
  independent of `read_dir` order.
- **Only error-typed event lines carry provenance from the events
  stream — and only their error-bearing members.** The scan gates
  each line through `event_evidence` (`lane.rs:1290-1368`): a line
  parses under the crate's duplicate-member rule
  (`parse_unique_members`, same as `read_json_bounded` — a
  duplicate-member line refuses rather than last-winning a
  different gate value) and becomes error-typed only via a
  *content-bearing* `error`/`error_class`/`failure` member (null,
  `false`, `0`, empty string, or an empty array/object carries
  nothing — a telemetry schema stamping `"error": false` on every
  event cannot void the gate) or an
  error/failed/failure/fatal-valued `type`/`event`/`kind`/`status`/
  `level`. Marker matching then runs only over the error-bearing
  members plus the post-gate description members
  `message`/`detail`/`summary`/`reason` — sibling payload fields
  (`output`, `details`, …) on the same event are out of scope.
  Tool and read results embed the *reviewed source* as payload —
  that source can carry this crate's own marker vocabulary verbatim
  (`"authentication_error"`, `"unauthorized"`, `status_code: 403`
  fixtures) — and malformed non-JSON lines contribute nothing, so
  reviewed code and stream noise cannot false-positive the scan.
  Kind tokens an error-typed event *declares* — `error_class` and
  `class`/`kind` inside `error`/`failure` objects — join
  `remote_failure`'s kind set through `kind_token`'s closed grammar
  and classify exactly like the same tokens on status.json/
  verdict.json (auth → `auth_unavailable`, contract-class →
  `provider_refused`): a bare `auth` in scan text is deliberately
  not a prose marker, so the events layer needed the structured-
  token path the documents already had (bot review round 9).
- **Kind-vocabulary inference fails conservative, never
  non-retryable.** A provenance miss classifies
  `provider_unavailable` — a bounded retry we could have skipped,
  never a skipped repair; and `auth_unavailable`/`provider_refused`
  only ever park, never re-dispatch.
- **No credential, secret, or request-derived data enters the
  classification or the report.** The scan matches only the provider's
  fixed error vocabulary (status codes 401/403, `authentication_error`,
  `invalid credential`, …) against remote-emitted text; the report
  itself still carries only the closed §6.2 `reason.code` — provenance
  prose lands in `runtime.log`/the bounded fact detail, never in
  structured report members, so no remote string becomes a parsed
  claim.
- **Recovery mapping reuses the closed taxonomy — no new code.**
  `auth_unavailable` → `ReviewFailureClass::Credential` → parks
  `review_credential_denied`; `provider_refused` →
  `Failure{provider_refused}` → `NonRetryableProvider` → parks
  `review_refused` (`crates/workloop-core/src/work.rs:11454-11504`,
  `11676-11680`). Both are operator-decision parks that spend no
  retry budget — the intended #813 effect — and both codes were
  already in the §6.2 closed set
  (`crates/workloop-core/src/worker_v2.rs:1549-1566`).
- **No mount destination, env passthrough, `out/` whitelist member,
  frame format, or credential path moved.** The policy's enumerated
  additions list is otherwise empty for this change.

## Findings and dispositions (self-review round)

- **DOCS — missing per-change review record** (this tier):
  **Resolved** — this record.
- **MINOR — provenance text not control-sanitized**: remote prose was
  written to `runtime.log` verbatim. **Resolved** — `clip_field`
  flattens control characters to spaces and clips per field.
- **MINOR — doc row narrower than implementation**
  (`docs/cloud-review-shim.md:114`): the `provider_refused` row named
  only `failed` outcomes while any non-`completed`/`timed_out` outcome
  takes the same path. **Resolved** — the row now names
  `failed`/`cancelled` for the cloud outcome and `inconclusive`/`failed`
  for the verdict, matching the auth row's coverage.
- **SECURITY — unfiltered kind tokens in provenance** (post-PR bot
  review): `error_class`/`failure.class`/`failure.kind` values were
  pushed into `failure_provenance` verbatim, so control-bearing or
  unbounded remote members could reach `runtime.log`. **Resolved** —
  every token passes `kind_token`'s closed grammar and bound before
  joining a kind set or the provenance line.
- **BUG — bare `401`/`403` substring matching** (post-PR bot review):
  the status-code check only excluded digit neighbors, so timestamp
  fractions, SHAs, and line numbers could park a transient failure as
  credential repair. **Resolved** — `contains_status_code` requires a
  standalone code whose *immediately preceding word* is a status
  keyword (`preceding_status_word`); see the round-5 disposition for
  the settled whole-word mechanism.
- **BLOCKER — char-boundary panic on remote UTF-8** (self-review
  round 2): the byte-window approach could slice mid-codepoint on
  multi-byte prose. **Resolved** — the window approach was replaced
  entirely: `contains_status_code`/`preceding_status_word` index only
  at `match_indices`/`chars` boundaries, so slicing is boundary-safe
  by construction.
- **BLOCKER — unsanitized `outcome`/`result` in `what`** (self-review
  round 2): the remote status strings embedded in `remote_failure`'s
  label bypassed `clip_field`, leaving a forge-log-lines path.
  **Resolved** — `remote_failure` clips `what` on entry, so every
  remote-derived string in the log line and failure detail is
  flattened.
- **MAJOR — non-deterministic attempt scan** (self-review round 2):
  `read_dir` order made the `MAX_ATTEMPT_DIRS` cap select an
  OS-dependent subset. **Resolved** — a bounded max-heap retains the
  lexicographically-smallest real directories, so the selected subset
  is deterministic (see the round-5 disposition for the O(cap)-memory
  refinement).
- **MINOR — bare `forbidden` marker too broad** (self-review round 3):
  generic refusal prose ("forbidden by policy") could misclassify a
  transient failure as credential repair. **Resolved** — the bare
  `forbidden` marker is removed; a true 403 classifies via the
  status-context check (`status`/`code`/`http`/`error` + `403`).
- **BUG — cross-document `retryable` masking** (bot review round 2):
  `find_map` took the first `failure.retryable`, so a `true` on
  `status_doc` hid a `false` on the verdict. **Resolved** — all
  declarations are collected: any `false` parks `provider_refused`,
  a `true` only overrides non-retryable kind inference — auth-class
  provenance is evaluated unconditionally — when no `false` exists.
- **SECURITY — `attempts` root not symlink-gated** (bot review round
  2): `read_dir` would follow a symlinked `attempts` directory out of
  the results tree. **Resolved** — `symlink_metadata` gates the root
  before listing, matching the per-level never-follow convention.
- **BUG — unanchored context keywords** (bot review round 3): plain
  `contains` let "barcode"/"encoded"/"https" satisfy the
  status-context gate. **Resolved** — `preceding_status_word`
  whole-word matches the identifier immediately before the code, so
  `barcode`/`encoded`/`https`/`session_error` fail while
  `statusCode`/`status_code`/`error_code` spellings match.
- **SECURITY — scan cap applied after full collect** (bot review
  round 3): every `read_dir` entry was collected, and non-directory
  entries consumed the 16 slots. **Resolved** — entries are filtered
  to real non-symlink directories via `DirEntry::file_type` before
  sorting and the cap, so non-directories can't consume slots and no
  symlink is traversed.
- **SECURITY — unbounded kind-token accumulation** (bot review round
  4): `detail_kinds` collected every token from a multi-MiB remote
  detail into an unbounded `Vec` before clipping. **Resolved** —
  `MAX_KIND_TOKENS` (32) caps collection; classification needs
  presence, not the full stream.
- **BUG — SHA-embedded status codes** (bot review round 4): a 401/403
  inside a hex SHA (letter neighbors) matched when a context keyword
  sat nearby. **Resolved** — the code must now stand alone with
  non-alphanumeric neighbors on both sides.
- **BUG — snake_case status context rejected** (bot review round 4):
  `status_code: 401`/`error_code=401` failed the boundary rule.
  **Resolved** — `_` is a word character in `preceding_status_word`,
  so `status_code`/`error_code` match as whole keywords while
  `session_error` stays excluded.
- **DOCS — unmarked private reference** (bot review round 4): the
  `coding-worker-infra#263` citation lacked the private/owner-only
  marker required by the AGENTS.md source-reference rule.
  **Resolved** — the reference is now marked.
- **SECURITY — scan still enumerates all entries** (bot review round
  5): collecting every path before the cap left memory unbounded.
  **Resolved** — a bounded max-heap keeps only the
  `MAX_ATTEMPT_DIRS` lexicographically-smallest real directories, so
  the walk uses O(cap) memory and still selects a deterministic
  subset.
- **BUG — loose auth-marker matching over evidence prose** (bot
  review round 5): a status keyword anywhere in the context window
  satisfied the gate ("error on line 401"), and bare "unauthorized"
  matched across the 512 KiB event stream. **Resolved** — the code's
  *immediately preceding word* must now be a status keyword
  (whole-word), and "unauthorized" counts only as a quoted type
  value — the `401 Unauthorized` ordering path was dropped in round 6
  because a standalone 401 plus directional gap cannot be told apart
  from "line 401: unauthorized access logged" (bot review round 6).
  The same round removed `unauthorized` from the status-keyword list
  — as a preceding word it re-admitted the same ambiguity
  ("client unauthorized 401 times"), so unquoted `unauthorized`
  prose in either ordering now classifies transient.
- **BUG — poll-terminal path bypassed provenance entirely** (bot
  review round 7): a `failed`/`cancelled` remote terminal returned
  `provider_unavailable` before `collect` ran, so a remote auth
  failure that ended the job would burn transient retries — the
  misclassification this change exists to remove. **Resolved** —
  the terminal path collects best-effort and classifies whatever
  evidence survived through the same `remote_failure`
  (`terminal_failure`, `lane.rs:997-1016`); a collect that exits
  non-zero still has its retained artifacts classified, and only
  absent or unusable evidence reports the same
  `provider_unavailable` as before.
  The collect-then-classify wiring is exercised end-to-end by
  `terminal_remote_collects_and_classifies`, which drives
  `finish_cloud_review` through a fake `cwctl` (pi review FIND-001).
- **BUG — events scan matched markers in reviewed-source payloads**
  (bot review round 7): the raw substring scan covered every event
  kind, so tool/read results embedding the code under review (which
  can carry this crate's own marker vocabulary) could park a
  transient failure for credential repair. **Resolved** — the scan
  gates each line through `event_evidence` (then named
  `event_auth_text`);
  only error-typed JSON events carry provenance, marker matching
  runs only over the error-bearing members' text (pi review
  FIND-004: sibling payload fields on an error event stay out of
  scope), and a `null` or empty-string error member carries no
  evidence (pi review FIND-002: a telemetry schema stamping
  `"error": null` on every event cannot void the gate).
- **SECURITY — duplicate members last-win on events lines** (bot
  review round 8): `event_auth_text` (now `event_evidence`) parsed
  each line with plain
  `serde_json::from_str`, so duplicated `type`/`error` members
  could last-win a different gate or marker value — asymmetric
  against `read_json_bounded`'s `parse_unique_members` rule for the
  same trust class. **Resolved** — each line parses with
  `parse_unique_members`; a duplicate-member line refuses and
  contributes no evidence (conservative direction).
- **SECURITY — falsy error members void the gate** (bot review
  round 8): the member filter rejected only null and empty strings,
  so telemetry stamping `"error": false`/`0`/`{}`/`[]` on every
  event admitted every line — reopening the sibling-payload scan
  the gate exists to close. **Resolved** — an error-family member
  counts only when it carries content (`true`, a non-zero number,
  a non-empty string, or a non-empty array/object); falsy members
  are also excluded from the extracted scan text.
- **DOCS — shim collect-fail wording** (bot review round 8): step
  11 said a failed collect reports `provider_unavailable` as
  before, but classification still runs over artifacts a failed
  collect retained. **Resolved** — step 11 now says a non-zero
  collect's partial artifacts still classify; only absent/unusable
  evidence reports `provider_unavailable`.
- **DOCS — record misstated the gate members** (bot review round
  8): the claims section listed `message`/`detail`/`summary`/
  `reason` as gate triggers; they are post-gate extraction members
  only. **Resolved** — the claims section now separates the gate
  (content-bearing `error`/`error_class`/`failure` or error-valued
  `type`/`event`/`kind`/`status`/`level`) from the extraction set,
  and line refs are refreshed.
- **BUG — declared kind tokens on events never reached the kind
  set** (bot review round 9): the events layer only ran the prose
  marker scan, so `{"type":"error","error_class":"auth"}` (and
  nested `failure.class`/`failure.kind`/`error.class`/`error.kind`
  spellings) contributed nothing — a declared auth kind on the
  events layer classified transient instead of credential park,
  asymmetric with the identical token on status.json/verdict.json.
  **Resolved** — `event_evidence` returns declared kind tokens
  (`error_class` + `class`/`kind` inside `error`/`failure`
  objects) through `kind_token`'s grammar, deduplicated and capped
  like `detail_kinds`, and `remote_failure` merges them into the
  same kind set — `AUTH_KINDS` and `NONRETRYABLE_KINDS` both
  match, so a contract-class declaration on the events layer parks
  `provider_refused` identically.
- **BUG — terminal path never reached the deadline class** (bot
  review round 10): `terminal_failure` passed retained documents
  straight to `remote_failure`, which has no `timed_out` arm, and
  `finish_cloud_review` discarded the collect outcome — so a
  retained `outcome:"timed_out"` status document or a collect that
  exhausted the request deadline on a `failed`/`cancelled` terminal
  reported transient/auth/refused instead of
  `limit_reached`/`deadline_reached`. **Resolved** —
  `terminal_failure` maps a retained `timed_out` outcome to
  `LaneFail::deadline` before provenance inference (same arm as
  `interpret_collected`), and the terminal collect path applies
  `cwctl_fail`'s deadline split: a spent request deadline reports
  `deadline_reached`, a spent tool bound still classifies residual
  evidence.
- **DOCS — `retryable: true` suppression scope overstated** (bot
  review round 10): the shim row claimed an explicit
  `retryable: true` "suppresses kind inference and keeps the
  transient class", but auth-class provenance is evaluated
  unconditionally — `failure.class: auth` with `retryable: true`
  still parks `auth_unavailable`. **Resolved** — the row and the
  round-2 disposition now scope the suppression to contract-class
  kind inference.

## Accepted residuals

- When `collect` does not download `attempts/` into the results dir,
  auth provenance that survives only in the lowest event layer is
  invisible and the failure stays transient — safe (bounded retry),
  not a silent success; the authoritative fix is the infra-side typed
  `error_class` (private/owner-only source-repo reference:
  `coding-worker-infra#263`), which this change already consumes when
  present.
- Kind-vocabulary inference (`kinds: …`, note tails) is heuristic over
  remote prose; a miss classifies transient, never non-retryable, so
  the failure direction is conservative — a retry we could have
  skipped, never a skipped repair.
- Auth evidence surviving only in non-error event kinds or in
  malformed non-JSON event lines classifies transient — conservative
  direction; a real remote credential failure surfaces as an error
  event carrying the status context.
- Marker vocabulary inside the error-bearing member *itself* (e.g.
  a failed tool's stderr echoing reviewed source into `"error"`)
  can still false-positive toward `auth_unavailable` — the wrong
  direction for a false classification. The member scoping narrows
  this to harness-emitted error text only; fully separating
  provider provenance from tool output needs a typed error schema
  on the emit side (same infra follow-up as above).
- A schema stamping a *content-bearing but non-error* member on
  every event — `"error": true`, or a non-empty object such as
  `"error": {"code": 0}` — still admits the gate and re-opens the
  sibling `message`/`detail`/`summary`/`reason` scan: an affirmative
  error flag or a populated error object is indistinguishable from
  a real one at this layer. Same conservative-toward-credential
  direction as the residual above; a typed emit-side schema closes
  it.
- `failure.retryable` on the *events* layer is not consumed — only
  kind tokens are extracted there. `retryable` is the remote's
  authoritative declaration and lives on status.json/verdict.json;
  an event member claiming `retryable:false` does not force
  `provider_refused` (kind vocabulary is evidence, not an override).
  A contract-class declaration on the events layer still parks via
  `NONRETRYABLE_KINDS` — this residual only covers the literal
  `retryable` member spelling.
- An unquoted `401 Unauthorized` / `Unauthorized 401` reason line
  *without* a preceding status keyword ("provider returned 401
  Unauthorized") now classifies transient rather than credential
  repair — the quoted `"unauthorized"` value, strong markers, and
  status-word contexts still catch real 401s, and the transient
  direction costs a bounded retry rather than a false credential
  park.
