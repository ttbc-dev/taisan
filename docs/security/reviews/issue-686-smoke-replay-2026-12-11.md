# Per-change security review — issue #686 (smoke replay harness)

- **Reviewed head**: the `issue-686` branch tip at review time, pinned
  by commit so the claims re-verify against a revision — round-1
  converge `452363e1b6cc`, round-2 `fff774dc0731` (jj changes
  `otvpqkko`→`vrkxnksm`); this record file itself is the only content
  not covered by the pin, so the newest pushed head is the record's
  own parent.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus independent review rounds
  (first verdict CHANGES_REQUESTED: two blockers, two majors, three
  minors; a later round added twenty more — all dispositions recorded
  below).
- **Scope**: `scripts/smoke-replay/` (`scenario.sh`, `capture.go`,
  `replay.go`, `sanitize.go`, `gitserve.go`, `recording.go`, `main.go`,
  `replay_test.go`, `README.md`), `fixtures/smoke-recording.json`,
  `.github/workflows/smoke-replay.yml`, `.gitignore`, and the
  production surfaces the remote-slot admission work touches:
  `crates/workloop-exec/src/supervisor.rs`, `remote_reconcile.rs`,
  `remote_verify.rs`, `remote_driver.rs`, `remote_dispatch.rs`,
  `crates/workloop-executor/src/service.rs`,
  `crates/workloop-core/src/store.rs`,
  `crates/workloop-store/src/sqlite.rs`, plus the normative text in
  `docs/executor-transport-contract.md` §4 and
  `docs/remote-executor.md` §2.3.
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `supervisor.rs`, `service.rs`, and transport-contract §4,
  all named trust-boundary surfaces; `scripts/` credential tooling and
  `workloop-store` add the "recommended" surfaces. A record is kept
  because findings were produced.

## Invariants checked at the settling code

- **The smoke PAT never enters argv, a file, or the recording.** In
  capture mode `SMOKE_GH_TOKEN` is read from the environment by
  `scenario.sh` and injected only into the environment of the
  processes that need it: the wrapper's `gh` preflight calls and the
  `taisan run` process (`GH_TOKEN`), which the coordinator's gh
  children inherit — it is never a command-line argument and never
  read from stdin. The real-remote clone goes through
  `gh repo clone` (credential helper), not a token-bearing URL, so the
  PAT reaches neither `ps` nor the clone's stored `.git/config`.
  `capture.go` forwards `Authorization` to api.github.com but never
  writes it into an `interaction`; `sanitize.go` additionally strips
  any credential-shaped field and the fixture was grepped for token
  patterns before commit — the committed `smoke-recording.json`
  contains no credential material. Every recorded interaction must
  classify: an unrecognized target — or an admitted path carrying an
  unadmitted method, query parameter, or request-body field — fails
  the sanitize rather than passing through.
- **Replay mode needs no credential at all.** `replay.go`'s
  `scenarioEnv` scrubs every `GH_*`/`GITHUB_*`/`SMOKE_GH_TOKEN`/proxy
  name from the inherited environment and injects
  `GH_TOKEN=replay-dummy` plus `SMOKE_GH_TOKEN=replay-dummy` — the
  coordinator's `env:SMOKE_GH_TOKEN` provider resolves from that
  environment, so the credential name itself is bound to the dummy;
  `scenario.sh` likewise forces the dummy in replay mode even when the
  caller still exports the capture token. Dead proxy values
  (`127.0.0.1:0`) make any off-socket dial fail closed, with loopback
  exempted for the stand-in git remote.
- **Capture scope is closed.** `capture::allowed` admits only
  `/user` and `/repos/<owner>/<name>` (prefix-tested against path
  boundaries — `coding-worker-smoke-fork` is refused); the recorded
  scenario performs no `/graphql` call, so GraphQL — and every other
  unscoped target — is refused before it leaves the socket, and a
  refusal fails the run (`TestCaptureScope`). The upstream client
  never follows redirects (`http.ErrUseLastResponse`), so a `Location`
  cannot carry the forwarded `Authorization` off-host, and an upstream
  30x is refused in place rather than recorded — a captured redirect
  could never load anyway (`loadRecording` rejects 3xx;
  `TestCaptureRefusesRedirect`).
- **Replay is fail-closed.** A request with no matching recorded
  (method, target, body) is a sticky 422: `replay.failure` latches and
  every later request is refused, so a drifted scenario cannot pass
  silently. Recording load is bounded (`maxRecording`, `maxBody`) and
  schema-validated including Link-header CRLF rejection.
- **Cleanup cannot strand a live SSH grant.** `scenario.sh` arms
  `trap cleanup EXIT` before the first side effect that can leak
  (gitserve/executor-serve processes, the throwaway key appended to
  the real `authorized_keys`); every PID var is guarded so early
  `die` still drains.
- **Workflow token is least-privilege.** `smoke-replay.yml` keeps the
  top-level `permissions: {}` and grants the replay job only
  `contents: read`, with `persist-credentials: false` on checkout.
  Actions are digest-pinned per repo convention.

## Findings and dispositions (independent review round)

- **BLOCKER — job-level permission missing** (`smoke-replay.yml`):
  with top-level `permissions: {}` and no job grant, checkout would
  403. **Resolved in-change** — `contents: read` on the `replay` job
  plus `persist-credentials: false`.
- **BLOCKER — PAT in clone argv** (`scenario.sh` seed stage):
  `git clone https://x-access-token:$SMOKE_GH_TOKEN@…` exposed the
  PAT in the process list and transiently in `.git/config`,
  contradicting the README claim. **Resolved in-change** —
  `gh repo clone` with `GH_TOKEN` in the child's environment only.
- **MAJOR — cleanup trap armed too late** (`scenario.sh`): `trap
  cleanup EXIT` was registered after the gitserve spawn, the
  `authorized_keys` append, and the serve spawn, so an early `die`
  leaked background processes and a live SSH key grant.
  **Resolved in-change** — cleanup (with all-PID guards) is armed
  immediately after the output tree exists, before any spawn.
- **MAJOR — `{token}` substitution skipped `Response.Link`**
  (`replay.go`): `sanitize.go` rewrites produced SHAs inside Link
  headers, so a future paginated capture would serve an unresolved
  token literally. **Resolved in-change** — Link is substituted with
  the same not-yet fallback as the body; pinned by
  `TestLinkHeaderSubstitution`.
- **MINOR — `end_unix` absent on scenario failure**
  (`smoke-replay.yml`): `set -e` aborted the step before the output
  was written. **Resolved in-change** — the step captures the exit
  code, always emits `end_unix`, then re-exits with the code.
- **MINOR — `sameBody` byte-compaction compare** (`replay.go`):
  key-order differences in the client's JSON serialization would
  falsely refuse a matching call. **Resolved in-change** — semantic
  JSON comparison (`reflect.DeepEqual` over unmarshalled values) with
  byte-exact fallback for non-JSON bodies.
- **MINOR — upstream redirect following undocumented**
  (`capture.go`). **Resolved in-change** — redirects are refused
  (`http.ErrUseLastResponse`) rather than merely commented.

## Second review round (verdict on `ca5277ce`) dispositions

- **Recorded PR identity was dead code** (`scenario.sh`): the
  assertion read `id`/`change_id` while the serialized field is
  `change_request`. **Resolved** — the evidence stage now binds
  `change_request`/`display_number`/`repository` to the recorded
  create response's `node_id`/`number`.
- **Reused `work/w-N` head names leaked other lanes' pulls into the
  fixture** (`sanitize.go`): list filtering keyed on the head ref
  name. **Resolved** — ownership is keyed on `node_id`/`number` from
  this run's create responses; the fixture's pre-create `pulls?head=`
  list is `[]`, and replay rebinds the branch via `{work_branch}` so
  no decoy works are needed.
- **`authorized_keys` without a trailing newline** (`scenario.sh`):
  an appended forced-command line could fuse with a pre-existing last
  line and `cleanup`'s marker sed would delete the user's key.
  **Resolved** — a trailing newline is guaranteed before append.
- **Round-2 scope tightening** (this change): capture requires an
  explicit `--work-num` on a dedicated repository (no remote-ref
  auto-discovery, no decoys); `/graphql` leaves the capture allowlist
  and the sanitize class list; replay records `served.json` so the
  evidence stage asserts the requests this run actually answered —
  not merely entries present in the fixture.

## Third review round (verdict on `0d066028`) dispositions

- **Sanitize's class gate was gated on a non-empty response body**
  (`sanitize.go`): an unclassified target whose 2xx body was empty
  bypassed the allowlist, and request methods, query parameters, and
  request-body fields were never bound at all — contrary to the
  "unrecognized targets fail" claim. **Resolved** — every interaction
  now classifies unconditionally (any status, empty body included),
  and each class additionally binds the admitted method set, query
  parameter names, and request-body fields; unadmitted request shapes
  are refused, never silently edited, so the recorded request stays
  identical to what a live client must send at replay. Pinned by
  `TestSanitizeUnclassifiedEmptyBody`,
  `TestSanitizeUnclassifiedErrorStatus`, and
  `TestSanitizeRequestShape`.
- **Replay inherited the ambient `SMOKE_GH_TOKEN`** (`scenario.sh`,
  `replay.go`): `GH_TOKEN_VALUE` fell back to the caller's export and
  `scenarioEnv`'s scrub list did not cover `SMOKE_GH_TOKEN`, so a
  replay launched from a capture shell could resolve the coordinator's
  `env:SMOKE_GH_TOKEN` provider to a real PAT. **Resolved** — replay
  forces `replay-dummy` at the `scenario.sh` boundary, and
  `scenarioEnv` both deletes ambient `SMOKE_GH_TOKEN` and re-injects
  the dummy so the credential name always resolves to it. Pinned by
  `TestScenarioEnvScrubsCredentials`.
- **`known_hosts` writes were permanent and unconditional**
  (`scenario.sh`): the run appended a `# smoke-replay` marker plus
  keyscan output to the operator's real `known_hosts` on every run
  and never removed it, and `chmod` rewrote permissions on existing
  operator files. **Resolved** — the host-key block is written only
  when `ssh-keygen -F` shows the host is not already trusted, is
  bracketed by `# smoke-replay-$$` / `# smoke-replay-$$ end` markers
  and removed by the cleanup trap (a begin marker left by a kill
  mid-append is deleted alone, never range-deleted to EOF), a
  `known_hosts` the run itself created is removed once empty, and
  `chmod` now applies only to files the run itself created.

## Fourth review round (verdict on `452363e1`) dispositions

- **`refused:limit_exceeded` was recorded as a durable verdict**
  (`service.rs`, `remote_reconcile.rs`, `remote_driver.rs`,
  `supervisor.rs`, `remote_verify.rs`): a start refused for slot
  contention was sealed on both ledgers, so the one-start identity
  could never outlive a busy answer and the supervisor recorded a
  terminal `PlacementUnavailable`. **Resolved** — the answer class is
  transient backpressure, never stored (endpoint `finish` leaves the
  operation unanswered, the coordinator's `attach_receipt` declines to
  seal it, replaying the command re-runs admission, a `prepared`
  record re-dispatches under the same start identity); the staged
  credential is retained; dispatch maps it to `RemoteDispatchError::Busy`
  and the supervisor defers instead of refusing; rows written before
  the rule resend rather than replay, and the store permits exactly
  one receipt supersede (`refused:limit_exceeded` → the real answer)
  for a recorded start. Pinned by `run_holds_execution_slot`'s
  fail-closed rewrite — an undecodable run detail now counts as
  holding the slot — and the stop-proof release.
- **`remote_slot_busy` scanned every binding in per-row transactions**
  (`remote_reconcile.rs`, `store.rs`, `sqlite.rs`). **Resolved** —
  endpoint-scoped batched reads (`executor_bindings_for_endpoint`,
  `executor_operations_for_requests`); an unresolvable placement counts
  as same-endpoint (fail closed).
- **Evidence asserted traffic, not answers** (`scenario.sh`): the
  check-runs stage proved only that a URI was served. **Resolved** —
  each served check-runs interaction must carry a 200 status and a
  non-empty run list whose `head_sha` binds the pushed head, and the
  recorded base is rebound `{base_head}` to the seeded stand-in's base
  ref.
- **Fixture retained private-repository metadata** (`sanitize.go`,
  `fixtures/smoke-recording.json`): repository responses kept
  `id`/`node_id`/`private`, and a foreign single-pull object survived
  the ownership filter. **Resolved** — the repository allowlist is
  `default_branch`+`permissions` only, a `/pulls/{n}` object naming a
  pull this run did not create fails the sanitize, and the fixture
  was regenerated under the tightened rules.
- **`sameBody` collapsed numbers above 2^53** (`replay.go`).
  **Resolved** — `json.Number` decoding; pinned by
  `TestSameBodyNumericFidelity`.
- **`writeRecording` left an overwritten file at its old mode**
  (`recording.go`). **Resolved** — explicit `chmod 0600` after write;
  pinned by `TestWriteRecordingForcesMode`.
- **Secret-bearing artifacts were not ignored** (`.gitignore`).
  **Resolved** — `recording.raw.json` and `out-*/` under
  `scripts/smoke-replay/` are ignored.
- **Cleanup could signal an unrelated process** (`scenario.sh`):
  the trap was armed before the PID slots were initialized, and kills
  trusted the values. **Resolved** — the slots are initialized empty
  before the trap is armed, and `kill_owned` verifies the PID still
  names the program this run spawned.
- **`last-stage` named the in-flight stage** (`scenario.sh`).
  **Resolved** — the marker is written when a stage completes.
- **Workflow gaps** (`smoke-replay.yml`): no `go test` gate, no
  `--locked` on the candidate build, elapsed missing on early
  failure, the binary publish skipped on a failed replay, SHA256SUMS
  excluded `build.json`, and superseded PR heads did not cancel.
  **Resolved** — all six.

## Accepted residues

- In capture mode the PAT legitimately lives in the wrapper process
  environment (gh children need it); this is the documented way gh
  receives it, scoped to the isolated smoke repository, and the token
  is recommended for rotation after capture sessions (a token value
  appeared in earlier session logs). Replay mode and CI never see it.
- `authorized_keys` gains one `restrict,command=`-forced line per run;
  removal is by line marker (`smoke-replay-$$`) — a host killed
  mid-run could strand one line granting nothing beyond the forced
  `taisan-executor connect` command. The `known_hosts` block is the
  same class of residue: marker-bracketed and reclaimed on exit, so
  only a kill mid-run strands it, and it carries a public host key
  for localhost. Recorded as accepted residues, matching the
  endpoint's own trust model.
