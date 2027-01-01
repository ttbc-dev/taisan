# smoke-replay

Deterministic replay of a real GitHub smoke run for CI (issue #686).

The scenario drives a real coordinator, a real `taisan-executor`
endpoint over localhost SSH, the real `gh` client, real git pushes, and
the public fixture worker under real containment. Only the GitHub HTTP
exchange is substituted:

- `capture` proxies `gh`'s traffic through a unix-socket forwarder
  (`http_unix_socket`) to the live API and records every exchange that
  stays inside the declared repository scope. Redirects are refused in
  place — a recorded 3xx can never load — and `/graphql` plus every
  other out-of-scope target is refused before it leaves the socket.
- `sanitize` strips credentials, auth material, URLs, and
  non-allowlisted fields, and rewrites volatile values as `{token}`
  placeholders: the produced commit SHA (`{produced_head}`), the
  recorded base head (`{base_head}`), the work branch
  (`{work_branch}` / `{work_branch_url}`), and the rendered
  change-request body's trailing `work: w-N` line (`{work_id}`).
- `replay` answers `gh`'s requests from the sanitized recording and
  redirects the git push to a local HTTPS `git-http-backend` stand-in
  (`gitserve`).

CI runs only the replay half. The capture half needs a GitHub PAT with
`repo` scope on the isolated test repository
(`shimpeiws/coding-worker-smoke`, private/owner-only) and is run by a
human on a host that meets the same prerequisites as the CI runner.

## Prerequisites

Ubuntu 24.04 (or equivalent) with: `cargo`/`rustc` stable, Go 1.22+,
`gh`, `git`, `python3`, `openssh-server` listening on port 22,
`openssh-client` (`ssh`, `ssh-agent`, `ssh-keygen`, `ssh-keyscan`),
`bubblewrap` with working user namespaces.

Built binaries in `--bin DIR`:

```
cargo build --release -p workloop-cli -p workloop-executor -p workloop-fixture-worker
cp target/release/{taisan,taisan-executor,taisan-verifier,workloop-fixture-worker} BIN/
(cd scripts/smoke-replay && go build -o BIN/taisan-smoke-replay .)
```

## Capture

```
SMOKE_GH_TOKEN=<pat with repo scope> ./scenario.sh \
  --mode capture \
  --bin BIN \
  --recording recording.raw.json \
  --repo shimpeiws/coding-worker-smoke \
  --work-num 1 \
  --out out-capture
```

The token route is environment-only: `SMOKE_GH_TOKEN` is read by
`scenario.sh`, which exports it as `GH_TOKEN` to its own `gh`
preflight calls and to the wrapped `taisan run` process — the
coordinator's `GhCliApi` adapter then invokes the real `gh` with it in
the environment. It never lands in argv, the recording, or `out/`.

Capture runs against a dedicated smoke repository whose seed content
is publishable, and requires an explicit `--work-num` naming the work
id to create — the publish ref is the installation-namespaced
`work/<install-id>/w-N` (#470), derived from the store's durable
`store_id` after submit. There is no remote-ref auto-discovery and no
decoy works. The derived branch must not already exist (an existing
ref or a failed lookup is an explicit error), and a fresh coordinator
must produce that same work id, so `--work-num 1` on a clean store is
the normal case. The evidence stage asserts the change request bound, the
produced head pushed, check-runs read, artifact evidence, and endpoint
slot release; a refusal anywhere fails the capture instead of emitting
an unusable recording.

## Sanitize and commit the fixture

```
taisan-smoke-replay sanitize \
  --in recording.raw.json \
  --out fixtures/smoke-recording.json \
  --produced-sha <pushed head sha printed by the capture run>
```

`sanitize` enforces an allowlist per request target class — the
method, query parameters, and request-body fields must all be shapes
the class admits, and every response body is filtered to the fields
the adapter reads. An unrecognized target fails rather than passing
through. Review the diff of `fixtures/smoke-recording.json` before
committing — it must contain no tokens, auth headers, or private
repository data.

## Replay (what CI runs)

```
./scenario.sh \
  --mode replay \
  --bin BIN \
  --recording fixtures/smoke-recording.json \
  --out out-replay
```

Four bind families rebind the recording to this run:
`produced_head=gitref:<bare>:refs/heads/<work branch>` ties
`{produced_head}` tokens to the commit the current run pushes into the
local stand-in remote, `base_head=gitref:<bare>:refs/heads/<base>`
ties `{base_head}` tokens to the seeded base ref the stand-in actually
serves — so the fixture can never assert a captured base the replay
did not stand up — `work_branch`/`work_branch_url` literals
bind `{work_branch}` tokens to the namespaced publish ref the fresh
coordinator actually submits — which is why no decoy works are needed
to replay a recording under a different work id or installation
identity — and the `work_id` literal binds `{work_id}` tokens in the
rendered change-request body's trailing `work: w-N` line to that same
submitted work id. A `gitref:` bind resolves lazily on first use and is cached for the rest of the run:
the recorded contract is one push per bound ref, so a scenario that
force-updates the work branch mid-run is outside what the replay can
express.

Replay needs no credential: the scenario environment binds
`GH_TOKEN` and `SMOKE_GH_TOKEN` (the coordinator's `env:` credential
provider) to `replay-dummy` and drops ambient credential/proxy names,
so a shell that still exports the capture token cannot carry it in.

The replay writes `out/served.json`, the list of requests this run
actually answered, and the evidence stage writes `out/evidence.json`:
the bound PR node id and number, the pushed SHA, the verification
outcome, artifact evidence counts, the served check-runs URI, and the
slot-release check. Missing, malformed, or mismatched evidence fails
the run rather than reporting a hollow pass.

### Replay matching semantics

Requests are matched by `(method, target, body)`, newest recorded
response first — not by recording position. Poll counts drift run to
run (how many coordinator passes elapse before each endpoint state
transition is wall-clock dependent), while the call *set* and its
logical dependency order is fixed. A response whose `{token}` cannot
resolve yet — `{produced_head}` before the push lands — falls back to
the earlier recorded answer for the same target, which is the "not
yet" answer the live host gave. An unmatched request is refused with a
diagnostic and dead proxy values (`HTTP(S)_PROXY=127.0.0.1:0`) fail
closed anything that escapes the replay socket.

Two affordances cover write payloads a fixture cannot pre-render —
e.g. a comment body carrying a run-computed marker hash: a recorded
request `"body": {"*": true}` matches any request body for that
(method, target), and `{request_body}` inside a recorded response
string echoes the request body's `body` member back, so the adapter's
payload digest reconciles the write as its own. An entry whose echo
cannot resolve — a request without a `body` member — is skipped like
an unresolvable `{token}`.

Request *headers* are deliberately neither recorded nor matched.
`Accept` and `X-GitHub-Api-Version` are client-version decoration gh
sets uniformly on every call — they carry no per-request semantics, so
matching them would pin nothing and would only couple the fixture to
the gh release that produced the capture. `Authorization` is
forwarded upstream in capture but never stored; replay binds
`GH_TOKEN` to `replay-dummy`, so a matched request can never be told
apart by its token either. The replay trusts the socket the scenario
pins `gh` onto, not request headers.

## Refreshing the recording

Repeat the capture + sanitize steps on a host with the prerequisites
and a token for the smoke repository, then open a PR updating
`fixtures/smoke-recording.json`. Re-capture when the coordinator's
GitHub call pattern changes (new reads, new request shapes): an
unmatched request fails the replay with a diagnostic, which is the
intended regression signal.

## Layout

- `main.go`, `capture.go`, `replay.go`, `sanitize.go`, `gitserve.go`,
  `recording.go` — the `taisan-smoke-replay` tool.
- `replay_test.go` — matching, substitution, sanitize, and scope tests
  (`go test .`; needs `gh` and `git` for the wire tests).
- `scenario.sh` — the capture/replay driver used by CI and by capture
  runs.
- `../../fixtures/smoke-recording.json` — the committed sanitized
  recording.
- `../../.github/workflows/smoke-replay.yml` — the replay job: nightly
  cron, manual dispatch, and pull requests that touch the tool, the
  fixture, or the crates it exercises.
