# Cloud-review worker shim (`taisan-worker-cloud-review`)

Issue #644. A `taisan.worker.declaration/1` + `taisan.worker.request/2`
+ `taisan.worker.report/2` Worker over the argv-v2 transport that
executes **review-role invocations on the Cloud Run review lane**
(the proven `cw-review-pilot` path: portable bundle → GCS → Cloud Run
job → collected results) instead of a local model runtime.

The endpoint's `worker_argv` is a single descriptor for every remote
role, so the shim fronts all of them:

| `task.kind` | Executes |
| --- | --- |
| `code_review` | Cloud Run review lane (bundle → submit → poll → collect) |
| `coding` / `fix` / `invariant_check` | The configured `--delegate` argv (e.g. `taisan-worker-claude`), spawned in-sandbox with the same `--request`/`--out` tail |

A review **never** falls back to a local runtime. Every failure —
missing config, missing credential, stale review target, transport or
cloud failure — is a typed `report.json` with a closed §6.2 reason code.

## Where submission happens

The executor's mount plan refuses socket/device/fifo bind sources, so a
host-side submission helper is impossible without an executor-contract
change (out of scope). Submission therefore runs **inside containment**:
the shim drives `gh` (node-id resolution only), `git` (the sealed
workspace diff), `coding-worker` (`shadow snapshot` — a pure local
transform), and `cwctl` (→ `gcloud`/`curl`) as bounded children, all
egressing through the granted CONNECT proxy
(`/taisan/proxy.sock`, `:443` only). Review input is never fetched
remotely — the capture is built from the supervisor-bound checkout
(R78/WS-24).

## Flow (review role)

1. Parse `request/2` (closed schema + `request_digest` verification —
   `workloop-core`'s `WorkerRequestV2::parse`).
2. Load the bindings/1 mount's adapter-owned **`cloud_review`**
   extension member (lane config) and the staged env-style credential
   file.
3. Resolve `target.change` — the GitHub PR **node/database id** — to
   the display number plus `headRefOid`/`baseRefName` via
   `gh api graphql`, then the live merge-base via
   `gh api repos/<repo>/compare/<baseRefName>...<headRefOid>`. The live
   head must equal `target.head` and the live merge-base must equal
   `target.base` — the bound diff base the sealed capture is computed
   from — so a rebase or retarget refuses while an ordinary
   base-branch advance (or a head push under one) does not; a moved
   target reports `unavailable/missing_required_input`.
   `baseRefOid` is deliberately not the comparison axis: it records
   the base-branch head at the PR's last sync event, which trails or
   leads the merge-base in both of those cases.
4. Verify the sealed review input: `input/review-source.json` must
   parse as `taisan.review-source/1`, digest to `review_source.digest`,
   and bind the same `target` (transitively binding `diff_digest`) —
   an absent, stale, or foreign source reports
   `unavailable/missing_required_input`.
5. Build `capture/capture.json` (`live-pr-capture` v1) from the
   sealed workspace: `git diff <target.base> <target.head>` under the
   upstream file-count and patch-byte bounds. Evidence that exists
   only remotely (threads, CI checks) is named in the capture's
   `missing` list rather than invented — the upstream honesty
   convention. `pull_request.head_pinned` is set: the SHAs are
   caller-pinned, never read live.
6. `coding-worker shadow snapshot --capture <dir>` →
   `snapshot/snapshot.json`.
7. Write `request/review-request.json` (cloud-review-request v1) and
   `profile/cw-profile.json` (provenance: taisan invocation identity),
   then `manifest.json` (every member declared, sha256+bytes+kind).
8. `cwctl review-pilot verify-bundle` — the proven validator enforces
   the request↔capture↔snapshot identity binding end to end.
9. `cwctl review-pilot submit <job> <run>` where
   `job = <repo-slug>-cloud-pr-<N>` and `run` is derived from
   `invocation_id` + a request-digest tail (a re-minted invocation can
   never reuse a live run's state prefix).
10. Poll `cwctl review-pilot status` every 30 s to a terminal remote
    state (`succeeded|failed|cancelled`) or the request deadline; on
    deadline, `cwctl review-pilot cancel` is attempted best-effort and
    the report is `limit_reached/deadline_reached`.
11. `cwctl review-pilot collect` → `status.json` + `verdict.json` →
    `report/2`. On a `failed`/`cancelled` terminal the collect still
    runs best-effort and whatever evidence survived classifies through
    the same provenance layer (table below) — a collect that exits
    non-zero after leaving partial artifacts classifies those too
    (an auth/refused result is still possible); only absent or
    unusable evidence reports `provider_unavailable` as before.

## Request ↔ cloud-request mapping

| request/2 field | cloud-review-request field | Notes |
| --- | --- | --- |
| `repository.repository` (`owner/name`, `host` must be `github.com`) | `repo` | bound into the capture; a cross-repo node resolution is refused |
| `target.change` (PR node id) | `pr` | resolved via `gh api graphql` |
| `target.base` | `base_sha` | the bound diff base (workspace fork point) — cross-checked vs the live merge-base (`compare <baseRefName>...<head>`) and capture; `git diff <base> <head>` produces the capture's files/patches |
| `target.head` | `head_sha` | cross-checked vs `headRefOid` and capture |
| `target.target_revision` | — | the dispatch-time target-branch revision: the coordinator's review-freshness axis (`bind_review` supersedes a report when the branch moved), required and shape-checked but never a lane comparison input |
| `task.review_source` | — | verified: the materialized `input/review-source.json` must digest-match `review_source.digest` and bind the same `target` (transitively `diff_digest`) |
| `budget.max_runtime_seconds` | `timeout_seconds` | clamped to `1..=3600` |
| `budget.max_turns` | `judge.max_steps` | only when `cloud_review.judge` does not pin it |
| bindings `cloud_review.*` | `adapter`, `model.*`, `repo_checkout`, `judge.*`, GCP endpoint fields | adapter-owned extension member |

**Unmapped by design** (documented gaps):

- `spec`, `continuation`, and the review-source `prior_round` context
  have no cloud contract slot — the cloud judge sees only the
  capture+snapshot pair. Prior-round dedup remains a taisan-side
  judgment concern, and remote-only evidence (threads, CI checks) is
  named in the capture's `missing` list.
- `publication_mode` is always `dry-run`: verdicts return through
  `collect` only; posting is never attempted.

## Outcome → report mapping

| Condition | `status` / `reason.code` |
| --- | --- |
| verdict `completed`, findings present | `negative` / `findings_reported` |
| verdict `completed`, no findings | `success` / `completed` |
| cloud `failed`/`cancelled` or verdict `inconclusive`/`failed` carrying auth-class provenance — a declared `error_class`/`failure.class` kind (on the documents or on error-typed `attempts/*/events.jsonl` events), an auth marker in `status.detail`/`verdict.note`, or auth evidence in those events' error-bearing members | `unavailable` / `auth_unavailable` |
| cloud `failed`/`cancelled` or verdict `inconclusive`/`failed` the remote declares non-retryable (`failure.retryable: false` on either document) or a contract-class kind (`invalid_judge_output`, `fetch_bounds`, …, on the documents or on error-typed events) — an explicit `retryable: true` on either document suppresses this contract-class kind inference and keeps the transient class (auth-class provenance is never suppressed) | `refused` / `provider_refused` |
| any other verdict `inconclusive`/`failed`, cloud `failed`/`cancelled`, or any submission/transport/collection error | `unavailable` / `provider_unavailable` |
| admission refusal / capacity-full on submit | `refused` / `provider_refused` |
| missing/unreadable staged credential, auth-classified tool failure | `unavailable` / `auth_unavailable` |
| stale review target (live refs ≠ bound), non-PR node id, missing bindings | `unavailable` / `missing_required_input` |
| request deadline (including a collect that exhausts it on a terminal path) or cloud `timed_out` — including a retained `outcome: "timed_out"` status document on a `failed`/`cancelled` terminal | `limit_reached` / `deadline_reached` |
| non-review role with no `--delegate` configured | `failed` / `unsupported_role` |

Only `disposition == "finding"` verdict members map to `findings[]`:
`key = path:line:category` (bounded 256), `summary = claim` (bounded
4096), `severity = category`, `position = path:line`.
`inconclusive` candidates are logged, never claimed. The member's
`disposition` value passes through to the report member verbatim
(#787) — a `finding` claim becomes the sealed occurrence's
producer-decidability mark the auto-disposition gate consumes; the
closed member grammar judges any out-of-vocabulary spelling at parse.

## Endpoint configuration (Track B)

The change touches two sides: the endpoint's `endpoint.toml`
(`EndpointConfig`, `deny_unknown_fields` — flat keys only) and the
coordinator's installation record (where `worker_credential_ref` /
`worker_provider_config` / `worker_model_api_hosts` live, as top-level
installation fields — `docs/v0.4-acceptance-plan.md` §config).

`endpoint.toml` — relevant keys (alongside the existing identity keys):

```toml
worker_argv = [
  "/usr/local/bin/taisan-worker-cloud-review",
  "--provider-config", "/taisan/provider-config",
  "--runtime-auth", "/taisan/runtime-auth",
  # delegate for non-review roles — the proven local worker
  "--delegate", "/usr/local/bin/taisan-worker-claude",
  "--delegate", "--runtime", "--delegate", "claude",
  # tools outside /usr, /bin, /sbin, /lib, /lib64 must be named (or
  # --bind'ed) so the mount plan binds them into containment:
  "--cwctl", "/usr/local/bin/cwctl",
  "--gh", "/usr/bin/gh",
  "--coding-worker", "/usr/bin/node",
  "--coding-worker-arg", "/usr/local/coding-worker/dist/src/cli.js",
  "--bind", "/opt/google-cloud-sdk",
]
worker_model_api_hosts = [
  "api.anthropic.com",          # existing delegate/model egress
  "api.github.com",             # gh api (graphql node-id resolution)
  "iamcredentials.googleapis.com",
  "oauth2.googleapis.com",      # GCP token endpoints
  "run.googleapis.com",         # gcloud run jobs
  "storage.googleapis.com",     # GCS JSON-API bundle/results IO
]
```

`worker_model_api_hosts` entries must be bare lowercase host names,
sorted and deduplicated, and the endpoint's `isolation_profile_id`
must resolve to a profile carrying a sandbox primitive — an
uncontained profile refuses a launch declaring egress or runtime-auth
at prepare (`capability_missing`).

Coordinator installation record — top-level fields:

```toml
worker_credential_ref = "file:/home/taisan/secrets/cloud-review.env"
worker_provider_config = "/home/taisan/worker-bindings.json"
worker_model_api_hosts = [
  # must be a subset of the endpoint's worker_model_api_hosts
]
```

`/home/taisan/worker-bindings.json` (`taisan.worker.bindings/1`):

```json
{
  "format_version": "taisan.worker.bindings/1",
  "model": "opencode",
  "cloud_review": {
    "adapter": "opencode",
    "model_provider": "anthropic",
    "model_id": "claude-opus-4-6",
    "gcp_project": "<gcp-project>",
    "region": "us-central1",
    "job_name": "cw-review-pilot",
    "bundle_uri": "gs://<bucket>/review-pilot/bundles",
    "results_uri": "gs://<bucket>/review-pilot/results",
    "repo_checkout": false,
    "judge": {"verdict_reserve_seconds": 24, "verdict_attempt_seconds": 480}
  }
}
```

`cloud_review` is an adapter-owned extension member; required keys are
`adapter`, `gcp_project`, `region`, `job_name`, `bundle_uri`,
`results_uri` (plus `model_provider`/`model_id` for non-`fixture`
adapters). `transport` defaults to `gcloud`; with `transport`:
`"fake"` the optional `fake_root` key is forwarded to cwctl as
`CWCTL_CLOUD_FAKE_ROOT` (dry runs only — see below). The optional
`cloudsdk_config` key names a bound, pre-activated gcloud config dir
and is forwarded as `CLOUDSDK_CONFIG` for builds lacking
`CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE` (see below).

`/home/taisan/secrets/cloud-review.env` (staged by the credential
provider to `/taisan/runtime-auth`, mode 0600, ≤ 4096 bytes):

```
GH_TOKEN=<read-scoped token for gh api>
GOOGLE_APPLICATION_CREDENTIALS_JSON={"type":"service_account",...}
```

Alternatively `GOOGLE_APPLICATION_CREDENTIALS=<path>` names a
pre-staged SA key file (add its path as a `--bind` hint so the mount
plan binds it). The shim writes the inline JSON to a mode-0600 scratch
file and sets `CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE` only on `cwctl`'s
environment; `GH_TOKEN` reaches only `gh` children (the `shadow
snapshot` transform is pure-local and runs on the sanitized ambient);
the delegate child receives neither — and it never consumes
`/taisan/runtime-auth` either: one `credential_ref` serves every role
on the endpoint, so that file is cloud-lane material, not a delegate
credential. The delegate is pointed at its own
`--delegate-runtime-auth` path (default `/taisan/delegate-runtime-auth`,
absent unless the operator stages a distinct credential file there);
a coding role on a cloud-cred-bound endpoint therefore fails
credential-missing rather than leaking the lane's secrets into its
model API call (INV-001). `gcloud` builds lacking
`CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE` need the `CLOUDSDK_CONFIG`
fallback instead: stage a **pre-activated** gcloud config dir (one
`gcloud auth activate-service-account` was run into on the operator
side), bind it into the sandbox via `--bind`, and name it in the
optional `cloud_review.cloudsdk_config` bindings member — the shim
then sets `CLOUDSDK_CONFIG` on `cwctl`'s environment. Ambient
`CLOUDSDK*` names stay deny-listed, so the fallback can only observe
the explicitly configured directory, never operator config.

`repo_checkout: true` additionally needs either a **pre-staged GH_TOKEN
secret version** on the Cloud Run job's secret binding (preferred) or
the `CW_REVIEW_GH_*` mint trio (`APP_KEY`/`APP_ID`/`SECRET`, optional
`INSTALLATION_ID`) — when used, stage them as extra `KEY=VALUE` lines
in the runtime-auth file and the shim forwards them to `cwctl`
(ambient `CW_REVIEW_GH_*` names stay deny-listed; note the trio plus
the SA key can exceed the 4096-byte runtime-auth bound).

### Sandbox tool visibility

Children run inside the same containment: tool paths under
`/usr`, `/bin`, `/sbin`, `/lib`, `/lib64` are bound wholesale; anything
else must appear in `worker_argv` (as a flag value or `--bind` hint) to
be bound. `gcloud` also needs `python3` and its SDK directory; the
coding-worker node install needs `node` + its `dist/` tree. `cwctl`
needs local state — `--state-root` defaults under `/tmp`.

## describe

`describe` separates **capability** (what the adapter can do) from
**readiness** (whether it can be executed right now):

- capability: `describe` probes `cwctl --version` (fail-closed — no
  fabricated declaration), then, when `--delegate` is configured, unions
  the delegate's declared `roles`/`capabilities`/`protocol_versions`
  into its own so the endpoint keeps serving non-review roles. With no
  `--delegate` configured, review-only is the genuine capability.
- readiness: a configured delegate that does not answer is
  `adapter.declaration_unavailable` (non-zero exit, stderr note) — never
  a review-only success. The refusal carries a class token:
  `probe_timeout` for a bound-elapsed/wedged sub-probe (transient
  environmental readiness, eligible for bounded retry/backoff) versus
  `declaration_failed` for a non-zero exit, invalid/role-less JSON, or
  spawn failure (deterministic configuration/declaration failure).
  A transient degraded probe therefore cannot become a stored binding
  that later mismatches the healthy declaration (#870/#810).

The cloud-review shim (`workloop-core` `describe_budget`) gives the
`cwctl --version` probe its own bounded wait (3 s; production healthy
probes answered in ~0.19 s under six-slot load) and gives each delegate
`describe` attempt its own 14 s window: the full 10 s inner sub-probe
budget plus the 3.5 s bounded post-deadline teardown budget and 0.5 s of
spawn/scheduling slack so a timed-out delegate shim can finish its
teardown and report its own classified `probe_timeout` before the
parent kills it as an opaque timeout, and so a cold Node/runtime start
is not cut short by the earlier cwctl probe. Delegate retry backoff
doubles per attempt across the bounded schedule (200 ms then 400 ms,
with at most three total attempts); timeout attempts are additionally
capped at two. When the first attempt is itself a timeout, its retry
waits 200 ms; when a fast declaration failure precedes a timeout, the
next retry uses the next schedule slot (400 ms) and the 0.5 s scheduling
slack in the total wait budget still lets it grant a full attempt
window. All attempt waits and backoff (600 ms total schedule plus 0.5 s
scheduling slack; 29.1 s total wait budget) stay inside one total
delegate wait budget; that wait budget charges only attempt waits and
backoff, never the post-deadline teardown wall-clock, so a prior
teardown cannot shrink the next attempt's advertised window and a retry
never replenishes the wait budget. Every retry — whether or not a
timeout preceded it — must fit a full 14 s attempt window in both the
remaining wait and wall budgets. The
endpoint's outer bound is sized to cover the whole retry-sequence worst
case (total waits plus one bounded teardown per timed-out attempt) plus
the endpoint retry budget and margin (#862/#810), so a slow cold-start
delegate is reported by the shim instead of the endpoint killing the
whole `describe` as an opaque timeout, and a wedged delegate still
exhausts its bounded attempts instead of hanging a dispatch pass. The
endpoint retry budget reserves its own per-attempt spawn/scheduling
overhead (`DESCRIBE_PROBE_ATTEMPT_OVERHEAD_MILLIS`) for every bounded
attempt, separate from the shim's 0.5 s delegate-attempt slack, so a
fast failing probe still exhausts all three bounded attempts under
parallel load instead of stopping early when a spawn is descheduled
(#422 Canary flake). The
timeout bound is not a flat bound increase: the attempt window follows
the measured cold-start envelope plus bounded teardown and every refusal
distinguishes the retryable timeout class from a declaration failure.

Admission↔launch mismatch has no degraded-probe path into a stored
binding: every `describe` is a fresh probe (no declaration cache), a
configured delegate that cannot answer at either point refuses
explicitly as `adapter.declaration_unavailable` (never a stored reduced
binding), and probe failures are retried with bounded backoff at the
shim and at the endpoint (`workloop-exec`'s bounded describe attempts,
#580/#862/#810). A declaration cache keyed only by binary identity is
deliberately not used: file identity cannot prove that a delegate's
loaded scripts/modules/config still declare the same capability surface,
so stale reuse could hide a genuine capability change (#870); the fresh
probe plus stored-binding validation stays the freshness authority. An
unanswered admission probe abandons that request before any binding is
recorded, so the repaired configuration binds a fresh request; a launch
re-probe of a stored binding treats an unanswered probe as unavailable,
not as a capability shrink. A timeout retry is also a fresh probe: if
the retry observes a genuinely changed capability, that new declaration
is returned and the endpoint's per-field binding check still fails
closed as a configuration repair — a transient timeout is never
converted into a different normal capability declaration that bypasses
the binding check.

## Local development / testing

```bash
cargo test -p taisan-worker-cloud-review
```

Unit tests use synthetic requests and fixture delegates — no real GCP.
A full-lane dry run is possible on a workstation by setting the
bindings member `"transport": "fake"` + `"fake_root": "<dir>"` in
`cloud_review` and putting stub `gh`/`coding-worker` shims on PATH —
ambient env vars never reach the cwctl child (`CWCTL_CLOUD_*` names
are deny-listed and `CWCTL_CLOUD_TRANSPORT` is always set from the
bindings member), so the transport selection is configuration, not
environment. Production requires the real tool set and the egress
hosts above.
