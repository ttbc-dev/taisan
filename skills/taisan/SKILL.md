---
name: taisan
description: Operate the taisan CLI (execution loop) for an agentic workflow — submit Work, inspect recorded state and Attention, intervene on eligible Executions, judge review findings, and recover lost command responses. Install with `npx skills add ttbc-dev/taisan`.
---

# taisan — run the execution loop through the CLI

You are operating the documented `taisan` CLI envelope. This skill is a thin
wrapper: every operation below is one-to-one with a documented Command or
Query, each delegates to the matching `taisan` invocation, and nothing in
this skill adds, removes, or reinterprets any capability. If you ran the
identical direct CLI calls instead of this skill, you would get the same
behavior, the same replay identity, and the same envelopes.

## Non-negotiable rules

1. **Replay identity is preserved, never rewritten.** Before any mutation,
   retain `(origin, actor, idempotency_key)`, the exact payload, and the
   displayed preconditions (`--work` + `--expected-version`,
   `--expected-execution`, `--head`, Attention version). A rejection is a
   recorded decision bound to that identity — never retarget it.
2. **Never rewrite preconditions to make a rejection pass.** Do not bump
   `--expected-version`, swap a `--head`, rebind a finding decision, or
   mint a fresh key to get past `rejected` / `unknown`. A fresh key is a
   new Command, not a recovery.
3. **Unknown results recover through reconciliation only.** If a mutation's
   fate is `unknown` (lost response), recover with
   `taisan command-result` for the original `(origin, actor,
   idempotency_key)`, or replay the byte-identical command. Never issue a
   fresh key or an edited payload for the same operation.
4. **The skill carries no execution policy.** It never maintains a queue,
   never launches writers outside `taisan`, never invents retry or recovery
   policy, and never treats a conversation ending as cancellation.
   Recorded Work and its ownership remain inspectable after the session
   ends; closing this session cancels nothing.
5. **`process exit 0` is not evidence of acceptance.** Read the envelope:
   `status` ∈ `accepted | rejected | unknown | error` and the `reason.code`
   for rejections/errors. Diagnostics on stderr never corrupt the JSON on
   stdout; commands print exactly one JSON object.
6. **Direct CLI fallback is always available.** Every operation below is
   runnable as the identical direct `taisan ...` call when this skill is
   not installed. Do not gate any step on the skill being present.
7. Acceptance is never Work completion. "Accepted" means durably queued or
   the Intervention applied — always verify with Queries before claiming
   an outcome.

## Before you mutate

1. Read the current recorded state: `work-list`, then `work-detail` for
   the Work, `attention` for what needs an actor, `capacity` for headroom.
2. Take identities and preconditions from that output — never from memory.
3. Choose an idempotency key and keep it. Reuse the same key to replay the
   same Command.

## Setup the installation (operator)

Setup configures the installation profile; it runs before any workflow
Operation and never touches queued Work. The same command lines run
verbatim as direct CLI calls. Flags below are the minimal shapes; each
takes repeatable forms documented by the CLI's own help output.

```
taisan init --endpoint <ENDPOINT> --repo <REPO_ID:USE> --role <ROLE:ACTOR:CREDENTIAL_REF> --observe <ROLE:LOGIN@HOST/REPO> --egress <EGRESS_HOST>
```

```
taisan check --probe
```

```
taisan check
```

`init` scaffolds the profile from observed evidence — it never
fabricates identity and never rewrites an existing config. On a
`github` host the repository id is the `owner/name` slug (never the
numeric repository id); `init` refuses any other form. `check --probe`
is the readiness bootstrap and comes first: a bound `github` host
gets a github probe backend (an installation binding no github host
keeps the fail-closed `capability.unknown`), and a passing run
records `probe_unix_seconds` for every bound role in the profile's
`identity_evidence` plus the configuration binding it is trusted
against (`probe_binding` — actor, host adapter, host instance, pinned
repository, credential reference,
capability question set) — a refusal, never a fabricated pass. `check` is
the ordered offline preflight: exit 0 when every stage passes, exit 3
at the first failing stage — including a profile carrying a non-slug
github repository id. Run it after the probe: a plain `check`
requires the recorded probe evidence and fails
`identity.probe_evidence_absent` at stage 2 until a passing
`check --probe` recorded it, and fails `identity.probe_evidence_stale`
when the host adapter, pinned repository, credential reference or a
capability floor changed after the
probe; a probe run that could not maintain
the evidence leaves a durable invalidation a plain `check` refuses
(`identity.probe_evidence_invalidated`). Setup commands are not
replayable mutations: their envelopes carry `command: null`, and they
queue nothing.

## Operations

Each block is the minimal runnable invocation; the same command lines
work verbatim as direct CLI calls. Optional flags are listed in the
prose under each block. Placeholders: `<WORK_ID>`, `<EXECUTION_ID>`,
`<N>` (observed `work-detail` version), `<KEY>` (your idempotency key).

### Submit new Work

```
taisan submit --intent <INTENT> --idempotency-key <KEY>
```

Accepted means durably queued — not completed, not necessarily started.
Optional: `--issue <repo>:<number>` (repeatable, each paired positionally
with `--issue-revision <rev>` and `--issue-digest <digest>`; the CLI never
fabricates them), `--constraint "<constraint>"` (repeatable),
`--verification "<argv> <argv> ..."` (repeatable, space-separated).

### Inspect progress and evidence (Queries)

```
taisan work-list
```

```
taisan work-detail --work <WORK_ID>
```

```
taisan attention --work <WORK_ID>
```

```
taisan capacity
```

`attention` without `--work` spans every Work. Show canonical identities,
recorded state, unavailable sources, and blockers. Agent inference is not
recorded evidence; an unavailable source is surfaced in
`sources[].availability` inside an `accepted` envelope, never translated
into an empty workload. A not-found item is `accepted` with
`result: null`; an unreadable store is `error` at exit 4. (Exit 5 is not
produced by Queries — it belongs to a `rejected` Command whose
`reason.code` is `source_unavailable`.)

### Intervene on eligible Executions

```
taisan retry --work <WORK_ID> --expected-version <N> --expected-execution <EXECUTION_ID> --idempotency-key <KEY>
```

```
taisan resume --work <WORK_ID> --expected-version <N> --execution <EXECUTION_ID> --idempotency-key <KEY>
```

```
taisan extend-budget --work <WORK_ID> --expected-version <N> --seconds <SECONDS> --rationale <TEXT> --idempotency-key <KEY>
```

```
taisan extend-fix-budget --work <WORK_ID> --expected-version <N> --invocations <INVOCATIONS> --rationale <TEXT> --idempotency-key <KEY>
```

```
taisan extend-transport-budget --work <WORK_ID> --expected-version <N> --retries <RETRIES> --rationale <TEXT> --idempotency-key <KEY>
```

```
taisan cancel --work <WORK_ID> --expected-version <N> --idempotency-key <KEY>
```

```
taisan acknowledge --work <WORK_ID> --expected-version <N> --attention <ATTENTION_ID> --idempotency-key <KEY>
```

```
taisan acknowledge --work <WORK_ID> --expected-version <N> --reason <CLASS> --idempotency-key <KEY>
```

```
taisan acknowledge --all --idempotency-key <KEY>
```

Use the observed version and target identities from the Queries above.
`retry` creates a new Execution after confirmed failure; `resume`
continues a paused one; `extend-budget` adds `--seconds` to the Work's
recorded `automatic_time_limit_seconds` with a `--rationale` recorded
on the ledger (at most 2048 UTF-8 bytes) — the recorded operator answer
to an `automatic_time_exhausted` halt, after which `retry` mints an
Execution that can dispatch instead of instantly re-failing the
unchanged ceiling; `extend-fix-budget` is the same answer for the
Work-wide fix-invocation bound — `--invocations` adds to the recorded
`max_fix_invocations`, the recorded operator answer to a
`fix_budget_exhausted` pause, after which `resume` lets the paused
Execution mint its Fix instead of instantly re-pausing on the
unchanged bound; `extend-transport-budget` is the same answer for the
publication-gating transport retry bound — `--retries` adds to the
recorded `transport_max_retries`, the recorded operator answer to a
`transport_exhausted` pause, after which `resume` lets the paused
Execution republish its pending verified produced commit without
re-running the fix invocation (advisory review-delivery failures are
accounted separately and never exhaust this bound); `cancel` is an intervention, not writer-safety
proof: a queued or paused Execution is cancelled immediately, while a
live one settles through the uncertain-stop path until writer safety is
established — cancellation is never stop proof. `acknowledge` releases
nothing: `--attention` retires the displayed currently derivable
Attention version, while `--reason <CLASS>` and `--all` issue the
bounded bulk `acknowledge_many` command (at most 256 currently
derivable, unacknowledged versions under the scope — open plus
superseded-but-unretired — re-issue to drain a remainder); the
work-less form sweeps unbound `att:arm:` drops and the
`dispatch_starved` stall. Attention items have a lifecycle —
`open`, `resolved`, `acknowledged`, and `superseded` when durable
state proves the decision is no longer owed (a decided Work's
pre-terminal arm drops, a newer arm for the same change, a landed
binding, or a dead bound subject); the run loop's attention pass is
the bounded reconciler that retires superseded versions durably and
the `anomalies` census lists attention as a covered class.
`cancel` optionally takes `--execution <EXECUTION_ID>`.
`resume` optionally takes `--note "<text>"`: a bounded operator
instruction (at most 2048 UTF-8 bytes) recorded on the Execution and
carried, one-shot, as a marked trailing constraints entry into the next
Coding/Fix request.
Ineligible or stale preconditions are `rejected` at exit 1 (`reason.code`
such as `ineligible` / `stale_work_version`), never silently retargeted.

### Judge review findings

```
taisan judge-findings --work <WORK_ID> --expected-version <N> --head <HEAD> --decision <OCCURRENCE_ID>:fix --idempotency-key <KEY>
```

```
taisan release-judgment --work <WORK_ID> --expected-version <N> --head <HEAD> --idempotency-key <KEY>
```

Preserve head and finding identities. `--decision` is repeatable and
takes `<occurrence_id>:fix|dismiss|accept|wait[:rationale]`; the Core
enforces current finding-set coverage — a stale head or an incomplete or
grown finding set is `rejected` (`stale_head`, `invalid_request`).
Conversational approval alone authorizes nothing. An accepted answer is
`judgment_recorded`: `result.round_id` names the judged round and
`result.convergence` carries its cross-round context — ordinal among
sealed rounds, per-round/cumulative finding counts, recurring vs new
finding keys, `review_rounds_used` vs `max_review_rounds`,
`fix_invocations_used` vs `max_fix_invocations`, and the heads
reviewed. `work-detail`'s `result.review_convergence` carries
the same context whenever a sealed round covers the current target —
read it before answering; it is read-only and gates nothing.

### Recover a lost command response

```
taisan command-result --origin <ORIGIN> --replay-key <KEY>
```

```
taisan command-result --command-id <COMMAND_ID>
```

Reuse the original `(origin, actor, idempotency_key)` — or replay the
byte-identical command. If recovery is unavailable, preserve the
`unknown` status and do not create a fresh request.

## Reading results

| `status` | meaning | what you do |
| --- | --- | --- |
| `accepted` | Command/Query completed and its durable result is recorded | continue; acceptance ≠ completion |
| `rejected` | domain refusal; exit 1 (or 5 when `reason.code` is `source_unavailable` — the failure class wins over the rejection class) | read `reason.code`; surface it; never rewrite preconditions |
| `unknown` | fate undetermined (exit 6) | recover via `command-result` / identical replay only |
| `error` | usage/config/store/query-refusal failure; nothing recorded as accepted | fix the environment or input; exit 2 (usage), 3 (config), 4 (store), or 1 (`forbidden`) |

## Scope

Installation is implicit (`load_or_create` on first use) and the
`run` driver, the `propose` selector batch, and resource
claim/release are operator-facing surfaces invoked directly against an
installation; this skill covers the Setup rows and the workflow
Operations listed above and adds nothing else, and it names no surface
that does not ship in the CLI. TUI and MCP are not part of this skill.

## What this skill never does

- It never launches workers outside `taisan`, never maintains its own
  queue or authoritative state, and never invents recovery policy.
- It never retries with a fresh idempotency key under an `unknown` or
  lost-response outcome.
- It never reports an accepted Command as Work completion or as merge
  approval.
- It never acts on conversational approval; judgments bind to recorded
  head and finding identities.
