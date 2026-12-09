# Operational Pilot Report — ops-pilot-651

Status: **v0.4.1 Final Acceptance in progress** — hold lifted; new
frozen candidate `8b59bd05` deployed (incarnation `inc-ce3cdd4a…`),
`max_output_bytes` raised to 64 MiB and confirmed sealing into new
requests (e-47:inv:0). w-36/w-37 confirmed **unrecoverable**
(work-wide automatic time limit exhausted; formal `retry` mints
immediately-exhausted executions — recorded, not bypassed). Phase 2
Ship Arc opened via the normal intake path (`intake-47`: 15 works
admitted w-38…w-52); w-38/cw#358 coding invocation inv-85 in flight.

This report covers an owner-authorized operational pilot of the taisan
VPS deployment (workloop v0.4.0 line). The VPS executor and coordinator
run unattended as systemd units; the pilot submits real work through the
normal `submit` path and observes the nine-phase loop end to end.

Sanitization: source repositories are referenced by role per `AGENTS.md`
("the worker repo" = the private autonomous coding-worker repository).
Issue numbers cited as `cw#N` and commit SHAs are owner-verifiable
locators that resolve only inside the private source repositories
(owner-only evidence locators, same convention as
`docs/source-workflow-audit.md`). No credentials, endpoints beyond the
forced-command alias, or secret material appear here.

## 0. Run envelope

| Field | Value |
| --- | --- |
| Deployment | VPS `taisan-vps` (x86_64, Ubuntu 24.04), reached over the `taisan-vps` ssh forced-command alias |
| Coordinator | `taisan --db /home/taisan/workloop.db run` under `taisan-coordinator.service`; installation profile `/home/taisan/config.toml` (`capacity_slots = 1`, `intake.enabled = false` — armed, not live-dispatching) |
| Executor | `taisan-executor serve --config /home/taisan/executor/endpoint.toml` under `taisan-executor.service`, endpoint_id `ep-taisan-vps-1`, isolation profile `taisan-reference-v0.1` (bwrap-contained Worker launches) |
| Executor incarnation | `inc-2c8fda5efa2c494ea92734e6658b14b5` (since the 2026-12-07 03:05 CET redeploy); prior `inc-deb47c40…` survived the 23:52 CET Dec 6 unit restart |
| Coordinator revision | `4fb85d25` (merge of #656 — egress head-timeout fix; also carries #654 T-1 coordinator settle and the #653 invariant-lane fixes) since the Phase A re-run; prior `f7d3ebed` |
| Worker launch | `worker-stderr-wrap.sh` → `coding-worker-managed` shim, pi runtime, model egress via per-invocation CONNECT proxy to the declared `worker_model_api_hosts` allowlist |

## Phase A — deployment update

VPS endpoint and coordinator updated to `f7d3ebed` and restarted under
systemd. Incarnation `inc-deb47c40…` bound on executor start; the same
incarnation survived the later 23:52 CET Dec 6 unit restart, so
incarnation fencing remained coherent.

## Phase A re-run — candidate 4fb85d25 (2026-12-07 ~03:05 CET)

Owner unblock: cw#515 root cause landed as taisan #656 (egress
head-timeout fix, merge `4fb85d25`) plus #654 (T-1 coordinator settle,
`9f1708d0`) and worker-repo #516 (T-1 `verification_evidence` whitelist,
`f73a91b`).

1. **Candidate confirm.** `origin/main` HEAD verified byte-exact
   `4fb85d25e95e75deafa87800f63bad26c1debfb4` — no newer mainline commits
   at fetch time; adopted verbatim.
2. **Preflight.** All executor request dirs terminal
   (bound+collected+stopped); capacity limit 1 with no slot holders;
   w-36/w-37 paused_judgment, no live invocations; disk 6 %, memory
   ~21 GB free. Rollback path: prior release dir
   `/opt/taisan/v0.4.1-f7d3ebed` kept intact behind the `current`
   symlink. Store (`workloop.db`) and endpoint state untouched.
3. **Build + deploy.** Coordinator and executor built on-VPS from the
   same candidate checkout (`/home/taisan/build/v0.4.1-cand`,
   `cargo build --release --workspace`, 3 m 05 s, clean except one
   pre-existing unused-dependency warning in workloop-github). Staged to
   `/opt/taisan/v0.4.1-4fb85d25/bin/`; executor restarted first (new
   incarnation `inc-2c8fda5e…`), then coordinator; first pass ran the
   full 9 phases. Binary sha256s recorded in ops notes.
4. **Managed worker pin — corrected mid-deploy.** The deployed
   `coding-worker-managed` dist pins the worker repo's
   `issue-508-remote-custody` branch (declares `artifact_json`), not
   mainline. Deploying mainline `f73a91b` briefly regressed the lane —
   inv-69/inv-70 refused `unsupported_role: required capability
   artifact_json is not declared by this adapter` (fail-closed refusal,
   ~0 s, no paid tokens burned). Root cause: mainline
   `DECLARED_CAPABILITIES` never carried `artifact_json`; the capability
   lives only on the unmerged #508 branch. Restored the previously
   deployed dist byte-exact from its on-host backup; no worker-repo
   revision currently combines #508 remote-custody + #516
   `verification_evidence` — flagged to the owner (the InvariantCheck
   lane's worker-side consumption still needs a combined build).
5. **Resume path.** `resume` on both paused works created no new
   invocation content for the mis-deploy window: inv-69 (w-36) and
   inv-70 (w-37) both failed `unsupported_role` on the wrong dist and
   settled `confirmed_failure`. `retry` then created fresh executions
   e-39 (w-36) and e-40 (w-37) — these are the egress-fix live test.
6. **Egress-fix live check — PASSED.** inv-71 (e-39, w-36) launched
   contained at 03:14 CET on the new executor (`__sandbox-relay` egress
   path = the #656 fix surface) and ran to completion: **596 s elapsed,
   48 turns, clean exit** — versus inv-68 dying at ~98 s/17 turns with
   UND_ERR_SOCKET on the same task class. Provider streaming through the
   per-invocation CONNECT proxy held for the whole run (11,236 adapter
   events). Report `negative/checks_failed`; produced head
   `cc4615142c6fa21b5b99fa629244396274a9da58` on base `b04b1259…`,
   withheld from publication (not on the GitHub remote) pending
   verification — consistent with the custody contract. Collection
   ~15.87 MB in chunked ops (third ≥15 MB clean run).

   New finding (not a paid-provider blocker): the declared
   `npm run lint` / `npm test` verifications exit 127 in the contained
   workspace — `tsc: not found`, because the fresh checkout carries no
   `node_modules` and there is no npm-registry egress. node/npm
   themselves are bound in and run; only devDependencies are absent.
   Options: stage the toolchain/node_modules through the verification
   boundary, or place verification remote. e-39 sits `waiting` on
   completion assessment (checks_failed ≠ verified); e-40 (w-37)
   queues behind the held slot — `parked_selector_starvation:
   capacity_exhausted` in the anomalies census, working as designed
   under capacity_slots=1.

## Phase B — chunked_collect live verification (w-36 / e-37 / inv-67)

First real-scale exercise of the bounded chunked collection path (#650/#651)
on the production lane:

| Metric | Value |
| --- | --- |
| Collection size | 15,230,699 B |
| Retrieval | 42 chunked collect ops |
| Integrity | manifest byte-identical to the collected body |
| Worker outcome | report `unavailable/provider_unavailable` — `session_error: terminated: other side closed (UND_ERR_SOCKET)` (cw#515 class), first reproduction on the coding lane |
| Produced commit | `752f8170` — imported to quarantine as evidence |
| Work disposition | w-36 `paused_judgment` ("worker report classified unavailable; environment repair required"); owner ruled it stays parked |

## Phase C — real-task ship flow (w-37 / e-38 / inv-68)

Next devflow-selected real task submitted pre-restart:
worker-repo issue cw#437 ("evaluate convergence checks only for the
current PR head after a repair push"), submit idempotency key
`pilot651-w437-submit`.

Timeline (VPS local, CET; runtime.log stamps UTC):

- 00:31:50 — inv-68 launched (contained, coding role)
- 00:31:52–00:33:29 — 17 turns in ~98 s; four `adapter.retry` events at
  ~12–16 s spacing (23:32:45Z, 23:32:57Z, 23:33:11Z, 23:33:29Z), then
  `adapter.pi:error`
- 00:33:31 — `managed run: role=coding outcome=error
  error=session_error: terminated: other side closed (UND_ERR_SOCKET)`;
  verdict `unavailable/provider_unavailable`; produced head `03e8b699…`
  committed before exit (leader exit 0)
- 00:34 — collection ran: 4 items, 15,112,402 B total via 45 chunked
  collect ops (`report.json` 759 B, `runtime.log` 133,752 B,
  `handoff.json` 422 B, `objects.bundle` 14,977,469 B covering git range
  `651d544e..03e8b699`)
- ~00:38 — binding finalized; work parked `paused_judgment` with
  "worker report classified unavailable; environment repair required"

The produced commit modifies only `artifact.json` (the worker was killed
mid-task at turn 17) and was never pushed — it is preserved inside the
digest-pinned `objects.bundle` on the endpoint.

**Phase C outcome: reproducible blocker.** Two consecutive real-scale
coding works failed with the same cw#515-class provider socket drop.
Per the pilot's blocker rules the same paid failure is not repeated
deliberately: no further coding submissions until the owner directs a
pi-side fix or a different lane.

## Phase D — pi/provider socket-drop observation

Evidence for cw#515 ("Investigate repeated Pi Fix session socket
disconnects in managed execution") was posted to the issue covering both
inv-67 and inv-68. Consolidated observations:

- The drop is mid-session, not at connect time — turns progress normally
  before the socket closes.
- The retry budget exhausts in ~45 s (4 retries at ~12–16 s spacing)
  before the run classifies `unavailable`.
- The failure boundary sits between the in-sandbox pi process and the
  model endpoint (egress rides the per-invocation CONNECT proxy under
  `taisan-reference-v0.1`). Executor transport and chunked collection
  were healthy on both runs — verified twice at ≥15 MB.
- Both workers exited cleanly and produced digest-pinned artifacts, so
  no work product was lost; the cost is a paid run that cannot complete
  plus a parked work item.

## Phase E — review/converge observation

Not reached: no work has progressed past the coding stage into
review/converge in this pilot window. The two real-scale attempts both
parked at judgment after provider_unavailable.

## Phase C.1 — worker dist unification (2026-12-07 ~04:30–05:35 CET)

inv-71 proved the egress fix but exposed a second gap on the worker
side: the deployed dist (built from the worker repo's unmerged
`issue-508-remote-custody` branch, `f9b9f29`) lacked three mainline
fixes the `4fb85d25` coordinator now emits requests against. Observed
failures, all fail-closed refusals with zero paid tokens burned:

- inv-72/inv-74 (`invariant_check`, `invalid_request`): the 508-branch
  dist refuses the `task.verification_evidence` member (#516/`f73a91b`)
  as an unknown field — unknown members are refused by design.
- inv-75 (`coding`, `missing_required_input`): the same dist refuses
  any active line in `.git/info/exclude`; the executor stages
  preparation-owned residue excludes (`__pycache__/`, `*.pyc`, `*.pyo`,
  #512) that only #513/`651d544` teaches the worker to allowlist.
- inv-76 (`coding`, same refusal) — stale: spawned 05:30:20 on the old
  dist, ~2 min before the combined dist landed at 05:32:33; the refusal
  is correct behavior for the code that ran, not a regression of the
  fix. The work re-queued itself (`e-40` `queued`) rather than pausing.

**Mitigation — pilot integration branch.** No worker-repo revision
combined #508 remote-custody with the mainline fixes, so a local
integration branch `pilot-508-plus-516` was built on-VPS:
`f9b9f29` + cherry-picked `f73a91b` (#516), `d959f46` (#507 bindings
adapter selection), `651d544` (#513 residue-exclude allowlist) → tip
`71a5b7f`. One semantic conflict (`src/managed/cli.ts` import block)
resolved by unioning the 508 remote-custody imports with #507's
`RUNTIME_PRODUCT`/`loadProviderConfig`. `tsc -p` clean; managed +
workspace-git `node --test` suites **264/264 pass** — including the new
#513 residue-exclude cases and #516 `verification_evidence` shape cases.
(`workspace.test.js`'s ls-files stall probe fails on pristine `f9b9f29`
too — pre-existing/environmental, not a merge regression.)

Deployed to `/usr/local/coding-worker` (backup
`/usr/local/coding-worker.bak-508f9b9f29-20261207`). Verified in the
compiled dist: `artifact_json` declared, `verification_evidence` parsed,
`ENDPOINT_RESIDUE_EXCLUDE_PATTERNS` present.

**Live result:** e-39-inv-3 (w-36 re-dispatch, coding) launched ~05:33
on the combined dist, passed the exclude-residue probe that refused
inv-75/inv-76, and is streaming a real pi session — first invocation
exercising 508+507+513+516 simultaneously. w-37/e-40 queued behind it
under capacity_slots=1.

Flag for owner: the integration branch is VPS-local; if this direction
is right, the worker repo needs a real merge of the 508 branch with
mainline (or rebase) so the deployed worker pins a reviewable revision
again.

**Outcomes on the combined dist (2026-12-07 ~05:35–06:10 CET):**

- inv-77 (e-39:inv:3, w-36 coding): **ran to completion — 1,137 s,
  119 turns, clean exit.** No refusal, no socket drop. Report
  `negative/checks_failed` again (`npm run lint`/`npm test` exit 127 —
  the same `tsc`-absent sandbox-toolchain gap, not a transport or
  provider fault). Produced head
  `d5ce1acf02e6bc76401754e60732ec385fc8ffc3`, withheld pending
  verification per custody contract.
- inv-78 (e-39:inv:4, w-36 invariant_check): request carried
  `task.verification_evidence` (2 items, e.g. `verify-15`) — **accepted
  and executed** (the member that refused inv-72/inv-74 on the 508-only
  dist). Pi session ran 151 s / 23 turns; the model returned
  `inconclusive` on both items (`no-todo`, `tests-pass`; empty refs),
  which the worker classifies `failed/internal_error: incomplete
  invariant coverage`. e-39 settled `paused` — operator judgment point.
  `inconclusive` is arguably the honest verdict for `tests-pass` (no
  runnable toolchain in-sandbox); whether inconclusive coverage should
  pause the execution or settle differently is a spec question —
  flagged, not treated as a pilot blocker.
- inv-79 (e-40:inv:3, w-37 coding): **ran to completion — 998 s, 60
  turns, clean exit.** Report `negative/checks_failed` (same `npm run
  lint`/`npm test` exit 127 — identical output digests to inv-71/inv-77,
  confirming the absent `tsc`/node_modules cause, not a run fault).
  Produced head `260f5f9bb364d00ecad0c6cd7f0276fbdbea47c8` on bundle
  base `71a5b7f1…` — note the workspace was seeded from the VPS-local
  integration branch, so the produced commits sit on top of the three
  unpushed cherry-picks; quarantined in `objects.bundle` only.
- inv-80 (e-40:inv:4, w-37 invariant_check): second live acceptance of
  `task.verification_evidence` (2 items). Pi session ran 215 s / 20
  turns; again `inconclusive` on `no-todo` + `tests-pass` →
  `failed/internal_error` → e-40 `paused`. The inconclusive-coverage →
  pause pattern is now reproduced on two works (w-36, w-37) — tracked
  under worker-repo cw#517 (assigned to an impl agent, not the pilot).

## Owner hold (2026-12-07, post-inv-80) — lifted 2026-12-09

Per owner directive: w-36 resume is ON HOLD pending the assigned
blocker tracks (taisan#658 toolchain, cw#517 inconclusive-vs-failure,
taisan#602 mechanical proof binding, cw#508 formal merge). Both w-36
and w-37 sit `paused` at the invariant-coverage judgment; no pilot
action pending. New paid submissions require owner direction.

## v0.4.1 Final Acceptance — Phase A/0 (2026-12-09 ~01:20 CET)

Hold lifted; frozen candidate set: taisan `8b59bd05` (merge of #671 —
#670: seal `ExecutorLimits` into verification runs at mint + boundary
recalibration), coding-worker `42ab315a` (mainline: #509 508-merge +
#518 inconclusive fix + #522 machine-owned proof items). While the
pilot held, the deployment was advanced independently: release
`bf5c6936`, worker dist rebuilt at `42ab315a` (Dec 8 13:24), egress
allowlist extended with `api.commandcode.ai`, `verify-toolchain`
staged (`/opt/taisan/verify-toolchain`), npm-registry egress granted
for verification, and e-41…e-44 ran (all failed; e-43/e-44
`collection-over-bound` — produced ~15.3 MB bundles vs ~14.2/12.0 MB
remaining output bound under the default 16 MiB `max_output_bytes`).

**Candidate freeze evidence.** `origin/main` HEAD == `8b59bd057e1b…`;
CI on the merge green (Rust 8m37s, CodeQL 4m41s, Gitleaks). On-VPS
build from `/home/taisan/build/v0.4.1-final` (3 m 26 s, one
pre-existing warning). Binary sha256: taisan
`c9402c32cfff0e2826aff520c0021294cca65b4e0ee62b607bf948e2f678a8de`,
taisan-executor `5add0b89728b781f16e8e5c126eec09e7cbba3dc635b17e90189f6b6c90ea1ad`.
Worker dist pinned: `/home/taisan/src/coding-worker` clean at
`42ab315a`; deployed dist carries the machine-owned-items and
inconclusive markers; no rebuild performed (pin verified, per brief).

**Deployment.** Config backups `*.bak-20261208-p041`; prior release
dirs intact (`v0.4.1-bf5c6936` = rollback). `workloop.config.json`
gained `placement.endpoint.limits.max_output_bytes = 67108864` (64 MiB;
input already 64 MiB, `max_state_bytes` 256 MiB consistent). Executor
restarted first (new incarnation `inc-ce3cdd4a793d4cfb9ccb173d167c5624`),
then coordinator; `taisan check` all stages pass; loop ticking.

**Limit sealing.** New request e-47:inv:0 bound under the new
incarnation with sealed `max_output_bytes = 67108864`; retained request
e-44's binding still shows its sealed `16777216` — seals are immutable
per request, exactly as the contract requires.

**Verification environment.** `verification_toolchain` +
`verify-cache` + npm egress are configured; host-level smoke
(`verify-smoke3`: npm test 3343/3345 pass) shows the toolchain works,
but in-sandbox proof is still owed — every recent remote verify run
(inv-71/73/77/79) refused deterministically: `source bundle ~15 MB
exceeds the staged-item bound 458752`. #670's sealed-limits mint is the
fix under test; the first verify run on this candidate is the gate.

## Phase 1 — existing-work recovery (w-36/w-37)

Read-only assessment plus two formal `retry` attempts (contract path,
no DB edits):

- w-36/e-43 (`runtime_budget_exhausted`) → `retry` minted e-45, which
  failed immediately `automatic_time_exhausted` before any request —
  the Work-wide automatic time limit is spent.
- w-37/e-44 (`stopped; recorded failure`) → `retry` minted e-46, same
  `automatic_time_exhausted`.
- **Verdict: both works unrecoverable by contract.** Per the brief,
  the reason is recorded and the proof obligations fold into Phase 2's
  fresh Arc (w-45 re-admits the same underlying issue cw#437 through
  normal selection).

## Phase 2 — fresh Issue-to-PR Ship (in flight)

Normal selection + admission: `taisan intake` (manual trigger, the
same coordinator path the scheduler drives) ran `intake-47` — the
`public-issue-selector` proposed candidates over `shimpeiws/coding-worker`
`label:bug`; **15 works admitted** (w-38…w-52 → issues 358, 402, 405,
424, 434, 435, 436, 437, 438, 439, 441, 442, 443, 445, 456), 11
capacity-deferred. w-38 (cw#358, p1) is the de-facto Arc work;
inv-85 (coding) launched 00:38 UTC on the combined, pinned worker.

**inv-85 outcome (e-47:inv:0).** The run executed real work end-to-end
on the **CommandCode provider** (`commandcode/deepseek/deepseek-v4.1-flash`
— first paid-run evidence of the new provider; 659 s, 77 turns, no
socket drop, no refusal). The model produced real edits across src/test
files, then the managed **commit screen refused**: `staged residue
embeds credential material (github-token, bearer-token)` — the
cw#441-class false-positive the task's own subject matter (provider
error/auth surfaces) provokes almost deterministically. Report
`failed/internal_error`, no produced head; collection `invalid /
nothing_produced`; execution settled `failed/worker_report_failure`
(recorded_seq 26624). The 15,366,399 B objects.bundle + 1.08 MB log
collected cleanly under 64 MiB — the same byte size that over-bounded
at 16 MiB on e-44. Per "don't repeat the same paid failure", w-38 is
not retried; the refusal is evidence for cw#441 (itself queued as
w-48).

**inv-86 outcome (e-48:inv:0) — first clean Ship candidate.** w-39
(cw#402) completed `success`/`completed` on the CommandCode provider:
509 s, 54 turns, no socket drop, produced head `c363b79b1ff6f8f0ee01e7
e29b1f3f4b5e78125d` custodied in objects.bundle (15,133,530 B — third
consecutive ≥15 MB collection under 64 MiB). The execution then minted
`e-48:inv:1` role `invariant_check` (pending at observation time) —
spec `invariant_set` drives this lane independently of
`verification_argv`, which intake-admitted specs leave empty
(verified on w-39's spec: `verification_argv: []`, so no supervisor
verify run mints for intake works).

**Mechanical-proof Arc setup.** To exercise the supervisor verify run
(the path #670's sealed `ExecutorLimits` fix gates — every prior verify
run refused deterministically on `source bundle ~15MB exceeds
staged-item bound 458752`), a manual submit with `--verification` is
required. The submit binding needs the issue's content digest; the
canonical rule was recovered from
`workloop-core::domain::issue_content_digest` — `SHA-256("s1-issue-v1:"
+ title + "\n" + body)` — and validated by recomputing w-39's stored
spec digest for cw#402 (`6de6ed8b…`, byte-exact match). cw#521 (a
repo-local bug: managed-run report bound pre-check over-billing head
fields ~76 B on head-less paths) was submitted as **w-53/e-62** with
`--verification "npm run lint"` + `--verification "npm test"`, issue
revision `2026-12-07T15:02:49Z`, digest `7be27899ecf8ca1e…`. It is
queued behind capacity-1 while w-39's post-success arms run.

**inv-87 outcome (e-48:inv:1, invariant_check) — cw#517-shape change
confirmed.** The run accepted `task.verification_evidence` (2 items:
`no-todo`, `tests-pass`) on the pinned worker and reported `status:
inconclusive` / `reason: completed` in 72 s / 17 turns — both items
returned `inconclusive` with empty refs. The decisive difference vs
the inv-78/inv-80 pattern (worker `71a5b7f`): the coordinator now
settles the execution as typed `failed/invariant_unproven` ("invariant
check completed but unproven on the pending revision") and raises a
`confirmed_failure` attention with next_action `decide retry or
repair` — a contract-defined recovery point, not the earlier
`internal_error` → `paused_judgment` dead-end. A contract `retry`
(expected-version 2 / e-48) was accepted and minted **e-63**, queued
behind capacity-1; whether the model's inconclusive verdicts recur on
retry is itself cw#517-relevant data.

**inv-88 outcome (e-49:inv:0) — longest clean run yet.** w-40 (cw#405)
completed `success`/`completed` on CommandCode: 6,420 s (107 min), 171
turns — well past every prior envelope — produced head
`8882d162e39932c0e9b6fec07bcd47b0eb68b109`. Collection: 22,306,873 B
across 4 entries (objects.bundle 15,310,349 B + runtime.log
6,995,354 B) via **62 chunked collect ops** — the largest
real-scale chunked transfer of the pilot, still well under the 64 MiB
sealed bound.

**inv-89 outcome (e-49:inv:1) — third consecutive systematic
`inconclusive`.** 216 s / 20 turns, `status: inconclusive` /
`reason: completed`, both items (`no-todo`, `tests-pass`) unproven
with empty refs. With inv-78/80 (w-36/w-37), inv-87 (w-39), and
inv-89 (w-40), the invariant-check lane is 4/4 inconclusive across
three different works and two worker revisions. e-49 settled
`failed/invariant_unproven` → `confirmed_failure` attention (typed,
retryable — the #518 shape). Because all intake-admitted specs share
the identical invariant_set (`no-todo`, `tests-pass`), every queued
work — including w-53 — transits this same gate; a paid coding run
followed by a deterministic unproven verdict is the expected outcome
per work until the proof-environment question (cw#517 track) is
resolved. Grinding the queue as-is would repeat the same paid failure
~13 more times; held for owner decision (see Blockers).

### Invariant-gate investigation (operator directive, stored-trace analysis)

**Dispatch stop.** `taisan-coordinator` was stopped (quiesces the
9-phase dispatch loop; no new invocations mint). The one in-flight
paid run (inv-92, w-42/cw#424 coding, ~4 min in) was terminated at
process level after `taisan cancel --work w-42` settled the Work —
run artifacts remain in the request dir for later reconcile; queued
works stay queued (no blanket cancel). Executor unit left running.

**Root cause — spec-operations, not a product defect.** Trace facts:

- The approved set is `worker_dispatch.invariant_set` →
  `invariants-1` r1, digest `7904fb2864d7…`, items
  `["no-todo","tests-pass"]` — **both bare-string `InvariantItem::Id`
  semantic ids**, no `proof` members.
- The checker request (`taisan.worker.request/2` for e-49:inv:1)
  carries `task.invariant_set` as **digest only**; the set body is
  staged as `invariant-set.json`; `task.artifact.produced` pins the
  exact commit; `required_capabilities` =
  `artifact_json, process_control, workspace_read_only`;
  `verification_egress_hosts: [registry.npmjs.org]`; **no
  `task.verification_evidence`** on intake works (their
  `verification_argv` is `[]` → zero verify runs → zero evidence
  bodies; w-36/w-37's checks had 2 evidence bodies = the refused
  verify runs).
- The worker-side prompt (deployed dist, `invariant-check.js
  buildInvariantPrompt`) instructs: *"Locate each invariant's
  statement inside the checkout (docs, source, AGENTS.md, invariants
  manifests, or comments naming the id)"* and *"inconclusive: the
  statement is absent or cannot be verified from the checkout —
  never guess conformance"*. refs are optional digest pointers —
  "omit them when you have no digest to cite — never fabricate".
- The produced checkout (read-only, no write tools, no node_modules)
  carries **no normative statement** for either id — only the
  worker's own unit-test fixtures and mechanism docs
  (`docs/invariant-set-proof-items.md`, `docs/taisan-managed-worker.md`).
- Raw model answer (inv-89/inv-91 tails): protocol-exact
  `INVARIANT_ITEMS` block, both items `inconclusive`, refs `[]` —
  an honest verdict per the prompt contract, not a model failure.
  Empty refs follow from inconclusive verdicts (nothing to cite).

So the checker's verdict is **correct**: the set declares two ids that
cannot be proven in this repository — `no-todo` has no locatable
statement, `tests-pass` is a mechanical claim that was never bound to
`verification_argv`. The coordinator's `failed/invariant_unproven` +
`confirmed_failure` settlement is the designed fail-closed behavior.

**w-53 audit.** Spec carries `verification_argv =
[["npm","run","lint"],["npm","test"]]` and the same bare r1 set →
supervisor verify runs would mint (remote placement, sealed 64 MiB,
toolchain staged), **but** no item binds `verification_argv[N]`, so
both ids still route to the model → same inconclusive →
`invariant_unproven`. The deployed worker does declare
`invariant_set_proof_items` (ready for negotiation), yet capability
and supervisor evidence are never exercised without a bound item.
**w-53 as approved cannot produce a positive gate.** A correct mixed
set for this repo is e.g. revision 2 with
`{"id":"tests-pass","proof":{"mechanical":["verification_argv[1]"]}}`
(=`npm test`); `no-todo` needs either a repo-side locatable statement
or a mechanical binding of its own. New works pick up the new set
revision at admission — existing specs are immutable by contract.

**Model-free verification readiness (manual sandbox-equivalent).** No
standalone operator CLI mints a `verify` run — it only exists inside
an execution. Using the custodied quarantine repo
(`workspaces/.handoff/repo.git`, which holds all produced commits)
and the staged verify toolchain on the produced heads directly:

| Artifact | `npm run lint` result |
| --- | --- |
| base `42ab315a` (pinned worker) | **clean** (0 errors) |
| inv-88 head `8882d162` (w-40/cw#405) | **3 tsc errors** in `test/devflow-propose.test.ts` (`base_revision`/`commit` not on `ProposeRecord \| (() => never)`) — introduced by the produced diff |
| inv-86 head `c363b79b` (w-39/cw#402) | **1 tsc error** (`'bin' declared but never read` in `test/cli-gh-deps.test.ts`) — introduced by the produced diff |

Toolchain mechanics verified end-to-end: node v22.23.5 + npm 10.9.9
via `/opt/taisan/verify-toolchain`, produced `package-lock.json`
sha256 `d2f2ce15…` hits the verify-cache key exactly (node_modules
linked, zero downloads), `tsc` runs real. **A bound `npm run lint` /
`npm test` verification on these heads would legitimately record
fail** — the mechanical path would have caught real defects the model
gate could only call inconclusive.

## Phase F — rui accumulation

The rui evidence graph (`/home/taisan/rui/graph/graph.json`, last
commit 2026-12-06 22:05 CET) records 1,428 nodes / 178 relationships
spanning w-1…w-35 — multi-work sequence advance confirmed through w-35.
w-36 and w-37 are not yet ingested; both are parked at the judgment
phase, upstream of whichever stage feeds rui.

## Phase G — ops/resource snapshot (2026-12-07 ~06:38 CET)

| Metric | Value |
| --- | --- |
| Units | `taisan-coordinator`, `taisan-executor` active/running; loop ticking 9-phase passes at ~55–60 s cadence |
| Disk | 290 GB volume, 7 % used (270 GB avail) |
| Memory | 24 GB total, ~21 GB available, no swap pressure |
| Load | 0.76 1-min, 0.96 5-min, 1.00 15-min |
| workloop.db | 446 MB |
| executor requests dir | retained per-request receipts; latest terminal dirs reclaimed to binding/collection/stop-proof records |
| Capacity | limit 1; both live works paused, no active invocation directories after inv-80 |
| rui store | 5.2 MB; graph unchanged since 2026-12-06 22:05 CET (1,428 nodes / 178 relationships, through w-35) |

## Work dispositions

| Work | Execution | Invocation | Target | State | Note |
| --- | --- | --- | --- | --- | --- |
| w-36 | e-37→e-39 | inv-67, inv-71, inv-77, inv-78 | worker-repo real task (cw#216) | paused — owner hold | egress-fix verified (inv-71 + inv-77); invariant_check accepted verif_ev but inconclusive coverage → paused; resume held pending cw#517/taisan#658 |
| w-37 | e-38→e-40 | inv-68, inv-76, inv-79, inv-80 | cw#437 | paused | inv-79 clean 998 s run (`negative/checks_failed`, head `260f5f9b` on pilot base `71a5b7f1`); inv-80 same inconclusive → paused |
| w-38 | e-47 | inv-85 | cw#358 | failed/worker_report_failure | clean 659 s CommandCode run; managed commit refused on cw#441-class secret-screen false positive; not retried |
| w-39 | e-48→e-63 | inv-86, inv-87 | cw#402 | queued (retry) | inv-86 `success`/`completed`, head `c363b79b…` custodied; inv-87 invariant_check inconclusive → typed `invariant_unproven`; retry minted e-63 |
| w-40 | e-49 | inv-88, inv-89 | cw#405 | failed/invariant_unproven | inv-88 `success` 6,420 s/171 t, head `8882d162…`, 22.3 MB collection; inv-89 inconclusive (4th consecutive) |
| w-41…w-52 | — | — | intake-47 works | queued | capacity-1 serialized; all share the same invariant_set → each will transit the inconclusive gate |
| w-53 | e-62 | — | cw#521 | queued | first `--verification` submit (npm lint + test) — mechanical-proof arc |
| w-24, w-28 | e-24, e-28 | — | — | paused_judgment | pre-pilot stale pauses (deadline-elapsed dispatch refusals) |

## Blockers and recommendations

1. **cw#515-class provider socket drop — RESOLVED by #656.** Two
   pre-fix real-scale runs died at ~98 s with UND_ERR_SOCKET; three
   post-fix runs (inv-71, inv-77, inv-79) completed normally at 596 s /
   1,137 s / 998 s. Egress head-timeout fix live-verified.
2. chunked collect (#650/#651) verified at real scale twice; no further
   transport-side action indicated.
3. Parked works hold branch/workspace reservations but not the capacity
   slot; a lane-disable or reservation cleanup needs owner approval.
4. **Systematic `inconclusive` on the invariant-check lane (cw#517
   track).** 4/4 checks across three works return both items unproven
   on the shared `no-todo`/`tests-pass` invariant_set. The post-#518
   shape is a typed, retryable `invariant_unproven` (no more
   `paused_judgment` dead-end) — but a retry re-runs paid coding before
   re-hitting the same gate, so the whole queued fleet (w-39 e-63,
   w-41…w-53) would burn ~13 paid runs against a likely-deterministic
   outcome. Options: (a) let the queue grind — maximal evidence,
   maximal paid spend; (b) `cancel` queued works and hold until cw#517
   lands an environment/config fix; (c) let e-63 run once more for the
   retry-recurrence data point, then hold the rest. Owner decision
   required.

## Invariant Set r2 configuration (owner directive, applied)

### Applied configuration change (config only — no product code)

`/home/taisan/workloop.config.json` on taisan-vps (backup `workloop.config.json.bak-pilot651-r2-20261209`):

- `worker_dispatch.invariant_set` → `{"id":"invariants-1","revision":2,"items":[{"id":"checks-pass","proof":{"mechanical":["verification_argv[0]","verification_argv[1]"]}},"shadow-read-only"]}`
- `selector.verification_argv` → `["npm run lint","npm test"]` (intake-admitted works now carry the same argv contract the mechanical item binds to)

Set body digest recomputed under the deployed rule `sha256("invariant-set-v1:"+canonical_json(body))` (verified byte-exact against r1's observed digest):

- **r2 digest**: `91ed44b65f925ef39197954d5830e58805dd060abb9a5191e1cbe0d0ecea82cf`

`taisan work-list` (full config load path) returns `accepted` on the edited config — schema parse clean. `workloop-config` accepts Bound items and enforces `verification_argv[N]` grammar at validation (`lib.rs` ~1160-1240).

### Semantic invariant: `shadow-read-only`

Selected from the target repository's own normative docs (issue-independent):

- **Primary statement** — `AGENTS.md`, Boundaries: *"The `shadow` subcommands are read-only by design: no GitHub writes, no checkout mutation, no merge gates. Keep it that way (see `docs/shadow-eval.md`)."*
- **Supporting statements** — `docs/shadow-write-surface.md` (*"The `shadow` subcommands stay read-only…"*), `docs/shadow-eval.md` (*"keep `shadow` strictly read-only"*).

Evaluation is read-only-evaluable in the checker sandbox: enumerate `src/shadow/**` and the shadow dispatch path for GitHub-write calls, checkout mutations, and merge-gate operations; a produced diff introducing one is a genuine violation (negative verdict), `satisfied` requires affirmative refs (file digests), `inconclusive` remains honest for ambiguous cases. Non-overlapping with `checks-pass` (mechanical lint/test). AGENTS.md ships in every produced checkout (full-repo workspace bundle).

### Mechanical item binding

`checks-pass` requires `verification_argv[0]` = `npm run lint` **and** `verification_argv[1]` = `npm test` to each record a `pass` evidence body on the produced commit (`machineBoundPartition` semantics: every named verification must have pass evidence for the exact produced head). Submit command must declare `--verification "npm run lint" --verification "npm test"` in that order so spec argv indices match.

### Single-work admission (cw#521)

- cw#521 confirmed open, `updated_at` unchanged (2026-12-07T15:02:49Z) → previously computed issue digest `7be27899ecf8ca1e…` remains valid.
- **Blocker found**: `issue_claims` holds w-53's claim on cw#521 — a second work on the same issue conflicts with the existing claim (unique index on issue claims). **Proposed targeted cancel: w-53 only** (reason: stamped r1 set is contractually unprovable; frees the claim; it is the smallest unit touching the issue we intend to reuse).
- Prepared (not executed) submit identical to w-53's path with same `--verification` pair; new work stamps r2 spec digest `91ed44b6…` at admission.

### Queue hygiene proposal (pending owner decision)

All currently queued works (w-39 e-63, w-40…w-52, w-53) carry stamped **r1** specs and will deterministically hit the unprovable gate whenever the coordinator resumes — same per-work reason. Options: (a) targeted cancel of the full r1 fleet, (b) keep queued and rely on per-work scoped runs only. No blanket cancel performed; awaiting instruction.

### Single-work execution procedure (no queue advance)

`taisan run --work <new-work-id>` — verified in `run_loop.rs` (~758-770): the 9-phase dispatch scan respects the work scope (`scope.is_none_or(|w| request.work_id == *w)`), and `main.rs` line ~1037 confirms the intake driver is created only when `scope.is_none()` — no intake, no dispatch of any other queued work. Coordinator unit stays stopped for the duration; the scoped run provides the full work lifecycle (coding → supervisor verify → invariant gate → publication → review).

### Verification readiness (model-free, already evidenced)

- verify-toolchain on produced artifacts: base `42ab315a` lint clean; inv-88 `8882d162` → 3 tsc errors; inv-86 `c363b79b` → 1 tsc error (real produced-diff defects, not toolchain failures). `package-lock.json` sha256 → verify-cache key `d2f2ce15…` hit, zero downloads, node v22.23.5/npm 10.9.9.
- These prove toolchain/cache readiness only; supervisor-owned verification runs (minted inside the execution) remain to be demonstrated live on the new work — that is the arc's remaining unobserved path.

## Scoped Mixed Ship run — w-54/e-64 (cw#521, Invariant Set r2)

### Admission and dispatch

- w-53 cancelled (`cancelled while queued`, version 3); `issue_claims` released → cw#521 resubmitted under r2 → **w-54 / e-64** minted (`pilot651-w521-submit-r2`). Stored spec confirmed stamped: `invariant_set.revision: 2`, digest `91ed44b6…`, `verification_argv` `[["npm","run","lint"],["npm","test"]]` — argv indices align with `checks-pass`'s `verification_argv[0]`/`[1]` requirements. `approved_spec: 1` (human actor).
- e-51/inv-92 reconcile: scoped `run --work w-42 --once` drove the stop proof — `cancelled / writer stop proven`, inv-92 `done`, worker slot freed without touching other works.
- `taisan run --work w-54` (scoped, coordinator still down): dispatched `e-64:inv:0` coding only — no other work dispatched, no intake.

### inv-93 (coding): negative, produced head `ea6c6291`

- 812s / 52 turns, `status: negative`, `reason: checks_failed` — the worker's own in-sandbox `claimed_checks` recorded `exit 127` for both `npm run lint` and `npm test` (toolchain absent in the worker sandbox, known limitation; supervisor verify is the authoritative path).
- Produced head `ea6c6291ca6a839ebed8f5e24b6a2a2b56102eb6` (managed residue commit, 6 files, +179/-50).

### Supervisor verification — executed, environment-level false-fail (product defect found)

`verify/inv-93/artifact.json` minted, remote `ep-taisan-vps-1`, sealed limits (64 MiB in/out), `enforcement: contained`, toolchain digest + cache digest recorded, egress to `registry.npmjs.org` confirmed live (npm update notice in captured output). **The supervisor-owned verify path executed end-to-end for the first time** — prepare(43 chunked ops)/start/collect/acknowledge all sealed.

Results: both commands `fail`, `exit 127`, `sh: 1: tsc: not found` (elapsed 2.9s / 2.3s).

**Root cause — `verify_command_plan` mounts the workspace read-only** (`crates/workloop-executor/src/runner.rs:1800`: `workspace: Some((workspace.to_path_buf(), true))` — hardcoded read-only flag). Consequences inside the command sandbox:

1. The toolchain npm wrapper (`/opt/taisan/verify-toolchain/bin/npm`) links `node_modules` into the workspace cwd — `ln -s` fails EROFS on the read-only mount (`|| true` swallows it) → `node_modules` never materializes → `tsc`/`vitest` unresolved → `exit 127`.
2. `npm run build`/`npm test` could never pass anyway: `tsc -p tsconfig.json` writes `dist/` into the workspace — impossible on a read-only mount.

This contradicts the request's declared `workspace_grant: "writable"` (binding.json `launch_config_body`) and `build_verify_workspace`'s own contract ("a verification run reads **and writes** inside the produced tree"). The normal worker launch path honours the grant (`runner.rs:1032` `record.workspace_grant == "read_only"`); the verify command plan ignores it. **Product defect** (verify sandbox mount plan), not a spec-operations issue this time — reproduced statically and dynamically:

- Manual reproduction with the same bwrap plan **minus** the ro workspace mount: `npm run lint` on the same produced commit resolves `tsc` and reports a **real compile error** (`src/managed/execute.ts(1157,36): error TS2345`) — i.e., head `ea6c6291` also carries a genuine lint defect, so a correct environment would still record `fail`, but with real compile evidence rather than `exit 127`.
- Endpoint `endpoint.toml` `[verification]` config verified correct (verifier_argv, toolchain, caches, egress allowlist); environment report digests all present.

### Mechanical binding behaviour (contract-correct)

The fail evidence propagated exactly as designed: e-64 `paused` + attention `paused_judgment: invariant item's bound verification recorded a failure`, next_action "submit a judgment or resume" — the machine-bound item's outcome was consumed by the invariant machinery (no model re-judgment of `checks-pass`), proving the binding mechanics. The pause is the honest surface for a bound-verification failure; what requires repair is the environment producing a false `fail` (missing node_modules linkage under ro mount), not the gate.

### State at stop (evidence preserved)

- `taisan run --work w-54` process stopped; coordinator remains down; executor active (stop sweep healthy).
- w-54/e-64 `paused` pending judgment — owner disposition needed (the sealed `fail` evidence is environment-induced, not a produced-code verdict; options: repair the ro-mount defect upstream, or accept and retry after fix lands).
- No paid invocation beyond inv-93; no other work touched.

## Product defect analysis — verify workspace writability (taisan#672)

Filed: https://github.com/ttbc-dev/taisan/issues/672 — `bug`, `priority:P0`, `rust`; v0.4.1 release blocker. Analysis-only (no implementation authorized).

### Stage A — contract conformance

- `verify_command_plan` (runner.rs ~1800) hardcodes the workspace bind **read-only**; `build_verify_workspace` doc says the run "reads **and writes**"; the sealed `launch_config_body.workspace_grant` is `"writable"` — the plan ignores the grant (worker launches honour it at ~1032).
- §14.5 (v0.3.md) + worker-protocol Verification runner §1–§2 + WS-22 require: per-argv independent trees, tracked inputs read-only, **separate per-command writable dirs for build outputs that cannot shadow tracked inputs**, supervisor-owned evidence. The writable layer is missing on **both** runners; everything else (exact-commit pin, ro inputs, ro toolchain/cache + digested environment report, CONNECT egress, no runtime credential, host-side evidence) conforms.
- Remote additionally deviates: one shared workspace per request vs the per-argv independence clause (moot today since all-ro; matters once writable areas exist).

### Stage C — scope

Local runner (`handoff.rs` `run_verification_contained`) carries the **same gap** (worktree ro, only gitdir rw). Shared fix belongs in `workloop-exec` mount-plan machinery.

### Stage B — alternatives (recommended: A)

- **A. Declared writable output dirs + provisioned dependency mount** — spec-level `verification_writable_paths` (relative, approved at admission), fresh per-command writable binds, hard refusal when a declared path resolves to tracked/staged content; deps via toolchain-owned host-side prepare hook or ro cache-subtree bind. Workspace stays ro → source mutation still denied (WS-22).
- B. per-command worktree + per-tracked-file ro re-binds — strongest isolation, mount-count blowup, rejected.
- C. overlay upper — rejected (copy-up re-opens transient source mutation → false-pass channel).
- D. flag flip to writable — rejected (owner veto + contract violation).

### Stage D/E highlights

- Model-free FAIL-before/PASS-after plan on real bwrap: TS fixture lint/test pass, dist write OK, tracked mutation denied, shadow-path refusal, per-command output independence, evidence-forgery refusal, real-defect `fail` distinct from env `127`, #602 binding classes, #670 chunked-limits regression.
- w-54/e-64 stays `paused` (`invariant_violation` + OperatorDecision). Recovery: env fix lands → `resume` → fix round → new artifact + fresh verification identity; attempt-1 evidence preserved (produced head also carries a real TS2345, so the repair path is honest anyway). No DB edits.
