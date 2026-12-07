# Operational Pilot Report — ops-pilot-651

Status: **on owner hold** — Phase A re-run done (candidate `4fb85d25`
deployed); egress fix **live-verified** twice more on the unified
worker dist (inv-77: 1,137 s/119 turns; inv-79: 998 s/60 turns — both
clean, no socket drop). `verification_evidence` accepted live on
inv-78/inv-80 (#516 verified). Both works now `paused` at the
invariant-coverage judgment (inconclusive → `internal_error`, cw#517
track); w-36 resume held per owner. Phase C originally hit a
reproducible environmental blocker (cw#515-class provider socket drop)
on two consecutive real-scale works; the unblock landed as taisan #656
+ #654 and worker-repo #516.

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

## Owner hold (2026-12-07, post-inv-80)

Per owner directive: w-36 resume is ON HOLD pending the assigned
blocker tracks (taisan#658 toolchain, cw#517 inconclusive-vs-failure,
taisan#602 mechanical proof binding, cw#508 formal merge). Both w-36
and w-37 sit `paused` at the invariant-coverage judgment; no pilot
action pending. New paid submissions require owner direction.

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
