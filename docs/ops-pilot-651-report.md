# Operational Pilot Report — ops-pilot-651

Status: **in progress** — Phases A–C recorded; Phase C hit a reproducible
environmental blocker (cw#515-class provider socket drop) on the second
consecutive real-scale work. Reported to the owner for disposition.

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
| Executor incarnation | `inc-deb47c40ccff446ab0f5691dc761cf54` — stable across the 2026-12-06 23:52 CET service restart (durable binding) |
| Coordinator revision | `f7d3ebed` (merge of #651 — recorded-pull resend bounds + collect pull granularity/fan-out bounds, from #650) deployed in Phase A |
| Worker launch | `worker-stderr-wrap.sh` → `coding-worker-managed` shim, pi runtime, model egress via per-invocation CONNECT proxy to the declared `worker_model_api_hosts` allowlist |

## Phase A — deployment update

VPS endpoint and coordinator updated to `f7d3ebed` and restarted under
systemd. Incarnation `inc-deb47c40…` bound on executor start; the same
incarnation survived the later 23:52 CET Dec 6 unit restart, so
incarnation fencing remained coherent.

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

## Phase F — rui accumulation

The rui evidence graph (`/home/taisan/rui/graph/graph.json`, last
commit 2026-12-06 22:05 CET) records 1,428 nodes / 178 relationships
spanning w-1…w-35 — multi-work sequence advance confirmed through w-35.
w-36 and w-37 are not yet ingested; both are parked at the judgment
phase, upstream of whichever stage feeds rui.

## Phase G — ops/resource snapshot (2026-12-07 ~00:50 CET)

| Metric | Value |
| --- | --- |
| Units | `taisan-coordinator`, `taisan-executor` active/running; loop ticking 9-phase passes at ~40 s cadence |
| Disk | 290 GB volume, 6 % used (274 GB avail) |
| Memory | 24 GB total, ~21.7 GB available, no swap |
| Load | ~0.5 (1 min 0.60) |
| workloop.db | 446 MB |
| executor requests dir | 414 MB |
| Capacity | limit 1, no slot holders; 4 workspace + 4 branch reservations held by parked executions (w-24, w-28, w-36, w-37 class) |
| rui store | 5.2 MB |

## Work dispositions

| Work | Execution | Invocation | Target | State | Note |
| --- | --- | --- | --- | --- | --- |
| w-36 | e-37 | inv-67 | worker-repo real task | paused_judgment | parked per owner; chunked_collect verified; commit `752f8170` quarantined |
| w-37 | e-38 | inv-68 | cw#437 | paused_judgment | provider_unavailable; commit `03e8b699` retained in collected bundle only |
| w-24, w-28 | e-24, e-28 | — | — | paused_judgment | pre-pilot stale pauses (deadline-elapsed dispatch refusals) |

## Blockers and recommendations

1. **cw#515-class provider socket drop — reproducible (2/2 real-scale
   runs).** The coding lane cannot presently complete a paid run. Held
   pending owner direction: pi-side remediation, then `resume`/judge
   w-37 (and w-36) or fresh submissions.
2. chunked collect (#650/#651) verified at real scale twice; no further
   transport-side action indicated.
3. Parked works hold branch/workspace reservations but not the capacity
   slot; a lane-disable or reservation cleanup needs owner approval.
