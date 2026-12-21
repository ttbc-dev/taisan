# Per-change security review — issue #826 (tracked manifest debris class + report precedence)

- **Reviewed head**: `origin/main` (`1e5a9744`) + the `issue-826-agent`
  branch diff as of 2026-12-21.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`.
- **Scope**: `crates/workloop-core/src/observation.rs` (new
  `ArtifactFact::ManifestDebris` variant), `crates/workloop-core/src/work.rs`
  (`assess_artifact` recovery arm, `settle_terminal_report` wait-reason
  gate, `producer_report_pending`, the `assess_completion` precedence
  consult, the `sweep_one` exhaustion hold),
  `crates/workloop-exec/src/supervisor.rs` (`ManifestBinding::Foreign`
  producer retention, the `artifact_fact` tracked-slot split, the
  `run_recovery_scoped` report filter),
  `crates/workloop-exec/src/remote_collect.rs` (pattern update for the
  richer `Foreign` variant — behavior unchanged), and the normative
  prose in `docs/worker-protocol.md` / `docs/lifecycle.md` /
  `docs/worker-conformance-matrix.md` / `docs/v0.3.md`.
- **Required tier**: `review-policy.md` "Review required" —
  `crates/workloop-exec/src/supervisor.rs` and
  `docs/worker-protocol.md` are listed trust-boundary surfaces.

## Verdict

**Approve.** No claimed invariant weakens. The change reclassifies one
artifact verdict (a tracked foreign manifest now records
`ManifestDebris` — the recoverable path — instead of `Unfulfillable`)
and reorders which recorded evidence settles a terminal outcome (the
producing writer's report classification now precedes artifact-state
settles). Both moves are *more conservative* on the axes that matter:
`Present` still requires the exact bound-manifest bytes, and a refusal
can only ever be delayed or relabeled by the precedence rule, never
skipped — a v2 dispatch owes its report fact and the deferred-report
sweep eventually records `absent`, so the pending window is bounded by
mechanism, not by hope.

## Claims checked at the settling code

- **`Present` still requires the bound manifest.** `artifact_fact`
  (`supervisor.rs:7164-7200`) reads `ManifestBinding::Bound` — the
  parsed `taisan.worker.artifact/1` body naming *this* invocation and
  request — before the digest path; `ManifestDebris` and
  `Unfulfillable` return before any `Present` can form, and foreign
  bytes still cannot pass as bound under `manifest_binding`'s
  `invocation_id`/`request_id` equality check. The richer
  `Foreign { producer }` payload carries only the manifest's declared
  `invocation_id` for diagnosis — it changes no verdict elsewhere:
  `remote_collect.rs`'s two match sites were updated to the struct
  pattern and keep their prior arms.
- **The debris reason is bounded at extraction.** The `producer`
  string is a Worker-writable `invocation_id` read out of manifest
  bytes, and `ObservationFact::Artifact` reasons are *not* among the
  fields `normalize_observation_fact` bounds at ingest. The diff
  therefore applies `bound_reason_text` — the same bounded-text
  helper the ingest boundary uses — inside `manifest_binding` itself,
  so `Foreign { producer }` never carries unbounded or
  control-character-bearing untrusted text into the fact's `reason`
  or anywhere else the binding flows.
- **Worktree-byte classification does not launder effects.** The
  local path classifies the slot by *worktree* bytes where the remote
  custody path deliberately classifies by the committed tree
  (`worker-protocol.md` §tracked-slot). A Worker that overwrites
  tracked repository content with manifest-shaped bytes can now move
  its own verdict from `Unfulfillable` to `ManifestDebris` — the
  consequence is strictly a *failure-code relabel*: the run enters
  bounded recovery (charged attempts, bounded deadline) and still
  cannot reach `Present` without bytes bound to its own identity. No
  effect, intent, or publish path is reachable from the debris class
  that was not reachable from `missing` before.
- **The precedence hold is fail-safe on every error path.**
  `producer_report_pending` (`work.rs:8478`) answers `true` only for a
  v2 dispatch whose `WorkerReport` fact has not landed — a state the
  deferred-report sweep is contracted to close (`absent` if
  collection strands). The pending hold sits in front of
  `fail_terminal` and the exhaustion settle, so a store error
  propagates rather than settling on partial evidence, and a v1
  dispatch owes no report and takes the pre-change path unchanged.
- **The widened `settle_terminal_report` gate can only apply the
  report's own disposition.** Adding `ArtifactRecovery` to the gate
  (`work.rs:11849`) does not mint a new outcome — the same
  `terminal_report_outcome` mapping (`failure` → `failed`, with the
  standard outstanding-intent drain first; `unavailable` → pause)
  applies, so a parked-on-recovery Execution sees the identical
  verdict the `reconciliation` park would have produced.

## Findings and dispositions

- **None.** The one considered risk — Worktree-byte laundering
  reclassifying a genuine content collision as debris — dispositions
  as a diagnostic-code change only, recorded above; the remote
  custody path's stricter committed-tree classification is a
  deliberate design difference, not a new local hazard.
