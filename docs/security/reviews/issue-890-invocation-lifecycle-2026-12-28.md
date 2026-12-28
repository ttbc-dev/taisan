# Per-change security review — PR #890 / issue #888 (durable invocation lifecycle evidence)

- **Reviewed head**: base `6aaf7a5910c1c0c734f11dbf87bc85e5b34979b6`
  to head `9b1f522ff9aff010aadee2067334067c906f8b88`, plus this round's
  working-tree fix on `issue-888-agent` (acknowledged collection
  evidence monotonic against late retention reclamation and this record
  update). Scope is the full PR diff, not only the last commit.
- **Reviewer**: implementation-session self-review against
  `docs/security/audit-checklist.md`, restricted to the surfaces the
  diff touches. Shadow-review rounds and pi manifest reviews are
  summarized below and in the PR's findings ledger.
- **Scope / changed surfaces**:
  - normative text: `docs/executor-transport-contract.md`,
    `docs/worker-protocol.md` (lifecycle evidence receipt member and
    diagnostic-only guarantees);
  - core contract: `crates/workloop-core/src/lifecycle_evidence.rs`
    (closed schema, bounds, validation, canonical digest),
    `observation.rs` / `projection.rs` / `work.rs` (observation fact,
    Attention exclusion, observation normalization);
  - endpoint: `crates/workloop-executor/src/lifecycle.rs`,
    `runner.rs`, `service.rs`, `state.rs` — durable `lifecycle.json`,
    worker receipt attachment, restart/stop-proof repair, process
    identity recovery, collection/out inspection;
  - coordinator: `crates/workloop-exec/src/remote_driver.rs`,
    `remote_reconcile.rs` — receipt lifecycle validation, identity
    binding, digest-dedupe persistence, diagnostic-only failure
    isolation;
  - local supervisor: `crates/workloop-exec/src/supervisor.rs` —
    `InvocationLifecycle` observation writes, output metadata bounds,
    artifact custody aggregation, diagnostic-only error handling;
  - tests/fixtures under `crates/workloop-exec/tests/` and
    `crates/workloop-executor/tests/`.
- **Required tier**: `docs/security/review-policy.md` "Review required"
  — the diff touches `workloop-executor` `runner.rs` / `service.rs` /
  `state.rs`, `workloop-exec` `supervisor.rs`, normative docs, and adds
  a new durable file read/write path (`lifecycle.json`) under endpoint
  request directories. It adds no credential provider, mount
  destination, env passthrough, `out/` whitelist member, frame format,
  or isolation profile.

## Verdict

**Approve.** The change adds bounded, credential-free diagnostic
evidence only. It never satisfies a gate, never replaces writer-stop
proof, never binds an artifact, and never relaxes recovery or retention
bounds. Every durable write/read goes through the existing sealed-record
and atomic-write machinery; every peer-supplied snapshot is validated
against bounds and receipt/request/invocation identity before
persistence, and lifecycle persistence failures degrade to missing
evidence rather than changing operational control flow.

## Invariants checked at the settling code

- **Lifecycle schema and bounds are closed and fail-closed.**
  `InvocationLifecycle::validate` (`lifecycle_evidence.rs:167`) refuses
  an unknown format, empty/over-long request/invocation identities,
  unknown task kind, over-bound milestone count/detail, invalid observer,
  and any field whose canonical content changes when `enforce_bounds`
  normalizes a clone (`lifecycle_evidence.rs:221`). `bounded_detail`
  (`lifecycle_evidence.rs:296`) checks the byte cap on every appended
  character including the control-character replacement; endpoint
  `state.rs:486/500` validates before sealing and fails closed on a
  corrupt record (`StateError::Corrupt`), never reads corruption as
  absence.
- **Every peer-supplied receipt snapshot is identity-bound before
  persistence.** `remote_reconcile::lifecycle_observation`
  (`remote_reconcile.rs:575`) refuses a malformed/over-bound snapshot
  unless request/invocation/execution/work/role/task-kind/bound-incarnation
  and observer endpoint/incarnation all match the receipt, request, and
  Invocation identity; a foreign snapshot is dropped, never persisted
  under local subject ids. Receipt persistence uses one digest-derived
  delivery namespace (`remote_reconcile.rs:638/660`), and dispatch's
  consume commit is independent of lifecycle persistence
  (`remote_driver.rs:149`).
- **Endpoint snapshot observer names the producing incarnation.** The
  coordinator binds `observer.incarnation_id` to the receipt's
  `responder_incarnation_id` (`remote_reconcile.rs:606`). Endpoint
  `lifecycle::update` and the receipt builder stamp the serving
  incarnation as observer (`lifecycle.rs:104/117`,
  `service.rs:487`), so a restarted incarnation repairing a record from
  a durable stop proof or a terminal `ProcessRecord`
  (`runner.rs:3429`, `runner.rs:2647`) emits a snapshot the coordinator
  accepts instead of dropping the crash-window repair. The replaced
  incarnation remains recorded in `bound_incarnation_id` and (when a
  restart rather than a durable proof is the terminal authority) in
  `InterruptionEvidence::ExecutorRestart`.
- **Terminal evidence is monotonic and never regressed by late events.**
  The terminal `Refused` phase is included in the collection settlement
  guard (`lifecycle.rs:915`) and acknowledgement/reclamation guards, so
  a refused launch's absence milestones, artifact custody, phase, and
  collection state never change under late collection outcomes.
  Terminal phase guards on `note_stop_requested` (`lifecycle.rs:575`),
  `note_running` (`lifecycle.rs:727`), `note_stopped`
  (`lifecycle.rs:435`), collection settlement
  (`lifecycle.rs:817`), launch refusal (`lifecycle.rs:695`), and
  deadline enforcement preserve `ExecutorRestart` while recording
  timeout evidence; a late collect/observe after acknowledgement or
  retention reclamation cannot downgrade a settled snapshot. A late
  retention reclamation is a no-op once the collection evidence is
  acknowledged or already reclaimed, so the acknowledged collection
  identity and digest stay recorded (`lifecycle.rs:1027`).
- **Local finish ordering is crash-safe and diagnostic-only.**
  Lifecycle-only reads happen before the terminal ProcessState commit
  and a read failure omits the snapshot rather than aborting finish;
  terminal lifecycle evidence emits before `ProcessState(Exited)` so a
  retried finish cannot be stranded `Done` with nonterminal lifecycle
  evidence, and the child is reaped immediately after the terminal
  commit (`supervisor.rs:6538-6710`).
- **Chunked collect transfer leg evidence is durable.** Fresh and
  replayed declare/chunk/finalize receipts persist their lifecycle
  snapshots through the same identity-bound digest-dedupe observation
  path (`remote_driver.rs:2246`, `remote_driver.rs:2576`), so a failed
  or unproven leg leaves coordinator-side collection evidence even when
  the pull never seals.
- **A Running lifecycle never carries stale start-outcome termination
  evidence.** Local and endpoint transitions to Running reset
  non-pending termination evidence to `TerminationEvidence::pending`
  while retaining the earlier bounded milestone
  (`supervisor.rs:7550`, `lifecycle.rs:727`).
- **Worker output and artifact custody stay untrusted-read bounds.**
  `inspect_out_member` (`lifecycle.rs:186`) proves `out` itself is a
  real non-symlink directory before inspecting whitelisted member
  metadata; content is never copied into lifecycle evidence. The
  collected object bundle is observed only from the executor-owned
  `request_dir/objects.bundle` when the actual collection item set
  carries it, never from a worker-planted `out/objects.bundle`.
- **Durable writes use the existing sealed atomic machinery.**
  `put_lifecycle` (`state.rs:500`) seals through `write_record` under
  the request directory; lifecycle records are metadata retained after
  body reclamation and contain no credentials, argv, environment, or
  workspace bytes.
- **Diagnostic-only isolation holds on receipt and local paths.**
  Receiver-side lifecycle persistence errors are swallowed (missing
  evidence) on remote dispatch/reconcile receipt paths
  (`remote_driver.rs:170`, `remote_reconcile.rs:660`), and local
  supervisor lifecycle emission (`supervisor.rs:7438`) never aborts
  launch, stop, or finish. Lifecycle observations are excluded from
  Attention occurrence counting (`projection.rs:806`) and normalized
  with bounds on ingest (`work.rs:8358`).

## Findings and dispositions

- **FIND-047 — restarted endpoint's stop-proof repair left
  `observer.incarnation_id` on the dead incarnation** (shadow review
  `3b83fbe61b82` on `86afe551`, `runner.rs:3429` / `lifecycle.rs:117`):
  the coordinator binds observer incarnation to the receipt responder
  and therefore dropped the repaired Stopped snapshot. **Disposition:
  resolved in-change** — `lifecycle::update` now stamps the serving
  incarnation as observer on every changed or observer-only update, and
  the receipt builder stamps it on the attached snapshot; regression
  tests `durable_stop_proof_repairs_unsettled_lifecycle_on_replay_and_restart`,
  `restart_recovery_repairs_terminal_lifecycle_process_identity`, and
  `restarted_stop_proof_repair_snapshot_is_persisted_with_new_observer`.
- **FIND-048 — missing per-change security-review record** (shadow
  review `3b83fbe61b82` on `86afe551`, no inline anchor): the diff is in
  the required tier and adds a durable file path under endpoint request
  directories without a record under `docs/security/reviews/`.
  **Disposition: resolved in-change** — this record.
- **FIND-049 — chunked collect transfer leg receipts were not persisted
  as lifecycle observations** (shadow review on `8cfb3bbe`,
  `crates/workloop-exec/src/remote_driver.rs:2576`): declare, chunk, and
  finalize leg receipts carry the bounded lifecycle snapshot but
  `drive_collect_transfer` emitted no coordinator observation, losing
  collection-failure evidence outside the final collected path.
  **Disposition: resolved in-change** — every fresh (`mint_collect_leg`)
  and replayed drain receipt persists its lifecycle snapshot through the
  shared identity-bound, digest-dedupe observation path; regression tests
  `an_over_bound_collection_delivers_by_chunked_pull` and
  `a_chunked_collect_resume_after_an_unproven_leg` assert distinct leg
  snapshots persist, including an unproven chunk leg before any
  collection row.
- **FIND-050 — local supervisor transition to Running retained stale
  StartOutcomeUnknown termination evidence** (shadow review on
  `8cfb3bbe`, `crates/workloop-exec/src/supervisor.rs:7550`): a re-bound
  invocation from an unproven spawn kept `Unknown` exit/timeout evidence
  while its lifecycle phase became `Running`. **Disposition: resolved
  in-change** — both local `note_local_running` and endpoint
  `note_running` reset non-pending termination evidence to the pending
  state on transition to Running while retaining the earlier milestone
  in bounded history; regression tests
  `local_running_transition_clears_stale_start_unknown_termination` and
  `endpoint_note_running_clears_stale_start_unknown_termination`.
- **FIND-051 — `record_milestone` documentation overstated revision
  advancement** (shadow review on `0569af38`,
  `crates/workloop-core/src/lifecycle_evidence.rs:131`): the doc
  claimed `record_milestone` advances `revision`, while revision
  advancement belongs to the persistence layer per changed write.
  **Disposition: resolved in-change** — corrected the `revision` and
  `record_milestone` docs; regression test
  `record_milestone_updates_progress_without_claiming_persisted_revision`.
- **FIND-052 — `finish_invocation` fallible lifecycle reads after the
  terminal ProcessState commit and the crash window before terminal
  lifecycle/reap** (shadow review on `0569af38`,
  `crates/workloop-exec/src/supervisor.rs:6616`): fallible
  `stop_intent`/`execution` reads ran after `ProcessState(Exited)` marked
  the Invocation `Done`, and a crash/failure between that commit and
  `emit_lifecycle` skipped both terminal lifecycle evidence and the
  child reap forever. **Disposition: resolved in-change** — the
  lifecycle-only reads move before the terminal process commit and
  degrade to missing evidence instead of aborting finish; terminal
  lifecycle evidence emits before the terminal ProcessState commit and
  is idempotent on retry; the child is reaped immediately after the
  terminal process commit; regression test
  `finish_retry_after_terminal_process_failure_keeps_single_terminal_lifecycle_and_reaps`.
- **FIND-053 — security-review record pinned stale base/head** (shadow
  review on `0569af38`,
  `docs/security/reviews/issue-890-invocation-lifecycle-2026-12-28.md:3`):
  the record named an older base/head than the PR snapshot.
  **Disposition: resolved in `1942267b` for that snapshot; re-pinned
  again in the current round under FIND-056** — reviewed head updated
  to the then-current PR snapshot base `6aaf7a59…` / head `0569af38…`
  plus that round's working tree.
- **FIND-054 — collection settlement guards omitted terminal Refused
  phase** (shadow review on `1942267b`,
  `crates/workloop-executor/src/lifecycle.rs:915`): a later collection
  failure could append exit-absence milestones/change artifact custody
  to a launch-refused record, and a successful/replayed collection or
  acknowledgement could overwrite `Refused` with `Collected`/
  `Acknowledged`. **Disposition: resolved in-change** —
  `collection_evidence_settled` now includes `Refused`, and
  `note_acknowledged`/`note_reclaimed` never mutate a terminal Refused
  record; regression tests
  `refused_launch_is_terminal_against_late_collection_and_ack_outcomes`
  and the collect-after-refusal assertion in
  `refused_launch_stays_refused_after_stop_proof`.
- **FIND-055 — late retention reclamation overwrote acknowledged
  collection evidence** (shadow review `40b275ab040c` on `9b1f522f`,
  `crates/workloop-executor/src/lifecycle.rs:1033`):
  `note_reclaimed` guarded only `Refused`, so a retention sweep over a
  record left `collected` by a torn acknowledgement tail replaced
  `Acknowledged { collection_id, collection_digest }` with `Reclaimed`.
  **Disposition: resolved in-change** — `note_reclaimed` now returns for
  `Refused`/`Acknowledged` phases and already `Acknowledged`/`Reclaimed`
  collection evidence, preserving the acknowledged identity and digest;
  both normative lifecycle sections record the settled guarantee;
  regression tests
  `late_retention_reclamation_preserves_acknowledged_collection_evidence`
  and
  `late_retention_reclaim_after_torn_ack_keeps_acknowledged_lifecycle_evidence`
  cover the direct and contract paths.
- **FIND-056 — security-review record did not pin the actual PR
  snapshot head** (shadow review `40b275ab040c` on `9b1f522f`,
  `docs/security/reviews/issue-890-invocation-lifecycle-2026-12-28.md:3`):
  the header named reviewed head `1942267b` plus a working-tree fix
  while the snapshot head was `9b1f522f`, and FIND-053 named
  `0569af38` as the head it updated to. **Disposition: resolved
  in-change** — the header now pins snapshot head `9b1f522f` plus this
  round's working-tree fix, and the FIND-053 disposition states which
  snapshot it resolved.
- **Prior-round findings (all resolved in prior commits or working
  tree; full detail in the PR findings ledger):** schema bounds
  validation including all optional fields; newest-milestone retention on
  history overflow; coordinator identity binding for
  execution/work/role/task-kind/observer/bound incarnation; artifact
  custody across the complete required-artifact set; terminal
  monotonicity for stop/collection/refused/late-collect/retention
  reclamation; trusted request-dir object-bundle observation; unified
  lifecycle delivery dedupe with duplicate-tolerant dispatch consume;
  receipt lifecycle persistence on acknowledge, non-adopted
  different-incarnation probes, replay, `ensure_started`, and
  inline/chunked prepare/start paths with diagnostic-only failure
  isolation; bounded detail normalization and bounded running output
  evidence against worker log churn; spawn-time, restart, and terminal
  process-identity recovery from durable `ProcessRecord`; durable
  stop-proof lifecycle repair and leader-exit-vs-final-exit custody
  finality; bounded live receipt lifecycle attachment preserving
  near-limit verdicts; deadline enforcement preserving an existing
  `ExecutorRestart` class through settlement.

## Accepted risks / out of scope

Per `AGENTS.md` "Out of scope": malicious code inside the Worker beyond
existing containment, spawned-tool vulnerabilities, transport
confidentiality below the framed MAC-authenticated channel, hostile
same-UID writers to the endpoint state root, multi-tenant endpoint
hosts/ambient-environment attacks, resource exhaustion within declared
per-Invocation limits, and platform denial of service. Lifecycle
evidence is diagnostic metadata only and deliberately never becomes a
gate authority; its absence is missing evidence, never success.

## Verification

On the final working tree: `cargo fmt --check`,
`cargo build --workspace`,
`cargo clippy --workspace --all-targets -- -D warnings`,
`cargo test -p workloop-core`, `cargo test -p workloop-exec`, and
`cargo test -p workloop-executor` all pass (including the focused
regressions named above). Earlier PR rounds also ran
`cargo test -p workloop-core -p workloop-store` and the touched CLI
evidence/interchange tests on the then-current tree.
