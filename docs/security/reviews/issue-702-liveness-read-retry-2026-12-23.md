# Per-change security review — issue #702 CI flake (bounded process-table read retry)

- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`.
- **Review date**: 2026-12-23.
- **Verdict**: no blocking findings. The change relaxes no stop-proof or
  liveness check; it bounds and retries only read-only process-table
  inspection so a transient `ps` fault cannot turn a clean worker finish
  into `paused(recoverable_stop)` and lose the bounded artifact-recovery
  path.
- **Scope**: `crates/workloop-exec/src/supervisor.rs` — the process-table
  read helper and `inspect_process` extraction (`:92-129`, `:272-340`,
  `:1210-1212`), plus the unit regressions at `:8886` and `:8922`.
- **Required tier**: `docs/security/review-policy.md:30-40` "Review
  required" — `crates/workloop-exec/src/supervisor.rs` is a listed
  trust-boundary surface (launch and process supervision).

## Invariants checked

- **Unknown inspection is still never stop proof.** A persistent `ps`
  failure still exhausts the bounded retry and returns `Unknown`
  (`supervisor.rs:95-129`); the lstart/stat classification still reports
  `Unknown` for a still-matching pid whose state cannot be read
  (`supervisor.rs:272-340`). The existing
  `a_failed_liveness_read_spawns_no_replacement_until_verified` contract
  is unchanged.
- **Reused pids are never signaled or attributed.** A differing lstart
  still yields `Stopped { exit_code: None }` without peeking status
  (`supervisor.rs:309-319`, `:331-337`). The recheck of the second
  lstart only resolves a pid that left the table or changed start time;
  it never widens the set of signallable identities.
- **Only effect-free reads are retried.** `ps_output` retries only the
  `ps` invocation and output validation (`supervisor.rs:95-129`); no
  signal, stop intent, or durable write is retried or weakened.
- **Crash-visible state ordering is untouched.** The change does not
  move any report, intent, or settle boundary; absent tracked slots still
  report `Missing` and enter bounded recovery
  (`supervisor.rs:7541-7600`, `work.rs:8913-8964`).

## Findings and dispositions

- **Implementer self-review — no blocking findings.** A single transient
  `ps` failure after the lstart read previously classified as `Unknown`,
  turning the Execution `uncertain` and then `paused(recoverable_stop)`
  on the verified exit. The retry is bounded (3 attempts, 5 ms) and
  fail-closed after exhaustion; the TOCTOU recheck distinguishes a pid
  that left the table/reused its slot from an unreadable live process.
- No independent review was run; machine shadow review may post
  candidate findings on the PR head, which should be dispositioned
  before merge.
