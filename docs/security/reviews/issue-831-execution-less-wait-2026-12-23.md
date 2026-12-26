# Per-change security review — issue #831 (execution-less wait accounting and transient ps retries)

- **Reviewed head**: `fdc0ace5c1dd6015c179249ccbcd5f0f25fff96c`
  (shadow-review verdict `ffcf14e63099`), plus the round-fix delta that
  lands in the commit carrying this record: the `supervisor.rs` retry
  unification for malformed `ps` rows (`reading_table`,
  `descendants_from_table`, `command_table_rows`,
  `same_user_pids_from_table`) and this record file. Follow-up verdict
  `769f6f01df46` on `58901beadbef` adds the store-side open-arm
  spelling convergence (`close_shadow_open_arms` in `sqlite.rs`) and
  its regression pin; that delta changes no trust-boundary behavior.
- **Verdict**: **pass** — every finding across the shadow-review rounds
  on this PR is resolved with a code fix plus regression pin, is a
  false duplicate-suppression match against the status comment, or is
  declared as an accepted residue below.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus the machine shadow-review
  rounds on this PR (verdicts `19924ecb59de`, `1502211c4a5b`,
  `8dff0fd0244f`, `0c03c9c89313`, `f23ed33a2b3d`, `5a2d617cdb34`,
  `2d16116a496c`, `3a962018c9ec`, `7268ad6062bc`, `572a089b4e63`,
  `b035c43867d7`, `b70f49e0e39d`, `6dd1349723ac`, `f47fd93beb32`,
  `a378b6b39371`, `ffcf14e63099`, `769f6f01df46`) — dispositions
  recorded below.
- **Scope**: `crates/workloop-core/src/{work,arm,domain,projection,store}.rs`,
  `crates/workloop-store/src/{sqlite.rs,schema.sql}`,
  `crates/workloop-exec/src/supervisor.rs`,
  `crates/workloop-github/src/adapter.rs`, `crates/workloop-config/src/preflight.rs`,
  and the normative text in `docs/halt-recovery-policy.md`,
  `docs/review-arming.md`, `docs/evidence-gates.md`,
  `docs/recovery-policy.md`.
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `crates/workloop-exec/src/supervisor.rs`, a named
  trust-boundary surface; `crates/workloop-store` is recommended tier.
  A record is kept because the tier requires it and findings were
  produced.

## What the change does

After a Work's last nonterminal Execution settles terminal and no open
(`pending`/`deferred`) review arm can still mint a successor, the Work
can advance only on a human Command or a fresh external event. #831
records that execution-less span as human-decision waiting
(`WorkUsage.human_wait_open_since_unix_seconds`, `domain.rs:610-629`):
the automatic-time derivation charges it meanwhile
(`automatic_seconds_used`, `work.rs:14416-14433`; supervision deadline
`projection.rs:1805-1826`) and folds it into
`human_wait_seconds_total` when the wait ends at the next mint, an open
arm, or a settle re-check (`wait_ledger_effects`, `work.rs:3879-3923`).
The first-dispatch baseline (`work.rs:6065-6071`) keeps pre-dispatch
waiting out of the automatic window. The store migrates to format 42
with the two guarded additive columns and a runtime-predicate backfill
(`sqlite.rs:1517-1534`, `sqlite.rs:1953-2046`). `supervisor.rs` adds a
bounded `ps` retry layer so one transient process-table read/parse gap
does not turn a healthy stop proof into `Unknown`.

## Invariants checked at the settling code

- **The marker opens only when no machinery continuation exists.**
  `execution_less_wait_opens` (`work.rs:3936-4005`) requires no
  nonterminal Execution besides the settling one and no open arm
  reachable through any of the three linkages (`bound_work_id`, the
  live `change_bindings` row, or the Work's embedded adoption record),
  applying the live-binding currency rule so stale linkage never counts
  as proof of work. Arm open/death transitions re-evaluate the same
  predicate across all linked Works (`arm.rs:952-1010`); the review
  mint closes the marker (`arm.rs:1418`).
- **Waiting is charged exactly once and never extends automatic usage.**
  The open span is charged by the derivation
  (`work.rs:14416-14433`) and folded at close
  (`work.rs:3881-3908`); the first-dispatch baseline
  (`work.rs:6065-6071`) subtracts pre-dispatch waiting from the window,
  and `saturating_*`/`max(0)` clamps keep a backward clock conservative.
  Legacy rows without the baseline read `0` and keep the pre-#831
  derivation (no retroactive correction).
- **Upgrade is additive, guarded, and runs after copy-backs.** Both
  columns are added only when absent via `pragma_table_info`
  (`sqlite.rs:1517-1534`, `sqlite.rs:1960-1974`); the open-wait
  backfill runs at the end of the upgrade transaction, after the
  `works.change_binding` ALTER and the staged-table copy-backs, and
  evaluates the runtime's own predicate rather than a drifting SQL
  mirror (`sqlite.rs:1953-2046`).
- **Host-insensitive legacy lookups never split a change.** `open_arm`,
  `change_binding`, and `arms_for_change` narrow on the
  host-insensitive repository id and confirm the canonical ref after
  deserialization (`sqlite.rs:5161-5280`), skipping only the
  malformed-legacy class; every spelling competes on `recorded_seq` so
  the newest row is the live one. An open arm write closes any other
  canonically-equal open row (any stored spelling) as `superseded`
  before writing canonical repository text, so the textual
  `one_open_arm_per_change` index never wedges the live arm
  (`close_shadow_open_arms`).
- **A transient `ps` read or malformed row never weakens a stop proof,
  and a persistent one still fails closed.** Every table read and parse
  pair runs inside one bounded retry layer
  (`retry_transient`/`reading_table`, `supervisor.rs:94-105`,
  `supervisor.rs:239-247`) — `snapshot_descendants`
  (`supervisor.rs:1108-1118`), `group_members`
  (`supervisor.rs:1120-1131`), `matching_processes`
  (`supervisor.rs:1133-1151`), and the directory occupant uid table
  (`supervisor.rs:942-946`) — with one-shot `ps_output_once` reads so
  the layers never nest; exhaustion surfaces `Unknown`/error, never an
  empty table. Per-pid lookups keep their own bounded retry and absence
  is never retried (`ps_output`, `supervisor.rs:112-117`).
- **Event evidence time does not move wait accounting.** Delayed
  deliveries still rank evidence by clamped event time but anchor state
  transitions and human-wait accounting at processing time
  (`adapter.rs:946-969`), so an old event cannot backdate a wait span.

## Findings and dispositions

- **Verdict `769f6f01df46` (data) — an open arm write rewrote the
  arm's repository spelling to canonical text while a canonically-equal
  open row survived under another spelling, violating the textual
  `one_open_arm_per_change` unique index and wedging the arm**
  (`sqlite.rs:5217`). **Resolved** — `upsert_review_arm` closes
  canonically-equal open siblings as `superseded` (keeping their
  stored spelling and rows/decisions intact) before the canonical
  write; regression pin
  `contract_review_arms.rs::an_arm_write_converges_open_rows_across_spellings`
  also pins that a same-repository-id row on another host is untouched.
- **Verdict `ffcf14e63099` (docs) — missing per-change security review
  record for the trust-boundary diff** (`supervisor.rs:97`).
  **Resolved** — this file is the record.
- **Verdict `ffcf14e63099` (bug) — transient malformed `ps` rows were
  retried only in `group_members`; `snapshot_descendants` and
  `matching_processes` parsed outside the retry closure, so one
  truncated row aborted the stop snapshot into `Unknown`**
  (`supervisor.rs:1078`). **Resolved** — the retry layer is now shared
  (`reading_table`) and every `ps` table read+parse pair runs inside it
  with a one-shot read; regression pin
  `every_table_reader_retries_malformed_rows_in_one_bounded_layer`
  covers transient and persistent malformed rows for all four readers.
- **Verdict `a378b6b39371` (data, suppressed) — `change_binding` and
  `open_arm` returned the exact canonical match before the
  host-insensitive fallback, so a newer raw-spelling row beside an
  older canonical row was not the live row** (`sqlite.rs:5172`).
  **Resolved** — the exact-match short circuit is gone; every matching
  spelling competes on `recorded_seq` (`sqlite.rs:5161-5250`). The
  round's suppression matched a status comment, not an inline
  disposition, so the finding is dispositioned here on the code.
- **Verdict `a378b6b39371` (style, suppressed) — `group_members`
  nested `retry_transient` over `ps_output`'s own retry, allowing
  4×4 attempts** (`supervisor.rs:1045`). **Resolved** — `group_members`
  reads with `ps_output_once` inside the single retry layer
  (`supervisor.rs:1120-1131`), pinned by
  `group_member_retry_is_a_single_bounded_layer`.
- **Verdict `f47fd93beb32` (bug, suppressed) — `arms_for_change` still
  matched the repository JSON text exactly, hiding raw-host legacy rows
  from the D7 armed-arm count and coverage classification**
  (`sqlite.rs:5069`). **Resolved** — fixed in `e814eb47`: it uses the
  same host-insensitive narrowing and post-deserialization canonical
  confirmation (`sqlite.rs:5251-5280`). The suppression matched the
  status comment; the code is already fixed on the reviewed head.
- **Prior rounds (resolved, listed by verdict)** — backfill ordering
  after the staged-table copy-backs and `works.change_binding` ALTER
  (`5a2d617cdb34`, `f23ed33a2b3d`); malformed legacy rows skipped
  instead of failing the wait predicate (`33ef134c` / `e814eb47`);
  wait-linkage re-checks across all three directions and stale-binding
  currency (`2d16116a496c`, `3a962018c9ec`, `b035c43867d7`); wait
  markers preserved on delayed events (`6dd1349723ac`); supervision
  deadline mirrors the first-dispatch baseline and open span
  (`5a2d617cdb34`, `6dd1349723ac`); v40 schema-shape gate and v41
  column documentation (`68b3033e`, `c4ac4492`); shadow-binding
  convergence and legacy fallback newest-wins (`0fff7a14`,
  `34dab138`).

## Accepted residues

- A Work already dead at the format-42 upgrade anchors its open wait at
  the upgrade instant; the span before the upgrade stays unrecorded (no
  retroactive usage correction) — `sqlite.rs:1960-2046`.
- Pre-existing rows already past first dispatch have no recorded
  baseline, so `human_wait_seconds_at_first_dispatch` reads `None` and
  their derivation is unchanged.
- An open wait folded on a mint is subtracted from the automatic window
  only after the baseline; a wait recorded before first dispatch is
  therefore never credited against the automatic bound.
- `ps` retry delays add at most `PS_RETRIES * 10ms` to a transient
  process-table gap; exhaustion still surfaces an honest error and no
  absence proof is retried.
