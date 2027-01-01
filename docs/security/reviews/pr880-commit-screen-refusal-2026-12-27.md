# Per-change security review — PR #880 / issue #879 (commit-screen refusal across absent producing Invocations)

- **Reviewed head**: `5fe0f7d537e1ca76a8a30341e0c7f56357572e87` — the
  branch commit containing all reviewed code, tests, and contract text.
  This record lands in the follow-up record-only commit.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, restricted to the diff surfaces.
- **Scope**: `crates/workloop-exec/src/request_v2.rs`
  (`refused_commit_evidence`, `RefusalVerdict`, and the `gather` call
  that feeds `refusal_evidence` into the retried request's `constraints`),
  the new/updated contract tests in
  `crates/workloop-exec/tests/request_v2_dispatch.rs`, and the normative
  security text in `docs/worker-protocol.md` (custody-refusal section)
  and `docs/v0.3.md` (`constraints` session and §6.2 refusal evidence).
- **Required tier**: `review-policy.md` "Review required" — the diff
  modifies `docs/worker-protocol.md`, a named normative-security-text
  surface, and changes retry-context refusal forwarding in
  `crates/workloop-exec/src/request_v2.rs`, which carries Worker-report
  evidence across into a subsequent Worker request's `constraints`.
- **Verdict**: **pass** — no claimed invariant is weakened; the evidence
  remains producer-role-only, bounded, sanitized, and cleared by any
  newer non-`absent` verdict. No finding requires a code change or a
  waiver.

## What the change does

Previously, `refused_commit_evidence` forwarded a
`commit_screen_refused` retry context only when the newest producing
(Coding/Fix) Invocation had an accepted report fact carrying that
classification. A newer producing Invocation classified `absent` (no
report after confirmed exit) therefore erased the standing refusal.

The change walks back past `NoVerdict` entries — no accepted report fact
or an `absent` classification — to the newest report-bearing producing
Invocation, but only within a fixed window of
`REFUSAL_LOOKBACK_INVOCATIONS = 8` producing Invocations. A newer
report-bearing Invocation with any other classification (`Consumed`)
still clears the refusal immediately, so an old refusal cannot ride past
a successor that actually produced a verdict. The docs in
`docs/worker-protocol.md` and `docs/v0.3.md` are updated to state the
fallback and its bound.

## Invariants checked at the settling code

- **Forwarded refusal context is bounded and sanitized.** The renderer
  is unchanged: `refusal_constraint` resolves the retained report body
  through `BodyStore::resolve` against the catalogue, parses
  `WorkerReportV2`, and falls back to the bare marker when the body is
  absent, unresolvable, or unparseable
  (`crates/workloop-exec/src/request_v2.rs:1199-1217`). The rendered
  entry stays capped at `MAX_REFUSAL_FORWARDED_LOCATIONS = 16`,
  `MAX_REFUSAL_FORWARDED_CLASSES = 16`, and
  `MAX_REFUSAL_CONSTRAINT_BYTES = 2048`, carrying closed class labels,
  flagged coordinates, and the sentinel rename shape — never the
  matched literals (`crates/workloop-core/src/worker_v2.rs:2062-2131`).
  The diff changes only which accepted fact is selected, not what may
  be rendered or how raw bodies are read.
- **Newer report-bearing verdicts still consume the refusal.** The
  per-invocation verdict is first-accepted-wins
  (`request_v2.rs:1148-1166`), and the reverse scan returns `None` at
  the first `Consumed` verdict before any older `Refused`
  (`request_v2.rs:1182-1188`). An `absent` fact is explicitly
  `NoVerdict` (`request_v2.rs:1157-1159`), matching its durable shape
  where no report exists and no reason code is recorded
  (`crates/workloop-exec/src/report_v2.rs:308`). The regression
  `a_later_non_refusal_report_forwards_no_refusal_evidence`
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:19009`) pins the
  clearing behavior with a non-refusal successor.
- **The lookback past absent invocations is finite.** The reverse scan
  takes at most `REFUSAL_LOOKBACK_INVOCATIONS = 8` producing Invocations
  (`request_v2.rs:1109-1111`, `:1182`), so an old refusal cannot
  resurface after a long gap of absent attempts. Pinned by
  `a_commit_screen_refusal_does_not_resurface_past_the_lookback_bound`
  (`crates/workloop-exec/tests/request_v2_dispatch.rs:18921`), while
  `a_commit_screen_refusal_survives_an_absent_successor`
  (`:18782`) pins the intended fallback within the window.
- **Refusal context remains producing-lane only.** `gather` still
  computes `refusal_evidence` only for `Coding`/`Fix` requests; read-only
  roles (`InvariantCheck`, `Review`) never mint one
  (`request_v2.rs:973-980`). The lookback likewise collects only
  `Coding`/`Fix` Invocation records (`request_v2.rs:1168-1180`).
- **No new trust-boundary surface is introduced.** The diff adds no
  process spawn, environment passthrough, mount plan, credential
  resolution, wire frame, Worker-output read, or file read/write path;
  the only body read remains the existing catalogue-resolved CAS resolve
  in `refusal_constraint`. A malformed or unresolvable retained body
  yields the bare marker rather than a dispatch refusal, which forwards
  no secret material and fails safe.
- **Normative text matches the settling code.** `docs/worker-protocol.md`
  still states that the refusal evidence carries closed pattern-class
  labels, flagged `file:line` coordinates, and the sentinel shape, never
  the matched bytes, and adds that an `absent` successor consumes no
  verdict and the fallback is bounded
  (`docs/worker-protocol.md:300-319`). `docs/v0.3.md` states the same
  fallback and bound in §4 and §6.2 (`docs/v0.3.md:292-304`,
  `:618-630`). No guarantee is weakened: the freshness rule remains that
  any newer actual verdict clears the refusal, and the fallback is
  window-bounded.

## Tests and verification

- `cargo build --workspace` — passed.
- `cargo test -p workloop-exec --test request_v2_dispatch refusal` —
  13 passed, 0 failed (includes the new fallback and lookback-bound
  tests plus the non-refusal-clears test).
- `cargo test -p workloop-core` — all suites passed (118 unit tests plus
  integration suites, 0 failed).

## Findings and dispositions

- **Review-quality gate finding — missing per-change security review
  record.** **Resolved** — this record is added in the branch for the
  normative `docs/worker-protocol.md` change and the refusal-forwarding
  code change.
- No security-invariant finding from the self-review pass; no residual
  finding requiring a waiver.
