# Per-change security review — issue #320 (review invocation failure taxonomy)

- **Reviewed head**: the PR-head commit carrying the verdict
  `cf96c6419592` fixes recorded below (the `bounded_detail_text`
  byte bound and the contract/record wording amendments); code
  content last independently reviewed at `6fab14c1f840`, and this
  record file is the only unpinned content (it is the artifact under
  revision, matching the established convention).
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus independent shadow-review
  rounds on the PR (verdicts `bfec2c291f50` on `7328404d8818`,
  `d7d7f8e7165f` on `6fab14c1f840`, `cf96c6419592` on
  `34ae51e29e0f` — dispositions recorded below).
- **Scope**: the review-invocation failure path —
  `crates/workloop-core/src/observation.rs` (`reason_code`/`detail` on
  the `WorkerReport` fact, `observation.rs:163-180`),
  `crates/workloop-exec/src/report_v2.rs` (`bounded_detail_text`
  `report_v2.rs:118-124`, `log_tail_detail` `report_v2.rs:126-149`,
  `classification_wants_detail` `report_v2.rs:154-162`, collect
  wiring `report_v2.rs:266-401`),
  `crates/workloop-exec/src/remote_driver.rs` (reason/detail
  propagation `remote_driver.rs:1683-1716,2007-2043,2682-2700,
  2817-2827,2997-3025,3285-3290,3335-3345`),
  `crates/workloop-exec/src/supervisor.rs` (fact construction
  `supervisor.rs:4399-4400`),
  `crates/workloop-core/src/work.rs` (failure taxonomy
  `work.rs:9240-9386`, parks `work.rs:9394-9528`, receipt arm
  `work.rs:4652-4828`, advisory split `work.rs:5686-5711`, arm
  discharge `work.rs:10345-10399`),
  `crates/workloop-core/src/arm.rs` (armed-vehicle coverage
  `arm.rs:1584-1663`), plus the covering tests in
  `crates/workloop-store/tests/` and `crates/workloop-core/src/work.rs`.
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `supervisor.rs`, a named trust-boundary surface, and adds a
  new file read path over Worker-visible space (`runtime.log` under
  `out/`).
- **Verdict**: converged — every posted finding across both review
  rounds is resolved in-change; accepted residues recorded below.

## Invariants checked at the settling code

- **`out/` reads pass the worker-out hardening.** `log_tail_detail`
  (`report_v2.rs:126-149`) applies `symlink_metadata`, refuses a
  symlinked or non-regular `runtime.log`, then opens and reads at most
  `DETAIL_TAIL_BYTES + 1` (513) bytes from the tail — the same
  predicate shape `read_bounded` applies to `report.json` and the log
  evidence member (`report_v2.rs:72-95`). The tail read runs only
  when `out_reason.is_none()` (`report_v2.rs:326-331`), i.e. after
  `out_dir_safe` proved `out/` itself is a real directory
  (`report_v2.rs:100-106`). The metadata→open gap matches
  `read_bounded`'s established convention; the asymmetric case this
  checklist asks about (one side refusing, the other following) does
  not exist.
- **Worker-controlled `detail` is bounded before persistence and
  never parsed.** `bounded_detail_text` trims to at most
  `DETAIL_TAIL_BYTES` (512) bytes of UTF-8, never splitting a
  codepoint (`report_v2.rs:118-134`). The remote
  collection path tails the already-bounded, digest-verified
  materialized `log` body (`remote_driver.rs:3006-3014`) — staged
  bodies are total-bounded by `limits.max_output_bytes` and
  digest-verified before staging (`remote_driver.rs:3629-3690`), so
  the tail can never amplify a wire body. The only consumer is
  pause/decision text: `settle_review_failure` interpolates it into
  the operator-facing `pause_reason` (`work.rs:9466-9482`,
  `work.rs:9394-9414`); no decision branches on its content.
- **Worker-reported `reason_code` reaches decisions only through the
  closed taxonomy.** `classify_review_failure` (`work.rs:9264-9308`)
  matches a closed vocabulary: `Unavailable{auth_unavailable}` parks
  scoped to the credential, `missing_required_input` parks as
  non-retryable, every other `unavailable` code (including none, for
  pre-#320 rows) stays transient; `Failure{code}` treats any
  unrecognized code — including ones a worker invents — as
  `NonRetryableProvider`. A worker's worst self-report parks its own
  review for an operator decision; no code grants an effect or frees
  a write, so the direction is fail-closed.
- **The advisory side-effect downgrade binds the review lanes only.**
  `is_advisory_review_effect` (`work.rs:5698-5704`) requires
  `intent.role ∈ {Review, Discussion}` before a failed
  `post_comment`/`resolve_thread` degrades to
  `review_side_effect_warning`. `role` is a coordinator-side label
  minted at `record_intent`/`InsertHostActionIntent` — the worker
  cannot author intents, so it cannot relabel a required write as
  advisory. Production stage intents mint with
  `ActorRole::Publication` (`work.rs:8754-8763,8909-8918`), and a
  publication-role `post_comment` is a required write under
  `comment_create` (`docs/s1/installation-spec.md:122`): its denied
  verdict keeps the `effect_authorization_denied` pause and the
  transport accounting of every other required effect
  (`work.rs:4681-4797`). Pinned by
  `contract_commands.rs::a_denied_comment_pauses_under_publication_and_warns_under_review`
  and
  `work.rs::lifecycle_tests::advisory_review_effect_requires_a_review_lane_role`.
- **A parked review verdict never re-arms under the coverage scan.**
  Once the minted request is consumed and the review Invocation
  resolved, `armed_review_outstanding` reads the recorded vehicle: a
  non-terminal Execution carrying `next_role = Review` — the marker
  every #320 park records (`work.rs:9418-9431`) — keeps the head
  covered so the resume mint owns the continuation
  (`arm.rs:1613-1643`); a vehicle resolved without the marker, or a
  terminal/missing one, frees the head for the bounded re-arm
  (`arm.rs:1589-1597,1633-1643`). A sealed round for the head after
  `armed_seq` still discharges the obligation (`arm.rs:1636-1642`).
  Pinned by `review_arming.rs::a_parked_review_failure_keeps_its_head_covered`.
- **Pre-#320 `WorkerReport` rows decode unchanged.** `reason_code`
  and `detail` are serde-defaulted (`observation.rs:170-179`), so a
  durable fact recorded before the fields existed reads
  `None`/`None` — exactly the reading `classify_review_failure` gives
  a codeless `unavailable` (transient, `work.rs:9279-9281`). Pinned
  by `observation.rs::tests::a_pre_reason_code_worker_report_fact_decodes_with_none_fields`.
- **Every #320 park is human-gated.** `park_review_failure` records
  `RepairPrerequisite::OperatorDecision` (`work.rs:9407-9414`), so
  no review failure can resume itself on a timer. `domain.rs` is not
  part of this diff: `RepairPrerequisite::AutomaticRequeue` exists
  only on `main` via #713 (landed after this branch's merge-base),
  and the #320 parks never mint it — the resume gate this change
  introduces is the operator decision alone.

## Findings and dispositions (independent review round)

- **Advisory downgrade swallowed required comment failures**
  (verdict `bfec2c291f50`, `work.rs:5698-5704`):
  `is_advisory_review_effect` matched on the action alone, so a
  failed `post_comment`/`resolve_thread` intent recorded under the
  publication role — the required `comment_create` write — would have
  logged only `review_side_effect_warning`, skipping the
  authorization pause and the transport accounting.
  **Resolved** — the predicate now requires a review-lane role
  (`Review`/`Discussion`); pinned by the regression tests named
  above.
- **A parked review vehicle re-armed the refused review** (verdict
  `bfec2c291f50`, `arm.rs:1613-1643`): a failure-class `WorkerReport`
  binds no `Review` observation, so once the minted request resolved
  the coverage scan read the head as uncovered and `arm_review`
  re-minted — retrying a deterministically-refused review the
  taxonomy had already parked. **Resolved** — the resolved-request
  branch now reads the recorded vehicle's `next_role = Review`
  continuation before declaring the head uncovered; pinned by
  `review_arming.rs::a_parked_review_failure_keeps_its_head_covered`.
- **Missing required-tier review record** (verdict `bfec2c291f50`):
  the diff touches `supervisor.rs` and adds a read path over
  Worker-visible `out/`, and no `docs/security/reviews/` record
  existed. **Resolved** — this document.
- **Reviewed-head pin lagged the shipped head** (verdict
  `d7d7f8e7165f`, this record): the pin named `7328404d8818` —
  the pre-fix PR head — while the reviewed fixes it describes had
  already shipped in `6fab14c1f840`, so the record did not
  substantiate review of the shipped diff. **Resolved** — the pin
  now names the commit containing all reviewed code.
- **`failure`-class Transient retries contradicted the §6.1 wording**
  (verdict `cf96c6419592`, `work.rs:9283-9291`): the taxonomy
  re-drives `deadline_reached`/`max_turns_reached`/
  `output_limit_reached`/`internal_error` failure reports while §6.1
  read "no automatic outer retry is authorized by the report" and
  the `ReportClassification::Failure` comment repeated it. The
  behavior is the owner-approved #320 design (bounded retry of the
  transient class under a Work-wide account), so the contract text
  was scoped rather than the code: §6.1 and the enum comment now
  state the report itself authorizes no retry — the re-drive is an
  explicit Work-wide policy account, never the report's authority.
- **Review retries expanded `recovery.unavailable_retries`
  undocumented** (verdict `cf96c6419592`, `work.rs:9353-9380`):
  `recovery-policy.md` described the key as bounding only
  invariant-check re-issues after `unavailable` reports.
  **Resolved** — the key's row now documents both consumers of the
  shared Work-wide account (#456 checks, #320 review transients).
- **`bounded_detail_text` bounded chars, not bytes** (verdict
  `cf96c6419592`, `report_v2.rs:118`): `chars().take(512)` let a
  multi-byte tail persist up to ~2 KiB against a stated 512-byte
  bound. **Resolved** — the truncation now accumulates whole
  codepoints up to `DETAIL_TAIL_BYTES` bytes; pinned by
  `report_v2.rs::tests::bounded_detail_text_bounds_bytes_not_chars`.
- **The record claimed an `AutomaticRequeue` removal the diff never
  made** (verdict `cf96c6419592`, this record): the variant exists
  only on `main` via #713, which landed after this branch's
  merge-base; `domain.rs` is not in this diff. **Resolved** — the
  scope list and resume-gate bullet now assert only what the diff
  substantiates (`OperatorDecision` on every #320 park).

## Accepted residues

- `detail` carries up to 512 bytes of worker-written prose (log tail
  or wire reason) into the operator-facing `pause_reason` — bounded
  and never parsed, but not content-scrubbed: terminal control
  sequences in a forged log tail could render for the operator who
  reads the pause. Operator surface only, matching how `Failed`
  receipt reasons already carry the transport's bounded diagnostic.
- `log_tail_detail` keeps `read_bounded`'s metadata→open gap — the
  same-UID worker can swap the file between check and open; the read
  stays bounded to 513 bytes either way, and `out/` itself was proven
  a real directory first. Same residual the existing worker-out reads
  accept.
- A worker can choose which park class its own failure lands in by
  self-reporting `reason_code` (credential vs transient vs
  deterministic) — all three park or bound-retry; none lands an
  effect. Fail-closed by construction.
- A parked vehicle that is `Stopping` but not yet `Paused` still
  covers its head while `next_role = Review` is recorded — the same
  window the pre-existing `paused` vehicle arm already owned; the
  settle to `paused` lands in the same transaction chain.
