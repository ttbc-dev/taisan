# Per-change security review — issue #321 (dedicated reviewer identity + reviewer permission preflight)

- **Reviewed head**: the `issue-321-agent` branch's implementation
  commit — `7e5c22810eab9cb83e30323759769572abf74b93`; the u7.4
  exercised-slice re-stamp and this record file itself are the only
  content not covered by the pin.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus thirteen independent
  shadow-review rounds (verdicts `41b3ca7669b6`, `7ad5561819c7`,
  `2f6cdd19d9ca`, `d6703c9747e3`, `4d075cf2fbcf`, `ca33046bde9a`,
  `1c6a217d5476`, `f98cde0a9733`, `1bd18e0668c4`, `cee01552d4e3`,
  `96edb6ae59f1`, `4195f00c4fb0`, `27e2c7bb1d17`) —
  every finding's disposition is recorded below or in its review
  thread.
- **Scope**: `crates/workloop-exec/src/supervisor.rs`,
  `crates/workloop-github/src/{probe,credential,gh_cli,adapter,api,lib,
  fixture,sparse_fixture}.rs`, `crates/workloop-core/src/{ports,work,
  worker_v2,observation}.rs`, `crates/workloop-config/src/{lib,
  preflight}.rs`, `crates/workloop-cli/src/{main,run_loop}.rs`,
  `crates/workloop-github/tests/{credential_contract,probe_contract}.rs`,
  `crates/workloop-exec/tests/request_v2_dispatch.rs`, and the
  normative text in `docs/installation-config.md`.
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `supervisor.rs` and the github credential provider, both
  named trust-boundary surfaces.

## Invariants checked at the launch and credential gates

- **Review effects publish only under the Work's bound reviewer
  identity.** The review/discussion actor bound at acceptance is what
  publishes the lane's mintable effects — review feedback, thread
  replies, and thread resolves (`inline_comment` has no `HostAction`
  variant, so no lane mints it); an outcome attributable to a foreign
  identity is
  the named violation class `reviewer_actor_mismatch` at every
  credential gate and at receipt ingest
  (`supervisor.rs`, `fixture.rs:1763`, `sparse_fixture.rs:552` via
  `reviewer_actor_mismatch_reason`, `work.rs:7313-7327`). The mismatch is a
  durable outbox hold — never retried under the ambient login, never
  attributed to the bound actor.
- **No review launch without a proven permission set — for every
  bound reviewer identity.** Before a Review request consumes, the
  supervisor asks the wired `ProbePort` whether each dedicated
  reviewer identity the Work binds — the frozen `review` AND
  `discussion` actors and credential slots recorded at acceptance —
  holds the lane's structural floor (`repository_read`,
  `branch_read`, `review_feedback`, `thread_reply`,
  `thread_resolve` — the operations the lane's effects can mint)
  on the bound repository, composed with that
  role's configured floor (`supervisor.rs:3193-3304`, gate at
  `supervisor.rs:3383`). The structural set is lane-wide on
  purpose: `review`/`discussion` are the one lane's dedicated
  identities and either can carry any review-lane action kind, so
  a discussion-bound identity proves the same five — never a
  reduced set — while its `capabilities_required.discussion`
  names compose on top. A discussion-bound identity is never a
  skipped question: its own binding is probed and proven or the
  launch refuses. Any unconfirmed grant refuses
  `reviewer_permission_unavailable` naming the first missing
  permission: the `DispatchRefused` fact pauses the Execution for an
  operator decision, and no Invocation ever exists. The remote
  dispatch path runs the same gate before it records anything — the
  credential that publishes review effects resolves coordinator-side
  regardless of where the worker runs
  (`supervisor.rs:4004`), so placement cannot route around the
  preflight. One boundary is carved out: a request whose `start`
  operation is already recorded (`has_recorded_start`) skips the
  preflight — the gate proved (or a pass predating the gate
  committed) on the dispatch that recorded the start, and what
  remains is replay/reconcile work; a probe failure must never
  consume the request or pause its Execution while a possibly-live
  remote writer holds the binding (verdict `27e2c7bb1d17`).
- **A named credential slot that cannot be resolved is a fail-closed
  answer, never an ambient fallback.** `SlotResolution::Unresolvable`
  is its own arm (`probe.rs:41-45,84-95`): `proven_actor` and
  `proven_permissions` return the resolution failure rather than
  substituting the ambient credential's read. Only the ambient arm
  pairs `viewer()` with the transport's own
  `configured_host_instance()` — the proven host comes from the
  resolved credential's transport, and the pinned repository is
  reported only after that credential's `read_repository` succeeds
  (`probe.rs:108-127,159-177,249-267`); a request-fabricated host cannot
  stand in for what the transport proved.
- **The support axis is the adapter's implemented surface — three
  distinct questions, three distinct answers.** Host operation
  vocabulary (what the host could perform), adapter implementation
  (what `GitHubAdapter::supports`/`implements` gate), and credential
  permission bits (what the proven credential may do) are separate
  axes (`docs/repository-host-contract.md`: implementation support —
  supported/unsupported/unknown; authorization —
  allowed/denied/unknown). Both production wirings pass
  `GitHubAdapter::declared_capabilities()` — `check --probe`
  (`main.rs check_probe_backend`, which does serve each bound github
  host's canonical instance, GHE included) and the reviewer launch
  probe (`main.rs`, behind `HostRoutingProbe` keyed on the bound
  host's canonical instance) — so the launch gate and the diagnostic
  judge implementation support from the same basis. The launch
  probe's GHE keying is forward-compatible wiring, not reachable
  behavior today: `run` composes the host adapter through
  `RunHost::from_config_with_transport`, which refuses any
  non-`github.com` host `driver.host_unsupported` before the
  dispatch loop exists — GHE-bound installs currently get the
  preflight only through `check --probe`. Consequence: a capability
  the host could perform but the
  adapter does not implement reports `unsupported` and the gate
  refuses `reviewer_permission_unavailable` — fail-closed truth about
  publishability, never a vocabulary pass. Names outside the closed
  vocabulary still answer `unknown`; the grant axis does the
  per-credential gating. The earlier `GITHUB_HOST_CAPABILITIES`
  wiring (verdict `d6703c9747e3` round) was reversed by
  `1c6a217d5476`'s requirement that the proven operations be the
  *implemented* ones.
- **A configured floor extends, never weakens, the launch gate's
  question set — and the whole map validates at load.** The
  installation record's `capabilities_required` map is fully
  validated inside `workloop_config()` before supervisor
  construction: a key outside the closed role vocabulary, or a
  capability name outside the closed host vocabulary under ANY role
  (bound or unbound, worker configured or not), refuses config
  resolution — a misspelled floor is never a silently dropped
  requirement. A named role's floor composes with the structural five
  at the gate: a configured capability the probe does not confirm
  refuses the launch naming it (`Installation::capability_floor`,
  `request_v2_dispatch.rs`
  `a_configured_review_floor_reaches_the_launch_gate`,
  `a_configured_discussion_floor_reaches_the_launch_gate`;
  `lib.rs` `a_record_floor_keyed_by_an_unknown_role_refuses_config_resolution`,
  `a_record_floor_under_an_unbound_role_still_validates`).
- **Credential references stay references.** The reviewer binding
  records a `credential_ref` provider slot, never a value; resolution
  happens at the gate inside `probe_actor`, and refusals name the
  provider rule that failed without echoing the reference
  (`crates/workloop-github/src/credential.rs`).

## Findings and dispositions (independent review rounds)

- **Verdict `41b3ca7669b6` — remote-bound Review requests reached
  `dispatch_remote` without the preflight; a failed named credential
  read collapsed into the ambient slot; the `.agent-brief` file was
  committed; and the probe's support axis came from
  `declared_capabilities()`** (`supervisor.rs`, `probe.rs`,
  `main.rs`). **Resolved** — `dispatch_remote` runs the identical
  gate before any remote record; `SlotResolution::Unresolvable` is a
  fail-closed arm; the brief file left the tree; and the support-axis
  question is adjudicated under the impl contract (see `d6703c9747e3`
  below).
- **Verdict `7ad5561819c7` — foreign-attribution dedupe in both
  fixtures recognized only the `actor_mismatch` literal; the proven
  host comparison mixed canonical and uncanonicalized spellings**
  (`fixture.rs`, `sparse_fixture.rs`, `probe.rs`). **Resolved** —
  both fixtures compare via `reviewer_actor_mismatch_reason`, and
  `probe_actor` canonicalizes `read.host_instance` before comparing
  against the bound actor's host.
- **Verdict `2f6cdd19d9ca` — the preflight hardcoded the then-six-item
  structural floor and ignored the configured `[capabilities.required].review`
  floor; the probe did not prove the pinned host/repository context;
  `check --probe` had no probe backend; the brief file was still in
  the tree** (`supervisor.rs`, `probe.rs`, `main.rs`). **Resolved** —
  the gate composes the structural floor with
  `review_capability_floor`; the ambient arm proves the host through
  `client.configured_host_instance()` and the repository through the
  proven credential's read; `check_probe_backend` wires a
  `GithubProbe` per bound github host behind `HostRoutingProbe`; the
  brief file is gone.
- **Verdict `d6703c9747e3` — the support axis still came from the
  adapter's `declared_capabilities()`, which omits four of the
  then-six review-lane capabilities, so every Review launch refused
  `reviewer_permission_unavailable`; and `Installation.
  capabilities_required` was only ever empty — the configured review
  floor had no populated carrier** (`main.rs`, `lib.rs`,
  `supervisor.rs`). **Resolved at that head; the support-axis half
  superseded.** `capabilities_required` is documented as the
  record's runtime counterpart of the profile's
  `[capabilities.required]` under the two-file split, with the
  floor-reaches-gate path test-covered — that half stands. The
  support-axis fix landed as host-vocabulary wiring, which verdict
  `1c6a217d5476` (below) reversed to the adapter's implemented
  surface: both wirings now pass
  `GitHubAdapter::declared_capabilities()`, and the host-vocabulary
  symbol that round introduced no longer exists. This record and the
  `check --probe` doc correction are the docs findings' resolution.
- **Verdict `4d075cf2fbcf` — no new candidates: both detections were
  suppressed as duplicates of existing discussion — the
  `capabilities_required` map accepting unknown role keys/capability
  names without whole-map validation, and the local Review lane
  running the reviewer probe ahead of the Execution-readiness gate**
  (`lib.rs`, `supervisor.rs`). **Resolved** — the whole-map
  validation landed under `1c6a217d5476` (`workloop_config()`
  validates every role's list before any worker-argv early return),
  and `61f62f6e` gates the preflight on launchability so a
  non-Ready Execution never triggers the probe.
- **Verdict `ca33046bde9a` — the same whole-map validation gap:
  `capability_floor` only validated the requested role's list and the
  runtime only ever asked for `ActorRole::Review`, so unknown
  capability names under `publication`/`discussion` were silently
  accepted** (`lib.rs`). **Resolved** — adjudicated under
  `1c6a217d5476`: the record's whole `capabilities_required` map
  validates at load with dedicated refusals for unknown role keys
  and unbound-role capabilities.
- **Verdict `1c6a217d5476` — the launch gate was wired only for the
  canonical `github.com` host so GHE installs skipped the probe; the
  gate selected only `ActorRole::Review` so a discussion-bound
  reviewer identity bypassed it; `capabilities_required` validated
  only the requested role's list rather than the whole map; and the
  probe's support axis trusted `GITHUB_HOST_CAPABILITIES` (host
  vocabulary) rather than the adapter's implemented surface**
  (`main.rs`, `supervisor.rs`, `lib.rs`, `probe.rs`). **Resolved** —
  the reviewer probe is a `HostRoutingProbe` serving the bound host's
  canonical instance exactly like `check --probe`, so a host-mismatched
  read answers all-unknown (note: that wiring is GHE-capable, but
  `run` still refuses a non-`github.com` host
  `driver.host_unsupported` at `RunHost::from_config_with_transport`
  — see verdict `96edb6ae59f1` below);
  `reviewer_preflight` iterates every `Review`|`Discussion` binding,
  each probed under its own actor, credential slot, and role floor
  (`with_discussion_capability_floor` wired in `run`); the record's
  whole `capabilities_required` map validates in
  `workloop_config()` ahead of any worker-argv early return; and
  both wirings pass `GitHubAdapter::declared_capabilities()` —
  implementation support, per the round's completion condition that
  the proven operations be the implemented ones. Tests pin the
  discussion-binding read, the per-binding proof, the discussion
  floor, the whole-map refusals, and the GHE routed read. The fifth
  finding (missing security review record) was already resolved —
  this update records the verdict's dispositions.
- **Verdict `f98cde0a9733` — the preflight's structural floor
  required `review_feedback`/`inline_comment`/`thread_reply`/
  `thread_resolve` while `GitHubAdapter::declared_capabilities()`
  declares none of them, so every github-bound Review launch refused
  `reviewer_permission_unavailable`** (`supervisor.rs`). **Resolved —
  as designed.** The floor dropped `inline_comment` (no `HostAction`
  variant exists for any adapter to implement — HC-OPT-04, floor of
  five since `61f62f6e`), and the remaining refusals are the
  completion condition's required fail-closed: a launch whose
  publish path cannot perform the operations must not start.
  Recorded under Accepted residues.
- **Verdict `1bd18e0668c4` — no new candidates: the sole kept-open
  item was the `reviewer_actor_mismatch` documentation gap**
  (`docs/installation-config.md`). **Resolved** — folded into the
  `cee01552d4e3` round below: the configuration contract now names
  the class in the failure-class paragraph, the reviewer literal
  example, and CF-20.
- **Verdict `cee01552d4e3` — the adapter's ambient-identity proof
  paths stamped `HostActorRef::host` from the intent's or
  repository's pinned host rather than the transport's
  `configured_host_instance()`; the `reviewer_actor_mismatch`
  failure class was undocumented in `installation-config.md`; and
  this record contradicted itself (structural six vs the shipped
  five, the host-vocabulary wiring marked resolved after its
  reversal, inline comments claimed as published effects)**
  (`adapter.rs`, `docs/installation-config.md`, this record).
  **Resolved** — all three ambient proof sites (`bind_intent_credential`,
  the capability probe's ambient arm, and the write receipt's
  `authenticated_actor`) now stamp `configured_host_instance()`,
  matching `probe.rs` and the `GitHubApi` contract, so a bound-host/
  transport-host divergence compares unequal and fails closed; the
  named-credential lane was already stamped inside
  `GhCliApi::authenticate`, and the test transport now models the
  same contract — a seat pinned to a host the transport does not
  serve is unrecognized, so no fake world can attest a foreign-host
  identity; the
  configuration contract names `reviewer_actor_mismatch` in the
  failure-class paragraph, the reviewer literal example, and CF-20;
  and this record's current-state claims now match the shipped
  code.
- **Verdict `96edb6ae59f1` — the preflight asks a discussion-bound
  identity the review-role structural set instead of the discussion
  role's own `comment_read`/`comment_write`, letting a
  discussion-only Work pass unproven; and this record claimed the
  launch-gate probe serves GHE installs while `run` refuses
  non-`github.com` hosts `driver.host_unsupported` at transport
  composition** (`supervisor.rs`, this record). **First: no defect —
  adjudicated design.** The `review`/`discussion` bindings are the
  one review lane's dedicated identities and the lane's structural
  floor (`REVIEW_REQUIRED_CAPABILITIES`) is the operations any
  review-lane intent can mint under either — along the lane's
  mintable action kinds the shared set is strictly more demanding
  than a reduced per-role set (comment-class coverage at launch
  rests on the configured floor plus the mint-time gate, not the
  structural floor); the role's
  documented `capabilities_required.discussion` floor composes on
  top via `discussion_capability_floor` when configured
  (`a_configured_discussion_floor_reaches_the_launch_gate`), and
  comment-class effects still gate at mint through `capability_held`
  plus the actor proof, so no unproven effect can publish. Whether
  the floor should become per-role is a contract change for the
  owner. **Second: resolved** — the support-axis paragraph and the
  `1c6a217d5476` disposition now record that the probe routing is
  GHE-capable wiring reached today only through `check --probe`,
  because `RunHost::from_config_with_transport` refuses a
  non-`github.com` host before the dispatch loop runs.
- **Verdict `4195f00c4fb0` — several code locators in this record no
  longer pointed at the behavior they describe: the receipt-ingest
  citation `work.rs:6147` had drifted onto `reassess_source_gates`,
  and the preflight, gate, and probe ranges had shifted with later
  heads** (this record). **Resolved** — every `file.rs:N` citation
  re-stamped to the current checkout: mismatch ingest
  `work.rs:7313-7327`, `reviewer_preflight` `supervisor.rs:3193-3304`
  with the local gate at `supervisor.rs:3383` and the remote gate at
  `supervisor.rs:4004`, `SlotResolution`/`resolve_slot`
  `probe.rs:41-45,84-95`, and the ambient arm plus pinned-repository
  read `probe.rs:108-127,159-177,249-267`. The round's suppressed
  duplicate — `declared_capabilities` omitting
  `review_feedback`/`thread_reply`/`thread_resolve` — is the accepted
  residue below, unchanged.
- **Verdict `27e2c7bb1d17` — a resumed remote Review request whose
  `start` op was recorded without an Invocation could re-enter the
  reviewer preflight: a probe failure there would `refuse_dispatch` —
  consume the request, pause its Execution, and release the slot —
  without reconciling a possibly-live remote writer; and the
  suppressed duplicate `RequestView.refusal` doc still claimed a
  closed `request.*` refusal-code vocabulary that
  `reviewer_permission_unavailable` does not match**
  (`supervisor.rs`, `projection.rs`). **Resolved** — the remote gate
  now also requires `!has_recorded_start`: the recorded `start` is
  the launch boundary the gate guards, the gate proved on the
  dispatch that recorded it, and what remains on a resume is
  replay/reconcile work — the recorded-start gates
  (`start_verdict_proves_never_started`, `adopted_terminal`,
  `remote_slot_busy`) already own every post-boundary refusal, so
  the preflight neither spends a probe nor becomes a third terminal
  path over the same durable rows. The `projection.rs:135` doc now
  names the `request.*` request-integrity codes plus the named lane
  class for identity/permission refusals, matching the
  `DispatchRefused.code` vocabulary at `observation.rs`. Regression
  test `a_remote_review_request_past_its_recorded_start_spends_no_probe`
  seeds the crashed-dispatch rows (recorded body + binding +
  unanswered `start`, no Invocation), seats an all-denied probe, and
  proves the resume spends no capability read, records no refusal,
  reaches the dispatch port, and stays pending for the reconcile
  drive with the Execution still `Ready`. The round's kept-open item —
  the per-role capability floor for discussion-bound identities — is
  the adjudicated design recorded under `96edb6ae59f1` above,
  unchanged and awaiting the owner's contract decision.

## Accepted residues

- `GitHubAdapter::attempt` still settles the review-lane intents
  `unsupported` — the pre-era outbox gap the issue text records is
  unchanged: an intent that does reach `attempt` gets an honest
  unsupported receipt, independent of the preflight.
- `capabilities_required` lives on the JSON installation record —
  `run` never loads the TOML profile, by the documented two-file
  design — so keeping the profile's `[capabilities.required]` and
  the record consistent is an operator responsibility; `check
  --probe` reports against the profile, the gate against the record.
- The production support surface now answers implementation support
  — `GitHubAdapter` does not implement `review_feedback`,
  `thread_reply`, `thread_resolve`, or `mark_ready`, so GitHub-bound
  reviewer launches currently refuse
  `reviewer_permission_unavailable` naming the first unimplemented
  capability. That is the completion condition's required behavior —
  a launch whose publish path cannot perform the operations must not
  start — held alongside the accepted outbox gap above; closing the
  gap makes the gate pass, it does not need the gate weakened.
  `inline_comment` left the structural floor (#768): it has no
  `HostAction` variant (HC-OPT-04), so no adapter can implement it
  and no lane effect can mint it — an operator can still require it
  via `capabilities_required` and gets the same honest refusal until
  the operation exists.
- Installations binding no `github` host keep the `check --probe`
  stage fail-closed `capability.unknown` — deliberate, never a
  fabricated result.
