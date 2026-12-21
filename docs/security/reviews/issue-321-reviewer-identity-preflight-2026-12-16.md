# Per-change security review — issue #321 (dedicated reviewer identity + reviewer permission preflight)

- **Reviewed head**: the `issue-321-agent` branch's implementation
  commit — `7e5c22810eab9cb83e30323759769572abf74b93`; the u7.4
  exercised-slice re-stamp and this record file itself are the only
  content not covered by the pin.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus five independent
  shadow-review rounds (verdicts `41b3ca7669b6`, `7ad5561819c7`,
  `2f6cdd19d9ca`, `d6703c9747e3`, `1c6a217d5476`) — every finding's
  disposition is recorded below.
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
  publishes review feedback, inline comments, thread replies, and
  thread resolves; an outcome attributable to a foreign identity is
  the named violation class `reviewer_actor_mismatch` at every
  credential gate and at receipt ingest
  (`supervisor.rs`, `fixture.rs:1763`, `sparse_fixture.rs:552` via
  `reviewer_actor_mismatch_reason`, `work.rs:6147`). The mismatch is a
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
  role's configured floor (`supervisor.rs:3182-3282`, gate at
  `supervisor.rs:3362`). A discussion-bound identity is never a
  skipped question: its own binding is probed and proven or the
  launch refuses. Any unconfirmed grant refuses
  `reviewer_permission_unavailable` naming the first missing
  permission: the `DispatchRefused` fact pauses the Execution for an
  operator decision, and no Invocation ever exists. The remote
  dispatch path runs the same gate before it records anything — the
  credential that publishes review effects resolves coordinator-side
  regardless of where the worker runs
  (`supervisor.rs:3919`), so placement cannot route around the
  preflight.
- **A named credential slot that cannot be resolved is a fail-closed
  answer, never an ambient fallback.** `SlotResolution::Unresolvable`
  is its own arm (`probe.rs:41-45,79-90`): `proven_actor` and
  `proven_permissions` return the resolution failure rather than
  substituting the ambient credential's read. Only the ambient arm
  pairs `viewer()` with the transport's own
  `configured_host_instance()` — the proven host comes from the
  resolved credential's transport, and the pinned repository is
  reported only after that credential's `read_repository` succeeds
  (`probe.rs:110-127,241-268`); a request-fabricated host cannot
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
  (`main.rs check_probe_backend`) and the reviewer launch probe
  (`main.rs`, behind `HostRoutingProbe` keyed on the bound host's
  canonical instance, github.com or GHE alike) — so the launch gate
  and the diagnostic judge implementation support from the same
  basis. Consequence: a capability the host could perform but the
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
  requirement. A named role's floor composes with the structural six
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
- **Verdict `2f6cdd19d9ca` — the preflight hardcoded the structural
  six and ignored the configured `[capabilities.required].review`
  floor; the probe did not prove the pinned host/repository context;
  `check --probe` had no probe backend; the brief file was still in
  the tree** (`supervisor.rs`, `probe.rs`, `main.rs`). **Resolved** —
  the gate composes the structural six with
  `review_capability_floor`; the ambient arm proves the host through
  `client.configured_host_instance()` and the repository through the
  proven credential's read; `check_probe_backend` wires a
  `GithubProbe` per bound github host behind `HostRoutingProbe`; the
  brief file is gone.
- **Verdict `d6703c9747e3` — the support axis still came from the
  adapter's `declared_capabilities()`, which omits four of the six
  review-lane capabilities, so every Review launch refused
  `reviewer_permission_unavailable`; and `Installation.
  capabilities_required` was only ever empty — the configured review
  floor had no populated carrier** (`main.rs`, `lib.rs`,
  `supervisor.rs`). **Resolved** — the wiring now passes
  `GITHUB_HOST_CAPABILITIES`, the github host's operation vocabulary
  (the impl commit's stated contract: the support axis is the host's
  operation vocabulary, not the adapter's outbox intent-admission
  set), with a contract test pinning the full canonical surface and
  the adapter surface as its subset; and `capabilities_required` is
  documented as the record's runtime counterpart of the profile's
  `[capabilities.required]` under the two-file split, with the
  floor-reaches-gate path test-covered. This record and the
  `check --probe` doc correction are the docs findings' resolution.
- **Verdict `1c6a217d5476` — the launch gate was wired only for the
  canonical `github.com` host so GHE installs skipped the probe; the
  gate selected only `ActorRole::Review` so a discussion-bound
  reviewer identity bypassed it; `capabilities_required` validated
  only the requested role's list rather than the whole map; and the
  probe's support axis trusted `GITHUB_HOST_CAPABILITIES` (host
  vocabulary) rather than the adapter's implemented surface**
  (`main.rs`, `supervisor.rs`, `lib.rs`, `probe.rs`). **Resolved** —
  the reviewer probe is a `HostRoutingProbe` serving the bound host's
  canonical instance exactly like `check --probe`, so GHE installs
  get the same probe and a host-mismatched read answers all-unknown;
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
