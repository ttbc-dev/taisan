# Per-change security review — issue #321 (dedicated reviewer identity + reviewer permission preflight)

- **Reviewed head**: the `issue-321-agent` branch's implementation
  commit — `7e5c22810eab9cb83e30323759769572abf74b93`; the u7.4
  exercised-slice re-stamp and this record file itself are the only
  content not covered by the pin.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus four independent
  shadow-review rounds (verdicts `41b3ca7669b6`, `7ad5561819c7`,
  `2f6cdd19d9ca`, `d6703c9747e3`) — every finding's disposition is
  recorded below.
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
- **No review launch without a proven permission set.** Before a
  Review request consumes, the supervisor asks the wired `ProbePort`
  whether the Work's frozen reviewer binding — actor and credential
  slot recorded at acceptance — holds the lane's structural six
  (`repository_read`, `branch_read`, `review_feedback`,
  `inline_comment`, `thread_reply`, `thread_resolve`) on the bound
  repository, composed with the deployment's configured review floor
  (`supervisor.rs:3046-3059`). Any unconfirmed grant refuses
  `reviewer_permission_unavailable` naming the first missing
  permission: the `DispatchRefused` fact pauses the Execution for an
  operator decision, and no Invocation ever exists. The remote
  dispatch path runs the same gate before it records anything — the
  credential that publishes review effects resolves coordinator-side
  regardless of where the worker runs
  (`supervisor.rs:3726-3743`), so placement cannot route around the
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
- **The support axis is the bound host's operation vocabulary, not
  the adapter's outbox intent-admission set.** The production
  `GithubProbe` is wired with `GITHUB_HOST_CAPABILITIES`
  (`probe.rs`, `main.rs:2413-2448` for `check --probe`, `main.rs` for
  the reviewer probe) — every canonical `HostCapability` name is a
  real GitHub platform operation, so the six review-lane capabilities
  are host-performable and the gate is reachable rather than dead
  code. `GitHubAdapter::declared_capabilities()` answers a different
  question — the intents `attempt` implements — and is deliberately
  not this axis; the contract test pins the host surface, its
  canonical spellings, and the adapter surface as its subset. Names
  outside the closed vocabulary still answer `unknown`; the grant
  axis does the per-credential gating.
- **A configured floor extends, never weakens, the launch gate's
  question set.** The installation record's
  `capabilities_required.<role>` floor parses under the closed
  host-capability vocabulary — an unrecognized name refuses at read
  — and composes with the structural six at the gate: a configured
  capability the probe does not confirm refuses the launch naming it
  (`Installation::capability_floor`, `request_v2_dispatch.rs`
  `a_configured_review_floor_reaches_the_launch_gate`).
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
- The production support surface trusts `GITHUB_HOST_CAPABILITIES`
  to name real GitHub operations; a stale or misspelled entry is a
  defect the contract test is designed to catch.
- Installations binding no `github` host keep the `check --probe`
  stage fail-closed `capability.unknown` — deliberate, never a
  fabricated result.
