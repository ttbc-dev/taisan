# Per-change security review — issue #836 (GitHub App installation tokens in the identity and capability probes)

- **Reviewed head**: the `issue-836-agent` branch's implementation
  commit `3cb2d1b06cbc2a3c3757f4a5a451fae2ce96e9de` and the round-1
  shadow-fix commit `109fb546a9491fbd39394db27be7c8ee7a0ece30`; the
  pending round-2 diff (empty-repo contents proof, 401 fail-closed,
  stub updates, regression tests) and this record file itself are the
  only content not covered by the pin.
- **Reviewer**: implementer self-review against
  `docs/security/audit-checklist.md`, plus two independent
  shadow-review rounds (verdicts `6284479ba8c5` on `3cb2d1b06cbc`,
  `2e179aff618d` on `109fb546a949`) and two pi manifest-conformance
  review rounds (the round-2 packet review, and the follow-up record
  check whose findings are closed in this record; a final re-check
  confirmed the Record-keeping requirements are met) — every finding's
  disposition is recorded below.
- **Review date**: 2026-12-22.
- **Verdict**: no blocking findings from the implementer self-review;
  FIND-001 awaits the operator's disposition. Six findings resolved —
  one in `109fb546`, two in the pending round-2 diff, three by this
  record —, one kept open (FIND-001), two accepted residues. The
  round-2 diff resolutions are self-attested and await independent
  verification in the next review round.
- **Scope**: `crates/workloop-github/src/{credential,gh_cli,api,
  adapter,probe}.rs`, `crates/workloop-cli/src/run_loop.rs`,
  `crates/workloop-github/tests/{credential_contract,gh_cli_transport,
  probe_contract}.rs` and `tests/support/mod.rs`, the normative text
  in `docs/installation-config.md`, `scripts/s1/mint-app-token.py`,
  and this record.
- **Required tier**: `review-policy.md` "Review required" — the diff
  touches `crates/workloop-github/src/credential.rs` and
  `crates/workloop-github/src/gh_cli.rs` (token resolution and the
  `gh` transport that carries it) and the normative
  `docs/installation-config.md` provider/envelope contract.

## Invariants checked at the credential and grant gates

- **The minted envelope is parsed fail-closed and never echoes the
  secret.** A resolved value starting with `{` claims the envelope
  form; anything but `kind: github_app_installation` exactly, an
  unknown permission level, or a malformed body is
  `credential.unresolvable`, never repaired into a bare token
  (`credential.rs` envelope parse, `credential_contract.rs`). The
  assertion rides only inside `ResolvedCredential` — no `Display`,
  redacted `Debug` — so no refusal, log, or receipt can carry it.
- **Identity is proven live, never believed from the mint.** An
  installation-class credential authenticates through the GraphQL
  `viewer` (REST `/user` refuses installation tokens); the mint's
  claimed actor is cross-checked against the proven login and
  disagreement is `credential.unresolvable`; the asserted expiry is a
  floor checked before any call is spent (`gh_cli.rs`
  `graphql_viewer`/`authenticate`).
- **Repository scope is proven under the token itself.** The grant
  read first reads the pinned repository; an out-of-scope repository
  refuses and the whole grant axis answers `unknown` — the mint's
  claims never travel across scope (`gh_cli.rs`
  `read_installation_permissions`).
- **Grant evidence classification is fail-closed by failure class.**
  A definite, domain-specific 4xx (non-transient, non-401) drops only
  that domain from the verified map. A transient status (408, 429, a
  rate-limited 403 — the #455 `transient_http_status` classification
  every other read uses) propagates `ApiError::Unknown`, so the
  capability axis answers `unknown`, never a silently dropped
  domain's definite deny. A 401 is credential-wide: the whole grant
  read fails closed and no asserted domain — including domains with
  no live verifying read — survives on the mint's claim alone. The
  `contents` domain proves through the refs listing
  (`git/matching-refs/heads`), never the tree: `GET /contents`
  answers 404 for an empty repository, which would read a held grant
  as revoked and deny the initial push to a new repository. A bare
  `ghs_` token reports `InstallationUnproven`: every grant `unknown`,
  never a guessed permission.
- **Capability answers map through the evidence, not a guess.**
  `capability_grant` answers per required domain/level;
  `None` → `unknown` — unconfirmed is never granted, and an
  unheld level is a definitive deny only when the mint's own map
  says so (`adapter.rs`).

## Findings and dispositions (independent review rounds)

- **Verdict `6284479ba8c5` (on `3cb2d1b06cbc`) — two findings.**
  *Transient statuses as revocation evidence*: every 4xx dropped the
  domain, so a 408/429/rate-limited 403 produced a definitive
  `Denied` grant. **Resolved** in `109fb546a949` — transient
  statuses propagate `Unknown` through the existing
  `classify_err`/`transient_http_status` convention; regression test
  `a_transient_domain_read_answers_unknown_not_a_dropped_grant`; the
  round-2 verdict records it `verified-fixed`. *Asserted
  `AccessLevel` overclaim* (FIND-001 — a read-only installation token
  whose minted assertion claims write/admin survives live
  verification): **kept-open for the operator** — recorded under
  Accepted residues below; the code now states the trust decision
  explicitly on `read_installation_permissions`.
- **Verdict `2e179aff618d` (on `109fb546a949`) — three findings.**
  *Empty-repository contents proof*: `GET /contents` answers 404
  ("This repository is empty") for a repository with no commits, so a
  held `contents:write` was reported lacking and the initial push to
  a new repository was denied. **Resolved** in the pending round-2
  diff — the contents domain now proves through the refs listing,
  which answers `[]` on an empty repository; regression test
  `an_empty_repository_still_proves_the_contents_domain` (red on the
  tree read, green on the refs read; resolution self-attested, pending
  independent verification next round). *401 treated as
  domain-specific revocation*: a credential-wide authentication
  failure dropped only that domain and returned the remaining
  asserted domains — including unlive-verifiable ones — as `Ok`.
  **Resolved** in the pending round-2 diff — a 401 fails the whole
  grant read closed; regression test
  `an_authentication_failure_fails_the_whole_grant_axis` (resolution
  self-attested, pending independent verification next round). *No
  per-change security review record*: **resolved by this record**
  (`review-policy.md` Record-keeping section).
- **Round-2 pi manifest-conformance review — two low findings, both
  resolved in this record with no code change.** *FIND-101,
  stub-pin overclaim*: the manifest risk note claimed a host-side
  behavior change would surface as a red stub test — corrected here
  and in the round-2 impact manifest: the stub pins the endpoint
  choice and expected shape only, and live-host verification is
  operator-side; REST documentation citations for the empty-repo
  answers were added to Accepted residues. *FIND-102, 401
  classification*: whether any `read_permissions` caller treats
  `ApiError::Refused` as a definite deny — verified all four call
  sites (`probe.rs:166,178`, `adapter.rs:1548,1575`) collapse any
  `Err` to `None` → `unknown` grants, so the 401-as-`Refused`
  classification is safe; note recorded under Verification notes.

## Accepted residues

Accepted by the implementer's self-review; the operator's sign-off is
pending for the first residue (FIND-001), which stays kept-open until
that disposition lands.

- **Mint-asserted `AccessLevel` above Read rests on the trusted
  provider channel (kept-open, operator decision pending).** The
  per-domain live read is a read-level GET: it proves the domain is
  live (at least Read) and refutes a revoked one, never the asserted
  write/admin level. The host offers installation tokens no
  side-effect-free write-level read (no REST self-introspection;
  apps are never collaborators), so the level above Read stands on
  the mint's observation — the same trusted channel the token itself
  arrived on, per the envelope contract in
  `docs/installation-config.md` and the `InstallationAssertion` doc
  in `credential.rs`. Worst case is bounded: the token's own
  host-side enforcement refuses any effect the assertion overclaimed
  — a failed effect after dispatch, not privilege escalation. Every
  alternative (capping the recorded level to the live-proven floor,
  or answering `unknown` above it) either turns write-class review
  capabilities into a definitive deny for every installation token
  or leaves the review lane unadmittable — both contradict issue
  #836's acceptance criteria. The operator's disposition is awaited:
  accept as residual risk, or gate write-class installation
  capabilities to `unknown` until a write-level read exists.
- **(accepted residue) A 403 that is credential-wide (for example a
  suspended installation) is indistinguishable from a domain-specific
  refusal by status alone**; it still drops only that domain. Full
  revocation is caught one read earlier: the scope read refuses and
  the whole axis fails closed.
- **(accepted residue) The contents proof relies on documented GitHub
  behavior that the stub tests cannot re-verify against a live host.** The endpoint
  choice rests on the REST contract as documented: `GET
  /repos/{slug}/contents` answers 404 "This repository is empty." for
  a repository with no commits
  (<https://docs.github.com/en/rest/repos/contents>), while the refs
  listing `GET /repos/{slug}/git/matching-refs/heads` answers 200 with
  `[]` there, and git refs are gated by the Contents permission
  (<https://docs.github.com/en/rest/git/refs>). The regression test
  `an_empty_repository_still_proves_the_contents_domain` pins the
  endpoint choice and the expected answer shape at the stub level: it
  detects a regression back to a tree-dependent proof, **not** a
  change in the host's own answers — verifying the live host behavior
  is an operator-side check, outside this suite (recorded in the
  round-2 manifest `unknowns`).
## Verification notes (not residues)

- **(verification note, FIND-102) A 401 classification.** `read_permissions`
  propagates a 401 as `ApiError::Refused` through `classify_err`; all
  four call sites (`probe.rs:166,178`, `adapter.rs:1548,1575`) collapse
  any `Err` to `None` → `unknown` grants, so no path records the
  credential-wide failure as a definite deny.
