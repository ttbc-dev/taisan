# Release notes — taisan 0.4.2

Status: **DRAFT — release notes for v0.4.2; no tag exists and nothing is
published.** The candidate is pinned at
`fd12cbcedbf15945b48e7c8036692d712be6c2df` (`fd12cbce`; `origin/main`
2027-01-01, merge of PR #824). This preparation PR adds these notes and
the `0.4.1 → 0.4.2` version-metadata bump on top of the candidate; it
runs no live acceptance. Per the [release policy](release-policy.md) the
candidate is classified **Full Acceptance** — the scenario matrix and
the publication boundary are in the
[v0.4.2 tracking issue](https://github.com/ttbc-dev/taisan/issues/934).
Live acceptance, retained-store/config upgrade verification, packaging
artifact smoke and post-publication verification have **not** been
executed yet; this draft is not a release record.

## What this release is

v0.4.2 is a **Full Acceptance** patch release on the v0.4 line. It
consolidates the cumulative remediation since v0.4.1 into one verified
candidate: durable review-verdict publication and review signals with
hermes-compatible output, review-lane identity and capability readiness,
a distinct verification-outcome contract with proof-bound mechanical
items, bounded concurrent remote invocations and endpoint custody,
fair source freshness, cancellation/terminal-settlement hardening, and
durable invocation lifecycle evidence. It adds no new runtime adapter
and no new distribution surface.

The previous release was `v0.4.1`
(`eff4b9d8c15bd6d6680a5e69fea8ea60ee3ab5e6`, 2026-12-10); its
acceptance evidence is
[`docs/evidence/v0.4.1-acceptance.md`](evidence/v0.4.1-acceptance.md).
The cumulative diff is 902 commits / 174 merges over 331 files, with the
coordinator store format advancing 25 → 47.

## What changed since v0.4.1

1. **Durable review-verdict publication and review signals** — every
   terminal review verdict commits a durable `review_publications`
   obligation delivered as a PR review under the configured review App
   identity, with anchored findings posted as inline PR review comments
   and unanchored findings folded into a hermes-compatible summary body
   (#312/#845/#900/#901/#903/#904/#927; PRs #828, #847, #884, #906,
   #908, #916, #925, #929). Head-bound review lifecycle transitions
   commit durable `review_signals` obligations that maintain an upserted
   per-PR status comment and `shadow-review-head` comment (#334/#882/
   #902/#926/#928; PRs #829, #832, #907, #930, #931). Delivery is a
   bounded retried `HostAction`, never a fire-and-forget post; legacy
   reissue and actor migration paths are bounded and actor-bound.
2. **Review-lane identity, readiness and capability validation** —
   dedicated reviewer actors are proven before review effects launch;
   GitHub App installation tokens carry a mint-observed grant assertion
   cross-checked against proven identity; the review-lane capability
   floor requires `comment_write` and the GitHub adapter declares
   `comment_read`; required-capability reconciliation validates
   configured floors before dispatch, and delegate describe failure no
   longer silently degrades to a review-only declaration (#321/#835/
   #836/#837/#843/#870; PRs #768, #838, #839, #840, #844, #873).
3. **Review convergence, target mobility, cancellation and settlement** —
   a review whose bound target moved is reassessed without burning the
   review budget; operator-cancelled Works are protected by a durable
   terminal intent and are not reopened or re-armed by review
   reconciliation; stopping/writer-less executions and zero-invocation
   stops settle honestly; stop causes and stale-seal dispositions are
   typed; producer-decidable findings and mechanical stale-seal pauses
   auto-resolve (#893/#894/#910/#912/#915/#905/#860/#816/#864/#773/
   #784/#787/#830/#711; PRs #897, #896, #921, #920, #919, #922, #909,
   #861, #865, #823, #774, #786, #804, #834, #719).
4. **Verification outcome contract, proof binding and scheduling** — the
   verifier distinguishes `insufficient` and `infrastructure_error`
   exits from an invariant violation; proof-bound mechanical items are
   satisfied only by a current bound `Pass`; invariant evidence refs are
   validated against retained evidence; verification failure identities
   are preserved in evidence and fix prompts, and repeated bound
   failures stop at an equivalent-failure limit; verification slots are
   queued fairly with wait/service measurement and live-wedge recovery;
   paused/human-wait time is excluded from the runtime bound and the
   automatic-time ceiling is accounted and extended through a recorded
   operator command (#854/#855/#871/#891/#913/#914/#710/#709/#693/
   #738/#741/#743/#748; PRs #697, #723, #727, #740, #749, #750, #751,
   #752, #858, #859, #874, #899, #917, #924, #714). The
   `shadow-read-only` proof-bound rollout runbook is repository-side
   preparation only and was not applied or deployed (#855).
5. **Bounded remote execution concurrency and endpoint custody** — one
   endpoint admits bounded concurrent invocations with FIFO slot
   admission, explicit occupancy accounting, and fail-closed handling of
   ambiguous start receipts; the endpoint sweep settles dead-incarnation
   bindings with committed launch signatures and proves custody or
   fails closed; the acknowledge-never-arrives wedge is bounded in both
   directions with a collected-record retention reclaim; the remote
   artifact manifest travels as a collection member instead of in the
   produced tree; describe probes align outer/inner budgets and retry
   bounded (#696/#667/#756/#758/#788/#810/#862; PRs #792, #753, #757,
   #814, #824, #933, #790, #827, #820, #863).
6. **Source freshness, intake and bounded maintenance** — a durable fair
   source-refresh queue orders polls least-recently-serviced and lets
   terminal Works release their sources; stale mirrors refresh
   automatically on missing bound objects and report bounded diagnostics;
   the Coding workspace base resolves from the refreshed target ref;
   per-pass maintenance classes run under sub-budgets and bounded store
   queries so a backlog never starves ready dispatch; Attention records
   gain a lifecycle, parked/stalled markers are revalidated, intake pins
   are released, capacity accounting is authoritative and leak-free,
   mutating CLI commands wait out the store writer lock, and an aborted
   pass degrades instead of fatal-exiting the driver (#326/#329/#601/
   #733/#744/#789/#794/#806/#809/#848/#849/#852/#867/#869/#885; PRs
   #725, #778, #734–#737, #754, #795, #791, #825, #812, #850, #851,
   #856, #868, #876, #886, #721, #722, #746, #755).
7. **Durable invocation lifecycle evidence** — both the local supervisor
   and the remote endpoint record bounded, credential-free
   `taisan.invocation.lifecycle/1` evidence (phase, milestone history,
   exit/signal/timeout state, interruption, report/log presence,
   artifact custody) that survives abnormal termination and executor
   restart and is retained past acknowledge; coordinator reconciliation
   persists receipt snapshots as durable observations. Execution-less
   wait after a terminal settle is charged as human decision waiting
   (#888/#831/#817; PRs #890, #833, #781).
8. **Reference Worker shim, Cloud Run review lane and tooling** — the
   reference Claude shim bounds and retries describe probes, keeps
   verification failure identities in fix prompts, sanitizes review
   anchor paths and defers declared checks to supervisor verification
   under local containment; the Cloud Run review lane separates failed
   outcomes by remote failure provenance; a nightly `smoke-replay`
   workflow replays recorded GitHub HTTP through real `gh` (#580/#686/
   #706/#810/#901/#913/#788; PRs #747, #687, #707, #887, #917, #824).
9. **Documentation and review records** — new normative/design notes for
   [review publication](review-publication.md),
   [review signals](review-signals.md),
   [review target mobility](review-target-mobility.md),
   [required-capability reconciliation](required-capability-reconciliation.md),
   [`shadow-read-only` proof rollout](shadow-read-only-proof-rollout.md)
   and
   [halt diagnosis/recovery policy](halt-recovery-policy.md)
   (v0.5 design only; no runtime behavior), plus per-change security
   reviews under `docs/security/reviews/`. Dependency bumps: `sha2`
   0.11.3, `serde` 1.0.230, `serde_json` 1.0.157, `rusqlite` 0.44.0,
   and pinned GitHub Action updates (#700, #797–#802, #805, #877).

## Compatibility and upgrade

- **Store format 25 → 47 (additive at open).** Existing stores stamped
  1–46 upgrade additively when opened by the 0.4.2 binary; the newer
  format adds durable ledgers and columns (review-verdict publications,
  review head signals, finding decisions, verification baselines,
  intake pin releases, invocation lifecycle, capacity/wait accounting,
  terminal intent, inline review comments) without removing tables. A
  format-47 store is refused by older binaries, so **rollback requires a
  pre-upgrade store copy** (or an equivalent export/restore). The
  retained-store upgrade verification is required by the tracking
  issue's scenario matrix and is **not yet executed** at draft time.
- **Configuration validation is stricter, not looser.** Existing
  configuration keys load unchanged, but required-capability
  reconciliation and reviewer identity/grant proof are now validated:
  a configuration whose review-lane required floor cannot be satisfied
  refuses instead of silently passing validation, and the review lane
  requires `comment_write` (plus `comment_read` at the declared
  capability floor). Run `taisan check` and `taisan check --probe`
  after upgrading; see [installation-config.md](installation-config.md)
  and [required-capability-reconciliation.md](required-capability-reconciliation.md).
  The config-upgrade verification is **not yet executed** at draft time.
- **`adapter_version` moves to `0.4.2`.** Both `taisan-worker-claude`
  and `taisan-worker-cloud-review` report `env!("CARGO_PKG_VERSION")`
  in their durable declarations. A binding minted under 0.4.1
  classifies as a bounded `ConfigurationRepair` on the next launch — a
  re-issued request, never a silent resume; the same fence applies in
  reverse on rollback.
- **Version identity:** workspace version is `0.4.2` (`Cargo.toml` and
  `crates/workloop-cli/Cargo.toml`'s `workloop-evidence-protocol`
  requirement; `Cargo.lock` regenerated). `taisan --version` reports
  `taisan 0.4.2`.
- **Distribution is unchanged:** cargo-dist 0.34.0 configuration and
  `.github/workflows/release.yml` are unchanged — the same five packages
  (`taisan`, `taisan-tui`, `public-issue-selector`,
  `taisan-worker-claude`, `workloop-fixture-worker`) across the same
  four targets (`x86_64-apple-darwin`, `aarch64-apple-darwin`,
  `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`), with shell
  installers, Homebrew formulas, cargo-binstall metadata, checksums and
  SLSA attestations. `taisan-executor`, `taisan-verifier` and
  `taisan-worker-cloud-review` remain endpoint-deployed from source
  builds, not release artifacts. The preparation PR changes
  `Cargo.toml`/`Cargo.lock`, so the release workflow's `plan` gate runs
  `dist plan` on the PR without publishing anything.

## Verification record

| Block | Result |
| --- | --- |
| Deterministic baseline on the version-bumped preparation tree (this PR's doc+metadata commit) | `cargo fmt --all -- --check` PASS; `cargo build --workspace` PASS; `cargo test --workspace` PASS — 4,417 passed / 0 failed / 7 ignored across 162 test binaries; `cargo clippy --workspace --all-targets -- -D warnings` PASS |
| Candidate CI on `fd12cbce` | Rust **success**, CodeQL **success**, Gitleaks **success** (observed on `origin/main` at that commit) |
| `dist plan` on the preparation tree | Local `dist plan` (cargo-dist 0.34.0) PASS — announces `v0.4.2`; 5 packages × 4 targets = 20 archives, 5 shell installers, 5 Homebrew formulas, unchanged shape. The preparation PR also triggers the release workflow's `plan` job on PR CI (`plan` only — no artifacts built); the CI result is recorded on the PR |
| Retained-store upgrade (format 25 → 47) | **NOT EXECUTED** — required (scenario S2) |
| Config upgrade / `check --probe` | **NOT EXECUTED** — required (scenario S3) |
| Live acceptance (review publication, mobility/cancellation, verification/proof, remote concurrency/custody, source freshness, end-to-end Ship + Converge) | **NOT EXECUTED** — required for Full Acceptance (scenarios S4–S10); see tracking issue #934 |
| Packaging artifact build / checksum / install smoke | **NOT EXECUTED** — non-publishing candidate builds and smoke follow owner go/no-go (scenario S11) |
| Security review | Per-change review records exist for the trust-boundary changes under `docs/security/reviews/`; no repo-wide v0.4.2 audit has been run (scenario S12) |
| Post-publication verification | **NOT APPLICABLE YET** — requires tag/release, forbidden during preparation (scenario S13) |

Only the deterministic baseline and the candidate's existing CI are
recorded here. Everything else remains pending until executed and
recorded in `docs/evidence/v0.4.2-acceptance.md` (to be created before
publication).

## Known limitations

- **Open follow-ups remain tracked and out of this release's scope:**
  shared provider-quota exhaustion containment (#932), production
  `verification_baselines` row-count investigation (#895), review-lane
  residuals from #835/#839 including live integration validation (#841),
  provider-failure containment (#808), observation-failure reason loss
  (#811), the 2026-12-19 stale-credential incident (#807), safe
  deployment/restart semantics under active invocation custody (#889),
  moved-target un-dispositionable findings and unreadable-record docs
  (#866), one unresolved review thread on PR #876 (#878), and
  evidence-bound invariant verification design (#853). None is claimed
  fixed here.
- **`shadow-read-only` proof-bound rollout is not applied.** The
  configuration and runbook (#855) are repository-side preparation
  only; production binding requires explicit operator approval and
  documented sequencing behind the #854 outcome contract.
- **Pre-existing limitations from v0.4.1 that remain:** manifest-removal
  findings are structurally unsatisfiable in the reference worker shim
  (#617 — dismiss-only workaround), the recorded coverage gap that can
  re-arm past debounce (#632), and `--verification` argv whitespace
  handling (#689).
- **Worker-environment toolchain availability** can still make
  worker-internal claimed checks fail (exit 127) when the worker runtime
  environment lacks the project toolchain; supervisor independent
  verification runs in its own staged environment. `aarch64-linux-gnu`
  artifacts are built and checksummed but remain un-smoked when no
  aarch64 host is available.
- **Linux coordinator clean start** was evidenced in v0.4.1 Track B;
  the candidate changes config preflight and the CLI run loop, so it
  must be re-recorded if the upgrade impact check finds it affected.
- The [v0.4 release notes](release-notes-v0.4.md) record the baseline
  platform and scope limitations (macOS coordinator + static remote
  Linux endpoints, no Windows/musl, webhook ingress unexercised), which
  still apply unless superseded by new approved evidence.

## Consistency boundary

These notes describe candidate `fd12cbce` and the preparation tree that
adds only release documentation and the `0.4.2` version-metadata bump.
Live acceptance and packaging/upgrade evidence are pending; the release
is not authorized for publication until the tracking issue's scenario
matrix is complete, the acceptance record exists, and the owner records
explicit go/no-go for the exact candidate, tag `v0.4.2`, GitHub Release
publication, distribution-channel update and any deployment.
