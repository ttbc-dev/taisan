# shadow-read-only proof-bound rollout runbook (#855)

Status: **repository-side preparation only — not applied, deployed, or
restarted on any production host.** Applying the configuration, deploying
a build, or restarting a service requires explicit operator approval.
This runbook records the configuration, selector/submit wiring,
verification matrix, rollout sequence, evidence requirements, and
rollback for binding `shadow-read-only` to the deterministic verifier
(`npm run verify:shadow-read-only`, coding-worker #587/#588).

## Dependency on #854

The verifier distinguishes four exits:

| Exit | Meaning |
| --- | --- |
| `0` | `pass` — the invariant is proven |
| `1` | `fail` — a violation |
| `2` | `insufficient` — wrong revision, dirty tree, or missing target |
| `3` | `infrastructure_error` — verifier tooling/environment failure |

taisan issue #854 ("Verification outcome contract: distinguish verifier
insufficient/infrastructure failure from invariant violation") is the
separate code change that records exits 2 and 3 in distinct outcome
classes (`Insufficient` / `InfrastructureError`) instead of the legacy
`Some(nonzero) -> Fail` mapping. This PR does **not** duplicate that
classification change.

Sequencing:

1. Land #854 first and confirm its contract tests establish the distinct
   classes (`docs/mechanical-proof-decision.md`, `docs/worker-protocol.md`).
2. Only then bind `shadow-read-only` in production. If the owner decides
   to bind earlier, the limitation must be recorded in the rollout record:
   exits 2/3 are currently recorded as `Fail`, so an insufficiency/tooling
   failure would pause as an invariant violation instead of a distinct
   repair-owed class. Binding early never auto-conforms: only a bound
   `Pass` satisfies `proof.mechanical`.

Neither ordering changes the proof-bound contract: a missing, malformed,
wrong-revision, stale, or non-`Pass` result never satisfies
`proof.mechanical` and never auto-conforms.

## Configuration (rev4 proof-bound set)

Checked-in examples:

- [`docs/examples/shadow-read-only-proof/workloop.config.json`](examples/shadow-read-only-proof/workloop.config.json)
  — installation record with invariant set rev4 and the selector binding.
- [`docs/examples/shadow-read-only-proof/config.toml`](examples/shadow-read-only-proof/config.toml)
  — `[intake.selector]` profile binding with the three verification slots.
- [`docs/examples/shadow-read-only-proof/workloop.config.rev3-rollback.json`](examples/shadow-read-only-proof/workloop.config.rev3-rollback.json)
  — rollback record with the rev3 semantic item.

### 1. Worker dispatch invariant set rev4

```json
"invariant_set": {
  "id": "invariants-1",
  "revision": 4,
  "items": [
    {"id": "checks-pass", "proof": {"mechanical": ["verification_argv[0]"]}},
    {"id": "shadow-read-only", "proof": {"mechanical": ["verification_argv[2]"]}}
  ]
}
```

`checks-pass` keeps its existing `verification_argv[0]` binding;
`shadow-read-only` becomes a machine-owned proof item bound to the
dedicated verifier command slot. The rev bump changes the set digest, so
new admissions stamp rev4 while accepted rev3 Works keep their stamped
approved set and are never rewritten retroactively.

### 2. Verification slots on new Work specs

The spec carries an ordered command list; the proof index names the slot:

| Slot | Command | Bound proof |
| --- | --- | --- |
| `verification_argv[0]` | `["npm", "run", "lint"]` | `checks-pass` (existing) |
| `verification_argv[1]` | `["npm", "test"]` | none in rev4 |
| `verification_argv[2]` | `["npm", "run", "verify:shadow-read-only"]` | `shadow-read-only` |

Manual submit path (already supported — `--verification` is repeatable
and preserves declared order):

```sh
taisan submit \
  --intent "<work intent>" \
  --verification "npm run lint" \
  --verification "npm test" \
  --verification "npm run verify:shadow-read-only" \
  --idempotency-key "<key>"
```

> CLI caveat (#689): `--verification` splits on whitespace, so no single
> argv element may contain a space. All three commands above satisfy that
> constraint.

Selector paths (`[intake.selector]` profile and the installation record's
`selector` section) declare the primary command in `verification_argv`
and the remaining slots in `additional_verification_argv`, in order:

```toml
[intake.selector]
verification_argv = ["npm", "run", "lint"]
additional_verification_argv = [
  ["npm", "test"],
  ["npm", "run", "verify:shadow-read-only"],
]
verification_writable_paths = []
```

Both admission paths declare the same `verification_writable_paths`
grant — empty here, matching the installation record's `selector`
section, so `propose` and `intake` mint specs with one declaration
(#672 read-only verification; no rollout command writes an output
area).

```json
"selector": {
  "verification_argv": ["npm", "run", "lint"],
  "additional_verification_argv": [
    ["npm", "test"],
    ["npm", "run", "verify:shadow-read-only"]
  ]
}
```

The primary command remains `verification_argv` on the existing wire
contract. When `additional_verification_argv` is declared, the request
and candidate task carry it verbatim, the adapter must echo it, and it
joins proposal identity only when non-empty. An old adapter that predates
the member cannot echo it, so a binding declaring additional commands
requires an upgraded adapter (`public-issue-selector` shipped with this
change); bindings that declare none stay byte-identical to pre-change
requests, responses, proposal keys, and intake settings revisions.

## Verification plan

Required deterministic verification (repository side):

| Case | Expected | Covering tests |
| --- | --- | --- |
| rev4 example validates and stamps `shadow-read-only` proof `verification_argv[2]`; `checks-pass` stays `verification_argv[0]` | accepted | `workloop-config` example contract test |
| rev3 rollback example validates with semantic `shadow-read-only` | accepted | `workloop-config` example contract test |
| Selector additional commands land at spec slots 0,1,2 in order; proof index 2 resolves to `verify:shadow-read-only` | exact order | `workloop-selector` admission / protocol tests |
| Absent/empty additional commands keep pre-change request bytes, proposal key, settings revision, response bytes | byte-identical | `workloop-selector` protocol + `workloop-config` profile tests |
| Declared additional commands must be echoed verbatim; dropped/rewritten/added values reject the whole response | contract refusal | `workloop-selector` protocol + `workloop-fixture-selector` |
| Empty primary with nonempty additional, empty inner command, >8 commands, oversized argv | config/wire refusal | config + protocol tests |
| Proof satisfied only by bound `Pass`; missing/malformed/stale/wrong-revision/failure never auto-conforms | fail-closed | existing #602 contract suites in `workloop-core`/`workloop-exec` |
| Exit 2/3 distinct from `Fail`/`Inconclusive` | **blocked on #854** | #854 contract tests (not duplicated here) |
| Positive: normal shadow subcommands pass; GitHub write / checkout mutation / merge-gating attempts detected | coding-worker #588 verifier tests | coding-worker repo (production evidence separate) |

Operator-gated/live checks (not performed by this change):

- `taisan check --probe` after applying config on the host (note the
  command's sanctioned probe evidence write surface; see
  `docs/installation-config.md`).
- First real production Work producing a proof-bound `shadow-read-only`
  pass on its produced commit (not fixture-only).
- Negative production checks: missing/malformed/wrong-revision/stale
  proof and verifier infrastructure failure each remain distinguishable
  and never auto-conform.

## Rollout sequence (operator approval required)

1. Merge coding-worker #588 (verifier) and #587 (`INVARIANTS.md`).
2. Land taisan #854 and confirm the distinct exit 2/3 classification.
3. Land this repository-side change and deploy the upgraded
   `public-issue-selector` if selector intake will carry the additional
   verification slots.
4. **Operator approval gate.** Back up the production config
   (`workloop.config.json` and the profile `config.toml`).
5. Apply the rev4 invariant set and the selector/submit verification
   slots from the examples above. Do not rewrite existing rev3 Work specs,
   budgets, or evidence.
6. Run `taisan check --probe`; verify it still passes.
7. Submit one new Work (not an existing rev3 Work) with the three
   verification commands and watch it through produced commit →
   supervisor verification → invariant gate. Existing rev3 Works
   (for example w-174/w-175) stay on their stamped rev3 semantic item.
8. Record production evidence in the rollout/evidence record: Work id,
   produced commit, rev4 set digest, selector/submit path, verification
   results for slots 0/1/2, invariant assessment, and observed operator
   actions. Do not report fixture success as production evidence.

## Rollback

Revert `worker_dispatch.invariant_set` to the rev3 semantic item and
remove the third verification slot from new submissions:

```json
"invariant_set": {
  "id": "invariants-1",
  "revision": 3,
  "items": [
    {"id": "checks-pass", "proof": {"mechanical": ["verification_argv[0]"]}},
    "shadow-read-only"
  ]
}
```

(or copy `docs/examples/shadow-read-only-proof/workloop.config.rev3-rollback.json`).
The digest reverts to the rev3 set body; previously admitted rev4 Works
keep their stamped rev4 set and evidence, and no recorded evidence is
deleted. New admissions after the rollback use the rev3 semantic item.
