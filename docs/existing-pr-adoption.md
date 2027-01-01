# Existing-PR admission (`taisan adopt`) — issue #382

This document fixes the admission contract for converging an already-open
change request without rerunning initial Issue implementation. It is the
smallest versioned command extension on the existing entry path: an accepted
`adopt` creates exactly the records an accepted `submit` creates — Work,
Specification, and a queued Execution — plus a durable change binding, and
the Work then rides the unchanged review/fix lifecycle. There is no second
state machine and no adopted-PR-specific verdict.

## Command surface

```text
taisan adopt \
  --intent <goal> \
  --issue <repo:number> --issue-revision <r> --issue-digest <d>   (repeatable triples)
  --constraint <text> --verification <argv>                      (repeatable)
  --change <id> [--change-number <n>] --source-branch <b> --target-branch <b> \
  --head <sha> --base <sha> [--invariant-set <id>]
```

The spec fields mirror `submit` verbatim, including the paired-issue rule:
each `--issue` is paired by position with the authoritative
`--issue-revision` and `--issue-digest` the resolver observed. The binding
fields name the exact change request and the observed head/base commits.
The CLI never fabricates or resolves any of them — the operator reads the
values off the repository host and passes them verbatim. An arbitrary PR
URL alone cannot authorize anything; there is no URL form of this command.

`--change` is the host's **durable change-request id**, not its display
number — for GitHub that is the pull request's node id (the `id` field of
`gh pr view <n> --json id`, shaped `PR_…`), which is the id every recorded
observation and host action binds. `--change-number` carries the display
number as presentation metadata only. A bare numeric `--change` with no
`--change-number` is refused as a usage error rather than recorded as a
binding that can never match the host's view of the change.

`--invariant-set` (#688) approves this Work under a named invariant set
instead of the installation default. The id must resolve against the
approved registry — the installation's `worker_dispatch.invariant_set`
plus every `worker_dispatch.invariant_sets` entry — or admission refuses.
The flag selects *which* approved set the spec stamps; it never weakens
what the stamped set requires, and a proof-bound set named this way keeps
its proof bindings — the adopted head verifies through the sweep like any
produced commit (#664).

## What an accepted adopt binds

All of the following commits in the single acceptance transaction:

- **Repository ownership.** The change request id, head, and base must all
  resolve to the installation's bound repository. A head that names another
  repository is a fork PR — an unsupported shape refused at admission.
- **Exact target.** Source and target branch names (exact branch names,
  distinct — no `owner:branch` cross-repository form and no `refs/pull/*`
  pseudo-refs) plus the observed head/base `CommitRevision`s — exact
  40-hex commit objects, not symbolic names or short ids — recorded on
  the Work as its change binding. The binding supersedes any receipt scan
  when the target is derived later: the Work never opens a change request,
  so none is required for the target to exist.
- **Immutable spec.** The same Specification record `submit` writes: intent,
  ordered source snapshots, constraints, verification argv — the goal the
  adopted Work reviews and fixes toward — stamped with the approved
  invariant set: the installation default, or the set `--invariant-set`
  resolved (#688).
- **Review policy and capabilities.** The adopted capability set is
  `submit`'s minus change-request create: the Work pushes refs and reads
  the one change request that exists, and an undeclared capability is
  refused at admission, never authorized later.
- **First role.** The seeded Execution's first Invocation is `review` —
  convergence enters at review, not at coding.
- **Source ownership.** One live Work per change request; declared source
  issues obey the same claim exclusion as `submit`. The acceptance commit
  also writes the durable `change_bindings` row (review-arming.md §4)
  naming the admitted Work, stamped provenance `cli_adopted` —
  re-binding a row left on a terminal Work, refusing `ineligible`
  while the row names a live one (#599).

## Provenance of externally produced commits

The adopted head was produced outside this installation: there is no Worker
handoff, report, or verification behind it. Provenance is recorded
explicitly — when a request first consumes the adopted commit, the
coordinator computes the manifest digest from its own source mirror and
records an `adopted_artifacts` row (`adopted/<work_id>/<produced>`) bound to
work, produced commit, base, and manifest. That row is the predecessor the
Review/Fix dispatch binds; it is never fabricated Worker evidence, and the
adopted head receives fresh verification and assessment like any produced
commit. Objects the source mirror cannot supply leave the request pending
as a typed fault — they never degrade to an unverified dispatch.

The same row is the adopted head's verification subject (#664): the
provenance row mints before the verification pass needs it — the
supervisor's adopted sweep mints it itself when no dispatch has consumed
the head yet — and carries the Work's durable verification-placement pin.
The sweep fetches the head and the fork-point base from the configured
source mirror into the handoff repository under the durable artifact ref,
then runs the spec-declared `verification_argv` under the shared local or
remote machinery, recording results and runs keyed on the adopted artifact
id. Custody the mirror cannot supply records the typed repair-owed marker
the runner owns — never a silent pending — and a head change mints a new
artifact id so recorded evidence never transfers across heads.

## Admission refusals

Every refusal is a typed rejection with evidence, durably recorded under
the command's idempotency key:

| Code | Condition |
| --- | --- |
| `invalid_request` | Empty intent; a non-exact branch name; `source_branch == target_branch`; a non-exact head or base object (not 40-hex); a duplicated source issue |
| `ineligible` | The change, head, or base repository is not the bound repository (the fork-PR shape); a live Work is already bound to this change — the rejection names the owning Work id; a declared source issue is already claimed |
| `stale_head` | A recorded `ChangeHead` observation for this change names a different head than the one being bound |
| `unsupported_capability` | A capability the spec requires is undeclared; `--invariant-set` names an id the approved registry does not carry |
| `capacity_exhausted` | The pending queue is at its configured limit |

Absence of an observation is not disagreement: when no `ChangeHead` fact
exists for the change, the bound head is admitted as recorded and the first
refresh writes the observation. A replay of the same envelope returns the
recorded decision byte-for-byte; the same key with a changed body is a
conflict, not a second admission.

## Convergence behavior after admission

An adopted Work consumes the normal driver unchanged. Refresh records
`ChangeHead` for the bound change and `BranchState` facts for both the
source branch (head tracking) and the target branch (base tracking). The
seeded Review dispatch binds the adopted-artifact predecessor — produced
equal to the bound head — so a stale head is a `head_stale` refusal rather
than a review of a moved target. Judged findings drive bounded Fix through
the same judgment machinery; a Fix publishes through the existing
coordinator outbox to the bound `source_branch` under the exact-head
publication guard and never mints an `open_change_request` intent. The
fix/review/invocation budgets charge at the same admission seam, and the
recorded bound pauses the Execution for an operator decision rather than
dispatching one further repair. Head movement observed at any point
invalidates prior conclusions exactly as it does for managed Work.

## Recovery after operator cancellation

An operator `cancel` is a durable Work-level terminal intent: the
automatic review-arm reconciler and coverage scan never reopen it, its
open review arms close with a recorded reason, and its late Executions
cannot infer the Work back to live (review-arming.md §4.1, lifecycle.md).
For an already-open change request the authorized recovery is a fresh
`adopt` naming the same change with its exact currently observed head and
base: the acceptance commit creates a new Work and re-binds the durable
`change_bindings` row to it, while the cancelled Work, its arms, and its
history stay retained. `submit` remains the path for new work on a new
branch; there is no in-place reopen of a cancelled Work.

## Manual intervention for an unadoptable PR

Admission is deliberately narrow; each refusal names the operator path:

- **Fork head (cross-repository pull request).** The binding cannot be
  admitted because the coordinator can only write the bound repository.
  Bring the change onto a branch inside the bound repository — push the
  fork head into the bound repository under a new branch and retarget or
  re-open the change request against it — then adopt the new exact
  binding. Alternatively keep the PR manual: taisan makes no claim on it.
- **Moved head (`stale_head`).** Re-read the current head and fork-point
  base from the repository host (`gh pr view <n> --json headRefOid`,
  `gh api .../compare` or equivalent) and re-issue `adopt` with the
  observed values. The stale rejection is the guard working: converging a
  bound head the host has already superseded would review a lie.
- **Objects absent from the source mirror.** Adoption binds SHAs the
  coordinator must be able to fetch into its managed source mirror. Run
  the configured refresh; if the mirror still cannot supply the objects
  the first dispatch stays pending — fetch them into the mirror manually
  rather than widening admission to accept unverifiable targets.
- **Already-owned change or claimed issue.** The rejection names the
  owning Work. Inspect it (`work-detail`), or cancel it and let its
  terminal release free the change and the issue claims before adopting
  again.
- **Unapproved invariant set.** The rejection lists the approved ids.
  Re-issue `adopt --invariant-set <id>` with one of them, or run `adopt`
  under an alternate `--config` whose `worker_dispatch` carries the
  intended approved set — declaring the set in configuration is the
  approval step, never the flag itself.
- **Non-exact ref forms.** `refs/pull/N/head`, `owner:branch`, and
  unqualified SHAs-as-branches are refused at admission. Name the real
  branch in the bound repository.

Nothing in these paths weakens the binding rule: the manual steps change
the repository-side shape so that an exact, bound-repository binding
becomes expressible. `adopt` itself never resolves a symbolic or
cross-repository target into an admissible one.
