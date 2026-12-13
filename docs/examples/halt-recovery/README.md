# Example: bounded halt recovery reference profile

A standalone, compact, Docker-free reference profile for the
[halt diagnosis and bounded recovery policy](../../halt-recovery-policy.md)
(issue #391). It composes the public reference Worker and host roles
with the policy's recovery and diagnosis configuration surface.

## Evidence boundary

| What this example establishes | What it does not establish |
| --- | --- |
| The intended shape of the `[recovery.automation]` and `[diagnosis]` sections, their defaults, and the per-class opt-in spelling | That any of these keys is loadable today — this is a **target-schema example**: the names are owned by #393/#396 and are not an implemented surface |
| A profile that needs no model spend: mechanical dispositions plus recorded propose-only output when the operator enables diagnosis | A live resolver run, a live halt recovery, or any host effect |
| Every automatic path's bound and the escalation surface | That the implementing units have landed — #397 owns acceptance |

## Files

- `config.toml` — the versioned profile. The `[recovery]` bounds are
  the existing owner-approved defaults; `[recovery.automation]` shows
  the per-class opt-in spelling (it widens *matched* recovery cases
  only); `[diagnosis]` declares the read-only resolver binding with
  `enabled = false` and every per-episode, cumulative, and concurrency
  bound populated.

## How to read it

- With `diagnosis.enabled = false`, no resolver invocation runs at
  all — no paid diagnosis and no model-generated propose-only output.
  Mechanical dispositions are independent of the switch and remain
  available.
- Opting a class into `assisted-apply` lets Core apply that class's
  *matched-case*, allowlisted typed proposals after live
  revalidation — within every bound in §8 of the policy. An episode
  matching no recovery case stays propose-only under any opt-in.
- The human-gated classes are intentionally absent from the example:
  they cannot be spelled in configuration.
- The repository `id` uses the `owner/name` slug — the single
  repository-identity spelling #468 settles on, matching both the
  selector backend grammar and the store's installation record. The
  `check`-side refusal of a numeric id is part of #468's unlanded
  change — today `check` accepts any opaque id.
