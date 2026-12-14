# Example: bounded halt recovery reference profile

A standalone, compact, Docker-free reference profile for the
[halt diagnosis and bounded recovery policy](../../halt-recovery-policy.md)
(issue #391). It composes the public reference Worker and host roles
with the policy's recovery and diagnosis configuration surface.

## Evidence boundary

| What this example establishes | What it does not establish |
| --- | --- |
| The intended shape of the `[recovery.automation]` and `[diagnosis]` sections, their defaults, and the per-class opt-in spelling | That any of these keys is loadable today — this is a **target-schema example**: the names are owned by #393/#396 and are not an implemented surface |
| A recovery and diagnosis surface that needs no model spend under the shipped default (`diagnosis.enabled = false`): no resolver invocation runs, so there is no paid diagnosis and no model-generated propose-only output; mechanical dispositions and recorded escalation stay available. Enabling diagnosis is an explicit opt-in to bounded paid/model-assisted diagnosis (§8) — its invocations are what produce recorded propose-only output. Ordinary Work dispatched through the `[worker]` binding is model-backed exactly as in reference-adapters — that spend is ordinary work execution, not recovery | A live resolver run, a live halt recovery, or any host effect |
| Every automatic path's bound and the escalation surface | That the implementing units have landed — #397 owns acceptance |

## Files

- `config.toml` — the versioned profile. The `[recovery]` bounds are
  the existing owner-approved defaults; `[recovery.automation]` shows
  the per-class opt-in spelling (it widens *matched* recovery cases
  only); `[diagnosis]` shows the read-only resolver binding spelling —
  commented, so no adapter is configured — with `enabled = false` and
  every per-episode and concurrency bound populated — the operator-set `max_tokens`/`max_cost` ceilings are
  deliberately left unset while usage is unmeasured.

## How to read it

- With `diagnosis.enabled = false`, no resolver invocation runs at
  all — no paid diagnosis and no model-generated propose-only output.
  Mechanical dispositions are independent of the switch and remain
  available.
- Opting a class into `assisted-apply` lets Core apply that class's
  *matched-case*, allowlisted typed proposals after live
  revalidation — within every bound in §8 of the policy. An episode
  matching no recovery case gains no automatic authority under any
  opt-in: propose-only when diagnosis is enabled, and escalating to
  a human under the shipped `enabled = false` (policy §3).
- The all-human-gated classes (resource_auth, approval_spec) are
  intentionally absent from the example: they cannot be spelled in
  configuration. `unknown_writer_effect` (H7) has a spelling — shown
  commented — but it widens only matched assisted-capable cases; its
  unproven conditions match no case and always escalate.
- The repository `id` is the adapter-issued stable opaque id the
  contract requires — a rename updates `display` only, never the
  reservation key. #468's settled direction replaces this with the
  single `owner/name` spelling; it is unlanded, so the example spells
  the current schema.
