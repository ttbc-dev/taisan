# Handoff manifest custody for remote Invocations

This document records the v0.4 decision for the manifest that describes a Worker's produced commit and workspace artifacts during remote collection. It defines the boundary between that transfer metadata and the existing local artifact handoff. It is a design input to the versioned remote execution contract in #374.

The custody contract it describes is not remote-only in mechanism: the `TAISAN_REMOTE_INVOCATION` marker denotes *managed* custody wherever it appears ([worker protocol](worker-protocol.md#artifact-handoff)). The remote endpoint marks every launch; since #699 the local supervisor marks every contained launch, so a local contained Worker also writes the produced commit and `out/handoff.json` described here — where the local collection simply treats them as the workspace evidence and a named non-evidence out member it already consumes. An uncontained local launch is the only launch shape outside this contract.

## Decision

The remote handoff manifest lives in the fresh out directory for one Invocation. It does not live in the workspace and does not enter the produced commit. The Worker writes it beside `report.json` under a distinct name, such as `handoff.json`.

The manifest is transfer metadata. It identifies the produced commit and describes the workspace artifacts to collect. It does not establish that collection succeeded. The coordinator validates the manifest and the transferred Git object closure in quarantine, then records the durable artifact acknowledgement using the existing handoff repository and store contract.

The out directory belongs to exactly one coordinator-issued `request_id` and `invocation_id`. The supervisor creates it before dispatch and never reuses it. The remote endpoint retains the report, manifest, and collected output until the coordinator acknowledges durable collection.

The existing out-directory contract enumerates `report.json`, `runtime.log`, `checkpoint.json`, the transient export bundle, and assessment scratch, and treats anything else there as non-evidence; the retention policy reclaims those files and the bundle as the out-directory unit. This decision adds `handoff.json` as a named out-directory member for remote Invocations — transfer metadata, still not evidence — and the out-directory whitelist and retention enumeration updates are part of the #374 contract work, not this document's claim about local behavior.

## Two manifests with separate roles

The remote handoff manifest and the canonical Git object manifest are different records.

| Record | Producer | Contents | Authority |
| --- | --- | --- | --- |
| Remote handoff manifest | Worker adapter | Invocation identity, produced commit identity, and bounded descriptors for declared workspace artifacts | Untrusted input to collection; it cannot acknowledge an artifact |
| Canonical Git object manifest | Coordinator supervisor | `{format_version, repository, base, produced commit, tree, sorted object IDs of base..produced}` — derived from the imported objects, which may transfer a wider closure than `base..produced` | Digest-bound input to the durable artifact handoff record |

The handoff manifest may identify the expected object closure, but the coordinator derives and verifies the canonical Git object manifest from the imported objects. The coordinator does not trust a Worker claim, a manifest digest, or a Git object ID without checking the transferred content.

## Artifact evidence

`required_artifacts` continues to declare expected outputs. The local handoff computes `artifact_digest(workspace, path)` from the workspace. Remote handoff uses a stricter rule: every remotely declared output must be committed in the exact produced commit — with one exception, the reserved `artifact.json` manifest slot, which rides the collection channel itself (below) so a produced commit destined for publication carries no orchestrator evidence (#788). An output that exists only in a dirty workspace, `.checkpoints`, or a runtime artifact store does not satisfy a remote declaration. Materialize and commit that output before handoff if the remote verifier must check it.

The remote handoff manifest carries bounded descriptors for declared outputs through a separate collection channel — and under a local contained launch the same descriptors sit in the out directory as named non-evidence members; nothing in the local read path depends on them. The manifest itself is not a required artifact and is not measured with `artifact_digest`. Each descriptor names a path relative to the workspace. A Worker-reported digest is an untrusted claim, not the expected digest. The coordinator derives the expected digest from the file in the verified produced commit — except the reserved `artifact.json` slot, whose descriptor binds the body of the `artifact` collection member the Worker writes as `out/artifact.json` (#788); a collection without that member falls back to the produced-commit blob so a tree produced under the earlier contract still verifies, and a produced commit that still carries any entry at the slot alongside the member — manifest-shaped bytes (the custody violation), opaque repository content, or a non-file entry — is refused `Unfulfillable`. It rejects absolute paths, parent traversal, symlinks, duplicate paths, and paths outside the declared artifact set. The versioned contract defines the exact encoding, canonicalization, and size limits.

The coordinator cross-checks the manifest's descriptor set against every `required_artifacts` entry in the request before verifying anything else: an omitted required output fails as `Missing`, so an untrusted manifest can never shrink the verified set below the request's declared outputs. The coordinator then verifies every descriptor against the transferred Git object closure and the corresponding file in the produced commit — the `artifact.json` descriptor against the collected `artifact` member instead. It computes the expected digest from that evidence, then compares any Worker-reported digest with the computed value. When the request's `required_artifacts` entry pins an `expected_digest`, the coordinator must also compare the derived digest against that declared value; a mismatch fails the artifact as `Corrupt`, exactly as the local path does. A missing output or a mismatch fails artifact verification. The Worker manifest cannot establish its own expected digest.

## Collection and acknowledgement

1. The coordinator allocates the request and Invocation identities and creates a fresh out directory.
2. The Worker writes `report.json` and the handoff manifest into that out directory. It does not write the remote handoff manifest into the workspace.
3. After the supervisor confirms process exit and stop proof, the executor transfers the bounded report, manifest, and Git object closure through the collection protocol.
4. The coordinator rejects a foreign or stale identity, malformed or oversized data, an unsafe path, a missing object, or a digest mismatch. Rejection never becomes `Present` evidence.
5. The coordinator imports valid objects into quarantine, verifies the base ancestry and exact produced commit, checks that every request `required_artifacts` entry has a manifest descriptor (an omission fails `Missing`) and that every declared output is present in that commit or — for the reserved manifest slot — in the collected `artifact` member, derives each expected output digest from that evidence (failing `Corrupt` when a request-pinned `expected_digest` disagrees), and derives the canonical Git object manifest and its digest.
6. The coordinator acknowledges collection only after the durable artifact record and verified handoff ref agree. A repeated collection with the same Invocation and content is idempotent. Different content for the same identity is a conflict.
7. The executor may delete the retained out-directory contents only after acknowledgement and when the retention policy permits cleanup.

The report, handoff manifest, and object transfer can arrive in separate bounded messages. The collection protocol binds them to the same request, Invocation, and produced commit before it acknowledges any of them. A lost response can repeat collection without creating a second artifact identity or deleting the only retained copy.

## Verifier behavior

The verifier checks declared workspace outputs against the handed-off produced commit — except the reserved `artifact.json` manifest slot, which resolves against the collected `artifact` member instead (#788). It does not wait for a workspace-root manifest. Missing declared outputs fail the artifact verification. Missing, stale, or invalid transfer metadata fails collection. These failures remain distinct and neither can make a later workspace cleanliness check depend on a manifest staged into the repository.

The workspace-root `artifact.json` is the default `required_artifacts` entry checked by the local finish/verify path (`finish_invocation`/`find_artifact`), written by the Worker shim. It is not an input to the local handoff, which consumes only the produced-commit bundle, quarantine import, canonical Git object manifest, handoff ref, and acknowledged store record as described in the [Worker protocol](worker-protocol.md#artifact-handoff). Under managed custody the shim still writes that workspace file — it is where the descriptor's bytes come from — but the produced sweep strips it from the index and its evidence rides `out/artifact.json` instead, so the slot never enters the published produced commit (#788). The sweep decides the slot's class from the entry in the pre-run HEAD tree — the tree the invocation started from, captured before the runtime ran — never the runtime-writable workspace file, the index, or post-run HEAD: a slot absent from the pre-run tree or committed there as a manifest-shaped regular-file blob is dropped, while a slot committed there as anything else — non-manifest content or a non-file entry such as a symlink — is repository content that stays; an untrusted runtime cannot launder tracked content into the debris class by overwriting the file, staged or committed.

## Contract ownership

The #374 contract defines the versioned envelope, canonical serialization, field bounds, collection framing, digest rules, error vocabulary, and replay behavior. The #375 wire types implement those definitions. The #376 transfer implements bounded staging, quarantine import, interruption recovery, and retention through acknowledgement. Those issues preserve the distinction between expected workspace outputs and remote custody metadata.
