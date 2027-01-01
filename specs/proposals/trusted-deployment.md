# Trusted client code deployment

Status: unapproved remote service. The [operator workflow](../../crates/barca-cli/docs/server-mode.md#trusted-operator-deployments)
implements single-host activation with optional managed drain and restart using local or SSH operator access, Python source
snapshots and JSON result replay. It grants no HTTP deployment authority and
provides no sandbox. The isolated remote service below remains unimplemented. This proposes an explicit exception to
[DIRECTION.md](../../DIRECTION.md). Existing `POST /dynamic` accepts wiring for
deployed operations only. It must remain safe to enable that feature without enabling
code deployment. None of the names below describes a shipped route.

## Authority and isolation

A server administrator opts a project and environment into deployment out of band.
With the switch off there is no upload endpoint. Ordinary project tokens, including
tokens that can submit graphs or start runs, never authorize deployment. Keep the
deployment service on a separate authenticated endpoint. Require a short-lived
identity scoped to one project, environment and action. Give release automation
repository deployment authority and a small incident group temporary patch authority.
Treat both as permission to execute arbitrary code with the worker’s data access.
Require a reason, actor and incident reference for emergency writes. Keep the
authorization decision and result in an append-only audit log outside the worker.

A release identifies a reviewed repository commit and a verified build from the
configured build service. A patch identifies the incident principal and exact bundle
digest. Use the server’s configured trust roots and established artifact verification
library. Reject unknown issuers, expired grants, wrong audience, mismatched digests
and revoked identities before activation. Never accept a trust root from a bundle.

Workers run from immutable, read-only bundles under an isolated service identity.
They cannot write the deployment store, change server settings or read deployment
credentials. The server selects a prebuilt runtime image, allowed mounts, network
destinations and resource limits. Never install packages or run a submitted build
script on the control plane. Projects requiring unrestricted production access
must treat patch authors as production operators.

## Snapshot and version

The build emits a canonical manifest naming graph schema, project, environment,
node IDs, input edges, key declarations, bodies, helper modules, resources and
the digest and size of each file. Include project imports and package initializers.
Require an explicit list for dynamic imports. Exclude secrets, local state, caches
and environment files. Reject absolute paths, traversal, links, duplicate paths,
unknown fields, unlisted bytes and bundles over configured file and byte limits.
Validate the graph and operations in isolation before any switch. Record runtime
image provenance separately pending V-9.

Hash the canonical graph and file manifest as the snapshot identity. The server
assigns a monotonically increasing activation number within the project and
environment. A result version binds the node definition to the exact inputs,
including key, observation and declared environment dependencies. Record output
content independently. Reuse downstream results when input content is unchanged.
The activation number never enters an asset cache key. A pin points at the immutable
result version and its bytes, never at a mutable filename.

## One promotion protocol

1. Read current, including deployment number, snapshot digest, repository baseline,
   active patch, and override generation. Capture this before local computation.
2. Stage a bundle and optional results under immutable IDs. Each result includes its
   producing snapshot, node, key, definition, inputs, output format and digest.
   Reject missing provenance. Recompute on the server when local values are not
   independently trusted. Staging cannot update current or publish sinks.
3. Submit a promotion with an idempotency key, expected parent number and digest,
   expected override generation, candidate digest, results and reason. A patch
   replaces definitions within the current graph. The next repository deploy
   replaces the entire patched definition set, even when deploying the old commit.
4. In one database write transaction recheck authorization and the parent, verify
   referenced immutable objects and the input versions used, allocate the next
   number, insert activation and result references, preserve all pins, advance
   current and record the receipt and durable publication intents. Enforce unique
   activation numbers and idempotency keys per environment. An exact retry returns
   its original receipt. Reusing the key for another payload is a conflict.
5. Return a conflict on any stale parent or incompatible input, including the
   same number with a different digest. Report expected and observed identities.
   Fetch the current manifest and overrides, reconcile repository changes and
   rerun. Never silently rebase or just replace the parent field. With two clients
   starting at 41 only one becomes 42. The other can become 43 after recomputation.
6. Admit each run against one immutable snapshot and pin generation. Keep old
   bundles while any run or pin references them. Fence publication by activation,
   input version and sink hold. Drain old in-flight writes before a switch for
   destinations that cannot reject stale writes. Recheck the fence when retrying.
   A completed old run can remain historical but cannot become current.

A crash before commit leaves only staged objects eligible for later cleanup. A
crash after commit replays the recorded receipt and pending publication intents.
Do not claim exactly-once delivery to arbitrary external systems. Retain patch
history after replacement. A rollback deploys a prior bundle as a new activation.
A manual value pin stays in force until explicitly removed. Reject a deployment
that would silently remove or reinterpret a pinned node.

## Client and server contract

Keep the normal data API on its current listener. The deployment service resolves the
project and environment from its configured endpoint and verifies them against both
the authenticated grant and the manifest. The following paths are relative to that
endpoint. Names and wire shapes are proposals.

| Request | Authority | Result |
|---|---|---|
| `GET /current` | inspect | Number, digest, baseline, patch, override generation and manifest reference. Reading source bytes requires separate permission. |
| `POST /stages` | stage | Validate manifest, size limits and provenance. Return a short-lived stage ID and missing object digests. |
| `PUT /stages/{id}/objects/{digest}` | stage owner | Stream bytes, check length and digest, then close the immutable object. An identical retry succeeds. |
| `POST /promotions` | release or patch | Check the staged candidate and parent. Commit once or return a refusal. |
| `GET /receipts/{key}` | originating principal or auditor | Recover the original decision after a disconnect. |

For example, an operator has prepared a temporary definition replacement under an
incident grant. Digest strings below are abbreviated.

```json
{
  "key": "incident-573-attempt-1",
  "kind": "patch",
  "parent": {"number": 41, "digest": "a15c", "overrides": 8},
  "stage": "stage-81",
  "candidate": "3b02",
  "replaces": ["daily_report"],
  "results": [],
  "reason": "INC-573 correct the currency conversion"
}
```

The service computes the actual changed definitions, including every consumer of a
changed helper, and checks them against the authorized scope. The author cannot
declare a helper harmless. A successful activation returns a durable receipt with
number 42, its digest, the baseline digest, active patch ID and override generation.
When the client submits a result, its manifest must bind every input to the
snapshot the client read. An empty result list requests server computation.

Use HTTP 403 for insufficient authority, 409 for a stale parent or reused key with
a different payload, 413 for a size violation, and 422 for an invalid candidate.
A retry after a timeout uses the same key and bytes. A retry after a stale-parent
refusal begins a new attempt and uses a new key. A client that cannot read source
can check out the indicated repository commit or request server computation. Never
return repository contents, grant material or staged values in an error.

## Rollout and recovery

Start with a single metadata writer per project and environment. Store the current
pointer, activations, receipts and pending publications in that writer’s database.
Use a unique key on project, environment and number. Do not allocate by reading
the highest number into application memory. Keep the current pointer and the
last issued number in backups. After restoring an old backup, keep promotion
disabled until an independent durable issuance record establishes the high-water
mark. Never recycle a number exposed before the restore.

1. Import one reviewed baseline with deployments disabled. Verify the manifest
   against deployed files and compare cached results without publishing.
2. Require all writers to pass the same parent check. Disable legacy ledger writes
   and dynamic graph mutations in this mode until they can participate in the
   transaction. A read-only ledger can continue serving verified results. Prevent
   file watching from updating the active snapshot behind the deployment service.
3. Enable releases for one environment. Expose the activation, baseline and patch
   in run history and current status. Show which pins remain in force. Record
   replacement of a patch even when the repository now contains identical code.
4. Enable incident grants separately after exercising rollback and revocation.
   Revoking a grant stops new promotions. Removing already active code requires
   another activation. For emergency shutdown, stop admission and publication,
   drain or terminate workers, then activate a known-good baseline.

## Acceptance tests before enabling

- Deny ordinary run tokens, cross-project grants, untrusted builds and expired
  incident access, even when a client can submit dynamic graphs.
- Reject modified helpers, missing imports, unsafe paths and partial uploads.
  No rejected candidate executes or changes the current snapshot.
- Race two clients, replay a lost response, change a pin during staging, and
  interrupt the service on both sides of commit. Verify one durable receipt.
- Keep an old worker running through deployment. Verify consistent reads,
  no stale writes, independent task history and no mixing across clients.
- Deploy the same fix and then different code after a patch. Confirm removal
  of the patch, preservation of pins and reuse of unchanged content.

Open decisions include dependency identity, the operational approval process,
and the user-facing names for synchronizing and promoting a snapshot.
