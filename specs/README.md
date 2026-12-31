# Specifications

Start here for what Barca promises and what is still design. Terms are defined in the
[glossary](../GLOSSARY.md); product direction lives in [DIRECTION.md](../DIRECTION.md).
Each status below describes the code on `main` and its explicitly identified gaps.
The sequential historical-selection defect (#657) was fixed in 0.34.0 with regression controls
([partition audit](../python/tests/test_partition_audit.py)); the earlier attempt,
[PR #658](https://github.com/barca-orc/barca/pull/658), was closed unmerged on 2026-10-26 and
nothing waits on it. A specification describes its stated scope; a passing grammar
check or benchmark is not evidence for unrelated runtime behavior.

The [pre-merge audit](../docs/engineering/spec-audit.md) separates unresolved contracts,
implementation disagreements and specification defects. Its Q1–Q5 documentation defects are addressed in the
[resolution record](../docs/engineering/spec-audit.md#resolution-record). Unresolved product
choices and implementation gaps remain separately flagged; structural checks do not establish
implementation conformance.

## Organization

- `behavior/`: the approved behavioral owners, including implemented rules and explicitly labeled unimplemented intent.
- `interfaces/`: exact public boundary contracts in their native formats.
- `models/`: finite design checks and verification evidence, not another source of requirements.
- `proposals/`: unapproved alternatives only.
- [Engineering notes](../docs/engineering/README.md): plans, rationale, discussion handoff and retained investigations outside the specification tree.

## Approved product intent

[Product experience](behavior/experience.md) records the approved first-use, success, progress, logging,
failure and noninteractive-command bounds. It specifies observable outcomes while leaving
presentation and internal mechanisms open. [Project resource bounds](behavior/resources.md)
and [agent interaction](behavior/agents.md) record the ongoing requirements discussion,
including an anonymized synthetic navigation case. Their status is approved intent with partial
implementation coverage, not an assertion that all defaults have shipped.
[Operations](behavior/operations.md) records freshness requests, retry/snapshot semantics,
drain/recovery and artifact retention. Resume the discussion at the
[remaining questions](../docs/engineering/requirements-handoff.md), which separates unanswered proposals
from approved decisions.

## Behavioral contracts

| Owner | Scope | Status / evidence |
| --- | --- | --- |
| [Freshness](behavior/freshness.md) | Sensor meanings, partition membership, current selection and freshness policy | Implemented rules; the sequential historical-selection fix shipped in 0.34.0 with bounded historical-selection evidence; the concurrent-version ordering gap stays open (its "Open questions and gaps"); named invariants and real integration checks |
| [Execution](behavior/execution.md) | Runs, logical keys vs calls/processes, batches, partial failure, cancellation and recovery; which process runs a command beside a server (the project socket, #1056); aligned readers prepare from settled input keys and first windows across phases, preserving cache-pruned count/fixed/label call membership and validation; whole-result reads retain completeness barriers; native batch splits can share value buffers (#1192) | Implemented rules; shared in-flight asset steps between a server's runs implemented as experimental in 0.39.4, with one gap: cancellation survival (#654); bounded full execution remains a gap (#655) |
| [Inspection](behavior/inspection.md) | Validity, execution, availability and current counts | Implemented behavior; explicit checking and independent status tracking are approved design only |
| [Performance](behavior/performance.md) | Workload-specific resource budgets and measurement scope | Measured warm and scoped inspection budgets; supported predictions, including literal and source-only compound domains, different input domains, server ledgers, partition selections, user pins, Manual and cutoff output evidence, repeated and opaque keys, refreshes, partitioned sensors and polled sources, use decision windows and file-backed source, hash, token and membership indexes (#656); pin policy uses a shared disk snapshot and point reads; cold ordinary preparation uses bounded fragments and finished exact cost estimates go to the recorder (#655); full cold execution and whole-project inspection bounds remain targets |
| [Submitted graphs](behavior/submitted-graphs.md) | What `POST /dynamic` adds to a server's graph, which functions it may call, atomic acceptance, the revisions a run keeps | Implemented, experimental; [server tests](../python/tests/test_submitted_graphs.py) and [equivalence with decorated Python](../python/tests/test_submitted_graph_deliveries.py) |
| [Evaluations](behavior/evaluate.md) | What `barca evaluate`, `barca.evaluate` and `POST /evaluate` compute from complete supplied inputs, what they refuse, the scratch state, `[server] given`, what a server records | Implemented, experimental; [command tests](../python/tests/test_evaluate.py) and [server tests](../python/tests/test_evaluate_server.py) |
| [Python runtime](behavior/python-runtime.md) | Cached modules, process-local DuckDB state and temporary input views | Implemented; real worker connection controls |
| [Server event replay](behavior/server-event-replay.md) | Attempt-scoped cursors and bounded serialized retention | Implemented in 0.36.0: server, CLI and browser resume; cost probes are local loopback measurements, real proxy/cloud latency not established |
| [Server authentication](behavior/server-authentication.md) | Project token storage, local bootstrap, loopback Host validation and request protection; the project socket's access rule (file permission, no token) | Implemented in 0.36.0, including browser access; the socket rule with [project socket tests](../python/tests/test_project_socket.py); cloud deployment cost not established; replay has a separate owner |
| [Cache decisions](behavior/cache-decisions.md) | Reuse, provenance, early cutoff and durable run records | Implemented; selection deviation remains explicit |

Each owner links its exact conformance sources and records known limitations. Existing wire
schemas stay authoritative for field names/types/status enums; prose does not silently add
an interface. New behavior changes its owner, explanatory manual/site pages and conformance
in the same PR. A known bug is identified as a deviation, not rewritten as intended behavior.

## Interface contracts

| Interface | Owner | Status / revision | Executable conformance |
| --- | --- | --- | --- |
| HTTP routes and bodies | [OpenAPI 3.1 / JSON Schema](interfaces/server-api.openapi.yaml) | Implemented, specification 42; the same routes on the project socket (`x-project-socket`) | [Router](../crates/barca-server/tests/openapi.rs), [Token auth](../crates/barca-server/tests/auth.rs), [Python client](../python/tests/test_http_openapi_client.py) |
| Python declarations | [Allium overview](interfaces/user-api.allium), [rationale](../docs/engineering/user-api-decisions.md) | Implemented declaration concepts, specification 3; hand-written grammar checks, no Allium compiler gate | [Grammar](../crates/barca-service/tests/grammar_spec.rs), [argument owner](../crates/barca-python/src/decorator_args.rs), [bindings](../python/tests/test_static_barca_bindings.py) |
| Graph documents | [Version 1 JSON](interfaces/graph-document.md) | Experimental: parser, DAG conversion, `barca graph` and server submission | [Model tests](../crates/barca-model/src/graph_document/tests.rs), [server tests](../python/tests/test_submitted_graphs.py) |
| CLI flags, envelopes and output | [CLI contract](../crates/barca-cli/docs/contract.md), existing native help/JSON snapshots | Implemented, stable/experimental surfaces identified there | [CLI integration](../python/tests/test_cli_contract.py), [Rust snapshots](../crates/barca-cli/src/contract.rs) |
| Worker/transfer sockets | [Protocol](interfaces/worker-protocol.md) | Specification 7 / protocol 6; sensor signals/compact observations in 0.33.0, batching in 0.32.0 | [Wire](../crates/barca-proc/src/protocol.rs), [negotiation](../python/tests/test_protocol_handshake.py), [batch/crash](../python/tests/test_compact_worker_protocol.py) |
| Batched partitions | [Execution](behavior/execution.md), [RFC-0013](../site/src/content/docs/rfcs/0013-batched-partitions.md), existing wire owners | Implemented in 0.32.0; grouping/observability experimental. [RFC-0017](../site/src/content/docs/rfcs/0017-one-artifact-per-batched-call.md) (one artifact per call) is a draft, not implemented | [Real worker/server](../python/tests/test_batched_partitions.py), [grouping](../crates/barca-engine/src/batch.rs) |
| Materialization digests | [Digests](interfaces/materialization-digests.md) | Implemented producer, repair and ledger acceptance, specification 4 | [CLI](../python/tests/test_materialization_digests.py), [ledger](../python/tests/test_server_ledger.py) |
| Artifact formats and dataset sinks | [Formats](interfaces/artifact-formats.md) | Implemented, specification 8 | [Extensions](../python/tests/test_artifact_extensions.py), [CSV](../python/tests/test_csv_outputs.py), [dataset sinks](../python/tests/test_dataset_sinks.py), [sink republish](../python/tests/test_sink_republish.py) |
| `.barca/` paths and owners | [Layout](interfaces/dot-barca-layout.md) | Implemented, specification 9 | [Top-level entries](../python/tests/test_dot_barca_layout.py), [GC](../crates/barca-store/src/gc/tests.rs) |
| Upload ownership/receipts | [Receipts](interfaces/artifact-upload-receipts.md) | Implemented, specification 9; concurrent input read isolation is explicitly not guaranteed | [Controlled overlaps](../python/tests/test_upload_snapshot_receipts.py), [cancellation](../python/tests/test_remote_cancel.py), [pending uploads](../python/tests/test_fail_soft_uploads.py), [earlier pending uploads beside a run](../python/tests/test_pending_uploads_beside_runs.py), [drain/requeue](../python/tests/test_drain_keeps_computed_steps.py) |
| Metadata compatibility | [Metadata](interfaces/metadata-schema.md) | Implemented policy specification 2; database format 1, legacy 0 | [Admission](../crates/barca-db/src/db/schema/ddl.rs), [validation](../crates/barca-db/src/state_validate.rs), [compatibility](../python/tests/test_metadata_compat.py) |
| Task results and recorded output | [Task output](interfaces/task-output.md) | Implemented, specification 6 | [Task/stdout](../python/tests/test_task_logs.py), [live logs](../python/tests/test_live_logs.py) |
| Project/credential diagnostics | [Doctor](interfaces/doctor.md) | Implemented, specification 2; check data experimental | [No-execution](../python/tests/test_doctor.py), [identity](../python/tests/test_identity.py), [server](../python/tests/test_debugging_problems.py) |

Backup/restore layout and signed URLs remain owned by the [remote manual](../crates/barca-cli/docs/remote.md)
and CLI contract, with [backup tests](../python/tests/test_store_backup_restore.py),
[backend checks](../python/tests/test_state_backends.py) and [signed URL checks](../python/tests/test_signed_urls.py).
Their accepted designs are [RFC-0009](../site/src/content/docs/rfcs/0009-store-backup-and-restore.md)
and [RFC-0011](../site/src/content/docs/rfcs/0011-signed-urls.md).
[RFC-0015](../site/src/content/docs/rfcs/0015-backup-cadence.md) accepts configurable backup
cadence and separate local-backup accounting, shipped in 0.36.0. The manual and CLI contract own
the implementation. Conformance includes
[backup cadence](../python/tests/test_backup_cadence.py),
[backup accounting](../python/tests/test_backup_storage_accounting.py), the core admission
and GC tests, and the recorder's skipped-progress test. Changed-page backups (#1160, 0.52:
`<name>.pages` in the store, restored through their chain) are documented in the
[backup manual](../crates/barca-cli/docs/backup.md) and RFC-0009's implementation notes, with
the page format and its tests in [`backup/delta.rs`](../crates/barca-store/src/backup/delta.rs).
Slack configuration/behavior remains in the [telemetry manual](../crates/barca-cli/docs/telemetry.md),
with [webhook controls](../python/tests/test_telemetry_slack.py); message prose is not a stable surface.
These owners have not been relocated or copied into new schemas.

## Approved ownership design and unapproved ideas

[RFC-0016](../site/src/content/docs/rfcs/0016-server-tokens-and-stream-resume.md) records
the bootstrap, token lifecycle, browser credential and event-resume boundaries for #706 and
#187. The accepted design preserves the user-chosen opt-in Barca issuance/validation boundary
without accounts. Server issuance/validation now follows [project token authentication](behavior/server-authentication.md);
Browser token management and [attempt-scoped replay](behavior/server-event-replay.md) shipped
in 0.36.0. Client transport implements
`BARCA_SERVER_TOKEN` and URL Basic credentials, scoped redirects and error redaction, as
documented in the [server-mode manual](../crates/barca-cli/docs/server-mode.md) and checked by
[authenticated proxy tests](../python/tests/test_server_credentials.py).
Current HTTP/CLI contracts and the implemented behavioral owners are authoritative.

[Architecture map and cleanup sequence](../docs/engineering/architecture-cleanup.md) connects the inspected
implementation to approved responsibilities and ordered the structural refactors; its close-out
names what shipped where (#800, 0.39.5) and what remains, which DIRECTION.md schedules. It is an
engineering record, not another behavior owner or a runtime conformance claim.

[Current state and execution ownership](behavior/current-state-and-execution.md) records
approved behavior for ordered publication, shared work, cancellation, pending reconciliation,
checking and bounded execution. Its acceptance scenarios are obligations for implementation;
only the sharing scenario for a server's in-flight asset steps passes today (0.39.4,
experimental), as its "Acceptance and evidence" states. [The TLA+ models](models/README.md) check only a finite
abstraction of the approved ownership/order rules. Model checking is not a proof of Rust
conformance or performance.

[Health, causes and the freshness gap](behavior/health.md) is approved intent, implemented in
part. Implemented (experimental): the health words and their derivation (`health`,
`health_reason`), `signals` and `measured` on every status node, and `data_coverage`, in
`barca status --json`, `GET /nodes`, `GET /state` and `barca.nodes`, with their wire shapes in
the OpenAPI and CLI contract owners and their rules checked in
`crates/barca-analysis/src/health.rs`. Also
implemented: the server query route (#972: `POST /sql/query`, one `SELECT` over `barca.*`
tables in a helper that can read no file, result or network resource, checked in
`crates/barca-server/src/sql_query/tests.rs` and `python/tests/test_sql_query_route.py`), the tick
record (#960: the `schedule_ticks` table and its reads), from it
`last_check` on every status node and the `checked_up_to_date` reason (#964: a node the read
path cannot decide reads `ok` while the last tick's verdict stands), and the rollup (#955:
`GET /state/rollup` and `barca status --rollup`, one tree whose every level is the sum of its
children in nodes and in assets, with failure roots, checked in
`crates/barca-analysis/src/rollup.rs`; the web UI renders it and no longer sums); and the refresh path
(#961: `refresh_path` on every status node and the `refresh_schedule`, `next_tick` and
`missed_ticks` columns of `barca.nodes`, in `crates/barca-analysis/src/refresh_path.rs`); and the times
(#962: `stale_since`, `expected_fresh_at` versus `recheck_at` on every status node and in
`barca.nodes`, `unbounded` and `fresh_by` of a rollup entry, a queued run's
`estimated_start_at`, a schedule's typical queue wait and run time, in
`crates/barca-analysis/src/estimates.rs`, with the estimate's error measured on a real server in
`python/tests/test_estimates.py`); and the cause, the root and the gap (#963, #973: `cause`,
`root` of every kind and `gap_seconds` on every status node and in `barca.nodes`, the cause
and gap sums of a rollup entry, the ranked root list with the action that clears each, `as_of`
and `rollup` in `barca status --json`, and the run queue named as the cause where a
schedule's ticks wait for a run slot, in `crates/barca-analysis/src/causes.rs` and
`crates/barca-analysis/src/rollup.rs`, with the audit-shaped fixture and a real one-slot server
in `python/tests/test_causes.py`); and the tables (#965: `barca.schedules`, `barca.ticks` and
`barca.queue` in `barca sql` and the server's query route, their rows built in
`crates/barca-service/src/sql/tables.rs` from the values the JSON surfaces print, with the
manual's health queries run by `python/tests/test_docs_examples.py`). No other field, route, flag or table it names exists on `main`. The 0.44.0 series (#974)
implements it issue by issue, and each PR moves its wire shapes into the OpenAPI and CLI contract
owners. Until then the current HTTP/CLI contracts and [inspection](behavior/inspection.md) are
authoritative for the rest.

[Trusted client deployment](proposals/trusted-deployment.md) proposes a separate authority
for code-bearing releases and emergency patches.

[API ideas](proposals/api-ideas.md) are unscheduled, unapproved alternatives. Keep them separate
from both implemented contracts and accepted design.
[Computed and published](proposals/computed-and-published.md) separates a step being computed
from its output being published (store upload, sinks), with publication outside step capacity
(#951, #1006). It is implemented: the sink half and the staging budget are owned by
[artifact formats](interfaces/artifact-formats.md#computed-and-published), the store upload's
row at computed and the ledger's confirmed-only answers by
[upload receipts](interfaces/artifact-upload-receipts.md). The document keeps the original
draft and the three questions still open.
Cached-only get (#1085) is implemented under [execution](behavior/execution.md#cached-only-reads-1085),
with the approved decision and original proposal retained in PR #1086 history. [Engineering notes](../docs/engineering/README.md) retain rationale and one empirical
investigation; completed implementation plans were deleted and remain in linked PR history.
They are not current contract owners.
Evaluations (#1434) are implemented under [evaluations](behavior/evaluate.md); the original
proposal ("Request inputs") and the shapes considered are in PR #1435's history.

## Maintaining a specification

Use the native format appropriate to the subject: OpenAPI/JSON Schema for HTTP, the existing
Allium declaration overview, Markdown transition tables and named invariants for behavior,
and a small model for concurrency. Specification revisions are independent of package versions.
Do not migrate formats just to make everything look uniform.

Every behavioral owner uses these exact sections, in order:

1. Scope and status: revision, scope and implemented versus approved intent.
2. Entities and state: domain identities, state and responsibility boundaries.
3. Rules and transitions: triggers, conditions and observable effects.
4. Invariants: uniquely owned named obligations.
5. Failures and recovery: failed operations, cancellation and restart consequences.
6. Acceptance and evidence: required scenarios, actual conformance links and their limits.
7. Open questions and gaps: unresolved decisions and implementation deviations.

Use subsections for domain rules, not another document format. Keep exact wire shapes in
interface owners and refer to them. Native interface contracts retain their appropriate
schema/protocol structure. Approved intent is not a shipped guarantee; only unapproved
alternatives belong in `proposals/`. Plans and completed investigations belong outside
`specs/`, and superseded plans should be deleted rather than retained as competing guidance.
New `INV-*` definitions have one owner and may be referenced from tests and models.

Checks:

```bash
python3 scripts/check-specs.py
python3 scripts/test-check-specs.py
python3 specs/models/check.py --jar /path/to/tla2tools.jar
```

The first enforces directory roles, the behavioral section structure, local links/anchors,
owner inventory and conformance references, including engineering notes; it cannot
prove prose agrees with code. The navigation controls exercise multiline labels and missing
links in a disposable fixture. The model checker checks finite models and negative controls using the
pinned tool described in [models](models/README.md). Both run in CI. Runtime guarantees still
need the linked real implementation tests; missing acceptance coverage stays explicitly missing.
