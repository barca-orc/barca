# Inspection and status meaning

## Scope and status

Specification version: 6. Status: implemented behavior and explicit limits.
Scope: what inspection says about computation validity, execution and stored bytes.
Terms: [glossary](../../GLOSSARY.md). Exact JSON keys, status enums and response bodies remain
owned by [OpenAPI](../interfaces/server-api.openapi.yaml) and the [CLI
contract](../../crates/barca-cli/docs/contract.md).
This document adds no wire fields or enum members.

## Entities and state

Inspection distinguishes historical materializations, current membership/selection, evaluated
freshness evidence, artifact availability and live queued/running work. A prediction before
required sensor polling can be unknown.

## Rules and transitions

### Separate facts

| Fact | What it establishes | What it does not establish |
| --- | --- | --- |
| A materialization succeeded | Historical execution produced a result | It is selected or fresh now |
| Cache/freshness decision | Reuse under the evaluated definitions and inputs | Every unused artifact still exists |
| Local/store availability | Whether bytes are present or fetchable under the storage policy | Their computation matches current inputs |
| Running/queued state | Work is active or waiting | A successful current result exists |
| Failed attempt | That attempt did not succeed | Earlier results and history ceased to exist |

Status can intentionally expose a stale last successful value; clients must inspect its
cache/state information. `Manual` can intentionally select a stale pin: status reports that
node `stale` and what reads it against the pin, as a run reads it
([cache decisions](cache-decisions.md), "The rules the prediction follows"). Cached freshness
proofs avoid checking unused files; required artifacts still go through recovery.
Digest mismatch, local-only and other remote availability reasons retain their existing
`unsynced` semantics. There is no implication that freshness, availability and execution
are interchangeable statuses.

### Implemented caching and its limits

The server caches inspected graphs, metadata snapshots and status results. Source and DB
stamps, dynamic-key revalidation and background status refresh determine reuse. Inspection
ETags permit HTTP revalidation; a 304 means that representation is unchanged, not that
upstream external data was polled again. JSON responses support gzip negotiation with
`Accept-Encoding: gzip`; validators are weak because compression changes representation
bytes, and `Vary: Accept-Encoding` distinguishes encodings. The UI polls the rollup and
visible table rows; changes to per-node rollup facts refresh the scope used for sorting and
filtering. Hidden tabs do not poll.

The key explorer's `empty=1` filter keeps keys with a recorded zero row count from their
latest attempt, when it succeeded, (including stale results); unknown counts do not match. It combines
with the other key filters before pagination. The Rows column distinguishes zero from unknown.

Each `GET /state` row carries `last_success_at`, `failing_since` and `consecutive_failures`, from
the node's materialization rows with partition keys folded into their base id. An attempt is a
run: a run with a failed key is one failed attempt, a run that did not fail the node ends the
streak. Each row also carries `last_run`, the node's newest run as a whole (`run_id`,
`elapsed_seconds` summed over the rows that recorded one, `keys`, batched `calls`, `failed`), absent
until a run recorded a row for it. They are read once per database state, whatever the
selection. Each `GET /runs` row carries
`first_failure` (`node_id`, `error`), read from the failed-rows index; `null` when no step failed.

`GET /state?targets=a,b` (experimental) limits status and duration queries to the targets'
upstream cone. A group id target (`group:FILE:NAME`) expands to every node in the group and its
nested groups, and `files=` adds every node of the named source files; an unknown group or file
is `404`. An empty or omitted selection means the whole graph; each selection has its
own cached status. A current WAL DB is read in place even under `--read-only`, without
migrating or checkpointing it (SQLite may create its WAL/SHM sidecars). Fallback copies and
migrations and history computations run off the request threads. A read-only server warms
status once at startup even while an external writer changes the DB, then on settled changes
while polled. Evidence: `read_cache` unit tests, the router's
`state_targets_select_only_the_requested_upstream_cone` and
`state_targets_take_groups_and_files_in_place_of_their_nodes`, and the synthetic GB-class
[`bench_status.py`](../../benchmarks/planning_pipeline/bench_status.py) measurement.

### Artifact inspection evidence

Status copy checks and shape inspection share a disposable per-environment evidence cache,
limited to 8 MiB of serialized cache JSON, 8192 evidence/barrier entries and 64 KiB per value,
plus one fixed 16-byte contention epoch. Local evidence is keyed by absolute
request path, device, inode, size, mtime, ctime, format/sample/field options where relevant,
and storage-option, credential and Python import-environment scope. Check file identity before and after computing evidence; a file
that changes during reading must not publish reusable evidence. A missing file is checked
again rather than trusted as a cached local observation. Verified selected local copies are
preferred for shape only after successful copy verification, preserving historical/selected-artifact
distinctions. A store-check failure must not promote an unverified local copy for shape.

Local digest/shape evidence requires a change timestamp at least one second behind the
observation clock. Recent/future timestamps bypass both lookup and retention, including
when all stat fields collide after delete/recreate. A later settled observation may be
retained. This assumes filesystem change timestamps distinguish writes at least one second
apart; filesystem metadata deliberately forged across that boundary is outside the cache
contract. Older disposable-cache formats are discarded.

Cloud availability and remote shape observations have a fixed five-minute lifetime. Hits
do not extend it; a backwards clock invalidates time evidence. Cloud copy observations also
include local materialization identity/digest, so a refresh or recovery cannot inherit an
older cloud size. Confirmed uploads/fetches invalidate inspected remote subjects before
acknowledgement. Bounded invalidation barriers prevent an older in-flight observation from
restoring stale evidence. A busy invalidation lock conservatively changes a remote epoch;
local evidence and ordinary unrelated remote subjects remain reusable. This is advisory availability,
not a freshness proof or a promise of current remote bytes. Required reads, transfers and
ledger acceptance bypass this cache. Strict `stat_objects` remains the ledger path.

The native status helper opts into evidence using `inspection_cache` and aligned `paths` /
`locals` arrays in its internal `_state stat` request. It returns `objects` (the existing
store objects) and `locals` (null or `{size_bytes, sha256}`). Requests without that option
retain strict stat semantics. `_inspect` accepts the same optional cache location while
preserving its shape-array output. The transfer helper receives the private optional
`--inspection-cache` argument from resolved native configuration; its request/reply frames
and the worker wire protocol remain unchanged. Uninspected bulk uploads only check the
cache-file stamp, without parsing or rewriting evidence for every new artifact.

Cache files use atomic replacement and owner-readable/writable files. Concurrent writers
merge completed evidence under a nonblocking cross-process write lock; a busy lock or an
unwritable/corrupt/oversized file may lose cache work and causes later re-observation. No
metadata-ledger write is needed. At most eight copy checks and the existing bounded remote
shape readers run at once. Cold reads remain proportional to selected artifact bytes.

The grouped UI and sidebar render from graph/group metadata before cache status is available.
Pending state is not presented as never-run or cached. Status arrival preserves row and graph
geometry; a status error does not hide the graph. Pipeline/group views ask only for their
upstream cone, while All pipelines and the sidebar's health dots ask for everything. A sidebar
dot appears only when all of its file's state is known; it and its count are of the open page's
kind, derived as that file's header in the table is. Evidence:
[`state-loading.spec.ts`](../../ui/e2e/state-loading.spec.ts).

The grouped list and graph expose one run action for the selected member, in its node panel
(the command palette offers the same action; there is no top bar). Assets and sensors use
cache-aware `get`; tasks use `run`. Read-only mode disables it. An accepted target and its containing groups show live activity
before the first SSE event; completed runs refresh status/history, and View run opens the
durable run. Ungrouped node panels use the same action. Evidence:
[`e2e-groups/groups.spec.ts`](../../ui/e2e-groups/groups.spec.ts), against a project declared in groups, including real run admission,
completion, history/logs, read-only controls, held-first-event activity and admission errors.

### Compact partition inspection

For local aligned chains with a current execution proof, status validates the shared proof
namespace, structural signatures and metadata generation before using its partition counts.
Sensor source bytes are digest-checked with a fixed-size buffer. Every selected successful
artifact is checked for local availability using SQL pages of at most 256 identities; this
is not sampling. Historical selection exceptions select their recorded run hash. The proof
is rechecked after availability validation, including same-generation selection changes.

Availability evidence retains at most 128 digests and monotonic timestamps, with a fixed
five-second lifetime that hits never extend. An unchanged observation can update history
without repeating full-key prediction or a still-valid availability scan. The server keeps
status for at most 25 seconds, so these two lifetimes preserve the previous 30-second
external-deletion observation window under polling (plus the duration of recomputation).
GC and external file deletion are checked when availability expires; required execution
reads never use this evidence. Source deletion or changed source bytes reject the proof.

Proof namespaces include the refresh-invalidation revision as well as artifact layout.
Inspection rechecks that revision after validating the proofs: a publisher from before a
refresh cannot revive evidence after refresh changes eligibility without appending a row.

A code/environment edit, membership change, failed attempt or concurrent materialization
must have matching current proof evidence or use ordinary prediction. Explicit SQL membership,
remote stores/ledgers, held/Manual/cutoff nodes, unsupported chains and absent/malformed proofs
use the existing predictor. Historical keys beyond the proven count also fall back, rather
than counting removed membership. These fallbacks can still expand full per-key state.
History summaries no longer retain one entry per uncounted partition solely to compare its
next observation; they compare the indexed preceding success. Counted-key row histories
retain their existing behavior. Cold availability work remains proportional to selected keys, with bounded native retention;
source digest checks remain proportional to source bytes. This is not a universal bound on
cold inspection or active refresh, and does not complete every obligation in #656.

Conformance: [compact inspection controls](../../python/tests/test_compact_inspection.py),
[scaling/active-run harness](../../benchmarks/partition_audit/compact_inspection.py).
The [performance contract](performance.md) separates cold, cached and post-run evidence.

### Row counts and data-health signals

A successful step's worker records how many rows its result holds when that is exact and cheap:
the length of an in-memory frame (pandas, polars DataFrame, pyarrow Table) in any format, or the
row count in a written parquet file's footer (a lazy frame, a DuckDB relation, a batched call's
key). Anything else records no count; a count is never estimated. `barca serve` derives
signals on `GET /state` rows from those counts and from when each result was written, never by
reading an artifact:

| Signal | Raised when | Cleared when |
| --- | --- | --- |
| `empty` | a key's (or the node's) latest successful result recorded 0 rows | a later success of that key writes rows |
| `rows_changed` | a key's latest counted success differs from its previous counted success by more than half of the previous count (or follows an empty one with rows) | the next success of that key is within half of the one before |
| `behind_input` | the node's cache state is `unknown` and its latest success is older (by row id) than an asset input's newest success from another run | the node succeeds again, or its state becomes decidable |

Scheduled nodes also report the slot they last had (`prev_run`) and, when the newest run their
schedule started (`runs.scheduled_at`) is older than a slot that has passed, the first such slot
(`late_since`). Neither changes cache decisions or what a run executes.

### Approved replacement, not yet a public status

The user approved an explicit **checking** state while freshness is being revalidated,
with freshness, execution and artifact availability tracked separately. That decision is
specified in [approved ownership](current-state-and-execution.md#inspection).
It is not currently a new JSON status string or field. Adding it requires updating the
OpenAPI/CLI owners, snapshots, UI and executable conformance in the implementation PR.

## Invariants

- **INV-INSPECT-01:** Inspection and execution use the same cache-decision rules for a given
  context. A prediction before a sensor is polled can be unknown and is not a guarantee of
  the result after polling.

- **INV-INSPECT-02:** Current partition listings follow membership, not all historical rows.

- **INV-INSPECT-03:** Historical success must not be relabeled as newly executed work.

- **INV-INSPECT-05:** A `barca sql` view reads the result for the current computation identity
  (INV-SELECT-01 of [freshness](freshness.md)): an unpartitioned asset or sensor at its cache
  hit, and each current key of a partitioned asset at the cache hit for the run hash the
  cache-aware prediction gives that key, on this machine and in a server's `GET /sql/views`.
  Only a key (or node) with no such result is read at its latest successful one, and stderr
  then says so once per view, with the number of keys (`fallback_keys` in the catalog). A
  current key with no successful result has no row (`absent_keys`). The JSON document has
  both counts for each such view the query names (`view_notes`). A result at the current
  run hash that a run would not take (evicted, or its file gone where the prediction looks
  for it: the nodes the query names) is no such result. Without an artifact store an evicted
  result is never read: a key whose results were all evicted has no row. A task or a
  partitioned sensor is read at its latest successful results. `POST /sql/query` reads no
  result view.

- **INV-INSPECT-06:** `barca.resolutions` in `barca sql` answers which result a run read with
  the answer of `barca history RUN_ID --keys` (`barca_analysis::resolutions`, the one
  reader): a row is a `key` line of a run the query names, with that line's values. It is
  never loaded whole: it holds the runs whose ids the query writes as strings, a query that
  names the table and no run is a usage error before any row is read, and a query that does
  not name the table reads nothing of it. A run that did not record what its cached keys
  resolved to has no row, and the JSON document says so (`resolution_notes`), as it counts
  the rows that name no result (`unknown`) or may not have been keys of the run (`exact`
  false). The table is read from the metadata database of the machine the query is typed
  on; with a server the query is refused, and `POST /sql/query` does not have the table.

- **INV-INSPECT-04:** Row counts and data-health signals come from recorded facts only: a result
  whose worker counted no rows raises no row signal, and deriving a signal reads no artifact.

## Failures and recovery

A failed attempt does not erase earlier results. Missing bytes and digest mismatches are
availability findings with their existing wire semantics. Invalidated read caches can require
rebuilding state; a cached response or HTTP 304 does not mean external sources were polled.

## Acceptance and evidence

Exercise pre-poll predictions, current membership after removal, historical success versus
current reuse, stale Manual pins, remote mismatch/availability and read-route revalidation.
Compact local-chain cold/post-run evidence is recorded by the linked harness; the combined
100 MB budget, broader domains and long-run retention remain open under #656.
The [integrated admission measurements](../../docs/engineering/inspection-admission-memory.json)
preserve the failed 200,000-key budget before and after skipping dynamic-target preflight.

Conformance: [status](../../crates/barca-analysis/src/status.rs),
[cache/execution predictions](../../python/tests/test_sensor_freshness.py),
[current SQL membership](../../python/tests/test_sql_current_partitions.py),
[SQL views by run hash](../../python/tests/test_sql_run_hash_views.py) (INV-INSPECT-05),
[the results a run read, as a table](../../python/tests/test_sql_resolutions.py) (INV-INSPECT-06),
[server ledger status](../../python/tests/test_server_ledger.py),
[read-route cache](../../crates/barca-server/src/read_cache.rs),
[inspection evidence](../../python/tests/test_inspection_cache.py), the
[real CLI payload-read regression](../../python/tests/test_store_inspection_cost.py),
[recorded row counts and signals](../../python/tests/test_row_counts.py), the
[signal rules](../../crates/barca-analysis/src/health.rs), the
[per-key row facts](../../crates/barca-db/src/db/history.rs) and
[schedule slots](../../crates/barca-decide/src/schedule.rs).

The #1044 HTTP/UI checks use a [reproducible equivalent fixture](../../ui/scripts/audit1044-fixture.py)
and [live transfer/layout harness](../../ui/scripts/audit1044-measure.mjs). The original audit
project was not preserved. A [plain 616-node uncompressed baseline](../../docs/engineering/evidence/1044/transfer-before.json)
and the [initial request-scope failure](../../docs/engineering/evidence/1044/initial-acceptance-failure.json)
are retained rather than replacing failed measurements with later results. The
[embedded-UI measurement](../../docs/engineering/evidence/1044/production-result.json) records
first-load bytes separately from each 30-second idle window, with a 500,000-byte idle limit.
The [lifecycle integration recheck](../../docs/engineering/evidence/1044/integration-result.json)
repeats those checks after the 0.47 run-contract changes.

## Open questions and gaps

Explicit checking revisions, independent status tracking and bounded cold inspection are
approved obligations in [ownership](current-state-and-execution.md). Their public fields and
implementation evidence remain outstanding; #656 tracks inspection cost.

Data-health signals (#925) cannot be acknowledged yet, and their thresholds (more than half;
any empty result) are fixed. Row counts are not sent to a server's ledger, so a result a laptop
posted has none there. A CSV written from a lazy frame or a relation, and non-frame results,
are never counted.
