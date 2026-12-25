# Worker and transfer protocol

Specification 9; protocol version 6. Batched calls are implemented for 0.32.0.

## Framing and negotiation

Each frame is a four-byte unsigned big-endian length followed by UTF-8 JSON.
Readers reject payload lengths greater than 256 MiB before allocation. Python's
stdlib suffices; optional orjson changes encoding speed, not the wire layout.

Either side may send a frame at any time after negotiation, so a reader never loses
bytes it has taken off the socket. The coordinator's worker and transfer loops wait on
the socket and on their own outgoing messages at once; their reader keeps a partly
received frame across those waits and resumes it, instead of discarding it when an
outgoing message is handled first (#1001). An end of stream inside a frame is an error;
one at a frame boundary is a disconnect. Python helpers read with one thread and send
each frame whole under a send lock, so their frames never interleave.

Neither side of the transfer socket stops reading while it waits to write. The coordinator
queues requests and writes them as the socket takes them, reading replies meanwhile; the
transfer helper sends a reply without holding the lock its request reader takes. A side
that read only between whole writes could fill both directions of the socket and wait on
the other forever (#1001). A worker is sent a command only while it waits for one
(`execute_batch` when idle, `parallel_response` while it blocks for it, `done`), so the
worker loop writes each command whole.

The helper first sends `{"type":"hello","role":"worker","protocol_version":6}`
(or role `transfer`). The coordinator validates the role and integer version and
acknowledges `{"type":"hello","role":"coordinator","protocol_version":6}`.
A missing/mismatched version or role gets `protocol_error` with `message` and the
expected version, then connection refusal. The error says to reinstall matching
Barca packages. Connection and negotiation share the ten-second startup deadline.
Rejected helper processes are killed and reaped before the run returns. Worker cleanup
that runs off the event loop is joined at pool shutdown, including rejected starts
already removed from the pending-worker map.
Rejected, exited and cancelled helpers are reaped; no work precedes acknowledgement.

A worker's hello also carries `worker_id`, the integer from its `BARCA_WORKER_ID`
environment variable. The coordinator starts every worker a wave of work needs
before waiting on any, and workers connect in whatever order they finish starting:
the id pairs each connection with the process the coordinator started (the
peer's process id, `SO_PEERCRED`, when a hello has none). A connection that
matches no worker still starting is closed. A coordinator ignores unknown hello
fields, so the key is additive within each protocol version.
Version 5 requires helpers that preserve explicit sensor signals and report compact source
observations. Version 4 and earlier helpers are refused
before receiving work, with a reinstall message; matching barca packages are required.
The coordinator starts every worker as `python -m barca._worker --daemon`; the worker has no other mode (a v0.1 stderr batch mode, `BARCA:2:` lines, was removed in #800).

## Compact tables

A table is `{header: object, dims: [string], rows: [[value]], missing?: [[integer]]}`.
The header holds fields present and equal on every item. Each row has exactly one
cell per dimension. Dimensions are unique and cannot overlap header keys. Omitted
cells are null with their column index in that row's optional `missing` mask; an
explicit null has no missing index. Masks have one entry per row, valid unique
integer column indexes, and no booleans. Missing fields and null remain distinct.

`execute_batch` has `items: table`, optional `kwargs: table`, and a coordinator-owned
`result_journal` path. Items contain execution metadata (`node_id`, source, function,
kind, serializer, inputs, argument references, annotations and policy). Equal fields
appear once in the header. Keyword/partition dimensions appear once in the kwargs
table; constant dimensions may be hoisted. The worker reconstructs `direct_kwargs`.
No-input/argument/type/sink empties, null optional fields, `branch:false` and zero
(timeout disabled) are omitted. Missing timeout means zero, not the 300-second
coordinator default. Retry policy stays coordinator-owned; artifact directory is
already hoisted into worker environment setup. Singleton `execute` uses the same
normalized step fields without a table.

In 0.32.0 (RFC-0013), `execute_batch` may also carry `call: {id: string}`. Its items
are the keys of one function call, rather than separate invocations: partition arguments
become lists, and `aligned_inputs` names upstream inputs assembled as keyed dicts or lazy
tables. The worker reports each key separately through the existing result journal;
successful artifacts additionally carry `batch` (the call id) and `batch_keys` (the call's
key count), plus `write_seconds` (writing that key's artifact and sinks). The first key a
call writes also carries `batch_phases` (`import_seconds`, `load_seconds`,
`compute_seconds`, `split_seconds`), so a coordinator counts each call that wrote a key once.
A worker dying during a call fails every unfinished key in it. Weight and
retry admission apply once per call. Frames without `call` retain sequential execution.
Conformance: `python/tests/test_batched_partitions.py` exercises the real worker, per-key
cache identities, failures and retries, and server execution.

Two additive item fields of protocol version 3 (0.29.6) serve keyed partition sources
(`partitions_from` over a source that returns a dict). An `inputs` entry
`{"_keyed": true, "path": <artifact>, "key": <key>}` asks the worker for that key's value in
the source's JSON artifact; the worker passes it only when the function takes the parameter
(by name, or `**kwargs`), and reads each source artifact once per process.
`partition_source: true` (omitted when false) marks a step whose output a `partitions_from`
reads for keys: the worker checks the value is a list, or a dict with string or integer keys
(an integer key becomes its string) and JSON-writable values, writes it as JSON, and otherwise
fails the step with an error naming the key or the expected types.

An additive item field (#1294): `sort_by: [column, ...]` (omitted when the node
declares none, and for a `parallel()` branch). The worker applies it to a step that is not a
key of a call and ignores it on a key of a call: it sorts a table the step returned by those
columns before it writes the artifact and its file sinks;
a value that is not a table is written as returned, and a column the table lacks fails the
step. A call carries its own in `call.sort_by`. A worker that predates the field
stores the table as returned, with no error. Conformance:
`python/tests/test_sort_by_unbatched.py`.

Results are one `results` message per assigned batch (a successful prefix plus the
failure if execution stops), or one single-row frame for singleton execution:

```json
{"type":"results","node_ids":["a","b"],"statuses":["step_completed","blocked"],"elapsed_seconds":[0.01,null],"details":{"header":{},"dims":["format","path","reason","size_bytes"],"rows":[["json","/a.json",null,12],[null,null,"sensor",null]],"missing":[[2],[0,1,3]]}}
```

All parallel arrays and detail rows have equal lengths. Status is `step_completed`,
`step_error` or `blocked`. Completion metadata requires path, format and byte size;
elapsed time comes from its parallel array. Error metadata requires error type,
message and traceback, with elapsed time in the array. Optional error metadata is
`phase`, where the step failed: `load_inputs`, `user_code` (importing the module, calling
the function, checking what it returned), `split_output`, `write_output` or `sink`. For
`user_code` the traceback holds the user's frames only (barca's and importlib's removed);
for the others it holds every frame. An absent or unknown `phase` is read as unknown.
Blocked metadata requires reason. Optional metadata retains timing, digest, sinks, frame
reader and the private upload snapshot reference.

Two accepted inputs have no sender in this package: the `blocked` status and a `heartbeat`
message. The coordinator decodes both (`protocol.rs`), fails the lease of a `blocked` item
with `blocked: <reason>` and ignores a `heartbeat` (`io_loop.rs`), but the worker never
decides that a step is blocked (the coordinator does, before it leases the step) and never
needs to say it is alive (its socket says so). `_runtime` has no emitter for either; they
stay in the decoder so the status set and the wire tests (`wire.rs`) that cover it remain
total. Unknown statuses, invalid identity/time types, malformed
tables, missing required metadata and inline `json` artifact data are rejected.
Legacy per-item result message variants are not accepted after v3 negotiation.

## Completion ownership while batching

The coordinator creates one private temporary result journal per multi-item batch
under `.barca/staging/<coordinator-pid>/`. The worker appends UTF-8 JSON lines, each a
fixed four-cell metadata row `[node_id,status,elapsed,details]`, before beginning the
next item. The append is unbuffered; the OS retains complete rows if only the worker
process crashes. These transient receipts do not require machine-crash durability.

While a batch is running, a background sender samples new completions every 10 ms and
coalesces `{"type":"result_checkpoint","completed":N}` notifications. Only that first
N-row prefix is published when the notification is read; future journal rows must wait.
The notification follows the prefix's stdout/log frames in the socket. This prevents a
completion from overtaking its own queued stdout. Older notifications without a count
are harmless no-ops; final frames and EOF still recover their receipts.

The coordinator also drains the final frame's result count, and drains all available
receipts before `submit` (the worker blocks for its reply) or EOF (after complete socket
frames). An incomplete final journal line is ignored. Earlier completions close their
own leases before only the in-flight item consumes retry budget; unstarted items return
to the queue unchanged. Progress and uploads continue during a long later step. Sampling
is not a hard real-time deadline. The counted-prefix addition is optional and retains
protocol version 3.

The final compact result frame is deduplicated against journal receipts; conflicting
or out-of-order/unleased receipts fail the connection. A worker becomes assignable
again only after the final frame, even when every lease was closed from the journal.
This prevents a following batch from replacing an earlier journal prematurely. The
journal is removed when its I/O task ends the batch, disconnects or is aborted. It
contains metadata and file references, never artifact values. Dead coordinator PID
staging cleanup remains the crash backstop. Workers never access the metadata DB.

## Result row counts

A successful completion's artifact metadata optionally carries `rows` (a non-negative integer):
the rows of a tabular result, the length of an in-memory pandas or polars DataFrame or pyarrow
Table, or the row count in the footer of the parquet file written (a lazy frame, a DuckDB
relation, a key of a batched call). Missing means not counted, never zero; a `parallel()`
branch's file carries none. The coordinator records it as `materializations.rows`
([metadata](metadata-schema.md)). This additive optional field is introduced within version 5.
Conformance: [row counts](../../python/tests/test_row_counts.py).

## Step timing metadata

Completion artifact metadata and error details optionally include `import_seconds`
when loading the module took longer than one second. Missing means no slow import was
reported; module reuse adds none. It is included in the existing elapsed duration,
not added on top. Compact tables and checkpoint receipts preserve the field. This
additive optional metadata was introduced within version 3 and remains in version 4. Timeouts identify the step id.
[Timing conformance](../../python/tests/test_run_step_timing.py) exercises retries,
slow imports, timeout identity and worker disconnects; protocol tests cover optional
error metadata.

## Sink time

A successful completion's artifact metadata optionally carries `sink_seconds` (a non-negative
number): the seconds the worker spent writing the step's `@sink`s, all of them, after it stamped
`finished_at`, `wall_seconds` and `elapsed_seconds` and before it reported the result. It is not
part of either duration. Each entry of `sinks` optionally carries `seconds`, that sink's own time.
Missing means the step declared no sinks (or an older worker). The coordinator records it as
`materializations.sink_seconds` ([metadata](metadata-schema.md)), extends the step's `barca.step`
span over it, and reports it on the step in run JSON and history. A file sink in the artifact's
format is a copy of the artifact's bytes ([artifact formats](artifact-formats.md)), so its time is
a file copy or upload, not an encode. Both fields are additive optional metadata within version 5.
Conformance: [sink copies and sink time](../../python/tests/test_sink_copies_artifact.py) and the
`SinkOutcome` round trip in [protocol tests](../../crates/barca-proc/src/protocol/tests.rs).

## Prepared sinks

Specification 8 (#1006). The coordinator starts each worker with `BARCA_SINK_STAGING`, the
run's sink staging directory (`.barca/staging/<coordinator pid>/sinks-<run id>`). A worker that
has it prepares its sinks instead of writing them ([artifact formats](artifact-formats.md),
"Computed and published"), and each entry of `sinks` then has `status: "prepared"`, `sink` (the
path as declared), `path`, `size_bytes`, `seconds` (the preparing) and `publish`: `kind`
(`file` or `dataset`), `staged` (the local file or directory) and, for a dataset, `prefix`,
`rel`, `layout` and `asset`. Without the variable, and while the staging holds more than its
budget (`BARCA_SINK_STAGING_BUDGET`, bytes, set by the coordinator; unset is no limit), a
worker writes its sinks itself and reports `status: "ok"`, as before. The fields are
additive optional metadata within protocol version 6; the worker and the coordinator ship
together.

The publisher (`python -m barca._sinks publish`) reads one JSON object per line on stdin (a
`publish` object with `id`, `node_id`, `sink`, `path` and `size_bytes` beside it) and writes one
answer per sink on stdout as each is done: `id`, `node_id`, `sink`, `path`, `status` (`ok` or
`failed`), `seconds` and, when failed, `error`. It removes the staged files either way. End of
input means no more sinks: it finishes what it has and exits. A sink with no answer when the
publisher is gone is owed.
Conformance: [sink publication](../../python/tests/test_sink_publication.py) and
[the publisher client](../../crates/barca-run/src/execution/publisher.rs).

## The run's sinks setting

Experimental (0.64.0, #1389). A run whose sinks are off or redirected
([artifact formats](artifact-formats.md), "Sinks off or redirected") changes its steps before
they reach a worker: a step's `sinks` are the ones the run writes (none with sinks off, the
redirected paths otherwise), and a redirected sink carries `declared`, the path the code
declares. A sink entry of a result for such a sink carries `redirected_from`, that declared
path, and `sink` and `path` are the redirected one. Both fields are additive optional metadata
within protocol version 6.

The coordinator sets `BARCA_SINKS` for its workers, its sink publisher, its republishing and
its dataset pruning to the resolved setting (`off` or `local:<absolute dir>`) and removes it
when sinks are written as declared. A Python process that writes a sink checks every
destination against it and raises before opening one outside it: any destination with `off`,
one not under the directory with `local:` (after symbolic links are resolved), any destination
with a value it cannot read. `barca.sink_path(declared)` answers from the same variable.
Conformance: [the sinks setting](../../python/tests/test_sinks_mode.py) and
[the mapping](../../crates/barca-model/src/sinks_mode.rs).

## A worker after a failed step

Error details optionally include `worker_continues: true`: the step raised an exception that
unwound cleanly, and the worker goes on with the rest of its batch and then takes more work
(#523). The coordinator closes the failed lease and keeps the worker; a retry may run in the
same process. Without it (an older worker, or one that may not be sound: an exception
while its module was imported or its function was looked up, `SystemExit`,
`KeyboardInterrupt`, `MemoryError`, a step still running past `timeout_seconds`, or an
unfinished `parallel()` exchange), the worker stops executing its batch, and the coordinator
stops it, returns its unstarted leases to the queue front and starts a fresh worker when ready
work needs one. A worker that dies is reported as before, with its exit status. The field is
additive optional metadata introduced within version 3 and retained in version 4.
[Conformance](../../python/tests/test_worker_survives_exceptions.py) counts worker starts and
dispatched steps from the coordinator's `BARCA_TRACE_TIMING` summary.

Error details optionally include `retry_fresh: true`: the failure was the worker's, not the
step's (#1083). A worker sends it, without `worker_continues`, when its process's duckdb
database is invalidated: the exception, or one it was raised from or while handling, is
duckdb's `FatalException`, or it is another duckdb error and `SELECT 1` on a cursor of the
shared connection then raises one. The coordinator stops the worker as above and allows the
step one attempt beyond its `retries`, once for the step: the second attempt runs in a fresh
worker, and a second `retry_fresh` for the same step grants nothing. The keys of a batched
call that were not yet reported are each reported with it. The field is additive optional
metadata introduced within version 5.
[Conformance](../../python/tests/test_duckdb_invalidated.py) raises `FatalException` from a
step; it does not invalidate a real database.

## Other messages and artifact data

Coordinator → worker: `execute`, `execute_batch`, `parallel_response`, `cancel`, `done`.
Worker → coordinator: `results`, `result_checkpoint`, `log`, `submit`,
`repeated_warnings`. Coordinator → transfer: `put`, `get`, `probe`, `stat`, `first`, `shutdown`.
Transfer → coordinator: `done`, `error`, correlated by request id. `stat` (`{type, id,
remote}`, added for RFC-0009's `barca get` repair) asks whether an object is in the store and
moves no bytes: `done` carries its `size_bytes` and, for a store that is a plain directory, its
`sha256`; a missing object is an `error` with `missing: true`. It is additive: the protocol
version is unchanged, and a coordinator sends it only to a helper from the same build.
`put` takes an optional `earlier: true` (#1323): the upload of a result an earlier run left
pending. The helper keeps large ones in a queue of their own, so they are never ahead of the
run's transfers ([artifact-upload-receipts.md](artifact-upload-receipts.md), "Earlier pending
uploads"); the reply is the same. Additive in the same way; absent, the upload is the run's own.
`first` (`{type, remotes}`, #1364) names puts by their store locations (`remote`), the
run's own and `earlier` ones: the helper serves each one that no thread has started next,
ahead of the puts queued before it, and passes the request on to its other processes for the
puts they have. One that has started, has its reply or is not known is left as it is, so a
location named again changes nothing. It has no reply of its own; each put still gets
exactly one. Additive in the same way. (The frame first merged for #1364, `{type, ids}`
with the request ids of `earlier` puts, was in no release.)

`log` is `{type, node_id, line, stream?, t?}`, one frame per entry, sent when complete
(or flushed at the end of the step). Stdout entries are physical lines; stderr entries
contain the complete lines of one write, with embedded newlines. `stream` is `stdout` or `stderr` (absent:
`stdout`): the worker records Python's `sys.stdout` and `sys.stderr` while a step runs, and
writes stderr through to its own stderr as well. `t` is when the line was written, seconds
since the epoch as a float (absent: the coordinator stamps it on arrival). Both are additive
fields of protocol version 3. Entries are sent immediately, so a complete line written just
before a worker dies still arrives. Grouped stderr changes string content, not the wire
shape or negotiated protocol version.

A successful parallel response requires `artifact: {path,format,frame_type?}`. Every
branch return value, including small JSON, is written to its run/group-owned file.
Legacy inline result/value/text paths are removed. Readers use the returned frame
reader and files stay live through the calling step's lifetime. Argument/partition
selectors remain execution metadata; materialized outputs and DAG inputs travel by
file reference. Transfer replies preserve digest, size, fetch/mismatch and failure
attempt/missing fields; the transfer protocol never carries file bytes.

## Value helper requests

`python -m barca._value` is a one-shot helper, not a socket peer: one JSON document on
stdin, one JSON array on stdout, one answer per item in request order; a fatal error is
a non-zero exit whose last stderr line is the message. A read request (`barca get -o
value`) is `{"artifacts": [{"path", "format"}]}`, answered with `{"value"}` or
`{"error"}`. A sign request (`barca get -o url`, RFC-0011) is
`{"op": "sign", "version": 1, "objects": [{"uri", "expires", "filename"}]}`, with
`expires` in whole seconds (1 to 604800) and `filename` the download name; each answer is
`{"url", "expires_at"}` (RFC 3339 UTC, `Z`) with an optional `note`, or
`{"error", "kind"}` with `kind` one of `usage`, `missing`, `credentials`, `store`. The
helper refuses any other sign `version` before signing anything. A signed URL appears
only in a successful answer on stdout; errors and notes never contain one. A check request
(`barca pin --from-file`, `POST /assets/{name}/pin/upload`) is
`{"op": "check", "artifacts": [{"path", "format"}]}`: each artifact is loaded with the reader
runs use, and answered with `{"ok": true, "type"}` (the loaded value's Python type name) or
`{"error"}`.
Conformance: [signed URL tests](../../python/tests/test_signed_urls.py), the
[upload tests](../../python/tests/test_pin_upload.py) and the answer
parser tests in [values.rs](../../crates/barca-service/src/values.rs).

## Version policy and conformance

Protocol, package, plan and DB versions are independent. Additive optional fields
may retain a version when both readers have documented defaults. Changed meanings,
framing, required fields or incompatible variants require a version bump. Older
packages are rejected before work; no legacy inline negotiation fallback exists.

[wire.rs](../../crates/barca-engine/src/wire.rs) tests an actual Rust → Python stdlib → Rust
round trip of 10,000 execution rows and mixed completion/error/blocked rows, including
null/missing values and private upload references. Malformed shapes and inline data
are negative controls. [result_journal.rs](../../crates/barca-engine/src/result_journal.rs)
checks partial writes, duplicates, invalid receipts and deletion. The worker I/O conformance
test queues valid stdout/checkpoint/results traffic ahead of the reader and rejects
publication of receipts before their own stdout frames.
[compact runtime tests](../../python/tests/test_compact_worker_protocol.py) observe real
multi-item result frames and prove crash/exception retry accounting without replaying
earlier side effects. [parallel tests](../../python/tests/test_parallel_results.py) cover
nested handoff and file-only values; [handshake tests](../../python/tests/test_protocol_handshake.py)
cover wrong versions, cancellation and reaping. The worker-pool shutdown test in
[io_loop.rs](../../crates/barca-engine/src/io_loop.rs) holds a kill/wait job behind a gate
and requires shutdown to wait for it. Runtime framing tests cover size limits. Frame
continuity is tested at three levels: a read abandoned at every byte of a frame resumes
([protocol tests](../../crates/barca-proc/src/protocol/tests.rs)), and the worker and
transfer loops are sent a message while each incoming frame is split inside its header and
its payload, and lose none ([io_loop tests](../../crates/barca-engine/src/io_loop/tests.rs),
[transfer tests](../../crates/barca-store/src/transfer/tests.rs)). The transfer tests also
write a request and read a reply each larger than the socket's buffers against a helper that
reads nothing while it writes, and the [helper tests](../../python/tests/test_transfer.py)
require requests to be accepted while a reply's send is blocked.

Plan documents independently carry `plan_version:1` on CLI and HTTP output. Consumers
should reject unsupported versions; absence identifies an older unversioned document.
The CLI contract and OpenAPI Plan schema own that shape. DB compatibility remains in
[metadata-schema.md](metadata-schema.md); this change does not bump its format.

## Sensor observations and source discovery

A sensor item may carry `previous_sensor` with the prior local artifact path, format,
size and content digest. This is producer-owned data, not access to the metadata DB.
An unchanged observation can reuse it without rewriting the artifact. Results carry
`sensor_changed` independently of `content_hash`: the coordinator records a freshness
revision while the content digest continues to describe actual bytes.
`sensor_explicit_value: true` is an optional diagnostic hint for `(True, non-None)` returns;
the host warns once per node per process, without changing freshness. Older hosts ignore it.

An unpartitioned source of `partitions_from` reports `source_observation`: count,
`keyed`, membership digest, and, when verified previous bytes are available, the previous
content digest, changed key/value pairs, changed keys in producer order, and removed keys.
The worker checks the previous bytes against their recorded digest before comparing.
Rust hashes affected values using the existing canonical JSON contract. A delta is usable
only against the validated previous source digest; otherwise ordinary cache validation
applies. Full snapshots stay in worker memory and artifacts; proofs persist only compact
counts and digests. Missing or malformed observations never establish freshness.

Producer source deltas are optional evidence capped at 256 KiB of conservative JSON size.
Oversized changed values or removed-key lists send only the compact summary; the engine
then uses normal artifact validation. Artifact payload size never expands the protocol frame.

Task execution may complete with `step_skipped` (`node_id`, `reason`, `elapsed` seconds).
It completes one leased step without retry, result serialization or artifact publication.
Batched calls emit it for each unfinished key when task code raises `Skip`. The result
journal persists and replays this terminal message just like step results and errors.
### Cached value reading

The one-shot `_value` helper also accepts `{"op":"cached_value","artifacts":[{"path","format"}]}`.
It returns the ordinary value entries, except executable pickle reconstruction is refused
before deserialization with `{"error": "...", "kind": "cached_value_unsupported"}`. Plain-data
pickles need no class resolution, reducer calls, persistent IDs or construction hooks. This
operation never imports project source. Ordinary value/check requests retain their reader.
Conformance: `python/tests/test_cached_only.py`.
