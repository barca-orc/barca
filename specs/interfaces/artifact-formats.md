# Artifact formats

Status: implemented. Specification version: 9 (equal sink bytes and retention of upstream keys; version 8: packed local copies with an artifact store, #1218;
version 7: sinks are prepared in their step and published by the run, and a sink
that is not published is owed instead of failing its step, #1006 and #1158; version 6: input readers retain their annotated type through optional wrappers
and remote-only batched reads, #1103 and #814; version 5: a file sink in its artifact's format holds the
artifact's bytes, and sink time is reported beside the step's, #1005 and #1004; version 4: the
artifact file extension table pinned, #800; version 3: sinks republished by cache hits, #662;
version 2: dataset sinks and failing sinks, 0.30.0).
Scope: choosing artifact readers, CSV artifacts and sinks, dataset sinks, reading them and inspecting cached
results.
Conformance: `python/tests/test_input_type_correctness.py`, `python/tests/test_artifact_extensions.py`, `crates/barca-model/src/artifact_format.rs`
(`format_of_agrees_with_the_spec_table`), `python/tests/test_csv_outputs.py`, `python/tests/test_dataset_sinks.py`,
`python/tests/test_sink_republish.py`, `python/tests/test_sink_copies_artifact.py`,
`python/tests/test_sink_publication.py`, `crates/barca-run/src/execution/publisher.rs`,
`crates/barca-db/src/sink_publications.rs`,
`crates/barca-python/src/sink_args.rs`, `crates/barca-service/tests/grammar_spec.rs`.

Frames continue to default to Parquet. A literal `serializer="csv"` on an asset,
sensor or task selects CSV, and the coordinator preserves that selection through
execution. A sink selects CSV explicitly or by a `.csv` path extension. Artifact
references report `format: "csv"`, a `.csv` path and the serialized byte size.
Sensor content hashes and upload receipts use the actual serialized CSV bytes.

Supported writers are pandas DataFrame, Polars DataFrame/LazyFrame, Arrow Table
and DuckDB relation. CSV includes a header and excludes the pandas index. Lazy
outputs are materialized. CSV uses each library's standard quoting/escaping and
UTF-8 behavior; readers infer column types. CSV does not promise exact dtype,
index, null/empty-string or nested-column preservation. Unsupported values fail;
CSV never silently downgrades to pickle. Staged writes preserve existing bytes
on failure. A sink that cannot be prepared fails its step with a `SinkError`, and one that is
not published is owed ("Computed and published", version 7; in versions 2 to 6 every sink that
could not be written failed its step; version 1 isolated sink failures as a stderr warning while
the step succeeded).

Consuming parameter annotations choose pandas (default), Polars DataFrame or
LazyFrame, Arrow Table or DuckDB relation readers, as for Parquet. Remote CSV is
downloaded. Remote lazy CSV readers materialize the download before deleting it,
then expose the requested lazy interface; CSV does not promise ranged remote scans.

Status inspection counts CSV rows and reports columns and sampled cells as strings.
Remote inspection retains the existing whole-object size cap. SQL registers CSV
results using DuckDB's CSV inference with headers. Cache hits preserve CSV format
and downstream steps use the corresponding CSV reader.

## Input reader selection

Optional annotations (`T | None`, `None | T`, `Optional[T]`, `Union[T, None]`, including
qualified `typing` forms and quoted annotations) retain the reader of `T`, including inside
collect lists and batched dictionaries. A union with more than one non-None type does not
select a reader. `pa.Table` and `pyarrow.Table` both select Arrow Table.

Remote-only parquet inputs use in-place range reads only for DuckDB relations and Polars
LazyFrames, including batched calls. Those readers use Barca's filesystem and configured
credentials. Dataset inputs are fetched into the local artifact directory first, and the
consumer receives a Dataset over local files. Laziness on local files does not imply support
for in-place remote reads. No remote path may substitute a different annotated type.

## Artifact file extensions

An artifact file's extension names its format. Barca reads a format from an extension with this
table, in the worker (`barca._artifacts.FORMAT_OF_EXTENSION`) and in `barca sql`
(`artifact_format::format_of`), and writes each format with the extension marked *written*. Any other
extension is not an artifact format: the worker reads it as JSON, `barca sql` reports it as
`unknown`.

| Extension | Format | Written |
| --- | --- | --- |
| `.json` | json | yes |
| `.pkl` | pickle | yes |
| `.pickle` | pickle | no |
| `.parquet` | parquet | yes |
| `.csv` | csv | yes |

A dataset sink writes JSON as `.jsonl` files, which are sink files, not artifacts.

## Pack files

A worker writes one file per result. With `[cache] pack_small` on (the default from 0.59; off
by default in 0.57 and 0.58; every barca from 0.57 reads a packed result whatever the setting), Rust (`barca_store::gc::packs`, the only
writer) later copies small results into pack files and records each as a place in its pack. A recorded local
artifact path is therefore one of:

- a file: `<artifacts>/<asset>/<hh>/<run_hash><ext>`;
- a place in a pack: `<artifacts>/<asset>/packs/<id>.pack#<offset>+<length><ext>`, where
  `<offset>` and `<length>` (decimal) are the result's own bytes in the pack file and `<ext>` is
  its format's extension from the table above, so a format is read from a packed path as from a
  file's. Only `.json` and `.pkl` are packed. The string is not a file's path; every reader goes
  through `barca_model::packs` (Rust) or `barca._packs` (Python).

A pack file is the line `barca-pack 1`, then for each result a header line
`<run_hash> <format> <length> <sha256>` (single spaces, `<sha256>` of the bytes, the value its
row's `output_hash` records), a newline, the `<length>` bytes, and a newline. `<id>` is
`<unix seconds>-<12 hex digits>`. A pack is written to `.<id>.pack.tmp` beside it, synced,
renamed, and never changed afterwards: a result is removed from a pack only by writing the pack's
other results to a new one. A reader takes a place as present when the pack file is at least
`<offset> + <length>` bytes long.

A result is packed only when all of these hold: it is a successful result of one key of a
partitioned asset; its format is json or pickle; it is at most 16 KiB; its file's bytes hash to
its row's `output_hash`; its environment's configuration has no server URL without an artifact
store (`[server] url` or `BARCA_SERVER`, whether or not the command attached the ledger), and
with an artifact store it is the local copy of a result recorded in that store whose upload is
not pending ("Packed local copies with a store" below); no other
process has a run in progress, and no run of this process holds it (checked inside the
transaction that repoints the rows, which also checks that the pack is still the file that was
written and repoints nothing otherwise). The loose file is deleted only after that transaction
is durable, and only if it is still the file that was copied: it is moved aside to
`.<name>.packed-<pid>` in its directory, looked at there, and removed or put back.

Evicting a packed result marks its row. A pass that evicts for space writes the packs it took
results from again in the same pass (while no other process has a run in progress); the sizes it
reports and remembers count what left the disk, not what was marked. A copy of a packed result
written out as a file (`.barca/sql-cache/unpacked/`) is not evicted while a run is in progress
on the `.barca/`. Conformance: `crates/barca-model/src/packs.rs` (the format),
`crates/barca-store/src/gc/tests/packs.rs` (the pass) and `python/tests/test_packs.py` (every
reader, and a pass killed at each step).

### Packed local copies with a store

Version 8 (0.60). In an environment with an artifact store a result's
recorded path is its object in the store, `<store>/<asset>/<hh>/<run_hash><ext>`, and stays so:
the store holds one object per result and a pack is never a store object. What is packed is the
local copy of such a result (the file at the same relative path under the local artifact
directory), and its place is recorded in the `mirror_packs` table (`metadata-schema.md`), keyed
by the store location, as `<asset>/packs/<id>.pack#<offset>+<length><ext>` **relative to the
environment's local artifact directory**, with the SHA-256 of the packed bytes.

- A local copy is packed only when the conditions above hold for its row, the row has an
  `output_hash`, the copy's bytes hash to it, and no `pending_uploads` row names the store
  location; the last is checked again inside the transaction that records the place, which also
  records nothing when a row was recorded at the location after the rows the pass read.
- A reader uses a recorded place only when it resolves below the environment's local artifact
  directory (an absolute place, or one with a `..` segment, is never read), the pack file is at
  least `<offset> + <length>` bytes long, and the recorded SHA-256 equals the `output_hash` of
  the non-evicted row being read. Before the command first uses the entry, it reads the range
  and checks its full SHA-256 against the row's digest. Otherwise the result has no packed copy: the reader takes the copy's own
  file, and where that is missing the result is fetched from the store as that file.
- Evicting the result deletes its `mirror_packs` row with marking `evicted_at`. A pack is live
  while a row of `materializations` or a `mirror_packs` row whose result is live names a range
  of it.
- Uploads, pending uploads, receipts, the ledger, signed URLs and metadata backups name store
  locations only and are unchanged.

Conformance: `crates/barca-db/src/db/mirror_packs.rs`, `crates/barca-store/src/mirror_packs.rs`,
the `with_a_store_*` tests of `crates/barca-store/src/gc/tests/packs.rs`,
`python/tests/test_packs_store.py` (a directory store, a real `barca serve`),
`python/tests/test_packs_store_guards.py` (damage, eviction and pending-upload races), and
`python/tests/test_packs_backends.py` (MinIO, fake-gcs-server, Azurite).

## File sinks

Version 5. A file sink (a `@sink` path not ending in `/`) is written in its format: its
`serializer=`, else the format its path's extension names in the table above, else the artifact's.

- **In the artifact's format, a file sink holds the artifact's bytes.** The worker copies the bytes
  it wrote for the artifact to the sink's path; it does not encode the step's result again. A
  returned DuckDB relation or Polars LazyFrame therefore runs once, and the sink is byte-identical
  to the artifact even when encoding the result twice would not be (an aggregate's row order). This
  holds for every format (json, pickle, parquet, csv), for each key of a partitioned asset (its
  `out_<key>.<ext>` copies that key's artifact), for a key of a batched call, and through a sink
  path that is a symlink (the file it points to is written, the link stays).
- The bytes copied are this step's: the upload snapshot pinned before the reusable artifact path
  was published ([artifact-upload-receipts.md](artifact-upload-receipts.md)), else a private hard
  link to the staged file taken at the same moment and removed before the step is reported. Another
  run that replaces the artifact path with the same run hash meanwhile cannot change what the sink
  receives. An artifact the worker wrote to a remote path has neither, and its sinks are encoded.
- **In another format, a file sink encodes the result**, as before version 5: a `.csv` sink of a
  parquet artifact, a `.parquet` sink of an asset whose `serializer="pickle"`. A returned relation
  then runs again for that sink. A value that fell back to pickle cannot be a `.parquet` sink: the
  sink fails its step. A dataset sink is always written from the result (below).
- Version 7: a sink is prepared inside its step and published after the step is reported
  ("Computed and published"). A sink that cannot be prepared fails its step with a `SinkError`
  (phase `sink`). In versions 5 and 6 it was written inside its step and any failure failed it.
- Republishing a cache hit (below) copies the cached artifact's bytes to each file sink in its
  format without reading the value; the value is read only for a sink in another format or a
  dataset sink. A republished sink then holds the bytes it held when the step ran.

Sink time is reported beside the step's own time, never inside it: the step's `elapsed_seconds`
(and the worker's `wall_seconds`) are taken before its sinks are written. The worker reports
`sink_seconds` (all of the step's sinks) and `seconds` on each sink's outcome
([worker-protocol.md](worker-protocol.md)); the coordinator records `materializations.sink_seconds`
([metadata-schema.md](metadata-schema.md)) and the per-sink outcomes in `sinks_json`, and reports
`steps[].sink_seconds` in `barca get`/`barca run --json` (summed over a node's executed keys) and
`barca history RUN_ID --json`. A step's `barca.step` span covers its sinks and carries
`barca.sink_seconds`.

Version 7. A sink's `seconds` is the time to prepare it plus the time to publish it, and a
step's `sink_seconds` is its preparing plus each of its sinks' publication. Sinks are published
side by side, so the `sink_seconds` of a run's steps can add up to more than the run took. A
batched key's `write_seconds` covers preparing its sinks, not publishing them.

## Computed and published

Version 7 (#1006, #1158). A step being computed and its sinks being published are separate
facts.

- **Prepared, in the step.** When the coordinator gives its workers a sink staging directory
  (`BARCA_SINK_STAGING`, [worker-protocol.md](worker-protocol.md)), a worker reduces each sink to
  local files that only need to be moved to the sink's path, and reports them with the step's
  result: a hard link to the artifact's pinned bytes for a file sink in the artifact's format
  (a copy across filesystems), an encode into the staging for a sink in another format, a staged
  key directory for a dataset sink. Preparing uses the step's CPU and memory and stays inside
  its capacity slot. What cannot be prepared (an unsupported format, a value the format cannot
  hold, a missing partition column) fails the step, and nothing of the step is published.
- **Published, by the run.** The coordinator hands each prepared sink to one publisher process
  for the run (`python -m barca._sinks publish`) when the step is reported. The step's slot is
  free and its dependents start: no step waits for a sink's destination. Sinks of up to 8 MiB are
  published 16 at once and larger ones one at a time beside them (`_sinks.PUBLISH_CONCURRENCY`,
  `_sinks.SMALL_SINK_BYTES`). A dataset key keeps its own swap, as below; a dataset prefix is
  claimed once per publisher.
- **The run waits at its end.** Every prepared sink is published or owed before removed dataset
  keys are deleted and before the run is recorded. A dependent sees the asset, not the sink: a
  sink is at its path when its run completes, not when its dependents start.
- **A sink that is not published is owed.** A destination that refuses the sink, a publisher
  that stops, or a cancel before the sink is confirmed fails neither the step nor the run. The
  step is recorded with its result; the sink's publication is recorded with the run hash `''`
  (`sink_publications`, [metadata-schema.md](metadata-schema.md)), which matches no result, so
  the next run that reaches the step publishes the sink from the cached artifact ("Sink
  publication"). The run prints one `[barca] warning: <n> sink(s) not published ...` line and
  its JSON carries `sinks` `{owed, error, nodes}`; `barca status` reports the node `unsynced`
  with reason `sink_owed`. A run that owes a sink saves no incremental proof, so the next run
  validates its steps and reaches them.
- **Staging is bounded.** While more than the staging budget of prepared sinks waits in the
  run's staging, a step writes its sinks itself, inside its slot, and a failure then fails the
  step as in version 6. The budget is `BARCA_SINK_STAGING_MAX_SIZE`, else
  `[execution] sink_staging_max_size`, else 8 GiB; it takes the values of `[cache] max_size`,
  and `off` is no limit. A worker measures the staging at most once a second.
- **Without a staging directory** (a worker driven outside a run) a step writes its own sinks,
  as in version 6.

## Sinks off or redirected

Experimental (0.64.0, #1389). A run on this machine takes one sinks setting: `--sinks` of `get`
and `run`, else `BARCA_SINKS`, else `sinks` under `[env.<name>]` of `barca.toml`, else
`declared`. An empty `BARCA_SINKS` is unset. A `barca serve` takes the last three, read when
it starts, and reports the result as `sinks_mode` of `GET /health`; a request cannot carry
one. A `get` or `run` that goes to a server from a machine that sets a mode (the flag, the
variable, or `sinks` for the server's environment in the `barca.toml` there) is a usage error
(exit 2) unless it is the server's mode (a relative `local:` directory is under each side's
project root). A server whose settings give another mode than the one it started with starts
no run.

- **What `local:<dir>` may be.** Not a file, nor below one; not at or inside a sink the graph
  declares on this machine (inside a declared dataset it would be an entry a later prune of
  that dataset removes). Both are usage errors before any step runs.
- **Symlinks under `<dir>`.** With sinks redirected, a dataset's key directory or staging
  directory that is a symlink, or is reached through one below the dataset prefix, is refused
  before anything is created, replaced or removed through it; a prune that would descend into
  one removes nothing. With sinks as declared a link is followed, as before.
- **Owed with the result.** The mark that a declared sink is owed is written in the
  transaction that records the step's result (and again with the run's ledger), so a run
  killed after the step finished leaves it.

- **One decision.** The coordinator applies the setting to the run's graph before planning:
  with `off` no step has a sink; with `local:<dir>` every sink's path is its place under
  `<dir>`. Steps, the publisher, republishing, dataset pruning and `sink_publications` see only
  those paths. Python does not decide; it refuses a destination outside the setting
  ([worker-protocol.md](worker-protocol.md), "The run's sinks setting").
- **The mapping.** A URI `<scheme>://<authority>/<path>` is written at
  `<dir>/<scheme>/<authority>/<path>` (the scheme as written; `file://` paths under `file/`),
  an absolute local path at `<dir>/_abs/<path>` and a relative one at `<dir>/_rel/<path>`. A
  trailing `/` (a dataset sink) is kept. A segment `..` is written `%2E%2E`, `.` is `%2E`, an
  empty segment of a URI is `%2F` (a local path drops it), and `%` is `%25`, so distinct
  declared paths map to distinct paths and none leaves `<dir>`. A filesystem that folds case
  can still merge two paths that differ only in case.
  [The table](../../crates/barca-model/src/sinks_mode_cases.json) is checked in Rust and Python.
- **Run hashes do not change.** A step's signature takes the sinks as declared, so a result
  computed under any setting is a cache hit under every other.
- **Publications are per path.** A redirected sink is recorded under its redirected path, so a
  cached result is still written under `<dir>` on the first run that redirects there, and
  redirected runs never count as having published a declared path. A step computed with sinks
  off or redirected records its declared sinks as owed: the next run that writes sinks as
  declared publishes them from the cached artifact without running the step, and until then
  `barca status` under the declared setting reports the node `unsynced` with reason
  `sink_owed`. A cache hit with sinks off or redirected leaves the declared paths' records as
  they are.
- **No incremental proof.** A run with sinks off or redirected neither uses nor saves an
  incremental proof, and a server whose setting is not `declared` does not answer a request
  from its fresh-read shortcut: each such run validates its steps.
- **Recorded.** `runs.sinks_mode` ([metadata-schema.md](metadata-schema.md)); `sinks_mode`
  `{mode, dir}` in the run's JSON, `barca history` and `barca status`.

Conformance: [the sinks setting](../../python/tests/test_sinks_mode.py).

## Dataset sinks

A `@sink` path ending in `/` is a dataset prefix, written as a Hive-partitioned dataset:

- One directory level `dim=value` per partition dimension of the asset, in declared order,
  then one per `partition_by=` column of the returned table. Values are percent-encoded as
  pyarrow encodes them (`urllib.parse.quote(value, safe="")`); null or empty is
  `__HIVE_DEFAULT_PARTITION__`. Partition columns are not in the files.
- Files are `part-<i>.parquet` (zstd), `part-<i>.csv` (header, no index) or `part-<i>.jsonl`
  (JSON Lines), numbered from 0 in each directory. csv and json write one file per partition;
  `rows_per_file=` caps the rows of a parquet file. A non-table value is one JSON document,
  `part-0.jsonl`. The DuckDB, polars and pyarrow writers produce the same paths.
- `_barca_sink.json` at the prefix records `barca_sink` (1), `asset`, `dims`,
  `partition_by`, `format` and, after a prune, `keys_digest`. A prefix holding files other than
  the marker and dot-files, without a marker, or with a marker naming another asset, is refused.
- A key is staged and swapped in for its directory: an atomic directory exchange on Linux, two
  renames elsewhere, per-object replacement then deletion of the key's old objects on an object
  store. Equal encoded bytes leave readable sink files in place. Only after a complete run over a fully static key set, the
  directories of other keys are deleted (`python -m barca._sinks prune`). Upstream omissions preserve published data.
- Version 7. A key is staged by its step and swapped in by the run's publisher ("Computed and
  published"), beside other keys. A staged key directory beside a local prefix is named for the
  coordinator's process, so no other writer removes it as a dead writer's leftover.
- `partition_by=` and `rows_per_file=` must be literals and apply only to a dataset sink;
  violations are usage errors when the file is read.

## Sink publication

Version 3. The coordinator records, per step (a partition key is a step) and per declared sink
path, the publication hash combining the producer run hash and destination settings (`sink_publications`, see
[metadata-schema.md](metadata-schema.md)). It is written with the run's ledger for each sink of a
step that ran and wrote its sinks, and for each sink of a cache hit that was republished or
found current.

- A cache hit whose publication hash equals the recorded one writes nothing.
- A cache hit whose publication hash differs, or that has no record, is republished: the cached artifact
  is made local (fetched from the artifact store if needed; computed again when it is nowhere,
  which writes the sinks) and `python -m barca._sinks republish` writes each stale sink from it,
  as the worker writes a sink when the step runs: a file sink in the artifact's format is a copy
  of its bytes (version 5). For any other sink, parquet and CSV artifacts are read as the step's
  annotated return type, pandas when it has none. The step does not run and is reported
  as cached; stderr gets `[barca] sink <path>: republished ...`.
- Version 7: a sink that fails to be republished is owed, as a sink that is not published when
  its step runs is ("Computed and published"): the cache hit keeps its result, and the sink's
  record is the run hash `''`. In versions 3 to 6 it failed its step.
- Legacy records cannot prove which settings produced the destination. Check it
  again on first use. A readable destination with identical encoded bytes is
  preserved, including when the producer ran under another run hash.
- A record of a local sink path counts only on the host that wrote it; a remote URI counts from
  any host. Records are not shared through a server's ledger.
- Version 2 never wrote the sinks of a cache hit: after code A, B, A the sink held B.
