# Packing small results

Status: built for local results (#1218, 0.57). Non-normative: the contracts are
`specs/interfaces/artifact-formats.md` ("Pack files"), `specs/interfaces/dot-barca-layout.md`
and `barca docs disk` ("Small results are packed"). This document keeps the reasons, the
decisions taken where the plan left a question open or did not survive the code, the
measurements and what is not done.

## Problem

A partitioned asset writes one artifact file per key. At 100k+ keys the cost is the file count,
not the bytes: 200,000 results of ~20 bytes are 200,000 files taking a filesystem block each,
and deleting them is 200,000 unlinks. The per-asset layout (#1207) took the directory count
from 200,001 to 515; it cannot do better than one file per result.

## Decision: loose first, packed by gc (the git model)

Workers keep writing one file per result, exactly as before ("loose" results). `barca gc` packs
small loose results into pack files and repoints their rows, and rewrites packs whose results
have mostly been evicted. This was chosen over packing at write time (one pack per worker, per
run or rolling per asset) because:

- it handles incremental partitions (a few keys per run) as well as backfills: new keys arrive
  loose and a later pass rolls them up, so the loose count stays bounded either way;
- one writer: gc in Rust owns packs and the rows that point into them. Workers, the wire
  protocol and the transfer helper do not change, and no lock spans runs;
- results that existed before are packed by the same pass, with no migration;
- a pack never changes after it is written, which is what a store wants (later).

Git does the same with loose objects, `git gc` and repacking; Delta/Iceberg compaction and LSM
stores are the same shape.

## What was built

| Part | Where |
| --- | --- |
| The pack format, a recorded place `<pack>#<offset>+<length><ext>`, every Rust read | `crates/barca-model/src/packs.rs` |
| Every Python read | `python/barca/_packs.py` |
| The rows: an asset's loose results, the repoint, a pack's rows, the count since an id | `crates/barca-db/src/db/packs.rs` |
| The pass: pack, reclaim (delete, rewrite), the counts | `crates/barca-store/src/gc/packs.rs` |
| Where it runs: `barca gc` (`gc_in`), the check after a command (`pack_after`), eviction (`check_in`) | `crates/barca-store/src/gc/mod.rs` |

### The pack file

`<artifacts>/<asset>/packs/<id>.pack`: the line `barca-pack 1`, then per result a header line
`<run_hash> <format> <length> <sha256>`, the bytes and a newline. Written to `.<id>.pack.tmp`
beside it, fsynced, renamed, the directory fsynced; never modified after. A pack describes
itself: `barca_model::packs::entries` lists and verifies one, so its entries can be matched to
rows again.

The header was first a JSON object with the node id (about 200 bytes). For 20-byte results the
header is most of the pack, so it became the fixed line above (138 bytes with a 64-character run
hash and digest): the node id is in the row, and the run hash finds the row.

### The row: no schema change

A packed result is recorded in `materializations.artifact_path` as its place in the pack. No
column was added and the format version did not move, so there is no migration. Every query
keyed by the path (`mark_evicted`, `touch_read`, `idx_mat_path`) works per place, and the
eviction planner sees a packed result as a row like any other.

What an older barca does with a newer database: it reads the value as the path of a file that
is missing, so it computes the result again when something needs it, and its `barca gc` deletes
the pack files as files no row names. Nothing is corrupted; cached work is lost. The release
note is a Breaking line. `[cache] pack_small = false` keeps a database free of such values.

### The pass, for one asset

1. Read the asset's loose, successful, not-evicted rows of the eligible kind.
2. Write a pack of at most 4,096 results and 64 MiB (temp, fsync, rename), checking each
   file's bytes against the row's `output_hash` as they are copied; a file that does not match
   stays a file. The loose file's inode is remembered.
3. Repoint in one `BEGIN IMMEDIATE` transaction that first asks whether a run is in progress
   (below), then `UPDATE materializations SET artifact_path = <place> WHERE artifact_path =
   <loose path> AND id <= <the newest row id read in step 1>`: a row recorded at the same path
   since (the same run hash computed again by a run that came and went meanwhile) names bytes
   written after the copy, and keeps its path. The WAL is synced before the next step.
4. Delete each loose file whose rows were repointed, only if it is still the inode that was
   copied (a step computing the same run hash again in between wrote a new file, which keeps
   its new row's path).

Current results (the newest of their key) and superseded ones go into separate packs, so a pack
of superseded results dies whole.

### Crash safety

A pass killed at any point leaves every result readable and no row pointing at bytes that are
not there:

| Killed | State | Later |
| --- | --- | --- |
| while writing the pack | rows name the files; a `.pack.tmp` | a leftover (no row names it) |
| after the rename, before the repoint | rows name the files; a complete pack no row names | a leftover; the next pass writes a new pack |
| after the repoint commits | rows name the pack, which is complete and synced; the loose files are still there | the files are leftovers (no row names them) |
| between unlinks | the same, for the files not yet deleted | the same |
| while a pack is written again | as the first three rows, with the old pack in the place of the files | the old pack is deleted once no live row names it |

Tested: `python/tests/test_packs.py` aborts the real binary at each of five points
(`BARCA_TEST_PACK_CRASH`: `after-pack-written`, `after-repoint`, `after-first-unlink`,
`after-rewrite-written`, `after-rewrite-repoint`) and kills it with SIGKILL after nine
different delays, then checks that every row's bytes are there and hash to its `output_hash`,
that `barca get` computes nothing, and that the next `barca gc` completes.

Not covered by a test: power loss (the ordering relies on fsync of the pack, its directory and
the WAL before any unlink, which a process kill does not exercise).

### Beside a run

A result a step is reading or about to read must not move. Two cases:

- **Another process has a run in progress** on this `.barca/` (`db::live_runs`, minus the runs
  this process pins): nothing is packed and no pack is written again. The check is made before
  the pass and again inside the repoint transaction, so a run that started while a pack was
  being written is seen: the batch is abandoned and its pack removed. A run that starts after
  the commit plans against the repointed rows.
- **Runs of this process** (`barca serve`): a run that has not planned yet blocks the batch; a
  planned run keeps the nodes it reads and the run hashes it decided on as files
  (`pins::pinned_except`), asked inside the same transaction.

The remaining window: a run in another process that read a loose path and is not recorded as
running at the moment of the repoint (a command between its start and its `runs` row, or a
read command such as `barca get -o value` or `barca sql`, which records no run). A reader that
loses that race holds a path whose file is gone. For a run, the existing rule for a cached
result whose artifact is missing applies: the step is computed again (`artifact_missing`), not
failed. A read command fails with a missing file and succeeds when repeated. Not tested.

### Eviction and reclaim

Evicting a packed result marks its row `evicted_at` and deletes nothing: the planner is
unchanged, and a row's file is its recorded place, which is not a file. `packs::reclaim` then
runs in the same pass over the packs the evictions touched (or, in `barca gc`, every named
pack): a pack no live row names is deleted; a pack whose live entries take less than half of
its bytes is written again with only those (same write, repoint, delete protocol), unless
another process has a run in progress. `evicted_bytes` counts a packed result at its entry's
size in the pack, so the bytes a pass reports as evicted can exceed what it freed until the
pack is more than half dead. `packs.reclaimed_bytes` is what was actually given back.

The plan had "the pack's recency is that of its most recently used live entry". Not built:
entries are evicted one by one by their own `last_read_at`, which needs no new rule and lets a
cold entry go without its warm neighbours. The cost is the delay above.

### Reading: every reader

A recorded path is either a file or a place in a pack, and one module per language decides:
`barca_model::packs` and `barca._packs`. Converted:

| Reader | Where |
| --- | --- |
| a worker loading an input, collected or per key | `_artifacts.deserialize`, `_storage.exists`/`size`, `_batch._json_records`, `_batch.lazy_table`, `_branches._read` |
| a sink republished from a cached result | `_sinks.republish` |
| `barca get -o value`, JSON and pickle | `barca-service/src/values.rs`, `_cached_value.deserialize` |
| the path `barca get` prints | `barca-cli/src/commands/get.rs` (`Reader::as_file`: written out under `sql-cache/unpacked/`) |
| cached-only reads (`barca get --cached-only`, `barca.get(cached_only=True)`) | `barca-service/src/cached.rs` (presence, the snapshot copies the range out) |
| the cache verdict: is the artifact on this disk | `barca-store/src/store_sync.rs` (`on_disk`), `barca-store/src/pins.rs` (`readable`), `barca-decide/src/predict.rs` |
| a partition source read to expand keys | `barca-compile/src/dispatch.rs` |
| inspection for `barca status` | `barca-decide/src/inspection.rs`, `_inspect.shape` |
| source observation | `barca-model/src/source_observation.rs`, `_source_observation.observe` |
| `barca sql` | `_sql.py` (`_unpack`: the packed files of the views a query names) |
| a run's result served by the server | `barca-server/src/runs/handlers.rs` |
| gc's accounting and eviction | `gc/mod.rs` (`rows_of`, `named_of`) |
| the ledger on a server | `barca-store/src/ledger.rs` (`confirmed` answers a miss for a packed row) |

Not converted, because a packed row cannot reach them: the upload and repair paths of a run
with a store (`barca-run/src/execution/finalize.rs`, `workers.rs`), `barca-decide/src/recover.rs`,
`_transfer.py`, `_state.py`, signed URLs. An environment with a store is never packed, and a
result packed before a store was configured is read locally and not uploaded.

### `barca get` prints a file

The plan leaned to writing a packed result out on demand. Built so, under
`.barca/sql-cache/unpacked/<asset>/<pack id>/<offset>+<length><ext>` rather than a new
`.barca/unpacked/`: the existing `sql-cache` leftover rule (unused for five minutes) then
evicts it with no new rule and no new top-level entry. A copy is written once (a pack never
changes) and its modification time is set at each reuse. `-o value` reads the pack directly.
`status`, `history` and `barca.materializations` show the recorded place.

## Decisions on what the plan left open

| Question | Decision | Why |
| --- | --- | --- |
| Largest result packed | 16 KiB | the low end of the plan's 16–64 KiB: a result is copied whole to be read, written out whole for a path, and held whole in a rewrite |
| Which results | keys of a partitioned asset only (a node id with a key) | the problem is the count per asset; an unpartitioned asset has one current result, and packing it buys one file |
| Formats | JSON and pickle | as planned; parquet and CSV readers open a path lazily |
| Loose results before a pass after a command | 1,000 per asset | as planned |
| Settled for | 60 s by the row's `created_at` after a command; not at all under `barca gc` | a run that just recorded a result is the likeliest reader of it; an explicit `barca gc` is asked for and has the run checks above |
| How the count is kept | derived from the rows (`id` greater than the last one looked at), per database, in `gc-state.json` | no change to what a run reports; the first look at a database counts nothing and a full survey recounts from the rows |
| An asset past the count whose results have not settled | not looked at again until they can have (`not_before` beside the count) | without it every command after a large run read the asset's rows again: `scripts/perf-gate.py`'s `incremental` check went from 12.9 to 40 ms of coordinator CPU and from 18.3 to 27.4 MB peak; with it, 14.2 ms and 19.3 MB (the budget is 19.5 MB) |
| Results per pack | at most 4,096 (and 64 MiB) | one repoint transaction per pack stays short beside a server's writes |
| `-o path` for a packed result | written out on demand | above |
| On by default | yes, `[cache] pack_small` (and `BARCA_CACHE_PACK_SMALL`) turns it off | the plan's last rollout step. The steps were not shipped a release apart, so a downgrade by one release recomputes packed results; a maintainer who wants the readers out one release ahead flips the default in `cache_pack_small` |
| With a store or a server ledger | never packed | the plan's first version; below |

## Measurements

Linux 7.2, btrfs on NVMe, the `fast` profile (release without LTO), 2 assets × 100,000 keys, a
20-byte JSON result each (`{"k": 54321, "v": 1}`). "Before" is the project after its first
`barca get` (50.9 s, 200,000 steps) with `BARCA_CACHE_PACK_SMALL=false`; "after" is the same
project after one `barca gc`. Timings are the median of three, warm page cache.

| | one file per result | after `barca gc` |
| --- | --- | --- |
| files under `artifacts/` | 200,000 | 50 |
| disk use of `artifacts/` (`du -sh`) | 782 MB | 31 MB |
| the bytes themselves (`du --apparent-size`) | 3.8 MB | 31 MB |
| `barca gc`: the pack pass | | 14.8 s (17.8 s for the whole command) |
| `barca get` of both assets, everything cached | 0.43 s | 0.38 s |
| reading one value (`barca get a --partition k=54321 -o value`) | 0.12 s | 0.12 s |
| `rm -rf` of a copy of `artifacts/` | 6.5 s | under 0.01 s |

- `barca gc` reported `packed_results: 200000`, `packed_bytes: 3977780`, `packs_written: 50`,
  nothing evicted; the next `barca get` executed 0 steps.
- The pack pass is 13,500 results a second: it reads and hashes each file, writes it, repoints
  4,096 rows per transaction and unlinks. The other 3 s of `barca gc` is its usual measurement
  of `.barca/` (a 194 MB metadata database).
- Disk use fell 25 times, not the 240 times of the worker-side prototype (782 MB to 3.2 MB),
  because a pack here describes itself: 138 bytes of header (run hash and SHA-256 in hex) per
  20-byte result. A binary header would take 66 bytes; not done, the format has a version line.
- The directory count went from 515 to 517 (two `packs/`): the 512 emptied `<hh>` directories
  are removed by a `barca gc` once they have been empty for five minutes.
- `rm -rf` was timed on a copy (`cp -a --reflink=never`), so both sides were freshly written.
- Not measured: the check after a command packing within its 5 s budget on a project this
  size (at the rate above, about 65,000 results a check), a spinning disk, ext4 or XFS, and a
  cold page cache.

## Not done

- **Packs in a store.** An environment with an artifact store or a ledger is not packed at all,
  so a server that shares results keeps one object and one file per result. What it needs:
  upload a pack once written, record rows as the pack's URI plus a range, read entries with
  ranged GETs (the range cache already does ranged reads), and teach `pending_uploads`, upload
  receipts, the ledger's `confirmed`, `state restore` and the store check of `barca status`
  about packs.
- **`barca sql` over a packed view** writes one file per packed result of the views a query
  names into `sql-cache/unpacked/`: correct, but it puts the files back for as long as they
  are used. Reading a pack through one DuckDB scan needs a reader for the format.
- **Re-attaching a pack to rows after `barca state restore`** of an older backup: the pack
  lists its run hashes and digests, so it is possible; a restore today leaves such a pack a
  leftover and the results are computed again.
- **Power loss** is not tested (see "Crash safety").
