# Packing small results

Status: built for local results (#1218, 0.57) and, from 0.60, local copies with an artifact store ("With an artifact store"); **on by default from 0.59**: `[cache] pack_small
= false` (or `BARCA_CACHE_PACK_SMALL=0`) turns it off. It was off by default in 0.57 and 0.58,
which shipped the readers, so a project packed by the default can go back to either ("The
default", below). Non-normative: the contracts are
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

What an older barca does with a database in which packing was turned on (seen with 0.56.0 on
a project packed by this branch): `barca get` reads the value as the path of a file that is
missing and computes each packed result again (`artifact_missing`); `barca gc` under its limit
leaves the pack files and counts them as `unreferenced`; `barca gc --max-size off`, or a gc
over its limit, deletes them as leftovers. Nothing is corrupted; cached work is lost. Packing was opt-in in 0.57 and 0.58, so
nothing changed there for a project that did not set it; the 0.59 release note for the default
is under Breaking for this reason.

### The pass, for one asset

1. Read the asset's loose, successful rows (`db::packs::loose_results`: not the rows of results
   already packed, so an asset of 100,000 packed keys that comes due for its last thousand
   reads those thousand).
2. Write a pack of at most 4,096 results and 64 MiB (temp, fsync, rename, directory fsync;
   the asset directory too when `packs/` was just created), checking each file's bytes against
   the row's `output_hash` as they are copied; a file that does not match stays a file. The
   loose file's inode is remembered, and so are the pack's inode and size.
3. Repoint in one `BEGIN IMMEDIATE` transaction that first asks whether a run is in progress
   (below) and whether the pack is still the file that was written, then `UPDATE
   materializations SET artifact_path = <place> WHERE artifact_path = <loose path> AND id <=
   <the newest row id read in step 1>`: a row recorded at the same path since (the same run
   hash computed again by a run that came and went meanwhile) names bytes written after the
   copy, and keeps its path. After the commit the pack is looked at once more; if it is gone
   the rows are pointed back at their files, which are all still there. The WAL is synced
   before the next step.
4. Remove each loose file whose rows were repointed, only if it is still the inode that was
   copied: the file is renamed to `.<name>.packed-<pid>` beside it, looked at under that name
   (where no run replaces it), and removed if it is the one that was copied or linked back
   under its name if it is not.

Current results (the newest of their key) and superseded ones go into separate packs, so a pack
of superseded results dies whole.

**A pass that is stopped** (SIGSTOP, a laptop asleep) between its rename and its repoint has a
pack that no row names, which another `barca gc` deletes as a leftover once it is 60 seconds
old (`UNREFERENCED_GRACE`). That is why step 3 looks at the pack inside the transaction and
again after it: without the check, the stopped pass would resume, commit rows naming a deleted
pack and delete the files. What is left of that race is a pack deleted between the second look
and the first unlink, by a gc that planned the deletion before the rows were committed: a
window of one `stat` and one `fsync`, not of the time the pass was stopped. Not closed: it
would take the other gc re-reading the rows under the database lock before every unlink of a
leftover.

**The loose file's removal** used to be a `stat` and then an `unlink` of the path, and a run
computing the same run hash again renames its new file into place at any moment, so the unlink
could remove the new file. Linux has no unlink by handle. Step 4 does not remove a path it has
not looked at under a name of its own; the cost is one more rename per packed file, and that a
replaced file is absent from its path for the instant between the rename aside and the link
back (a reader in that instant sees a missing artifact and the step is computed again).

**A pack that cannot be written** (a full disk, a read-only directory) leaves that asset's
results as files with one warning, in `barca gc` as in the check after a command, and
`packs.skipped` says why. `barca gc` goes on to the other assets and to evicting.

**Order in `barca gc`.** A pack is written before the files it replaces are deleted, so packing
needs space before it gives any back. `barca gc` therefore measures first. With nothing to
evict for space (under its target, or `--max-size off`) it packs, measures again when it packed
something, and plans from that. Above its target it evicts first, reclaims the packs it took
results from, and packs afterwards; when that packed something it walks `.barca/` once more so
that `after_bytes` is what is there.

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
| between a file's rename aside and its removal | rows name the pack; a `.<name>.packed-<pid>` file | a leftover (no row names it) |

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
unchanged, and a row's file is its recorded place, which is not a file. The bytes leave the
disk in `packs::reclaim`, which runs in the same pass: a pack no live row names is deleted, and
a pack with dead results is written again with only its live ones (same write, repoint, delete
protocol). When it is written again depends on the pass (`packs::Rewrite`):

| Pass | Packs looked at | Written again when |
| --- | --- | --- |
| evicting for space: `barca gc` above its target | every named pack | any of it is dead |
| evicting for space: the check after a command, over the limit | the packs it took results from, then the others | any of it is dead; the others when more than half is |
| `barca gc` with nothing to evict for space (`--max-size off`, under its target) | every named pack | more than half is dead |
| any pass while another process has a run in progress | as above | never (a live result does not move beside a run); dead packs are still deleted |

The first version rewrote only past half dead in every case. A review reproduced the
consequence: 2,000 results of 8 kB in one 16.3 MB pack, a limit of 17 MB, and two passes that
evicted 54% of the results to free what 544 would have, while reporting `after_bytes` 13.9 MB
for a directory still at 18.4 MB. Now a pass that needs the space takes it in the same pass,
and what is reported is what left the disk: `after_bytes`, `budget_after_bytes`, the size
barca remembers for its next check and the `cache` report of a run subtract the files that were
deleted plus `packs.reclaimed_bytes`, not `evicted_bytes` (which still counts each marked entry
at its size in the pack). They differ when a pack was not written again: beside a run
elsewhere, or when the check after a command ran out of its five seconds.

The cost is that evicting one 16 KiB result for space rewrites its whole pack (up to 64 MiB).
The check after a command bounds it by its time budget; a pack whose turn did not come keeps
its dead results until `barca gc` or until half of it is dead. Choosing victims a pack at a
time would avoid the rewrite and was not done: the planner orders by `last_read_at` per result,
and a pack of 4,096 keys is rarely cold as a whole.

The plan had "the pack's recency is that of its most recently used live entry". Not built, for
the same reason.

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
`_transfer.py`, `_state.py`, signed URLs. With a store a row is never repointed: it keeps its
store location and the packed copy is found beside it ("With an artifact store"). A result
packed before a store was configured is read locally and not uploaded.

### `barca get` prints a file

The plan leaned to writing a packed result out on demand. Built so, under
`.barca/sql-cache/unpacked/<asset>/<pack id>/<offset>+<length><ext>` rather than a new
`.barca/unpacked/`, so there is no new top-level entry. A copy is a tier-1 leftover of its own
kind (`LeftoverKind::Unpacked`): unused for five minutes like a `sql-cache` download, and in
addition kept while any run is in progress on the `.barca/` (another process's, or one of this
server's), because a step reads such copies for an input that needs a path (a DuckDB relation
or lazy frame over JSON keys, `_batch.lazy_table`), where before packing it read artifact files
that a live run protected. The first version had only the five minutes, and a review made a
`barca gc` in another process delete the copies under a running batch step. A copy is written once (a pack never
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
| On by default | from 0.59; `[cache] pack_small = false` (or `BARCA_CACHE_PACK_SMALL=0`) opts out. Off by default in 0.57 and 0.58 | the plan's rollout: the readers shipped two releases before the default changed, so going back to 0.57 or 0.58 is safe ("The default"). With it off no command does any work for packing (`pack_after` and `pack_everything` return before reading a row) |
| With a store or a server | 0.57: never packed, decided from the configuration: no `[remote] uri` and no `[server] url` / `BARCA_SERVER`. 0.60: with a store, the local copies are packed ("With an artifact store"); an environment with a server URL and no store is still never packed | the plan's first version. The first build tested whether a ledger was attached, which only `get` and `run` do, so `barca gc --local` in a project with a server URL packed; now the URL decides, for every command |
| How a pass reads an asset | 16,384 rows of its keys at a time, in node id order (`PAGE_ROWS`, `db::packs::Page`): the artifact paths those keys name, with every row of the asset that names each, and a path an earlier page held is skipped. A pass that stops (out of time, a run in progress) counts the rows of the keys it did not read | it read every loose row of the asset first: 200,000 rows held (400 MiB on macOS) at every command until the asset was packed, to pack one or two packs in five seconds (#655). Current and superseded results are still packed apart within a page, so an asset read in several pages can end with more, smaller packs than one read at once |
| The check after a command | looks at the command's own environment only, from the configuration it already resolved; rewrites `gc-state.json` only when a count changed or the rows it has looked past grew by 1,000 | it resolved every environment's configuration again and rewrote the file at every command |

## The default (0.59)

`cache_pack_small` resolves `BARCA_CACHE_PACK_SMALL` > `[cache] pack_small` > `true`. What was
checked before the default changed, each on the real binary:

**When a pass runs for someone who never types `barca gc`.** There is an automatic pass: the
check at the end of a `get` or `run` that wrote something, and `barca serve`'s check after
each run and once a minute, pack an asset once 1,000 small results of it have been recorded
for a minute. So the default changes more than what `barca gc` does. A project whose
partitioned assets stay under 1,000 small results each is packed only by an explicit
`barca gc`; a command that wrote nothing does no work for packing.

**The Python suite with the default on** (3,800 tests collected; before, only `test_packs.py` set the
variable). No test asserted a layout that packing changes. It found one defect, in the code
and not in a test: `barca serve` runs the check at startup, before any run has created the
database, and `pack_due` opened the database to count rows, which created an empty
`metadata.db`. The check printed `packing small results failed ... no such table:
materializations` and the server's first run was refused with "it is empty (0 bytes)": 143
failures and 69 errors, every one a test that starts a server on a fresh project. With
packing off the check returned before the open, which is why 0.57's suite did not see it;
`BARCA_CACHE_PACK_SMALL=true` on 0.57.0 has the defect (seen with the PyPI build). Fixed: `pack_due` returns
when the environment has no database or an empty one
(`the_check_before_a_database_exists_creates_none`).

**Every surface that shows a path**, on a project packed by `barca gc` with nothing set:

| Surface | What it does |
| --- | --- |
| `barca get -o path`, `artifact.path` in `barca get --json` | a file: the copy under `.barca/sql-cache/unpacked/` |
| `barca get -o value`, `barca.get()`, `barca.get(cached_only=True)` | the value, read from the pack |
| a step reading a packed input, per key and through `collect()` | reads the pack; nothing is computed again |
| `barca sql` over a view of packed keys | correct rows; writes one file per key under `sql-cache/unpacked/` |
| `barca status --json` (`last_materialization.artifact`), `barca history`, `barca.materializations` | the recorded place, `<pack>#<offset>+<length><ext>`, which is not a file (documented: `barca docs layout`) |
| `barca serve` started later on the packed project: `/assets/{name}/partitions` (`artifact_path`), `/materializations` | the recorded place |
| the same server: `/runs/{id}/output`, `POST /cached` (through `barca get --cached-only` with `BARCA_SERVER`), `POST /gc` | the bytes from the pack; its `/gc` packs (a server with no `[server] url` in its own `barca.toml` is a local project) |
| a store configured later (`BARCA_REMOTE_URI`) | packed results stay readable on this machine, nothing more is packed, and the packed results are not uploaded. Results recorded before a store was configured are not uploaded when they are files either (run with packing off: 0 objects), so packing does not change what the store holds |

Sinks and `barca status` shapes over packed inputs are covered by tests that already ran with
packing on (`_sinks.republish`, `_inspect.shape` in `test_packs.py` and the Rust tests), not
probed again by hand.

**Going back.** 0.57.0 from PyPI on a project packed by the default: `barca get` computes
nothing; `-o path`, `-o value`, `barca status`, `barca sql`, `barca.get(cached_only=True)`
read the packs; `barca gc` and `barca gc --max-size off` keep them (and pack nothing more,
its default being off). 0.56.0 from PyPI: as described under "The row" above (computed again
when needed, `CacheMiss` for a cached-only read, packs deleted by `gc --max-size off`), and
coming back to this version afterwards computes the missing keys again. There is no command
that unpacks; a project that may go back to 0.56 sets `pack_small = false` before its first
`barca gc`.

**What a user sees with the default**, measured on 2026-12-05 (btrfs on NVMe, the `fast`
profile, load average 22 to 26, one run each unless a range is given): 2 assets of 20,000
keys, a 20-byte JSON result each, computed by one `barca get` (7.4 s).

| | one file per result | after the pack pass |
| --- | --- | --- |
| files under `artifacts/` | 40,000 | 10 |
| disk use of `artifacts/` (`du -sh`) | 157 MB | 6.1 MB |
| the bytes themselves (`du --apparent-size`) | 760 KB | 6.1 MB |
| `.barca/` (`du -sh`, with the metadata database) | 198 MB | 47 MB |
| `barca gc`, the whole command | | 5.0 s (0.58 s when run again) |
| `barca get` of both assets, everything cached (three runs) | 0.09 to 0.11 s | 0.08 to 0.13 s |
| reading one value (`barca get a --partition k=12345 -o value`) | 0.06 s | 0.06 to 0.08 s |
| a path for one result (`-o path`, written out of the pack) | | 0.06 to 0.08 s |
| `rm -rf` of a copy of `artifacts/` | 0.57 s | under 0.01 s |

Without `barca gc`: a project's first results are not counted (the first look at a database
counts nothing; the next full measurement of `.barca/`, at most a day later, or `barca gc`
does), so the project above was started with 10 keys and then grown to 20,000.

| the command, on a project that had 10 keys and has just computed 2 x 20,000 | packing on (the default) | `pack_small = false` |
| --- | --- | --- |
| a `barca get` that computes nothing, over a minute later | 0.15 s, packs nothing | 0.33 s |
| the first `barca get` after that which computes something (one new key, 2 steps) | 3.09 s, of which the pack pass 2.43 s: `packed 40000 small results (778 KB) into 10 pack files` | 0.85 s |
| the next one (one more key) | 0.64 s, of which the pack check 1.4 ms | 0.72 s |

So one command after a large run pays for the pass, 2.4 s for 40,000 results here and at most
the 5 s budget (what is left goes on at the next command that writes something), and prints
one line. A command that computes nothing never packs.

## With an artifact store (#1218, 0.60)

0.57 packed nothing in an environment with `[remote] uri`. This section is the design for that
environment, what was built (stage 1), and what is left (stage 2).

### What a store environment looks like before packing

- A result's row records its **store location**, `<store>/<asset>/<hh>/<run_hash><ext>`. This
  machine's copy (its "mirror") is the file at the same relative path under the local artifact
  directory (`ArtifactLayout::local_for` / `store_for`). The worker writes the mirror; the
  transfer helper uploads it in the background.
- `pending_uploads` holds a row from the moment a result is recorded until its upload is
  confirmed, and the row names the mirror as the file to upload from (`local_path`).
  `retry_pending_uploads` drops a pending upload whose file is gone.
- The ledger of a server records the same store locations (`ledger::confirmed`), a metadata
  backup carries them, `barca.signed_url` signs them, and another machine reads them.
- A cache hit whose mirror is missing is fetched from the store into the mirror's path.

### The two designs

**A. Packs are local; the store keeps one object per result.** Rows keep store locations.
A pass packs mirrors, and the place of a packed mirror is recorded on this machine only.

**B. Packs are store objects.** A pass uploads each pack and rows record
`<store>/<asset>/packs/<id>.pack#<offset>+<length><ext>`; the per-result objects are deleted
(or never written).

| Path | A (local packs) | B (packs in the store) |
| --- | --- | --- |
| Uploads | unchanged: one object per result, made from the loose file soon after the step | every result is uploaded loose first (packing is done later, by gc), then again inside a pack: 2 uploads of the bytes, N+1 requests, plus N deletes to get the object count down. A run that packed before uploading would hold results unpublished until a pass, which no run waits for |
| Receipts, "computed and published" | unchanged: a receipt names one object | a result is published twice, under two names; a receipt for a range of a pack whose upload is one PUT for 4,096 results |
| `pending_uploads`, repair of `unsynced` | unchanged, with one rule: a mirror whose upload is pending is not packed | a pending pack upload makes up to 4,096 rows unsynced at once; the repair must find the pack, or the loose files if the pack was never uploaded |
| Fetching a hit this machine lacks | unchanged: one GET, one file | a ranged GET per result (the range cache does ranged reads for parquet today, not for JSON/pickle), or a whole 64 MiB pack for one key |
| Signed URLs | unchanged | a URL signs an object, not a range: `barca.signed_url` of a packed result would hand out its whole pack |
| The server's ledger | unchanged: `confirmed` answers store locations | `confirmed` must answer ranges; a client older than the change computes every packed result again |
| Deleting in the store | none (barca deletes only old backups today) | new: delete loose objects after the pack is durable, and delete or rewrite packs when results are superseded. Needs delete permission on artifacts, and a rule for two machines repacking the same asset |
| `barca state restore` of an older backup | rows name objects that are still there | rows name loose objects the pass deleted: the results are gone unless deletion waits for every backup that names them to rotate out |
| Local files | 200,000 → 50 | 200,000 → 50 |
| Objects in the store | 200,000 (unchanged) | 50 |

B is the only design that reduces objects in the store, and the only one that needs deletion
in the store, ranged reads of small formats, and a change to what the ledger, receipts, signed
URLs and backups name. With **loose first, packed by gc** (the decision of 0.57, kept), B
cannot reduce uploads at all: every result is uploaded loose before a pass sees it. Fewer
uploads need packing at write time for uploads (a worker or the transfer helper bundling a
run's small results into one object), which is a different mechanism from the gc pass and was
rejected for local results in 0.57.

**Chosen: A, as stage 1.** It is correct and useful alone: the measured problem (#1218) is the
file count on the machine that computes or serves the keys, and A removes it in a store
environment with no change to anything another machine, the ledger or the store sees. B is
stage 2 and is not started.

A variant of A was rejected: repoint the row to the local place, as without a store, and
derive the store location from the pack's header when something needs it
(`packs::loose_path` does this for `store_for`). It would put a path of one machine's disk
into the rows that the ledger answers from and that backups carry to other machines, and every
one of the paths in the table above would need the derivation.

### What was built

| Part | Where |
| --- | --- |
| The table `mirror_packs (store_path PK, place, sha256, through)`, additive to format 1 | `crates/barca-db/src/db/mirror_packs.rs` |
| The lookup a reader makes | `crates/barca-store/src/mirror_packs.rs` (`Index`) |
| The pass over mirrors (`Packing::Mirror`) | `crates/barca-store/src/gc/packs.rs`, `gc/mod.rs` |
| A run's cache hits | `barca-decide/src/cache.rs` (`accept_cache_hit`), prepared in `barca-run` (`execution/phase.rs`, `incremental.rs`) |
| Cached-only reads | `barca-service/src/cached.rs` |

**The place is relative.** `place` is `<asset>/packs/<id>.pack#<offset>+<length><ext>`
relative to the environment's local artifact directory, and every function of the table takes
that directory (`absolute`, `relative`); an absolute place or one with `..` is never read and
is deleted by the next `barca gc`. The first build recorded an absolute path. The emulator test
that restores a backup into a second project directory on the same machine then read the first
directory's packs (correct bytes, by luck of the digest check), and that directory's gc would
have counted and reclaimed the other's packs. Relative places make the second directory read
the store, and a moved project directory keeps its packed copies.

**When a packed copy is used.** Only when the place resolves below the artifact directory, the
pack file is at least `offset + length` long, and the recorded `sha256` equals the
`output_hash` of the row being read. Anything else is "no packed copy": the reader takes the
mirror's file, and the existing path fetches it from the store when it is not there. That one
rule covers a database restored on another machine, a pack an older barca deleted as a
leftover, a result computed again with other bytes, and a table that could not be read.
Before first use of an entry, the command's index reads the range and checks its full SHA-256
against the expected row digest. A damaged entry is forgotten and the store supplies the
result. Lookups exclude evicted materializations even if a stale index row remains.
`python/tests/test_packs_store_guards.py` checks these guards on the real binary.

**What a pass packs** (`store_results`): a successful row of a key below the store root, JSON
or pickle, at most 16 KiB, with an `output_hash`, whose mirror is a file with those bytes, and
with **no `pending_uploads` row**. The pending check is repeated inside the transaction that
records the place (`put`), with the check that no row was recorded at the location since the
rows were read: a result computed again between the copy and the commit keeps its new file,
which is what its upload is made from. A row recorded as a file of this machine (computed
before the store was configured) is left alone, as it is left un-uploaded today.

**Readers look up what they read.** The first build loaded the whole table at the start of
every command with a store: at 200,000 packed copies a warm `barca get` went from 0.25 s and
115 MB to 0.47 s and 228 MB, and one key from 0.12 s to 0.35 s. `Index::prepare` now reads,
through the connection the cache lookups already hold, the rows for the store locations a step
was decided on: one by one up to 32 locations of an asset, the asset's primary-key range in one
pass beyond that, and nothing at all once the table was seen empty. The numbers are back to
the unpacked ones (below).

### Each path, with a packed mirror

| Path | What happens | Changed? |
| --- | --- | --- |
| Upload after a step | from the loose file the worker wrote; a pass does not pack it while the upload is pending | no |
| A pending or failed upload (`unsynced`, `uploads.pending`) | the mirror stays a file until the upload is confirmed; `retry_pending_uploads` finds it | no; the pass checks |
| A result computed again after it was packed (`--refresh`, same run hash) | the worker writes the file again and it is uploaded from there; the old entry is used only if its digest still matches, and the next pass packs the file | no |
| A cache hit in a run | read from the pack: not registered for fetching, not checked against the store | `accept_cache_hit` |
| A worker reading it as an input | `barca._packs`, as without a store | no |
| `barca get`, `-o value`, `-o path`, `--cached-only`, `barca.get(cached_only=True)` | read from the pack; a path is a copy under `sql-cache/unpacked/` | `cached.rs` |
| `barca sql` | reads a store's results from the store (its own download cache), as before | no |
| `barca status`, `history`, `barca.materializations` | show the store location | no |
| Signed URL | signs the store object | no |
| The server's ledger | records and answers store locations; the server and each laptop pack their own mirrors | no |
| A machine that takes a ledger hit, or fetches after eviction | one GET, one file; a later pass can pack it | no |
| Eviction (`gc`, the check after a command) | marks the row and deletes the entry; the pack is deleted or written again in the same pass as without a store; the store object stays | `mark_evicted`, `reclaim` |
| `barca state restore`, older backup | the table has no entry: reads go to the mirror file, then the store; the packs are leftovers | no |
| `barca state restore` on another machine or in another directory | entries name packs that are not there: reads go to the store; `barca gc` deletes those entries | `gc_in` |
| A barca older than 0.60 on this database | ignores the table, finds no mirror file, fetches from the store; its gc deletes the packs as leftovers | n/a |

### Was a result packed before it was uploaded then never uploaded?

The question the task asked of 0.57. Found:

- In 0.57 a packed row always has a **local** path: it was recorded without a store (0.57
  packs nothing once a store is configured). `pending_uploads` rows exist only for rows that
  record a store location, and those are never packed. So no upload was ever lost to packing.
- What does exist, with or without packing, is older: a result recorded before a store was
  configured is never uploaded when one is added. Checked by running it: a project with three
  cached assets, then `BARCA_REMOTE_URI` set, uploaded nothing for them; only steps that ran
  afterwards were uploaded. A packed row is one case of that, not a new one, and the manual
  says so (`barca docs disk`). Uploading history when a store is added is a separate feature
  and is not part of this change.
- With this change the hazard would be new (packing a mirror whose upload has not happened
  and deleting the file the upload is made from). It is closed by the pending check above, and
  tested: a store made read-only so that every upload fails, a pass that packs nothing, the
  store made writable, the next command uploading all of them from their files, and only then a
  pass packing them (`test_a_result_whose_upload_is_pending_keeps_its_file_and_is_uploaded`).

### Going back a release

Run with the released 0.57.0 (`uvx --from barca==0.57.0 barca`) on a project this branch had
packed (3 assets of 40 keys, a directory store): `barca get` executed 0 steps; reading one key
fetched 1 object; after an edit, the 41 affected steps ran and their 79 packed inputs were
fetched from the store as files; `barca gc --max-size off` left the packs while they were new
and deleted the three of them as leftovers once they were two hours old. Back on this branch:
`barca get` executed 0 steps and fetched nothing (the files 0.57 fetched are there), and
`barca gc` dropped the 120 entries whose packs were gone and packed the files again. Nothing
was computed twice in either direction. Not an automated test: it needs a released wheel.

### Crash safety with a store

The table of "Crash safety" holds with "the row names the file" read as "no entry names a
pack" and "the row names the pack" as "an entry does". In addition nothing is ever recorded as
published that the store does not hold, because a pass writes nothing to the store and changes
no row: `materializations.artifact_path` and `pending_uploads` are the same before and after a
pass, killed or not.

After the entry commits and before the file is removed, a copy is both packed and a file. A
later walk sees that (`packs::duplicated`) and the pass looks at that asset's packed results
again, removing the files.

Tested on the real binary (`python/tests/test_packs_store.py`, a directory store;
`test_packs_backends.py`, MinIO, fake-gcs-server and Azurite): the three abort points of a
pack and the two of a rewrite, SIGKILL after nine delays on 4,500 results, each followed by a
check that every row's store object exists with the row's digest, that every result is on this
machine with those bytes, that `barca get` computes and fetches nothing, and that the next
`barca gc` finishes the work.

### Out of scope, and why

- **Stage 2, packs as store objects.** Needs, in order: ranged reads of JSON and pickle from
  the store; a store location form for a range that the ledger, receipts and `pending_uploads`
  accept; deletion of superseded objects with a rule tied to backup retention (a restored
  backup must not name deleted objects); signed URLs for a range (or a refusal); a protocol
  bump for the ledger so an older client is refused instead of recomputing. To reduce *uploads*
  it also needs bundling at write time, which the gc model does not give. Each of those changes
  a public boundary; none is needed for the local file count.
- **An environment with a server URL and no store.** The ledger can hand clients paths on
  the server's own disk. Its local copies are not packed.
- **Rows with local paths in a store environment** (results from before the store was
  configured): not packed, not uploaded. Packing them would be the rows-repointing pass in an
  environment whose other rows are store locations; uploading them is the missing feature.
- **A pack that disappears during a run** (deleted by hand after the run decided to read it):
  the result is not fetched from the store within that run; the existing rule for a cached
  result whose artifact is missing applies, and a later command finds no packed copy and
  fetches. Not tested.
- **`barca status` against a server** does not report per-key local presence for a partitioned
  node, packed or not (`has_copy` is unchanged).

### Measurements

These measurements predate the first-read verification and evicted-row guards. They document
the original implementation, not fresh timings of the integrated 0.60 branch.

Linux 7.2, btrfs on NVMe, the `fast` profile, the same pipeline as below (2 assets, a 20-byte
JSON result per key). "Loose" is `BARCA_CACHE_PACK_SMALL=false`, which with a store is also what
0.57 does; "packed" is the same project after one `barca gc` with it on. The machine was shared
with other test runs throughout (load average 50 to 110 on 32 cores), so only the counts and
sizes of the large run are quoted from it, and the timings come from two runs made to be
comparable under load.

**Counts and sizes: 2 × 100,000 keys, a directory store.**

| | loose | packed |
| --- | --- | --- |
| uploads | 200,000 objects (4.0 MB), in the run that computed them | the same 200,000; the pass uploads nothing |
| files in the store | 200,000 (782 MB on disk, 3.8 MB of bytes) | 200,000, unchanged |
| files under this machine's `artifacts/` | 200,000 | 50 |
| disk use of `artifacts/` | 782 MB | 31 MB |
| `barca gc` result | | `packed_results: 200000`, `packed_bytes: 3977780`, `packs_written: 50` |
| a warm `barca get` afterwards | 0 steps, nothing fetched or uploaded | 0 steps, nothing fetched or uploaded |
| `barca gc --max-size 1MB` (evict every local copy) | 200,007 evicted, 0 files left | 200,007 evicted, `packs_deleted: 50`, `reclaimed_bytes: 31778430`, 0 files left |
| one evicted key read again | `fetched 1 cached artifact (20 B)`, 1 file | the same: 1 file, not a pack |
| metadata database | 269 MB | 316 MB (the 200,000 `mirror_packs` rows) |

Timings from that project on a quieter moment (three runs each): a warm `barca get`, loose 0.25,
0.26 s and 115 MB peak; packed 0.25, 0.23 s and 115 MB. One value
(`barca get a --partition k=54321 -o value`): loose 0.12 s and 67 MB; packed 0.11 s and 67 MB.
The pack pass took 24 s for the 200,000 (the whole `barca gc`, with its measurement of
`.barca/`), against 17.8 s without a store in 0.57: it also records 200,000 table rows.

**Timings: 2 × 20,000 keys, a directory store, loose and packed run alternately, the minimum
of five.**

| | loose | packed |
| --- | --- | --- |
| files under `artifacts/` / in the store | 40,000 / 40,000 | 10 / 40,000 |
| warm `barca get` | 0.10 s, 57 MB | 0.09 s, 57 MB |
| one value | 0.07 s, 40 MB | 0.07 s, 38 MB |
| `barca gc` with nothing to do | 0.61 s, 92 MB | 1.08 s, 96 MB |
| `barca gc --max-size 1MB`, evicting all 40,000 (once) | 3.2 s | 3.0 s |
| reading one evicted key (once) | 0.11 s, 1 object fetched | 0.12 s, 1 object fetched |
| that key again | 0.06 s | 0.05 s |

The one cost: a `barca gc` that packs nothing new is slower (0.61 to 1.08 s at 40,000 keys),
because its survey reads the place of each row and the pass asks which rows are unpacked.

**MinIO (S3 API), 2 × 5,000 keys**, one run: 10,000 objects (187,780 bytes) uploaded by the
first `get` (9.2 s); the pass packed 10,000 results into 4 packs in 1.1 s; local files 10,000
(40 MB on disk) to 4 (1.6 MB); objects in the bucket 10,000 before, after the pass and after
evicting everything; a warm `get` 0.06 to 0.13 s loose and 0.08 to 0.25 s packed, 0 steps,
nothing fetched or uploaded; one value 0.04 to 0.06 s loose and 0.05 to 0.10 s packed after its
first run; one evicted key read again fetched 1 object (16 B) into 1 file.

Not measured: the 2 × 100,000 timings of `barca gc` (packing, evicting) on a quiet machine
(taken under load they were 37 s for the pass, and 36 s loose against 94 s packed for evicting
everything, in runs whose first `get` took 54 s and 368 s for the same work, so they say
nothing); fake-gcs-server and Azurite at benchmark size (they run the tests); a real cloud
store; upload time as a function of packing, which cannot change in this stage.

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
  4,096 rows per transaction and unlinks (measured before the removal became rename, look,
  unlink). The other 3 s of `barca gc` is its usual measurement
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

- **Unpacking.** Turning `pack_small` off stops packing; nothing writes a packed result back
  as a file of its own, so there is no way to prepare a packed project for 0.56 or earlier.
- **Packs as store objects** (stage 2 of "With an artifact store", which says what it needs and
  why it is not this change). The store holds one object per result, a result is uploaded as
  one object, and a result fetched from the store arrives as one file.
- **An environment with a server URL and no artifact store** is not packed: its ledger
  can name files on the server's own disk.
- **`barca sql` over a packed view** writes one file per packed result of the views a query
  names into `sql-cache/unpacked/`: correct, but it puts the files back for as long as they
  are used. Reading a pack through one DuckDB scan needs a reader for the format.
- **Re-attaching a pack to rows after `barca state restore`** of an older backup: the pack
  lists its run hashes and digests, so it is possible; a restore today leaves such a pack a
  leftover and the results are computed again (without a store) or fetched from the store
  (with one).
- **Power loss** is not tested (see "Crash safety").
- **The check after a command still opens the metadata database once** when packing is on, to
  count the rows recorded since its last look. It does not use the run's own connection: the
  check runs after the run has given it up. With packing off it opens nothing.
- **The measurements were not taken again** after the loose file's removal gained a rename
  (one more metadata operation per packed file), so the 14.8 s of the pack pass is the first
  version's.
