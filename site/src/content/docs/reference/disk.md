---
title: "Disk Use"
description: "The size limit for .barca/, what barca gc evicts and in which order, and how the metadata database keeps to its share."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/disk.md
---

<!-- Generated from crates/barca-cli/docs/disk.md (barca docs disk). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

`.barca/` has an eviction target, and barca deletes eligible artifacts to work toward it. Below: what the
limit counts, what is evicted first and what never is, and how the metadata database keeps to
its own share. `barca gc` runs the same eviction on demand.

## Setting the limit

Without a limit, every recompute under a new run hash (a code edit, an
input change, a sensor tick) adds an artifact and keeps the old one, so the cache only grows.

```toml
# barca.toml
[cache]
max_size = "20GB"        # or "500MB", "20GiB", a number of bytes, "10%" of the filesystem, or "off"
```

- With no `max_size`, the limit is **10% of the filesystem** `.barca/` is on. `"off"` removes the
  limit.
- `BARCA_CACHE_MAX_SIZE` overrides `barca.toml`, for a container that sets its limit when it is
  deployed. An invalid value is a usage error (exit 2) naming where it came from.
- `KB`, `MB`, `GB`, `TB` are decimal (`GB` = 10^9 bytes); `KiB`, `MiB`, `GiB`, `TiB` are binary;
  a bare number is bytes. A percentage is of the filesystem's size, read at each check.
- The budget covers `.barca/` across every environment: artifacts, metadata DBs, staging,
  `sql-cache/` and `range-cache/`, excluding recognized local metadata backups. Each DB is
  counted and keeps to its own share ("The metadata database" below). Backup files, owned sidecars, unsent markers and temporary
  copies in `.barca/backups/` and `.barca/envs/<env>/backups/` are reported separately,
  outside this budget; the five-copy rotation stays. Unrelated files and directories merely
  named `backups` remain budgeted. Physical totals still include backup storage.
- The scratch state of `barca evaluate` (`.barca/evaluate/`, `.barca/envs/<env>/evaluate/`) is
  outside the budget too, and is not measured at all: no size `barca gc` or `barca status`
  reports includes it. It bounds itself, at about 1 GiB a generation, and is deleted by later
  evaluations ([barca evaluate: Scratch storage](/reference/cli/evaluate/#scratch-storage)).

## When eviction runs

At the end of `barca get` and `barca run` (after results are recorded and uploads have
finished), after every run under `barca serve`, and once a minute under `barca serve`. When
`.barca/` is over the limit, barca aims to delete files in this order down to **80%** of
the limit:

| Order | What | Which first | Costs when needed again |
|---|---|---|---|
| 1 | Leftovers: `staging/<pid>/` of processes that are not running, `*.moved-aside*` directories, files in an artifact directory that no metadata row of any environment names, `sql-cache/` copies and `range-cache/` directories not used in the last 5 minutes | dead staging, then moved-aside, then unnamed files (oldest first), then the least recently used copies, then the least recently used range directories | nothing for most; a ranged read of a lazy input fetches its ranges again |
| 2 | Superseded results: a node (a partition key, for a partitioned asset) whose newest successful result is another one | oldest first | a recompute, only if the code and inputs return to that exact state |
| 3 | Local copies the artifact store holds (its upload was confirmed with a digest) | least recently read first | a download |
| 4 | Current results | least recently read first | a recompute |

## Busy servers, overshoot and sizing

`max_size` is an eviction target, not an admission limit or a hard disk cap. Runs are not
delayed because the cache is over it. User code can write unknown amounts, and active readers,
writes, pending uploads, manual results and metadata can require more space than the target.
There is no fixed upper bound on overshoot. Keep filesystem free-space alerts and reserve room
for user temporary files and metadata backups outside the cache budget.

Each over-target periodic pass revisits all generations, including results superseded by an
older server or deploy. A five-second deletion budget can leave work for the next pass; it
continues oldest-first. A prior pass that could not free anything is not reused as evidence
that nothing can be freed now. A busy server may evict unprotected current results once its
active plans are known; it does not wait for the queue to empty. Other-process runs and unknown
plans keep the conservative restrictions below. Staging files owned by live processes stay.

After a completed eviction pass that remains over `max_size`, stderr warns immediately,
including passes that evicted nothing. `barca gc --json` adds `pressure`, and `GET /health`
exposes the last completed eviction pass as `cache.pressure` (null before one is needed).
The numeric fields can be polled as monitoring gauges:

- `measured_at`: Unix seconds when the pass was planned; a health observation can be older
  than its size measurement. These are observations, not reserved space or a live disk total.
- `budget_bytes`, `overshoot_bytes`, `target_shortfall_bytes`: remaining budgeted bytes, bytes
  above `max_size`, and bytes above the 80% target. Overshoot is zero with the limit off.
- `evicted_files`, `evicted_bytes`: progress in this pass; predicted for a dry run.
- `protected_bytes`, `protected_by_reason`: disjoint bytes excluded from this plan. Reasons
  are `read_write_or_pin` (command/run hashes, explicit pins and pending uploads),
  `active_nodes`, `manual_without_store` (including paused nodes and, during
  automatic cleanup, upstream keys), `unknown_manual_policy`, `restricted`,
  `active_staging`, `active_unreferenced`, `active_unpacked` (copies written out of packs, kept
  while a run is in progress) and `metadata_unowned_or_grace` (metadata, unowned
  files, live staging and files within their safety grace period). Backups are excluded.
- `evictable_bytes`: bytes eligible when planning, less the bytes removed. `pending_bytes`
  is the selected part not removed because of the time budget, new protections or failures.
  A later pass checks protections again; these numbers do not authorize deleting a file.
- `restricted`: why only the conservative tiers were considered, or null.

Size for the peak overlapping generations of the recomputed cone, not one generation of one
partition. For example, a 4 GiB cone read by an old run while two new generations are produced
can need about 12 GiB of artifacts, plus unaffected cached data, metadata, staging and spill.
To retain that working set below the 80% target, start with its measured peak divided by 0.8,
then reserve separate space for backups and temporary files. This is a sizing estimate, not a
guarantee: different partitions can have very different sizes, and repeated deploys or slow
readers can extend the overlap. Lower run concurrency reduces simultaneous generations;
`max_size` itself never throttles admission. `barca gc --dry-run --json` explains current
protection without stopping the server or taking its metadata lock from a second process.

## What is never evicted

- what the command produced, read or returns: a path `barca get` just printed still exists when
  the command exits;
- what a run in flight in the same process holds (under `barca serve`, every run in progress
  pins the results it reads); while a run is starting and its plan is not known yet, only tiers
  1 and 2 are evicted;
- with a run in progress in **another process** on this `.barca/` (the `running` rows of
  `barca history`, any environment), only tiers 1 and 2, and no staging directory (that process
  may be in another container, where a pid that looks dead here is alive);
- the last observation of each sensor when the store has no copy. A sensor
  reporting `False` reuses that value without providing it again.
- the current result of a `freshness=Manual` node that the store does not hold: nothing but a
  person recomputes a `Manual` node. Barca finds `Manual` nodes by reading the project's source
  files (no import); if one of them does not parse, no current result without a store copy is
  evicted;
- during automatic cleanup, the latest result of each key declared with
  `partitions_from` when the store has no copy. Barca cannot assume a missing
  key will return. To reclaim these results explicitly, review
  `barca gc --dry-run` and run `barca gc` with the same size limit.
- the current result of a paused node that the store does not hold, until `barca resume`.
  Nothing recomputes a paused node. A run reads its last result as it is, and a keyed step
  downstream reads it as its partition source. If the pauses cannot be read, no current result
  without a store copy is evicted;
- a result whose upload to the artifact store is still pending (`unsynced`, `local only` in `barca status`):
  its local copy is the only one until the next command uploads it;
- a file in an artifact directory that no result names, while a run is in progress on this
  `.barca/` (in any process) or for a minute after it was written (unless it is older than the
  metadata DB): its row may not be written yet;
- the metadata DBs, their logs, locks and backups, and the databases `barca state reset` and
  `barca state restore` moved aside (`metadata.db.reset-<UTC>`, `metadata.db.pre-restore`):
  never deleted (a DB's old rows can be: "The metadata database" below). Backups are outside the budget; the DBs and moved-aside copies are counted.
  Nothing outside `.barca/` is ever deleted, and the artifact store is
  never touched;
- anything under `.barca/evaluate/` (and `.barca/envs/<env>/evaluate/`), the scratch state of
  `barca evaluate`: an evaluation under way reads and writes it, and evaluations delete it
  themselves.

## The metadata database

Each environment's database may use a tenth of the limit, at most
1 GiB, unless `[cache] metadata_max_size` (or `BARCA_CACHE_METADATA_MAX_SIZE`, which wins) sets
its share:

```toml
[cache]
max_size = "40GB"
metadata_max_size = "4GB"   # the values of max_size: bytes, "1%" of the filesystem, or "off"
```

Raise it when a project's retained history (the last 1000 runs and their logs, every node's
latest results) is larger than 1 GiB, so trims stop reporting `nothing_eligible`; the share is
still counted in `max_size`, so artifacts get less room. `"off"` gives the database no share: it
is never trimmed for its size, and all of it counts against `max_size`, so eviction removes
artifacts to make room for it. An invalid value is a usage error (exit 2) naming where it came
from. `disk_usage.metadata_trim[].allowance_bytes` in `barca status --json` is the share in
effect now, and the last pass's `reason` is read against it.

When its file is past its share, barca trims it down to 80% of its share, at the same moments as
eviction and for at most 5 seconds at a time, and nothing is evicted in a check that ran out of
that time still trimming. Eviction counts a database as at most its share, so one past it never
deletes artifacts that fit: `.barca/` can exceed the limit by what the database holds past its
share until a trim gets it back. `barca gc` trims until done, and `barca gc --dry-run` trims nothing. With the limit `off` only `barca gc` trims, to 1 GiB (or to
`metadata_max_size`). The order:

| Order | What goes | What you notice |
|---|---|---|
| 1 | The change digests (`components`) of results that are not a node's latest, and all those recorded before 0.37.1 | A node whose digests went says a plain `changed` until it next runs |
| 2 | The stored outcome of all but the last 100 runs | `GET /runs/{id}` of an older run answers without `outcome` |
| 3 | Results older than their node's latest success whose file is already gone | Going back to exactly that code and those inputs computes again, instead of fetching from the store; `barca history` and `barca stats` no longer count them |
| 4 | All but the last 1000 runs, with their logs (not a run in the queue or still running) | `barca history` and `barca logs` no longer have them |

Results whose file is on disk, a node's latest success and anything newer, and the newest byte
change of a node are never removed, so a database whose current results alone take more than its
share stays over it. It says what it did on stderr:

```
[barca] metadata 39.2 GB over its 1.1 GB share of the limit: now 848 MB; cleared 566986 component records and 16826 run reports, removed 0 old results and 0 old runs
```

### What it is made of

`barca gc --json` (and `barca gc --dry-run --json`, which changes nothing) says what each
environment's database holds, table by table, in `metadata`:

```bash
barca gc --dry-run --json | jq '.metadata[] | {env, file_bytes, free_bytes, tables: .tables[:3]}'
```

```json
{
  "env": "default",
  "file_bytes": 7045120,
  "free_bytes": 0,
  "tables": [
    { "table": "materializations", "bytes": 3084288, "index_bytes": 2465792, "rows": 6000 },
    { "table": "logs", "bytes": 729088, "index_bytes": 159744, "rows": 6000 },
    { "table": "cost_estimates", "bytes": 315392, "index_bytes": 122880, "rows": 3001 }
  ]
}
```

`tables` is every table, largest first: `bytes` is the pages of its rows, `index_bytes` the
pages of its indexes, `rows` its row count. `materializations` is one row per recorded result
of a step (one per partition key per run that computed it), `logs` the captured output lines
of runs, `runs` one row per run with its report, `cost_estimates` the measured cost of each step (what a
run's sizing reads), `definition_components` the definitions results were computed from, stored once
each. `free_bytes` is pages of the file that hold
nothing: deletes freed them, later rows reuse them, and only `barca gc` gives them back to the
filesystem. `wal_bytes` is the log beside the file, `allowance_bytes` the share above, and
`prune` says in words how the database is made smaller: `barca gc` trims it to its share in
the order of the table above, so lowering `metadata_max_size` (or `barca gc --max-size`) is
how history is removed; there is no command that deletes chosen runs.

(That is one asset of 3,000 keys, each printing a line, computed twice.)

Reading it takes every page of the database once, so only the JSON output computes it, and a
`barca gc` that a server ran (`--server`, or a `barca serve` running in the project) answers
an empty `metadata`. Not measured yet on a database of gigabytes: expect it to cost about
what reading the file costs.

### Automatic trim keeps the used size under the share; the file shrinks on `barca gc`

Inside `barca serve` (the check after a run and the minute checkpoint), a trim never runs `VACUUM`
or a checkpoint under the metadata lock: both hold it while the file is rewritten, and a reader on
the log can make them wait. Such a pass works to the **used size**, the pages that hold data (the file
less its free pages), not to the file's length. The pages its deletes free are reused by later
writes, so the used size comes under the share while the file keeps its length. Only `barca gc`
rewrites the file (`VACUUM`, not while a run is alive) and shortens it. The write-ahead log is not
counted: only a checkpoint shrinks it, and deleting history cannot.

A CLI command (`barca get`, `barca run`) keeps what it did before: its check may wait for the
lock, and compacts with a `VACUUM` when no run is alive, which lets it delete less history.

**A server removes history beside its own runs** (0.51.2, #1082; orders 3 and 4: old results,
old runs and their logs). Its runs are all in its process, so before each batch the pass asks
what they hold and leaves it: every result row a run that is running or queued wrote, and every
old result whose run hash a live run has decided on. A run that is queued reads nothing until
it starts. Before 0.51.2 these tiers waited for a moment with no run running or queued, which a
busy server never has.

The pass still removes no history, and says `live_run`, in two cases: a row is `running` that is
not one of the server's own runs (left by another process or host; its owner cannot be asked
what it reads, see `barca history --reconcile all`), or one of its runs has started and not
planned yet (`run_id` is then `unplanned`; the next pass goes on). Outside a server (a CLI
command with a time budget) nothing changes: any run running or queued, of any owner, stops
those tiers.

Known limits: a live run's later phases may have matched an old evicted result under a hash it
has not decided on yet; if that row goes first, the step is computed instead of fetched. A
laptop reading this server's ledger holds no pin here, as with `barca gc` today. The file does
not get shorter: only `barca gc` runs the `VACUUM`. Not tested: a server under sustained load.

### A long `barca gc`: what it says, stopping it, and the space it needs

On a large metadata database `barca gc` can take minutes. From 0.50.0 (#750, #754):

- **It says how far it is**, on stderr (in the server's log when the command went to a running
  `barca serve`): what the database holds against its share, each of the four steps as it
  starts and every five seconds within one, with the records cleared so far, and the rewrite
  of the file before and after:
  `[barca] gc: metadata: step 1 of 4, clearing component records of superseded results: so far
  193810 component records and 0 run reports cleared, 0 old results and 0 old runs removed`.
- **Ctrl-C stops it between two batches** (each batch is a few thousand rows). What it cleared
  is kept, nothing is evicted, the command exits 130, and the next `barca gc` goes on from
  where it stopped. The rewrite of the file (`VACUUM`) cannot be interrupted once it has
  started; it is not started after a Ctrl-C. A `barca gc` that went to a server is not
  stopped by Ctrl-C at the client: the server finishes the pass.
- **The rewrite needs free space**: the data's size again, plus a tenth and 64 MiB, on the
  filesystem `.barca/` is on (SQLite writes the data to a temporary copy first). When the
  filesystem has less, the rewrite is not started: the progress line and the summary say what
  it needs and what is free, the records are still cleared (their pages are reused, so the
  file stops growing), and the file keeps its length until a `barca gc` with enough space.
- The lines give no time estimate. On a laptop, a 498 MB database took a few seconds per step
  and 4.5 s for the rewrite; a rewrite's time grows with the data that is kept.
- **When the database dominates the disk and a rewrite cannot run** (no space, or no quiet
  window), the supported way out is `barca state reset`, which starts an empty history and
  keeps the artifacts as leftovers for `barca gc`; the next runs recompute what they need.

### Runs recorded as running that nothing is running

`barca gc` evicts only tiers 1 and 2 while another process has a run in progress, and the
online trim removes no history then. A row left `running` by a container that was replaced, or
by a machine whose volume moved here, counts as in progress, because from this machine its
owner cannot be checked. `barca gc` says which case it is: `restricted` reads `run <id> is in
progress` when the owner is seen alive, and `<n> runs are recorded as running by an owner this
machine cannot check (the first is <id>); ...` when none is. Once you know those runs have
stopped, `barca history --reconcile all` records every such row as `interrupted` in one
command (a run whose owner is seen alive is left alone and named on stderr); results, artifacts
and history are kept. `barca history --status running` lists them first.

A pass inside the server also does not wait for locks: it takes the process's metadata lock and the
cross-process lock for at most 250 ms each, and when it cannot it stops (`busy`). The deadline
starts before any lock is taken. Each pass reports the longest hold of the lock it took, waits
included (`longest_hold_ms`).

### When it stays over its share

A pass that ends over its share says why, on stderr and in `disk_usage.metadata_trim` of
`barca status --json` and of the server's status:

| `reason` | Meaning |
|---|---|
| `live_run` | The data (`used_after_bytes`) is over the share and no history was removed because of a run (`run_id` names one). In a server: a `running` row that is not one of its own runs, or a run of its own that has not planned yet (`unplanned`). In a CLI command: any run running or queued. `barca gc` in a quiet window removes it. |
| `nothing_eligible` | The data is over the share and the pass cleared no component records, run reports, old results or old runs under the current retention (the last 100 outcomes, the last 1000 runs; fixed in this release). What is left is the current working set and the history retention keeps. |
| `vacuum_deferred` | The data fits the share (`used_after_bytes` is at or below `allowance_bytes`) but the file is longer (`after_bytes` is above it), because it only shrinks through a `VACUUM`. Run `barca gc` when a pause is acceptable. |
| `busy` | The pass could not get the metadata lock within 250 ms and stopped; it tries again in a minute. |
| `needs_gc` | The database lacks an index the online pass reads through (an older format), or the pass failed. It is skipped and remembered, with the same backoff, never an error of every command; `barca gc` migrates it. A failed check for running runs counts as a running run (`live_run`, `run_id` `unknown`). |
| `null` | The file is within its share, **or** the data is over it and the pass cleared records and ran out of its time, so a later pass goes on. `null` does not say the file is within its share if `after_bytes` is above `allowance_bytes`: read `used_after_bytes` too. |

No other cause is reported: a reader holding the log and a working set larger than the share show
as `nothing_eligible` (or `vacuum_deferred` for the file's length).

A pass that freed nothing (cleared no record and did not shrink the file) is not repeated at once.
The next waits a minute, then 2, 4, 8, 16 and at most 30 minutes (`zero_progress_passes`,
`next_attempt`). The wait ends sooner when the file and its log grow by a tenth, when 200 more runs
have finished in the server after a `nothing_eligible` or `live_run`, or when `barca gc` runs.
Deciding to skip reads no database and takes no lock. The backoff and the last outcome are kept in
`.barca/gc-state.json` and survive a survey, `barca gc` and `barca gc --dry-run`.

## After `barca state reset` or `barca state restore`

The artifacts the old database named stay
on disk, and the new one names none of them (after a restore, none the restored copy does not
name). They are leftovers: the next check past the limit evicts them first, and `barca gc
--max-size off` deletes them now. Until then, putting the old database back (`barca state restore
--from <the moved file>`) uses them again; one that was evicted is computed again when it is
needed. A reset says how much stays:
`[barca] the 129 KB of artifacts under .barca/artifacts stay on disk, and no record names them now: ...`.
With a server, a result fetched from the store for a hit in the server's ledger is also a file
this machine's database does not name; evicting it costs a download.

## What you see

One line on stderr when something was evicted:

```
[barca] cache 21.4 GB over its 20 GB limit; evicted 312 files (5.4 GB): 290 superseded results, 22 local copies held by the store
```

Under `--json` the run result gains `"cache": {"size_bytes", "limit_bytes", "evicted_files",
"evicted_bytes"}` (sizes after eviction); the key is absent when nothing was over the limit. If
backups exist, `size_bytes` includes them; only budgeted bytes trigger eviction. If
everything that may be evicted is not enough, barca says so once per process:
`[barca] warning: cache working set 26 GB is larger than max_size 20 GB; results will be
recomputed often`.

An evicted result is handled like a missing artifact ("A cached result whose artifact is
missing", above), with its own wording: it is downloaded again if the store holds it, or computed
again under the same run hash, only when something needs to read it.

```
[barca] pipeline.py:features: its cached result was evicted to stay under the cache limit; computing it again
```

The step's `reason` is `evicted`. `barca status` shows the node as `stale` with reason `evicted`,
and `--dry-run` predicts `run` with reason `evicted`. A result the store holds is predicted
`cached`: it costs a download, not a recompute.

## Small results are packed

A partitioned asset writes one file per key. At 100,000 keys of a few bytes each the cost is the
number of files, not the bytes: every file takes a filesystem block and an inode, and deleting
them is one unlink each. Barca packs them, the way git packs loose objects. **This is on by
default from 0.59** for local results, and from 0.60 for local copies with an artifact store
(experimental; it was off by default in 0.57 and 0.58). To keep one file per result:

```toml
# barca.toml
[cache]
pack_small = false       # default: true
```

`BARCA_CACHE_PACK_SMALL=0` (or `false`; `1` or `true` for on) overrides `barca.toml`. With it
off nothing below happens and no command does any work for it; results packed earlier stay
packed (turning it off unpacks nothing), are read as before, and are still evicted and their
packs reclaimed. Every barca from 0.57 reads a packed result whether the setting is on or not.

With it on, a worker still writes one file per result, and later the results of an asset's keys
that are small are copied into **pack files** (`.barca/artifacts/<asset>/packs/<id>.pack`),
their rows are pointed at their place in the pack (with an artifact store the rows stay as they
are, see "With an artifact store"), and their files are deleted. Nothing is
recomputed, and a packed result is read like any other (by a step, `barca get`, `barca status`,
`barca sql`, `barca.get()`).

What is packed:

- a successful result of **one key of a partitioned asset** (not an unpartitioned asset's
  result, a sensor's or a task's),
- stored as **JSON or pickle** (parquet and CSV stay files: lazy readers open them by path),
- of at most **16 KiB**,
- whose file still holds the bytes its row records (a file changed by hand is left alone),
- with an artifact store (`BARCA_REMOTE_URI` / `[remote] uri`; new in 0.60): **this machine's
  copy of a result the store already holds** ("With an artifact store" below). A result whose
  upload has not finished keeps its file,
- not in an environment with a server (`BARCA_SERVER` / `[server] url`, also under `--local`,
  and in the server's own project when its `barca.toml` has the URL) **and no artifact store**:
  the ledger then records paths of the server's own disk, and nothing is packed.

When:

- `barca gc` packs every such result. With nothing to evict for space it packs first, also when
  `.barca/` is under its limit. When it has to evict to reach its target it evicts first and
  packs afterwards: a pack is written before the files it replaces are deleted, so packing
  needs space before it gives any back. `barca gc --dry-run` counts them and packs nothing.
- The check at the end of `barca get` and `barca run`, and after every run under `barca serve`,
  packs an asset of the command's environment once it has gathered **1,000** such results that
  were recorded at least a minute ago, within the same few seconds the eviction check may take;
  what is left goes on at the next check. It prints one line on stderr when it packed something:
  `[barca] packed 100000 small results (2.0 MB) into 25 pack files`. Results that were there
  before barca first looked are counted by the next full measurement of `.barca/` (at most a
  day later while under the limit) or packed by `barca gc`.

A pack that cannot be written (a full disk, a directory barca may not write to) is a warning on
stderr and `packs.skipped` in the JSON, never the reason a command fails or `barca gc` evicts
nothing: that asset's results stay files and the pass goes on.

A pack holds at most 4,096 results and 64 MiB, and is never changed after it is written. Results
that are current (the newest of their key) and superseded ones go into different packs, so the
superseded ones can be dropped together.

**Evicting a packed result** marks its row; the bytes leave the disk when its pack is deleted
(nothing in it is held any more) or written again without it. `evicted` lists the result by its
recorded place (`<pack>#<offset>+<length>.json`) and `evicted_bytes` counts the bytes its entry
takes in the pack. Whether the pack is written again in the same pass depends on why the pass
evicts:

- **for space** (the check after a command over the limit, `barca gc` above its target): the
  packs it took results from are written again at once, so what was evicted is what was freed.
  The check after a command does this within its few seconds; a pack whose turn did not come
  keeps its dead results until `barca gc`, or until half of it is dead.
- **otherwise** (`barca gc --max-size off`, which only drops superseded results): a pack is
  written again once less than half of its bytes are held.
- **while another process has a run in progress**, a pass may still evict superseded packed
  results, but it moves no live result: packs are only deleted, not written again.

`size_bytes` and `after_bytes` of `barca gc --json`, the `cache` report of a run and the sizes
barca remembers are what is on disk: a packed result that was marked and not yet reclaimed is
in `evicted_bytes` and not subtracted from `after_bytes`. `packs.reclaimed_bytes` is what
deleting and rewriting packs gave back.

Beside a run: nothing is packed while another process has a run in progress on this `.barca/`
(`packs.skipped` says `run <id> is in progress`), and the server keeps as files what its own runs
in flight read or are about to write. A pass first writes the pack (a temporary file, synced,
renamed), then points the rows at it in one transaction that checks again for a run and that
the pack is still there, then deletes the files. Killed at any point, it leaves every result
readable: either the rows still name the files, or they name a complete pack. What it leaves
half done (a pack no row names, a `.<id>.pack.tmp`, files whose rows now name the pack) is a
leftover of the first tier.

### With an artifact store

New in 0.60. With a store, what `barca gc` packs is **this machine's copies**. The store is not
touched: it keeps one object per result, exactly as before, and barca uploads, deletes and
lists nothing there for packing.

- A result's row keeps recording its object in the store
  (`s3://bucket/proj/default/artifacts/<asset>/<hh>/<run_hash>.json`). That is what
  `barca status`, `barca history`, `barca.materializations`, a signed URL, the metadata backup,
  a server's ledger and every other machine see, so none of them changes. Where this machine
  packed its copy is kept beside the rows, in the `mirror_packs` table of the metadata
  database, as a path relative to this environment's artifact directory.
- **Only a result the store holds is packed.** A result whose upload failed or has not finished
  (`uploads.pending`, `barca status`) keeps its file, because the upload is made from that file;
  it is packed by a pass after the upload succeeded. The check is made again in the transaction
  that records the place.
- **A packed copy is read where a file was**: a step's input, `barca get`, `-o value`,
  `--cached-only` and `barca.get(cached_only=True)` read the pack and fetch nothing. It is used
  only while its pack holds it and the digest it was packed with is the one the result is
  recorded with; otherwise barca reads the file, and fetches it from the store when it is not
  there. `barca sql` reads a store's results from the store, as before.
- **Evicting** a packed copy forgets its place, and the bytes leave the disk when the pack is
  deleted or written again (above). The object in the store stays, the result remains a cache
  hit, and the next read **fetches it as a file of its own**, which a later pass can pack again.
- **Another machine, or `barca state restore`.** A place only ever names a pack under the
  artifact directory of the `.barca/` that reads it. A database restored on a machine (or into
  a directory) that does not have the packs reads every result from the store; a database
  restored from a backup older than a pass does not know the packs, reads from the store what
  it has no file for, and its `barca gc` deletes those packs as leftovers. Nothing is computed
  again in either case.
- **With a server** ([Server Mode: a Shared Ledger and --server](/reference/server-mode/)): a laptop and the server each pack their own
  copies. The ledger records and answers with the store's objects, so a machine that takes a
  hit from it fetches one object per result, as before.
- A result recorded as a file of this machine (computed before the store was configured) is
  left as it is: it is not packed in an environment with a store, and, as before, not uploaded.
- A barca older than 0.60 opens the database as before, does not know the table, and finds no
  file for a packed copy: it fetches the result from the store, and its `barca gc` deletes the
  packs as leftovers.

A recorded path is therefore not stable: a result recorded as a file may later be a place in a
pack. `barca get` prints a file you can open either way: for a packed result it writes the
bytes out under `.barca/sql-cache/unpacked/` and prints that path; `-o value` reads the pack
directly. A step whose input needs a file (a DuckDB relation or a lazy frame over JSON keys) and
`barca sql` read such copies too. A copy is a leftover of the first tier once unused for five
minutes, **and is kept while any run is in progress** on this `.barca/` (a step may be reading
it, as it read the artifact file before the result was packed; `protected_by_reason` counts it
as `active_unpacked`). `barca status`, `barca history` and the `barca.materializations` table
show the recorded place. `barca sql` writes out the packed results of the views a query names,
one file each: a query over a view of 100,000 packed keys writes 100,000 small files there
until they are evicted. Query such an asset through `collect()` into one result when that
matters.

**Going back to an older barca.** 0.57 and 0.58 read a packed project as this version does
(seen with 0.57.0 from PyPI on a project packed by the default: `barca get` computes nothing,
`-o path`, `-o value`, `barca status`, `barca sql` and `barca.get(cached_only=True)` read the
packs, and its `barca gc` keeps them); they pack nothing more unless `pack_small` is set.
0.56 and earlier cannot read a packed result: such a barca sees a cached result whose file is
missing and computes it again when something needs it (`artifact_missing`;
`barca.get(cached_only=True)` raises `CacheMiss`). Its `barca gc` leaves pack files alone while
`.barca/` is under its limit (it counts them as `unreferenced`) and deletes them as leftovers
when it evicts leftovers: over the limit, or with `--max-size off` (seen with 0.56.0). Nothing
is corrupted; cached work is lost. Set `pack_small = false` before the first `barca gc` in a
project that may go back to 0.56 or earlier; there is no command that unpacks.

Measured (btrfs, NVMe, 2 assets of 100,000 keys, a 20-byte JSON result each):

| | one file per result | after `barca gc` |
|---|---|---|
| files under `artifacts/` | 200,000 | 50 |
| disk use of `artifacts/` (`du -sh`) | 782 MB | 31 MB |
| the bytes themselves (`du --apparent-size`) | 3.8 MB | 31 MB |
| `barca gc`: the pack pass | | 14.8 s (17.8 s for the whole command) |
| `barca get` of both assets, everything cached | 0.43 s | 0.38 s |
| reading one value (`barca get a --partition k=54321 -o value`) | 0.12 s | 0.12 s |
| `rm -rf` of a copy of `artifacts/` | 6.5 s | under 0.01 s |

On a smaller project, 2 assets of 20,000 keys (same machine, one run each): 40,000 files and
157 MB become 10 files and 6.1 MB in a `barca gc` of 5.0 s; a cached `barca get` of both (0.1 s)
and reading one value (0.06 s) are the same before and after. Without `barca gc`, the first
command that computed something more than a minute after those results were recorded took
3.1 s where it takes 0.85 s with `pack_small = false` (2.4 s of it the pack pass, which packed
all 40,000 and printed its line); the one after took 0.64 s. A command that computes nothing
packs nothing.

A pack is larger than the bytes it holds: each result has a header line of 138 bytes (its run
hash and digest), which for 20-byte results is most of the pack. The gain is in files and
filesystem blocks.

## `barca gc`

`barca gc` runs the same eviction now, and packs small results unless `[cache] pack_small` is
off ("Small results are packed"):

```bash
barca gc --dry-run              # what would be evicted, per tier, and what it leaves
barca gc                        # evict now, down to 80% of max_size
barca gc --max-size 5GB         # a one-off tighter budget
barca gc --max-size off         # no limit: every leftover and superseded result, nothing else
barca gc --json                 # {size_bytes, limit_bytes, target_bytes, after_bytes, tiers, evicted, failed, held, packs, ...}
```

`packs` in the JSON is what the pack pass did: `packed_results` and `packed_bytes` (results
moved into packs; under `--dry-run`, how many would be), `packs_written` (new packs and packs
written again), `packs_rewritten`, `packs_deleted`, `reclaimed_bytes` (given back by deleting and
rewriting packs) and `skipped` (why results that would be packed were left as files: a run in
progress, a pack that could not be written; `null` otherwise and when packing is off). The text
output says the same in a line: `packed 200000 small results (4.0 MB) into 50 pack files`.

GC JSON keeps `size_bytes` and `after_bytes` as physical totals including backups.
`budget_before_bytes` and `budget_after_bytes` exclude `backup_bytes`; the limit and 80%
target apply to those budgeted bytes. Human output labels backups as outside the budget.
`barca doctor` reports `budget_bytes`, `backup_bytes` and physical `size_bytes` in its
cache-size check. Excluding backups is not a free-space guarantee: they still occupy disk.

`--dry-run` lists exactly what `barca gc` then deletes (the same order, from the same
measurement), unless something changes in between. With the limit `off`, `barca gc` evicts every
leftover and superseded result, which never costs a recompute of anything current. `--env NAME`
evicts only that environment's results (leftovers are shared; every environment's rows decide
which files are named). A file that cannot be deleted is skipped with one warning; `barca gc`
exits 3 only when a metadata DB cannot be read.

In a project where `barca serve` is running, `barca gc --server=project` is run by the server (`POST /gc`): the
command sends its flags over the project's socket and prints the server's result. The eviction
then takes its turn with the server's own writes instead of waiting on the database lock from
outside, where behind a server that was recording runs it could wait 60 seconds and fail
([Server Mode: a Shared Ledger and --server: In the server's own project](/reference/server-mode/#in-the-servers-own-project-the-project-socket)). The server knows what its own runs
in flight hold, so it protects those results one by one, where a second process beside a run
considers only leftovers and superseded results (`restricted` in the JSON). `barca gc --local`
evicts in the command's own process as before; `barca gc --server URL` asks another server to
evict its own cache. A `--read-only` server refuses (exit 2).

When `barca gc` cannot get down to its target, a `held by:` line says what holds the rest, and
`held` in the JSON lists it, largest first, as `{what, bytes, evictable}`: `results` (files a
result names), `unreferenced` (files none names, kept for now), `metadata` (the metadata DBs),
`db_copies` (databases reset and restore moved aside), `backups` and `other`. The DBs, their
moved-aside copies and the backups are never evicted (`evictable: false`); delete a
`metadata.db.reset-<UTC>` yourself once you no longer need to undo the reset:

```
nothing to evict: 355 KB budgeted of 1 KB
0 B metadata backups outside the budget; 355 KB physical total
held by: 115 KB metadata databases (never evicted), 111 KB databases moved aside by state reset/restore (never evicted; delete them once you no longer need to undo), 2 B other
```

## How it is measured

The check after a command adds the recorded sizes of the results the
metadata DBs hold, walks everything outside the artifact directories, and applies what the last
full walk of the artifact directories found. A full walk happens when that says `.barca/` is over
the limit, at least once a day, and under `barca gc`. The check under the limit takes about 2 ms
on a small project and about 0.1 s with 100,000 results recorded. Eviction after a command stops
after 5 seconds; what is left waits for the next command. When eviction cannot get under the
limit, the check does not plan again for 10 minutes unless the size grows.

A full walk reads the metadata DBs 20,000 rows at a time and lets go of barca's lock between
them, so runs, and `barca serve`'s other requests, go on while it reads; under `barca serve` it
runs on a thread of its own. A result whose file the walk found is not looked at again. One
full walk of a `.barca/` runs at a time in a process: a check that finds one under way (a run
that ends while `barca serve` walks) skips its own, and the walk under way records the size.
With 465,000 artifact files and 2.8M recorded results a full walk takes minutes on a cold
filesystem cache.

## Read times

"Least recently read" is the `last_read_at` of a result: set when a step is given
it as an input, when `barca get` returns it, and when a `barca sql` query names its view. File
access times are not used (most filesystems do not keep them). A key of a partitioned asset
with 256 keys or more whose `last_read_at` is less than an hour old keeps it: a run that reads
200k cached keys does not write 200k rows, and an hour does not change which results are the
least recently read.

Known limits:

- Sizes are file lengths, not the blocks the filesystem allocates.
- barca reacts to its own limit only: it does not evict because something else filled the disk,
  and a run that writes more than the free space fails with the operating system's error.
- A run in another process that has just decided a superseded result is cached (an older run
  hash it went back to) can find it gone while it reads it; it is then computed again.
- Eviction deletes no `materializations` rows. Only trimming the metadata database does ("The metadata database").

See also: [The Cache](/reference/cache/), [Where Things Live](/reference/layout/), [Remote Storage](/reference/remote-storage/), [CLI Contract](/reference/cli-contract/).

---

*The same text is in your terminal: `barca docs disk`.*
