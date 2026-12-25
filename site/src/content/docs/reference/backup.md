---
title: "Metadata Backups"
description: "Backups of the metadata database in the store, barca state backups and barca state restore, and how a server's backups differ."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/backup.md
---

<!-- Generated from crates/barca-cli/docs/backup.md (barca docs backup). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

With a store configured, barca backs up its metadata database, the record of what is cached, so
you can put it back after losing a disk or a machine. Below: when backups are taken, what one
contains, what `barca state backups` lists and `barca state restore` does, and how a server's
backups differ. The store they go to is [Remote Storage](/reference/remote-storage/).

## When backups are taken

Each machine works on its own `.barca/metadata.db`, and it is the truth for that machine:
nothing is ever downloaded before a run. With a store configured by `[remote] uri` or
`BARCA_REMOTE_URI`, the database is backed up:

- by `barca get` and `barca run`, on a routine checkpoint when the run recorded something
  since the last backup, and once when the run ends. A run that recorded no new result takes no
  backup at its end: nothing failed or was uploaded, and every step it ran was a sensor whose
  value the store already held (a warm `get` whose data did not change). Its run row goes with
  the next backup;
- by `barca serve`, at its routine interval when the database changed, and once when it shuts down
  (not with `--read-only`).

Routine checkpoints default to one minute. Set `[remote] backup_interval = "1h"` or
`BARCA_BACKUP_INTERVAL=1h` to limit routine work to once an hour per database. The environment
variable overrides TOML. Values are positive whole seconds, optionally suffixed `s`, `m`,
`h` or `d`, or `off`; surrounding whitespace is ignored. Empty, zero, negative, fractional,
compound, overflowing or unknown durations, and non-string TOML values, are usage errors
(exit 2). Restart the server after changing the setting.

### Return before the final backup

Opt in with `[remote] defer_backup = true` or `BARCA_DEFER_BACKUP=true` (experimental,
default `false`). After a successful local `get` or `run` has recorded its result and
confirmed its artifact uploads, it writes a durable backup request and returns without
taking or uploading the final metadata copy. An in-flight checkpoint is stopped; completed
local copies remain retryable. The request is retried before the next local pipeline
command records its own run row or starts its workers, even if it disables deferral. A no-op
follow-up may skip its own backup, so the earlier snapshot must not contain it as running.
The next command may wait for the earlier backup. There is no background daemon: if no later pipeline command
runs, the deferred backup stays on this machine. Inspection commands and dry runs do not
retry it. Server-owned runs retain their existing cadence and shutdown backup.

Failures and cancelled runs use the usual final backup. A failed/cancelled retry keeps its
request. Requests coalesce per source ledger; completing an older request cannot clear a
newer one. Reset/restore records the moved ledger's alternate name before moving it, so a
request cannot be acknowledged against its replacement. A pre-restore file with a pending
request is preserved under a unique name rather than overwritten by another restore.
Deleting the source ledger manually can make its request impossible to complete.

The environment variable overrides TOML and accepts `true`/`false`, `yes`/`no`, `on`/`off`
or `1`/`0`, case-insensitively. Other values and non-boolean TOML values are usage errors
(exit 2). The successful command prints a deferral notice on stderr; its existing JSON
result describes the completed computation and artifact publication, not a confirmed
metadata backup. Requests contain source paths and run ids, not credentials, in
`.barca/backups/.deferred-db-<device>-<inode>.json` (inside the named environment when used).

### Checkpoint copies

A checkpoint of a run is a copy of the database and its upload. Both run beside the run,
which goes on recording steps; together they may take 11 minutes, and no other checkpoint
starts while one is under way. The copy is of the database as it was at one moment (see "What
a backup is"), so a result recorded while it is taken is in the next checkpoint, not in half
of this one. Up to 0.57 the run recorded nothing while a copy was taken, the copy had 60 s,
and every commit beside it started it again at page one (`[barca] metadata backup restarted 1
time(s)`): the run's own bookkeeping commits at each phase it prepares, and so does every
other barca command on the project, so on a database of gigabytes, whose copy takes longer
than a phase, no checkpoint reached the store and the backup at the end sent all of it. Up to
0.53 the copy and the upload shared 10 s.
When the last step has finished and the run still waits for the store to confirm 1000 uploads
or 256 MiB, one more checkpoint is taken at once, whatever the interval (not with `off`): its
upload runs beside the artifact uploads, so the backup at the end has little left to send. A
checkpoint still under way when the run has recorded everything is waited for, and the backup
at the end then sends the pages that changed since it (stderr says `still backing up the
metadata DB` every few seconds meanwhile). Up to 0.57 it was stopped and what it had uploaded
was thrown away: the backup at the end sent those pages again, or the whole database. A
cancelled run stops it, as does a server's run, whose backups are the server's.

Server timer ticks, recorder checkpoints and the end of server-owned runs share one limit
before copying, hashing or uploading. Attempts consume the interval even on failure; skipped
requests retain dirty progress for a later checkpoint. Missed ticks are skipped. A server
restart retains the previous attempt time. `off` disables routine copies and retries, while
standalone commands' final backups and the server's graceful-shutdown backup remain enabled.
Final attempts bypass the interval and update its timestamp. An abrupt kill cannot promise
a final backup, and graceful shutdown retains its bounded backup budget.

**0.36.0 upgrade:** rapid consecutive served-run completions no longer force separate backups.
A completed served run can be recorded locally without yet being in the remote metadata
backup. Standalone final backups retain the behavior described above.

From 0.58, consecutive checkpoints in one process can clone the last local snapshot and
copy and checksum only committed changed pages. The first checkpoint after a restart, lost
WAL evidence, or an unsupported filesystem retains the full-copy fallback. From 0.52,
uploads send only pages changed since the newest backup the store holds ("Changed pages"
below). A whole copy is still uploaded for the first backup, after many changes, and at the
end of a long chain of changed-page backups.
Five local copies each represent the whole database; filesystem clones may share unchanged
blocks. Without that sharing they occupy five times its size, in addition to the live
database, WAL and temporary copy (a sixth is kept while none of the five newest has been
uploaded: the newest one the store holds). A longer interval increases the recovery window.

A machine with a server configured (`[server] url` or `BARCA_SERVER`) takes no backups, with or
without `--local`: the server is the ledger and backs up its own database ("With a server" below).

A backup whose bytes would equal the newest one is not taken. None is taken under
`BARCA_REMOTE=off`, or when only `BARCA_ARTIFACT_URI` / `[remote] artifacts_uri` name the store.

## What a backup is

The copy is taken with SQLite's online backup, a few megabytes at a time, inside one read
transaction: it is the database as it was when the copy began, with every commit up to then
and none after. Commits go on beside it, from the run and from any other process, and none
of them touches or restarts it. While it is read, SQLite cannot fold its write-ahead log
(`metadata.db-wal`) past that moment, so the log grows by what is committed meanwhile and is
folded after the copy; a server whose once-a-minute fold of the log meets a copy says so in
`GET /health` (`metadata_wal.blocker`: `active reader in this process: metadata backup`). Deadlines are checked between SQLite calls. A database that is not in WAL mode
(barca's own always is) has no such snapshot: its copy is restarted by a commit, logged as
`metadata backup restarted N time(s)`, and after three restarts taken in one step.
A backup that was killed leaves what it had staged in the backup directory (the directory of
its unfinished copy, as large as the database); the next backup of the database removes it.
The published copy has the source
database's file permissions. It is written
locally first, to `.barca/backups/<name>.db` (for a named environment
`.barca/envs/<env>/backups/`), named like `2026-10-14T18-02-11.482Z-3f9a1c2e.db`: the UTC time
to the millisecond and a suffix from this machine's host name, the database's path and the
copy's digest, so directories that share a store location never replace each other's copies.
Its sidecar is `2026-10-14T18-02-11.482Z-3f9a1c2e.json`. Names barca 0.26.0 wrote, to the second
(`2026-10-14T18-02-11Z.db`), are still listed, restored and pruned. The sidecar:

```json
{"run_id": "7f30b3e9", "rows": 412, "digest": "<sha256>", "barca_version": "0.29.0", "db_format": 1,
 "host": "laptop", "project": "/home/me/analytics"}
```

`run_id` is the run that took it (`null` for `barca serve`), `rows` the run and
materialization rows in the copy, `db_format` its metadata format, `host` and `project` the
machine and the project directory that took it (absent in a sidecar barca 0.28 or earlier
wrote; such a backup is still listed and restored, with no host). Then both files are
uploaded to `<uri>/<env>/state/backups/` (one `python -m barca._state backup` per backup), the
database either whole as `<name>.db` or as its changed pages, `<name>.pages`. Each
place keeps the five newest backups, pruned after a successful write; only files named like a
backup are ever removed by pruning. Before a local copy, barca also removes its named
staging files and staging directories carrying its ownership marker. Unmarked legacy
`.tmp*` directories and unrelated temporary files are left alone. In the store, a kept backup stored as changed pages also keeps the
backup it was taken against, and that one's, down to a whole copy. In the store, the newest backup of every *other* host and project
directory taken in the last week is kept as well (at most five of those), so a second machine
writing to the prefix cannot rotate out the first one's last backup. At the end of a run stderr says
`[barca] backed up the metadata DB (49.2 KB) to <uri>/<env>/state/backups/<name> in 0.31s`, and,
for changed pages, `[barca] backed up the metadata DB (604 MB; sent 41 KB of changed pages) to
<uri>/<env>/state/backups/<stem>.pages in 2.10s`.

New backup digests carry the algorithm prefix `sha256-pages-v1:`. Restore checks
such a digest by reading every page of the restored database and rebuilding its SHA-256
page-tree root, independently of any local checksum index. This applies to whole copies
and rebuilt changed-page chains. A mismatch or unknown algorithm prefix refuses that copy
before replacing the current database. Existing unprefixed SHA-256 sidecars remain readable.

The database (or its changed pages) is uploaded before its sidecar, so an upload that is
killed between the two leaves a backup in the store without one. `barca state backups` lists
it with no rows, run, digest or host (`null` in JSON). A whole copy in that state still
restores with `--from`: it gets the check under "Restoring a backup" below (a truncated
copy fails it), with no digest to compare. Changed pages without their sidecar cannot be
rebuilt, and restoring them is refused with nothing changed.

The first local copy builds a page checksum index. Within the same process, later copies
clone the immutable local backup and read only the validated committed WAL frames and
changed pages. A missing/reset WAL prefix, changed base or unusable index takes a full
online copy instead; a filesystem without copy-on-write cloning uses that path too.
The disposable index is `.barca/backups/.backup-page-index/` (inside the environment's
backup directory for a named environment). A large retained WAL is checkpointed before
publication only while its snapshot boundary can be proved; a competing commit invalidates
rollover evidence. Restarting a command rebuilds the process-local evidence.

### Changed pages

The local copies in `.barca/backups/` are always whole. The store gets the whole copy when it
holds no earlier backup of this machine's, and otherwise the pages that differ between the
newest local copy whose upload the store confirmed and the new one (SQLite pages), in `<name>.pages`, with a
sidecar whose `delta` object says how to rebuild the database:

```json
{"run_id": "7f30b3e9", "rows": 413, "digest": "<sha256-pages-v1:root>", "...": "...",
 "delta": {"base": "2026-10-14T18-01-10.907Z-3f9a1c2e.db", "base_digest": "<sha256-pages-v1:root>",
           "page_size": 4096, "pages": 9, "size_bytes": 633339904, "depth": 1,
           "chain_bytes": 36940}}
```

`base` is the backup the pages apply to (a whole copy or itself changed pages), `pages` how
many the file holds (the file lists each page's number, then its bytes), `size_bytes` the size
of the database they produce, `depth` how many changed-page backups lead back to a whole copy,
and `chain_bytes` their total size. A whole copy is uploaded instead when:

- the store does not hold that backup with the digest it was taken from (the first backup, a
  store that was pruned or wiped, another page size). A backup whose upload failed or was
  stopped is passed over: the pages are compared with the newest one that was uploaded, whose
  local copy is kept until a newer one is confirmed. Up to 0.53 the comparison was with the
  previous copy, uploaded or not, so after one failed upload the next backup sent the whole
  database again;
- more than half of the database's pages changed (a quarter up to 0.57: one from-scratch run
  of 144,761 steps changed 52% of the pages of a 1.9 GB database, and 19 to 32% between two
  checkpoints 10 to 50 s apart, so most backups of a busy run were whole copies);
- the previous backup is already 20 changed-page backups from a whole copy;
- the changed pages since the last whole copy would add up to more than the database.

The backup a command ends with is the one the command waits for, so its limits are wider and
the whole copy that starts a new chain is left to a checkpoint, which uploads beside a run: it
sends changed pages up to nine tenths of the database's pages, on a chain of up to 40, whose
changed pages may add up to twice the database. Restore therefore applies at most 40
changed-page backups and downloads the whole base plus at most twice the restored database's size in changed pages. If the database has shrunk, that base can be larger than the
restored database.

Comparing pages reads the new local copy and the one it is compared with once more, on top of the whole copy
and its hash.

An older barca (0.51 and earlier) sees only the whole copies in the store: it does not list,
restore or remove `.pages` files. Its pruning keeps its own five newest whole copies and can
remove one that changed-page backups depend on; those are then refused by `barca state restore`
(below) and pruned by the next backup that is not kept with them.

A backup that does not reach the store never fails the run. At the end of a run it is a warning,
`[barca] warning: the metadata backup was not uploaded: backup to <store> failed: <why>; the run
is recorded on this machine, a copy is in .barca/backups, and the next backup uploads it`, the
exit code stays 0 and the run JSON's `uploads.error` says `backup to <store> failed: ...`. The
local copy carries a `<name>.unsent` marker until the store confirms it, and the next backup
uploads it even if nothing changed. Minute checkpoints that fail print one warning per run, after
three in a row.

## Listing backups

List the backups, newest first, local and in the store merged:

```bash
barca state backups
barca state backups --json
```

```
#  NAME                                  WHERE  SIZE     ROWS  RUN       HOST
1  2026-10-14T18-02-11.482Z-3f9a1c2e.db  both   49.2 KB  412   7f30b3e9  laptop (this machine)
2  2026-10-14T18-01-10.907Z-3f9a1c2e.db  both   48.6 KB  401   7f30b3e9  laptop (this machine)
```

`where` is `local`, `store` or `both`; `agree` (JSON) says whether both copies have the same
size and digest (`null` with one copy). `size_bytes` is the size of the database, also for a
backup the store holds as changed pages; `base` (JSON) names the backup those pages apply to
(`null` for a whole copy in the store, or none). `host` and `project` (JSON) say who took it, and
`mine` whether it was this host and project directory (`null` for a backup from barca 0.28 or
earlier). The `HOST` column shows another project directory on this host as `host:/path`. A store that cannot be listed is a warning on stderr and
`store_error` in JSON; the local copies are still listed.

## Restoring a backup

Put one back, only when you ask:

```bash
barca state restore                  # this machine's newest (the newest, if it has none)
barca state restore --from 1         # the newest, whichever machine took it
barca state restore --from 2         # by index in barca state backups
barca state restore --from 2026-10-14T18-01-10.907Z-3f9a1c2e
```

Stop `barca get` and `barca run` in the project first. `restore` copies the chosen backup next
to the database (the local copy when there is one, else the store's) and checks it before
touching anything. A backup the store holds as changed pages is rebuilt first: from the newest
whole copy its chain reaches (a local copy with the digest the chain expects, else the store's),
each `.pages` file is downloaded and applied in order, and the result must have the digest the
chosen backup's sidecar records. A link that is missing (in neither place), a `.pages` file that
is damaged or does not match its sidecar, and a rebuilt file with another digest are refused
like any copy that fails the check, naming the link, with nothing changed. The check is then: a whole SQLite file, `PRAGMA integrity_check` answering `ok`, barca's `runs`
and `materializations` tables, and a metadata format this barca can use (an older one is
migrated). Then the current database, its write-ahead log folded in, moves to
`.barca/metadata.db.pre-restore` (replacing an older one) and the copy takes its place. One line
on stderr says what happened:
`[barca] restored 2026-10-14T18-01-10.907Z-3f9a1c2e.db from the local copy (.barca/backups/...), 401 rows,
taken by run 7f30b3e9; the database it replaced is .barca/metadata.db.pre-restore`.
With `--json`, stdout also gets `{restored, from, source, pre_restore, rows, run_id, host,
project}`.

Without `--from`, `restore` takes this machine's newest backup (same host and project
directory), and says so when newer ones came from elsewhere:
`[barca] restoring this machine's newest backup, 2026-10-14T18-01-10.907Z-3f9a1c2e.db (#3); the
2 newer ones were taken by desktop. barca state restore --from 1 restores the newest`. With
none of its own (a fresh machine taking over), it takes the newest and names who took it.

- No backup at all, an unknown `--from`, or a copy that fails the check: exit 2, nothing changed.
  A copy that fails names the next newest (`barca state restore --from 3`).
- A copy written by a newer barca in a format this one cannot use: exit 2; upgrade.
- `barca serve` running on this environment (it holds `.barca/serve.lock`): exit 3, naming the
  server's pid, host and address; stop it first. This is checked by the lock, not by the
  server's socket, and `--local` does not apply to it.

To undo a restore, with no barca command running, put the kept file back:

```
mv .barca/metadata.db.pre-restore .barca/metadata.db
rm -f .barca/metadata.db-wal .barca/metadata.db-shm
```

## Starting over: `barca state reset`

Experimental. When the metadata database cannot be used
(the UI says `Can't load pipeline: Database error: ...`, a format this barca cannot migrate, a
corrupt file), or you want an empty history, reset it. Nothing is deleted:

```bash
barca state reset                    # asks first in a terminal
barca state reset --yes              # no question; required when stdin is not a terminal
barca state reset --yes --json       # {database, moved_to, moved, undo}
```

The database and its `-wal` and `-shm` move to `.barca/metadata.db.reset-<UTC>` (and
`<that>-wal`, `<that>-shm`) in the same directory, and an empty database takes its place. Run
history, cache records, partition keys and schedule pauses start over, so the next `get`
recomputes what it needs. A database that cannot be opened moves as it is. One line on stderr
says what moved and how to undo it:
`[barca] reset the metadata database: the old one is .barca/metadata.db.reset-2026-10-20T18-02-11.482Z, .barca/metadata.db is new and empty. Undo: barca state restore --from .barca/metadata.db.reset-2026-10-20T18-02-11.482Z`.

Artifacts are left on disk, and a second line says how much:
`[barca] the 129 KB of artifacts under .barca/artifacts stay on disk, and no record names them now: the cache size limit evicts them first, barca gc --max-size off deletes them now, and until then the undo above brings them back`.
No record names them, so they are the first thing the cache size limit evicts ([Disk Use](/reference/disk/)); `barca gc --max-size off` deletes them now. The same holds after `barca
state restore` for the artifacts the restored copy does not name. The moved-aside databases
themselves are never deleted: remove a `metadata.db.reset-<UTC>` yourself when you no longer
need it (`barca gc` lists them under `held` as `db_copies`).

- Not in a terminal without `--yes`: exit 2, nothing changed.
- A run in progress on this machine (`running` in `barca history`, its process alive): exit 3,
  naming the run.
- `barca serve` running on this environment: exit 3. Reset from its UI instead (the **Reset
  database** button, on the error panel of a database it cannot use), or `POST /state/reset`: the server
  refuses it with 409 while one of its runs is pending or running, and with 403 under
  `--read-only`.

To undo, with `barca serve` stopped, restore the moved file: `barca state restore --from
.barca/metadata.db.reset-<UTC>` checks it and puts it back (the empty database it replaces moves
to `metadata.db.pre-restore`). `--from` takes the path of any barca database file.

## A wiped laptop or a fresh container

Clone the project, set the same `BARCA_REMOTE_URI`
and credentials, and run `barca state restore`: it lists the store's backups (shown as `store`)
and fetches the chosen one. That is the only time a database comes down from the store. After
it, `barca get` serves cached results from the bucket.

## Two machines on one store

Two machines on one store with no server is not supported. Each backs up to the same prefix
and the five-copy retention interleaves their histories; nothing coordinates them. Use a server
(RFC-0007) to share state, or give each machine its own `[remote] uri`. barca notices: when a
backup finds that another host (or another project directory) took a backup after this one's
previous backup, or `barca state backups` lists one newer than this machine's newest, stderr
gets one warning per command:
`[barca] warning: <store> also holds backups from desktop (the newest 2026-10-14T18-05-00.120Z-9c1d2e3f.db), taken after this machine's own: two machines are backing up to one store, and nothing coordinates them. barca state restore picks this machine's newest backup unless given --from. To share state between machines, use a server (barca docs server-mode); otherwise give each machine its own [remote] uri`.
A machine with no backup of its own yet (one restoring another's) is not warned; once both
write, both are. Pruning keeps each machine's newest backup, and `restore` without `--from`
picks this machine's, so neither loses its last copy to the other.

## Upgrading from the shared history

barca 0.26.0 removed `optimistic` mode: `[remote] state`,
`[remote] state_uri`, `[remote] push_retries`, `BARCA_STATE`, `BARCA_STATE_URI`,
`BARCA_PUSH_RETRIES`, the pull before each run and the conditional push after it, and the
`metadata.db.prev` copy a pull kept. A `barca.toml` or environment that still sets one of them
is a usage error (exit 2) naming the setting, even under `BARCA_REMOTE=off`: remove it. A single
machine gets the same protection from backups with no setting. A team that shared history
through the bucket moves to a server. Leftover local files from those versions
(`metadata.db.base`, `metadata.db.prev`, `metadata.db.pull-*`, `metadata.db.push-*`) are not
used and can be deleted.

`barca get --json` reports a result as it does without a store: a pointer
(`{"_barca_artifact": {"path", ...}}`) to the copy in `.barca/artifacts/`, and `-o value` reads
that copy. A final output that is only in the store is downloaded first.

## With a server

The server backs up its database to the store (`<uri>/<env>/state/backups`, `barca docs
remote`); the machines that use it take no backups, with or without `--local`, and print no
`backed up the metadata DB` line. A client's history that matters is on the server, and a
client's copies in the server's backup set would rotate the server's own out of it and be
candidates for a restore of the server. Backups barca 0.29.1 and older took on a client stay
in the store (pruning keeps every machine's newest; `barca state backups` lists them with their
`host` and `project`), and you can delete them there. `barca state restore` without `--from`
on the server takes the server's own newest and names any newer ones a client took; on a server
with no backup of its own (a new host) it takes the newest and names who took it, so check
`barca state backups` and pass `--from` with the server's.

See also: [Remote Storage](/reference/remote-storage/), [Server Mode: a Shared Ledger and --server](/reference/server-mode/), [Where Things Live](/reference/layout/), [CLI Contract](/reference/cli-contract/).

---

*The same text is in your terminal: `barca docs backup`.*
