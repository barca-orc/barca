---
title: "Where Things Live"
description: "The project root, the .barca/ directory, concurrent runs, killed runs and upgrading."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/layout.md
---

<!-- Generated from crates/barca-cli/docs/layout.md (barca docs layout). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

Everything barca keeps is under `.barca/` in the project root. Below: where that root
is and what the directory holds, what happens when several barca processes share one project,
what a run records while it goes and after it is killed, and what an upgrade recomputes.

## Where things live

```
.barca/metadata.db                          run history and materialization records (a local libSQL database)
.barca/artifacts/<asset>/<hh>/<run_hash>.<ext>    one file per result
.barca/artifacts/<asset>/packs/<id>.pack          small results of the asset's keys, packed (`[cache] pack_small`, on by default) (`barca docs disk`, "Small results are packed")
.barca/envs/<env>/                          the same layout for a named environment (`barca docs cache`, "Environments")
.barca/backups/                             with a store: the five newest backups of the metadata DB (`barca docs remote`)
.barca/evaluate/g<unix seconds>/            the scratch state of `barca evaluate`: its own database, results and the given values, deleted by later evaluations (`barca docs evaluate`)
```

Every other entry barca writes under `.barca/` (locks, `serve.sock`, `servers/`, `run-owners/`, `staging/`, `sql-cache/`,
`range-cache/`, `live-logs/`, `branches/`, `inspection-cache/`, `auth/`, `gc-state.json`, the
files `state restore` and `state reset` move aside, a batched call's `.batch-*` directory), who
owns it, when it is removed and whether `barca gc` evicts it or the size budget counts it, is the
table in `specs/interfaces/dot-barca-layout.md`, the one owner of the layout; the site's
configuration page points there too. Delete nothing by hand to force a recompute: use
`--refresh` ([Forcing a Recompute](/reference/refresh/)).

`<asset>` is the asset's file and name (`pipeline.py--sales`) and `<hh>` the first two characters
of the run hash. Every partition of an asset shares its directory, since the partition key is part
of the run hash; the 256 `<hh>` directories keep each one small. A pinned upload is under
`<node>/<run_hash><ext>`, the partition key included ([barca pin and unpin](/reference/cli/pin/)).

A worker writes one file per result. Unless `[cache] pack_small = false` (it is on by default
from 0.59, in a project with no artifact store and no server), `barca gc`, and the check after
a command once an asset has 1,000 of them, later copies the small JSON
and pickle results of a partitioned asset's keys into pack files and deletes their files; such a
result is recorded as its place in the pack,
`.barca/artifacts/<asset>/packs/<id>.pack#<offset>+<length><ext>`, which is not a file. Every
barca command reads it there, and `barca get` gives you a file for it. With an artifact store
the recorded path stays the object in the store, and it is this machine's copy that moves into
a pack ([Disk Use: With an artifact store](/reference/disk/#with-an-artifact-store)). Do not read
`artifact_path` from the database and open it yourself.

`<ext>` is `.json`, `.pkl`, `.parquet` or `.csv` (see [Output Formats and Types](/reference/types/)). An artifact's path
names the computation, not the bytes: the run hash covers the step's code and inputs, so the same
step with the same inputs always writes the same path, and computing it again overwrites the file
([Run Reports and Missing Artifacts: Recompute byte checks](/reference/artifacts/#recompute-byte-checks)). To keep artifacts and a backup of the history in a bucket, set
`BARCA_REMOTE_URI` and your cloud's credentials ([Remote Storage](/reference/remote-storage/)).

`.barca/` lives in the **project root**: the nearest directory at or above the one you run barca
from that holds a `barca.toml`. Without a `barca.toml` above you, the current directory is the
root. Barca changes into the root before doing anything, so:

- running from a subdirectory reads and writes the same cache as running from the root
  (`cd sub && barca get out ../pipeline.py` is a cache hit after `barca get out pipeline.py`);
- file arguments are read relative to where you typed them, and node ids are relative to the
  root, so `pipelines/p.py:out` is the same id from any directory;
- steps run with the root as their working directory, so `Path("data.txt")` inside a step means
  the root's `data.txt` wherever you invoke barca;
- stderr says `barca: project root: <path>` whenever the root is not the current directory;
- the project root is the boundary of the dependency cone ([The Run Hash: Not followed](/reference/hashing/#not-followed)).

Put an empty `barca.toml` at the top of a project to anchor it. Barca records the metadata
format version and refuses a database it does not support rather than rebuilding it
(`specs/interfaces/metadata-schema.md`).

## Concurrent runs

Several barca processes can run in one project at once (parallel scripts or agents, `barca serve`
alongside the CLI). The metadata DB is a single-file database that one process writes at a time,
so each process holds a short lock on it (`.barca/metadata.db.lock`) for each of its operations
on it, and releases it while your Python runs. Processes queue instead of failing, and take
turns: a process that finds the lock held marks the lock file (its modification time), and the
process holding it lets the next one in before its own next operation. The read commands
(`status`, `history`, `stats`, `logs`, `doctor`, and what `sql` reads) do not take the lock at
all: they read the database in place, beside a run's writes, and neither wait for one nor hold
one up. A process that writes keeps one connection to the database for as long as it runs and folds
the write-ahead log (`metadata.db-wal`) into `metadata.db` when its command ends: with no other
process on the database, `metadata.db-wal` and `metadata.db-shm` are then gone. A read command
only reads, so it cannot fold or delete them: after it, an empty `metadata.db-wal` (0 bytes,
or a log another process's writes are still in) and a `metadata.db-shm` (32 KB) stay beside the
database until the next command that writes ends. They hold nothing `metadata.db` lacks when
the log is empty, they are counted in `.barca/`'s size, and deleting them by hand while no
barca process runs is harmless. If a
process waits more than 60 seconds for the lock you get an error that names the lock file and
the process holding it at that moment (`held now by pid 4312 (barca serve ...)`, read from the
kernel's lock table on Linux; elsewhere the error says the holder could not be named, and when
the table does not name it, a process outside this container or on another machine that shares
the directory, the error says that);
an `... File is locked by another process` error means something outside barca (a DB browser, a
backup tool, an older barca) has `.barca/metadata.db` open.

A command typed in a project where `barca serve` is running does not queue on that lock: it
finds the server by its socket, `.barca/serve.sock`, and the server does the work (`get` and
`run` join its queue, `gc` runs inside it; [Server Mode: a Shared Ledger and --server: In the server's own project](/reference/server-mode/#in-the-servers-own-project-the-project-socket)). `--local` runs the command in its own process, and then it waits on the lock like
any second process. `BARCA_TRACE_TIMING=1` prints, at the end of a `get` or `run`, how often the
process had to wait for the lock, for how long in total and at most:
`[trace] metadata db opens 4, lock waits 2 (total 31.5ms, longest 20.1ms)`. Every command also
prints how often it held the lock itself, for how long in total and at most (the longest
another process can have waited for it):
`[trace] metadata lock holds 8 (total 9.2ms, longest 6.0ms)`.

If a required database write fails, the command reports an infrastructure error (exit 3) and
records no new outcome; what was already recorded stays. With an artifact store, a refresh in
one process can replace an artifact another process is reading: the path names the computation,
not the bytes. What an upload records in that case is specified in
`specs/interfaces/artifact-upload-receipts.md`.

## While a run is going, and after one is killed

A run records each completed step in `.barca/metadata.db` while it runs, normally within about
half a second (with an artifact store, once its upload is confirmed). The order of these writes
and how a failed write is retried are specified in `specs/behavior/cache-decisions.md`.

```bash
barca status pipeline.py        # from another terminal: steps the running get has finished are `cached`
barca history --json            # the run is `running`; `steps_executed` is the steps recorded so far
```

- **Progress.** `barca status` in a second terminal shows what a running `barca get` or
  `barca run` has finished: an asset is `cached`, a partitioned asset is `partial` with its
  `cached` / `missing` counts. A step that is still running shows its previous state.
- **A killed run keeps what it finished.** If the process is killed (`kill -9`, out of memory, a
  lost machine), the next `barca get` serves the recorded steps from cache and computes the rest.
  A step is recorded only after its artifact is completely written, so a recorded step always has
  its file. A step that finished in the last half second before the kill may not be recorded: it
  runs again. Failed steps are recorded when the run ends, so a killed run records its successes
  only.
- **A killed run stops its workers.** A `barca get`, `barca run` or `barca serve` that is
  killed outright stops nobody itself. So a barca process that runs steps has a guard: one
  more process, its own child, which `ps` shows as `barca __worker-guard`. The guard holds a
  pipe whose other end only barca has, and barca tells it the process group of every worker it
  starts. When barca is gone, however it went, the pipe ends and the guard stops those groups
  as barca's own stop does: SIGCONT, SIGTERM, and SIGKILL 0.2 s later for what is still there.
  That ends each worker in the middle of its step (no `except` or `finally` of the step runs),
  the processes the step started, and a worker that is frozen while its `parallel()` branches
  run. Then the guard exits. Measured from `kill -9` of a `barca run` to the worker and a
  child process of its step being gone, 20 runs each: 2 ms median (54 ms at most) on macOS,
  4 ms (5 ms; the last limit below is the exception) on Linux; for a frozen `parallel()` caller and its two branches 2 ms (4 ms) and
  3 ms (6 ms); for a killed `barca serve`, 10 runs, 2 ms (6 ms) and 4 ms (10 ms). A process
  that ignores SIGTERM goes with the SIGKILL, 0.2 s later. Through 0.63.7 a worker went on
  until its step returned, and a process the step had started went on after that.

  There is one guard per barca process, not one per worker or per run: a server keeps its
  guard for all its runs. Barca starts it half a second after it starts its first worker, and
  a command that is over by then starts none, so a short run does not pay for it (a run of
  one 0.8 s step used 2 to 13 ms more CPU on Linux and 5 to 9 ms more on macOS with the guard
  than without, over two sets of measurements, once per barca process; on Linux it also took
  about 5 ms longer; the guard holds about 0.5 MB of memory of its own on Linux
  and 2 MB on macOS). A barca that exits by itself, Ctrl-C and SIGTERM included,
  ends its guard and waits for it: no guard is left behind, running or as a zombie, also where
  process 1 does not reap (a container whose entrypoint is `barca serve`). The guard is in a
  process group of its own and ignores SIGINT, SIGHUP, SIGTERM and SIGQUIT: only the end of
  its pipe ends it.

  Limits: a barca that is killed within half a second of starting its first worker has no
  guard yet, and its worker goes on until its step returns, as before; a process a step
  started in a session or process group of its own
  (`subprocess.Popen(..., start_new_session=True)`, a daemon) is not in the worker's group and
  goes on; with its guard killed (`kill -9` of the guard's pid) a barca is unguarded until it
  starts its next worker, which starts a new guard; a guard that is itself stopped (SIGSTOP,
  a debugger) when barca is killed acts when it is continued, on the process groups it was
  told, and if a worker has ended by then and the system has given its id to another process
  group, that group is signalled; and nothing holds a later run of the same
  node back until the killed run's processes are gone. The pipe ends when the system has
  closed the dead barca's files, and it does that only once every thread of barca is gone: a
  thread that is in the middle of a write to disk finishes it first. With `.barca/` on Docker
  Desktop's disk, 6 of 180 kills of a `barca run` took up to 3.6 s instead of milliseconds
  for that reason (the thread that records finished steps was in `fsync`).
- **History says so.** `barca history` reports a run whose process no longer exists as
  `interrupted`, with `finished_at` and `elapsed_seconds` `null` (nobody saw it end) and
  `steps_executed` at what it had recorded. It does so as soon as the process is gone, and
  also for a run killed with its container, once a container starts again on the same
  `.barca` (see the limits below). The next `get` or `run` writes `interrupted` to the history.
  Ctrl-C and SIGTERM (a supervisor, `docker stop`) are different: the run stops its workers,
  records itself and is `cancelled` (exit 130). With an artifact store that also holds while
  artifacts upload or download or the history is backed up, and the cancelled run then backs
  its record up for at most 10 seconds; a second Ctrl-C ends that ([Remote Storage: Ctrl-C](/reference/remote-storage/#ctrl-c)).

**When a run is `interrupted`.** Only when barca can observe that the run's process is gone;
whenever it cannot, the run stays `running`. Barca looks at the process table on the same
kernel, at a marker file the process holds open (`.barca/run-owners/`) from another container on
the same kernel, and at whether the owner's kernel has shut down for a marker on a local disk
(`specs/behavior/cache-decisions.md`). Machine ids, host names and clocks decide nothing: a killed run
reads `interrupted` at once, and a suspended laptop or a stopped process (Ctrl-Z) does not make a
live run look dead.

Known limits:

- With a store ([Remote Storage](/reference/remote-storage/)) all of this holds on the machine the run is on. Newly
  committed progress is backed up every minute in healthy operation, without ending the run,
  and the final outcome when it ends; a backup is restored only by `barca state restore`.
- With a remote artifact store, an unfinished upload is never recorded as reusable progress.
  A failed upload is recorded at the end of the run as a pending upload, `unsynced` in
  `barca status` and uploaded by the next command ([Remote Storage: When an upload fails after the steps succeeded](/reference/remote-storage/#when-an-upload-fails-after-the-steps-succeeded)). A failed backup leaves local history intact and is retried;
  ticks with nothing new take no backup.
- A run that is going is shown as `running` from everywhere that sees the project directory.
  The one situation in which a history says `interrupted` for a run that is going somewhere is
  a copy of the whole disk (a cloned or restored virtual machine) taken during the run and
  started as another machine: the copy's history is a copy too, and in it the run will never
  end. And two virtual machines resumed from the same memory snapshot are one machine as far as
  anything observable goes (same boot id, same processes): if they share a project directory, a
  run killed on one is shown as `interrupted` there while its twin on the other is still going.
- What stays `running` although its process is gone:
  - a run another machine started (its row came with a restored backup), until that machine
    records it;
  - with Docker Desktop, a run killed on the host as seen from a container, and a run
    killed in a container as seen from the host: they are different kernels and the
    directory between them is not a local disk. The side the run was on shows
    `interrupted`, and once it has recorded that, so does the other;
  - a run killed with its container when `.barca` is on a Docker Desktop bind mount (which
    gives no file handle) and another container was started before the replacement, so
    that the replacement got another pid namespace number. Restarting one container gives
    the same number in practice. A named volume for `.barca` does not depend on it;
  - a run killed in a container by a restart of the machine or of Docker's virtual machine
    when `.barca` is on a bind mount from a Docker Desktop host or on a network
    filesystem;
  - a run killed by a restart of the machine when the project is on a network filesystem.
- A marker is removed by its process when its runs have ended. One left by a killed process
  stays while its run reads `running`, and is removed by a later `get` or `run` once no
  `running` run names it and it is an hour old; so is one left by a process killed between
  creating its marker and recording its run. Markers are empty files.

After verifying that the process or container has stopped, explicitly reconcile an uncertain
row with `barca history --reconcile RUN_ID --json` (`--reconcile all` does it for every row
still `running` whose owner is not seen alive, 0.50.0). This records only that row as
`interrupted` and prints it in the normal history envelope (`runs`, `total: 1`,
`truncated: false`); `--fields` and human output also work. It refuses a proven live owner,
a terminal row, an unknown id, and combining `--reconcile` with `--limit` or `--all`.
It preserves recorded step counts, successful materializations and artifacts, and leaves
unknown end time and duration as `null`. It does not stop a process. Ordinary history reads
still keep an uncertain owner `running`; reconciliation is your assertion that it stopped.
The change is local to the selected environment's metadata database.

## Upgrading

A barca release that changes how run hashes are computed recomputes the affected steps once, on
the first run after upgrading; the release notes say so (`CHANGELOG.md`, GitHub Releases).

See also: [The Cache](/reference/cache/), [Disk Use](/reference/disk/), [Discovery](/reference/discovery/), [barca status](/reference/cli/status/),
[Remote Storage](/reference/remote-storage/), [CLI Contract](/reference/cli-contract/).

---

*The same text is in your terminal: `barca docs layout`.*
