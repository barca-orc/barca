# Direction

Last updated: 2026-12-06, after v0.58.1; release milestones reconciled through 0.60.0. The pinned
[Direction issue](https://github.com/barca-orc/barca/issues/395) mirrors this file; it replaced
the roadmap issue (#344) and the adoption tracker (#108).

## What barca is

A Python asset is a function whose result Barca caches. `get` brings it up to date.
By default consumers reuse their results when the upstream bytes stay the same.
Sensors observe external data, sinks publish assets and `run` starts tasks.
See the [vocabulary audit](docs/engineering/vocabulary-audit.md) for the December
31 changes to earlier decisions recorded below.

Local commands use a transient engine. A configured project sends `get` and
`run` to its server by default. `--local` works independently and `--ledger`
selects local computation with shared storage on ordinary servers. A persistent
server also keeps automatic assets and eligible sinks fresh between requests.

## Standing non-goals

- Distributing one run across machines. A remote store holds artifacts and a backup; the server holds the ledger.
- Sharing state without a server. Two machines writing one bucket is not supported; a store without a server is one machine's backup and cache.
- Running client code through a project HTTP request. A trusted host operator
  can separately activate a reviewed snapshot during a managed drain and restart.
  See [operator deployments](crates/barca-cli/docs/server-mode.md#trusted-operator-deployments). A submitted
  graph is not that: it wires functions and SQL files the project already offers (`[server] operations`) and
  carries no code. Nor is an evaluation (`POST /evaluate`, experimental): it carries values
  for nodes the server lists (`[server] given`), computed by the project's own assets in a
  run of its own, and is not a serving layer.
- Built-in user accounts and SSO/OIDC providers. Opt-in API tokens issued and validated by
  barca are the approved 0.36.0 exception (#187); existing proxy deployments remain supported.
- More than one project root per server.
- A worker pool or engine shared across runs, and warm workers across runs. A server may deduplicate identical in-flight asset steps between its own runs (experimental, 0.39.4, #654).
- Approval gates or workflows that wait on external events.

## Now, in order

An issue's milestone is the release it ships in; the milestones below are the order.

**0.46.3, correctness fixes.** Batched stream deadlocks (#1100), remote and optional input
types (#1103, #814), loaded-runner test timing (#1096), loopback Host validation (#998),
and partition status after pinning (#1069).

**0.46.4 cleanup.** Warn about older installed versions (#672) and sensor tuples that always
report a change (#673).

**0.47.0, the run lifecycle on a server ([#944](https://github.com/barca-orc/barca/issues/944)).**
Stop and drain, restart and requeue, cancel, rerun scope and live progress (#926 to #943),
including consistent status words and route shapes. Also cache-only reads (#1085), first-cause
failure summaries (#1106), worker errors (#671), and skipped scheduled ticks (#811).

**0.47.1 cleanup.** Response compression, polling and key-explorer gaps (#1044), and freshness-gap follow-up (#974).

**0.48.0, sinks outside the step (shipped 2026-12-02).** The sink half of computed and
published (#1006, #1158): a step prepares its sinks, the run publishes them outside step
capacity, and a sink that is not published is owed. Also `timings` in the run JSON (#1160).
It took the number planned for resource bounds.

**0.49.0, computed and published, and sensors (shipped 2026-12-02).** The rest of computed and
published (#1006): a step is recorded when it is computed, the ledger reports a result only
once its upload is confirmed, and the sink staging limit is a setting. For the fixed cost of
a no-op command (#1160): on a server a request reads the sensors its scheduler polled, and
sensors are not counted against `capacity`. Resource bounds move to 0.50.0.

**0.50.0, resource bounds (shipped 2026-12-02).** Cache eviction that keeps up while runs
remain active, with protected bytes and overshoot reported (#1054); a long `barca gc` that
reports progress, stops on Ctrl-C and checks free space before it rewrites the database
(#750, #754); metadata backups and WAL checkpoints that do not starve each other, and runs
left `running` by an owner that cannot be checked named and reconciled in one command
(#1082); partition inspection that reuses validated evidence (#656). Not done, and now in
0.52.0: coordinator memory on a cold full-domain bootstrap (#655), the cold-read memory
target of #656, and removing old history while runs are active (#1082).

**0.51.0, batched calls and a share for schedules (shipped 2026-12-02).** Scheduled runs get
a share of a server's capacity (#1105); a batched call names every key outside it and can drop
them (`extra_keys="drop"`, #668), encodes its empty keys once and reports its split (#1104,
with RFC-0017 as a draft); a server's run no longer repeats a step another of its runs
finished meanwhile (#654, the third of its gaps). Three server defects its full-tier runs
found are fixed: a just-ended run read without its node summary (#1164), a drain reported
before it was recorded, and a read during `barca state restore` finding no database.
Recovered keys of a batched node (#1097) already ran in calls of the declared size: a test
pins it.

**0.52.0, time outside the steps on a server (shipped 2026-12-03).** A server removes old
history while its own runs are active, and the metadata database's share of the cache limit
and the CLI's waits on a server are settings (#1082); a backup after a small change uploads
only the pages that changed, and `get` and `run` take several targets (#1160); a served run
reports its time in the queue and waiting for capacity, a drain lets the steps running
finish, and another run's unrelated result no longer makes the next run decide every step
again (#951); Datadog step traces are sampled by `DD_TRACE_SAMPLE_RATE` (breaking) and go
through one bounded queue (#845); a run that takes over a step from a cancelled run no longer
starts it beside the cancelled attempt (#654); a cold run over many keys holds 40-45% less
coordinator heap per step (#655). Outside the stated scope: memory estimates and an opt-in
memory budget (#1152), and a tick that no longer recomputes an evicted target nothing reads
(#1129). Not done: cold work in bounded windows (#655) and the rest of #656, now in 0.57.0;
the backup still copies and hashes the whole database on this machine, and no dry run
evaluates sensors (#1160, not scheduled); a cancelled owner's work is still lost and the
handoff is not durable (#654); history removal still waits on a `running` row that is not one
of the server's own runs (#1082); #845 and #951 stay open. The last four have no release
(below).

**0.53.0, the from-scratch run, first part (shipped 2026-12-03).** For a from-scratch run of
174,000 steps (#1192): the recorder writes on a thread of its own, so recording no longer
stops steps from starting; a step goes in its upstream's phase when the coordinator can order
it there, and starts when its own inputs are done; a batched step installs each key with one
rename; a small upload is one request; the end of a run says what it waits for, and a batched
step whose calls were divided says so. Also one artifact directory per asset instead of one
per partition key, with `barca gc` removing the directories it empties (#1220 item 4), and a
cold status read that checks a partitioned node's artifacts on several threads (#656). Not
done, and now in 0.54.0: the barriers that remain (a `partitions_from` reader, a `collect()`
fan-in, the reader of a sensor, a batched step) and the wait after the last step.

**0.54.0, the from-scratch run, second part (shipped 2026-12-03).** Overlapping phases: a step
starts when the steps it reads are over, across the plan's phases (#1222), key for key through
chains and into `batch="all"`, `batches([...])` and `batches_by(f)` calls, with preparation and
the recovery of a missing input beside the running steps (#1226). The end of a run (#1227):
small uploads 64 at a time and over several helper processes, receipts recorded in batches, a
checkpoint whose upload runs beside the run and a final backup that sends what changed since
it, with a backup that no longer sends the whole database after one that did not upload
(#1160). `barca sql` opens only the views a query names (#1220 item 2, #1228). The dependency
update (#1224): `barca.toml` is read as TOML 1.1. Not done: a `collect()`, a `partitions_from`
reader and the reader of a sensor still wait for the whole of what they read, and a batched
step with `batch=N` above 1, `max_size=` or `strict=True` for every key of its input (#1192,
now in 0.57.0); each backup still copies and hashes the whole database on this machine, and no
dry run evaluates sensors (#1160, not scheduled); a failing `barca sql` query and one that
lists the views are still given every view. Not measured: a pipeline of the reported size, and
the extra upload processes against a real object store. The benchmark refresh did not ship with
it (it is in 0.55.0). The CI memory gate was raised to 20,480 KiB for this release (#1231).

**0.55.0, the 2026 time zone rules and the benchmarks (shipped 2026-12-04).** `barca serve
--timezone <name>` reads release 2026f of the zone database, from one table of bytes, which
also takes about 1.7 MB off every barca process and puts the CI memory gate back at
19,531 KiB (#1231, #1234). Every benchmark re-measured in one pass, with a scale suite
(#1236). Nothing else: the partition-scale work planned under this number is 0.57.0.

**0.55.1, cleanup inside the crates ([#1239](https://github.com/barca-orc/barca/issues/1239); shipped 2026-12-04).**
No features, and no change to CLI output, JSON keys, run hashes or the metadata schema: module
order in `barca-decide` and `barca-run`, the files and functions that grew too large split
along their seams, the parser out of the crates that only need a graph, unit tests that no
longer fail on a loaded machine, and the documents made true. Also the regression of 0.54.0
(#1237: a from-scratch run of 50,000 unpartitioned nodes spent 38 s in its steps where it had
spent 6; fixed) and a size check that counted the metadata log beside a starting worker
(#1249; fixed).

**0.56.0, opaque content ([#1205](https://github.com/barca-orc/barca/issues/1205), stages 1 to
3; shipped 2026-12-04).** barca's own model stops naming Python: the coordinator reads a trait
and nothing else of what it schedules, a step's invocation is a runtime name and a payload in
the graph and the plan, and the engine loop drives a runtime trait whose first implementation
is the Python worker pool; a fake runtime in the engine's tests runs graphs with no Python.
No surface change. The design note is in #1219; the DuckDB prototype (stage 4) and the
recomposition of the crates (stages 5 to 7) have no release yet. Also the fixed cost of a
run, which had risen between 0.39.4 and 0.51.1 (#1253): a worker starts without
`dataclasses` and `concurrent.futures` and the last steps of a wide phase are no longer
leased to one worker, so one asset is 50 ms where it was 57 (47 on 0.39.4) and 500 steps of
50 ms are 1.76 s where they were 2.18; the merge gate now checks a worker's start and a
fan-out's balance.

**0.57.0, the core at scale (shipped 2026-12-05).** barca's first promise is that a command
costs almost nothing when nothing changed. Measured again on a generated project of 200,000
steps, a no-op `get` already took 0.15 to 0.2 s on 0.56.0 (#1160: the 20 s were of 0.46.2,
with an object store and `capacity = 1`, which were not reproduced); a worker now takes at
most four sensors at a time. A cold status read stays near 30 MiB at any number of keys and
one missing artifact no longer expands every key (#656). A cold run over 200,000 keys is
loaded in windows and peaks at 1.1 GiB where it took 1.7 (#655). `barca gc` packs the small
results of a partitioned asset into pack files, opt in with `[cache] pack_small` (#1218).
The merge gate checks each. Not done, and each issue stays open: a cold run's memory still
grows with its keys, about 2.5 KiB a step (#655); status still predicts every key after a
code edit, a failed key or a change of the key set, and for a graph with an unpartitioned
asset, a task, a cutoff, a remote store or a server's ledger, and `--dry-run` does the same
(#656); an environment with a store or a server is never packed, and packing is off by
default (#1218); the backup still copies and hashes the whole database (#1160); the waits
left in #1192 were not started.

**0.58.0, the backup at the end of a run ([#1272](https://github.com/barca-orc/barca/issues/1272); shipped 2026-12-06).**
Busy checkpoints pin one committed WAL snapshot and copy/upload beside the recorder; the
final backup builds on a checkpoint instead of restarting it. Consecutive backups reuse a
copy-on-write base and versioned page checksums when the filesystem and committed-page evidence
allow it, with a full-copy fallback. Experimental final-backup deferral records a durable
request for the next local pipeline command; it starts no daemon. `barca gc --json` reports
the metadata database's composition. Also #1152 item 1 (`requested_first` leaving capacity
idle), and the two loaded-machine test fixes in #1282. Row order is in 0.59.0 below.

**0.58.1 cleanup (shipped 2026-12-06).** `barca sql -f` for several queries in one call and a failing query that
does not open every view (#1220 item 2), and the site's dependency update (#1233).
The two loaded-machine test fixes originally scheduled here shipped with 0.58.0 (#1282).

**0.59.0, the waits left in a run (shipped 2026-12-06).** A `collect()`, a `partitions_from` reader and the reader
of a sensor start on the keys that are over, calls of `batch=N` are formed as keys end, and a
split that does not copy (#1192); a dry run that evaluates sensors, so that `--dry-run`
answers "is this up to date" (#1160); packing on by default, a release after its readers
shipped (#1218).

**0.60.0, partition scale, second part.** The full prediction behind `status` and
`--dry-run` no longer holds every key (#656); a cold run decides a window at a time and
writes finished results out (#655); packs in an environment with a store (#1218). Each is
large; the release waits for the full prediction and cold-run bounds and their scaling budgets.

**After 0.60.0.** Working against a cache (#1220: a last-known SQL view for a partitioned
asset whose key source is stale, `barca try`, `barca status --disk`) and the debugging add-on
(#1276: a tool that says how two results of one step differ, #1272; then whether a batched
call's rows keep the order the step returned). They share a step run without recording it and
are designed together. Both need a design pass first and have no number.

**Not scheduled.** What is left of shared in-flight steps (#654: a cancelled owner keeps a step
only for the runs already waiting for it, and not one stopped in `parallel()`), one trace
per step (#845), the measurements of time outside the steps
(#951), removing old history while runs that are not the server's are active (#1082),
splitting batches by memory and reordering the queue (#1152 items 3 and 4), and the next
stages of structure and content (#1205: still being thought through, see "Decided, December
2026"). Each stays open without a milestone.

RFC-0014 pipeline fuzzing is deferred, with no action on its working branch. It has no
scheduled release. DuckDB 1.x and 2.x remain supported (`duckdb>=1.4,<3`), with CI on both.

### Release sequence

Each release is a GitHub milestone with a due date; the milestone page is the schedule, and a shipped release's milestone is closed with its ship date. Each minor carries its breaking changes and is followed by a cleanup release (below).

| Milestone | Shipped | Theme | Issues |
|---|---|---|---|
| 0.24.2 | 2026-10-20 | Patch: the three production reports, the last hash holes, Dependabot | #437, #432, #433, #295, #439 |
| 0.24.3 cleanup | 2026-10-20 | Linear partition scaling, the last Dependabot alert, metadata DBs from 0.21 to 0.23 open | #345 (#456), #445, #448 |
| 0.25.0 | 2026-10-20 | Breaking: output shape, and a size limit for `.barca` | #287 with #404, #457 |
| 0.25.1 cleanup | 2026-10-20 | A stable last-result key in `status`, the release workflow's PyPI check | #475, #480 |
| 0.26.0 | 2026-10-20 | Breaking: the store is a backup, `optimistic` is gone; signed URLs; Slack | #390, #403 (closes #243), #452, #450 |
| 0.26.1 cleanup | 2026-10-20 | The state-sync modules and optimistic paths deleted | #487 |
| 0.27.0 | 2026-10-20 | The server is the ledger; drain; JSON logs; Datadog traces | #190, #393 with #435, #394, #402, #434, #482 |
| 0.27.1 cleanup | not released as 0.27.1 | Its fixes shipped in 0.28.3 | #492, #507 |
| 0.28.0 | 2026-10-21 | Breaking: freshness propagation; database reset; loud metadata failures; generated site reference pages | #253, #508, #513, #479, #500, #501, #505 |
| 0.28.1, 0.28.2 | 2026-10-21 | Patches: metadata DB lock and empty DB; duckdb below 2 | #537 |
| 0.28.1 cleanup (shipped as 0.28.3) | 2026-10-21 | Docs and site, new-user fixes, faster start-up, running state in the UI | #495 to #499, #502, #504, #529, #534, #560, #65 |
| 0.29.0 | 2026-10-21 | Breaking: parameters checked at planning, retries in the same worker; heavy-step capacity; what changed | #549, #523, #436, #558, #555, #553, #250 and others |
| 0.29.1 | 2026-10-21 | Store and env fixes from the realistic fixture | #574, #575, #576, #577, #593, #595 |
| 0.29.2 to 0.29.6 | 2026-10-21 to 2026-10-22 | Bookkeeping, inspection, keyed partition sources and selection | #503, #614, #617, #622 |
| 0.30.0 | 2026-10-23 | Partitioned dataset sinks; sink failure fails the step | #621 |
| 0.30.1 | 2026-10-23 | Older metadata DB compatibility | #629, #630 |
| 0.30.2 | 2026-10-23 | Bounded outcomes and memory over many partition keys | #623 |
| 0.31.0 | 2026-10-23 | Production diagnostics, shared capacity, timeout, drain recovery and cutoff | #627, #628, #616, #637 |
| 0.32.0 | 2026-10-24 | Batched partitions and remaining documentation | #643, #606 |
| 0.33.0 | 2026-10-25 | Bounded DAG coordination; sensor `(True, value)` always counts as changed | #652 |
| 0.33.1 | 2026-10-27 | Run result bookkeeping separated from execution; behavioral contracts consolidated | #659, #660 |
| 0.34.0 | 2026-10-27 | Breaking: unreadable decorator values exit 2; duckdb 2; sink republish on cache hits; failure phases | #567, #662 to #665 |
| 0.35.0 | 2026-10-28 | Batched cache lookups, shared computed partition domains, responsive server reads and large-graph UI | [Release notes](https://github.com/barca-orc/barca/releases/tag/v0.35.0) |
| 0.35.1 | 2026-10-28 | Cache-size accounting off request threads; transfer-helper handshake before planning | #702, [release notes](https://github.com/barca-orc/barca/releases/tag/v0.35.1) |
| 0.35.2 | 2026-10-29 | Read-only status, metadata-first UI, run actions, credential masking and first-use/help docs | #708, #710, #709, #706 part 3, #650, #651 |
| 0.35.3 | 2026-10-29 | Streamed batched partitions sort by all columns, so a refresh with the same rows in another order keeps cutoff consumers cached | [#721](https://github.com/barca-orc/barca/pull/721), [release notes](https://github.com/barca-orc/barca/releases/tag/v0.35.3) |
| 0.36.0 | 2026-10-30 | Breaking: attempt-scoped event IDs with bounded replay, served-run backups on the routine interval, store inspection evidence reused for five minutes; configurable backup cadence, opt-in project tokens and UI token management, credentials on every request | #706, #187 |
| 0.36.1 | 2026-10-30 | The UI says what is broken and why at thousands of nodes; `GET /state` scoped by group and file | [#740](https://github.com/barca-orc/barca/pull/740) |
| 0.37.0 | 2026-10-30 | UI: command palette, failures by cause, one name per state, Run names its target; `file`/`line` in `list`, `cache.change_causes` in `status` | #742 |
| 0.37.1 | 2026-10-30 | The metadata database keeps to its share of the size limit (a 41 GB production database came down to 848 MB) | [#751](https://github.com/barca-orc/barca/pull/751) |
| 0.38.0 | 2026-10-31 | Batched calls reported per node; the UI at partition scale (`GET /assets/{name}/partitions`, failed keys in `status`) | [#753](https://github.com/barca-orc/barca/pull/753) |
| 0.39.0 | 2026-10-31 | A failed partition key blocks only the keys that read it (`blocked`, `upstream_key_failed`); run page, actionable node panel, key search, one time zone, readable graph | #666 (#764), #757 to #767 |
| 0.39.1 | 2026-10-31 | `--refresh 'source[key]'` keeps the whole target DAG; the metadata trim no longer evicts artifacts that fit; a seeded simulation of long server use | #784, [#783](https://github.com/barca-orc/barca/pull/783) |
| 0.39.2 | 2026-11-02 | `barca.sql()` in the Python API; UI duration estimates scoped to each node's partition history | [#788](https://github.com/barca-orc/barca/pull/788), [#789](https://github.com/barca-orc/barca/pull/789) |
| 0.39.3 | 2026-11-02 | Failed partition batches split into smaller calls, down to single partitions | [#787](https://github.com/barca-orc/barca/pull/787) |
| 0.39.4 | 2026-11-03 | A server's runs share identical in-flight asset steps (experimental); a requeued run's re-executed steps are recorded under their new run hashes | #654 (part, [#796](https://github.com/barca-orc/barca/pull/796)), #794 |
| 0.39.5 (the 0.39 cleanup) | 2026-11-04 | No features: #799 documented (a refresh recomputes only its target's cone); 0.39.4 measured (31.7 ms trivial run) with a performance gate in the merge tier; the documents made true; one `CacheState` enum, one metadata write boundary, serve out of the embedded hot loop, the `.barca/` layout spec; per-test timeouts, Playwright and type drift in CI, isolated backup tests, Dependabot at zero critical and high | #800: #804 (#799), #810, #803, #802, #819, #817, #805, #806, #809, #808 |
| 0.39.6 to 0.45.0 | 2026-11-05 to 2026-11-19 | The second cleanup, pins, pauses, the health map and the freshness gap, server query route, run counts and queue state; see each version's notes | [CHANGELOG.md](CHANGELOG.md) |
| 0.46.0 | 2026-11-20 | Breaking: a command beside a running `barca serve` goes to it (`--local` runs here). The modularity series: `barca-core` dissolved into layer crates, one definition per view for the CLI and the server, the metadata lock (lock-free reads, turns, one kept connection), an IR that is not the parser's | #1056 ([#1062](https://github.com/barca-orc/barca/pull/1062)), #945, part of #1054 |
| 0.46.1 | 2026-11-22 | Scheduler, metadata trimming and worker-fatal recovery fixes | [Release notes](https://github.com/barca-orc/barca/releases/tag/v0.46.1) |
| 0.46.2 | 2026-11-22 | Batched calls preserve per-key results | [Release notes](https://github.com/barca-orc/barca/releases/tag/v0.46.2) |
| 0.46.3 | 2026-11-22 | Correctness fixes | #1100, #1103, #1096, #998, #1069, #814 |
| 0.46.4 cleanup | 2026-11-22 | Version and sensor compatibility warnings | #672, #673 |
| 0.47.0 | 2026-11-24 | Server run lifecycle and cache-only reads | #944: #926 to #943, #1085, #1106, #671, #811 |
| 0.47.1 cleanup | 2026-12-01 | Polling, key exploration and freshness follow-up | #1044, #974 |
| 0.48.0 | 2026-12-02 | Breaking: sinks are published outside the step and an unpublished sink is owed; `timings` in the run JSON | #1006 (sink half), #1158, part of #1160 |
| 0.49.0 | 2026-12-02 | Breaking: on a server a request reads the sensors its scheduler polled; sensors are not counted against `capacity`. A step is recorded when it is computed; the ledger reports confirmed results only; the sink staging limit is a setting | #1006, part of #1160, #1164 to #1167 |
| 0.50.0 | 2026-12-02 | Resource bounds: eviction under active runs with overshoot reporting, gc progress and cancellation, WAL checkpoints, reconcile all, validated inspection evidence | #1054, #750, #754, part of #1082, part of #656 |
| 0.51.0 | 2026-12-02 | Breaking: scheduled runs get a share of a server's capacity. Batched calls: every out-of-call key named, `extra_keys="drop"`, empty keys encoded once, RFC-0017 (draft). Finished steps kept for overlapping runs. Fixes to the run view, the drain mark and `state restore` | #1105, #668, #1104, #1097, part of #654, #1164 |
| 0.51.1 | 2026-12-03 | A divided batched call says why; a returned relation's query, memory and plan are visible; `sort_by=` on a batched step | #1181, #1183, #1184 |
| 0.52.0 | 2026-12-03 | Breaking: `DD_TRACE_SAMPLE_RATE` samples step traces. Time outside the steps on a server: history removed while its runs are active, changed-page backups, queue and capacity-wait timings, a drain that lets steps finish, per-node freshness evidence, 40-45% less coordinator heap per step. Memory estimates and an opt-in memory budget | part of #1082, #1160, #951, #845, #654 and #655; #1152 (items 1 and 2), #1129 |
| 0.53.0 | 2026-12-03 | The from-scratch run, first part: a recorder thread, steps that start when their inputs are done inside a phase, one rename per batched key, one request per small upload, an end of run that says what it waits for. One artifact directory per asset; a parallel cold status read | part of #1192, #1220 item 4, part of #656 |
| 0.54.0 | 2026-12-03 | The from-scratch run, second part: steps that start across phases and key for key, faster small uploads and batched receipts at the end of a run, checkpoint uploads beside the run, `barca sql` opens only the views a query names. `barca.toml` is TOML 1.1 | part of #1192, part of #1160, #1220 item 2, #1224 |
| 0.55.0 | 2026-12-04 | `barca serve --timezone` on the 2026f zone database, about 1.7 MB less memory in every process and the memory gate back at 19,531 KiB; every benchmark re-measured, with a scale suite | #1231, #1234, #1236 |
| 0.55.1 | 2026-12-04 | Cleanup inside the crates, no features; the from-scratch regression of 0.54.0 on a large unpartitioned DAG; a size check beside a starting worker | #1239, #1237, #1249 |
| 0.56.0 | 2026-12-04 | Opaque content: the coordinator, the graph, the plan and the engine loop stop naming Python (structure and content, stages 1 to 3). No surface change. The fixed cost of a run back near 0.39.4's | #1205 (stages 1 to 3), #1253 |
| 0.57.0 | 2026-12-05 | The core at scale: a no-op command measured and gated at 200,000 steps, a cold run loaded in windows, a cold status read that holds no per-key state, opt-in pack files for small results | #1160, #655, #656, #1218 (a part of each) |
| 0.58.0 | 2026-12-06 | The backup at the end of a run: why the whole database went up, checkpoints that keep their progress, no whole-file pass on this machine, a command that returns before the backup; `requested_first` leaving capacity idle | #1272 (the backup), #1152 (item 1), #1160 (the backup's local copy) |
| 0.58.1 | 2026-12-06 | Cleanup: `barca sql -f`, a failing query's time, Starlight update | #1220 (item 2) |
| 0.59.0 | planned | The waits left in a run: readers that start on finished keys, a dry run that evaluates sensors, packing on by default | #1192, #1160, #1218 |
| 0.60.0 | planned, not designed | Partition scale, second part: a bounded prediction, a cold run decided in windows, packs with a store | #656, #655, #1218 |

The milestone is the authoritative assignment. Tickets that missed an earlier milestone have
been moved to the release where their remaining work is scheduled, or have none ("Not
scheduled" above). #1220 item 2 shipped in 0.58.1 and item 4 shipped earlier; the issue stays open for items 1 and 3, which have no release.
#1087 was closed on 2026-12-05: nothing was reported against the fixes of 0.46.1. Simple tokens remain the authentication scope; roles
and SSO (#187) are parked for the future.

### Cleanup releases

After every minor, a `0.x.1 cleanup` milestone: one week, no features. The checklist is the release; each item that finds something becomes an ordinary issue in that milestone.

- Re-read every surface the minor shipped against "What barca is" and the non-goals. What drifted is reverted or gets an issue.
- Delete what the previous minor deprecated, and the modules its Breaking lines made unreachable.
- Diff the manual, `contract.md`, the snapshots and the site pages against behaviour you can run.
- Dependabot: zero critical and high; lockfiles refreshed; what cannot be bumped gets an issue naming the blocker.
- Flaky or skipped tests are fixed or deleted, never kept.
- Every open question due by this release is decided and moved to "Decided", or deferred with a reason.
- `specs/README.md` says implemented or proposed truthfully for every boundary.

## Open questions

Design questions nobody has answered yet, the issue each blocks, and the release it must be decided by. Proposals in issue status lines are proposals until they appear under "Decided".

- What working against a cache looks like (#1220): how a last-known view is named and marked
  stale, and what `barca try` may read and write. Blocks that work, which has no number.
- Whether a "check" is a kind the server knows (the web UI infers it from a `check__` name).
  No release yet.

Settled by what shipped, and documented in the manual: schedule times and run-list keys (#943: `GET /schedule`, the `schedule` block and `next_run`, `prev_run` and `late_since` of `GET /state`, and the schedule times of `GET /pauses` are RFC 3339 UTC strings, not Unix seconds; a run in a list has `run_id`, not `id` or `handle`, and `failure: {node, error}`, not `first_failure`; 0.47.0), the metadata backup after a run that computed something (#1160: the store gets the pages that changed, and a whole copy first, after a quarter of the pages changed or after 20 changed-page backups, `barca docs backup`; 0.52.0), drain defaults (#190: `--drain-timeout` and `[server] drain_timeout`, 30 s; the server exits 0 when the runs in flight finish and when the timeout requeues them, and 1 only when a second SIGTERM or SIGINT cancels them, `barca docs scheduling`, "Stopping the server"; 0.27.0), pause persistence (#435: a pause survives a restart; 0.27.0) and the fixture home (#250: `benchmarks/planning_pipeline/`; 0.29.0).

## Decided, December 2026

**Optional capabilities are second binaries, and the first is debugging (2026-12-05,
[#1276](https://github.com/barca-orc/barca/issues/1276)).** A capability that is optional and
heavy is a crate of its own: a cargo feature for someone building one binary from source, and
for everyone else a second binary (`barca-debug`) from its own package, which `barca debug`
finds beside itself and an extra installs (`barca[debugging]`, at exactly barca's version, so
there is no plugin API to keep). The server and `barca sql` stay in `barca`; `barca sql` keeps
running DuckDB through Python, because the DuckDB pip installs cannot be loaded without a
Python runtime and linking DuckDB into the core was not chosen. An add-on does not extend the
web UI. The first debugging command says how two results of one step differ (#1272), which
needs a step run again without recording it: `barca try` of #1220. Not built; it follows
0.60.0.

**barca does not reorder the rows a step returned (2026-12-05, #1272).** An unbatched output
is stored as its step returned it, and a step whose rows come back in another order writes
other bytes: that is the step's to fix (a final `ORDER BY`), or to declare
(`@asset(deterministic=False)`). Sorting every such table before it is hashed was proposed
and not chosen: the data is the user's. What barca orders is its own: the keys of a
partitioned asset, and the rows of a key that a batched call's writer split. Telling a reorder
from a change of values is work for a separate tool for debugging a pipeline, not for the
warning; it is not scheduled. The run JSON already marks the step (`steps[].bytes_changed`).

**The core before the next stages of structure and content (2026-12-04, #1205).** Stages 1 to
3 shipped in 0.56.0 and cost no surface. What comes after them (a public graph format, a
DuckDB runtime, a graph an application sends to a server) is a new capability and repairs
nothing in the list of 0.57.0, so it waits until 0.57.0 has shipped. Discussed and not
decided, for when it resumes: single-node only; `python` and `duckdb` as the two runtimes; a
graph file read by the binary; a sent graph restricted to DuckDB nodes under a fenced
connection.

**A whole failure once phases overlap (2026-12-03, #1192, #1222).** After a step fails whole, a
single-target run without `--keep-going` starts no step of a later planned phase than the
failed step's. Steps of that phase and of earlier ones still start and finish, a later-phase
step already running finishes and is recorded, and the run reports the failure of the earliest
planned phase. Starting nothing at all after a whole failure was the alternative and was not
chosen. Shipped in 0.54.0.

## Decided, November 2026

**`[cache] max_size` (2026-11-22, #1054).** It is an eviction target, with the bytes active runs
protect and the overshoot reported. It is not an admission limit that delays new runs, and a
hard cap on total disk is not promised while user code writes unknown amounts. Shipped in
0.50.0.

**Structure (2026-11-19, #1056).** The crates are the layers: `barca-model` (shared vocabulary,
the IR and the graph), `barca-python` (the Python frontend), `barca-compile` (planning),
`barca-db`, `barca-proc`, `barca-engine` (the worker loop, no database), `barca-store`,
`barca-decide`, `barca-analysis`, `barca-run` and `barca-service`, the one crate the CLI and
the server import. The scheduling engine is separate from the decision layer. The CLI and the
web UI have one seam, the typed views; text and pixels are two renderings of them. The CLI is
one host of the service and the server another: a command is checked once and one place decides
where it runs. Record: [crate-split-2.md](docs/engineering/crate-split-2.md).

**A graph from another language (2026-11-19).** Wanted eventually, not now. The IR is an
internal Rust type that a second frontend could produce and that serializes
([ir.md](docs/engineering/ir.md) lists what a second frontend could not supply today); there is
no external format, and executing a plan built elsewhere stays undecided.

**A command beside a server (2026-11-19, 0.46.0).** In a project a `barca serve` is running in,
commands go to that server over `.barca/serve.sock`: reads are answered by it, `get` and `run`
join its queue ahead of scheduled work, in the order asked (`--queue last` waits behind
scheduled work too; `--queue first`, where the server allows it, goes ahead of every waiting run), and `--local` runs in the command's own process. The project's own server
wins over a configured remote one. The socket needs no token: it is owner-only, and whoever can
open it can write the database.

**The metadata lock (2026-11-19, 0.46.0).** The contention was barca's own lock, not SQLite's,
so MVCC was never the remedy. Reads do not take the lock, a waiter gets a turn, and a process
keeps one write connection; the cross-process lock is still taken per operation. DuckDB stays
the query surface (`barca sql`, `POST /sql/query`) and is not used for analysis.

**Refresh (2026-11-19, #937).** A plain run brings the asset DAG up to date: fresh by default.
`refresh all` is the hard refresh: it discards the cache and re-runs everything, and keeps that
name and meaning in the CLI and the API. The web UI's Run does the default, offers the hard
refresh as its own action, and has "Including Manual", off by default.

**Run status words (2026-11-19, #943).** `failed`, not `error`; `pending`, not `queued`.

**The 0.39 cleanup (2026-11-04, #800).** The cleanup weeks after 0.36, 0.37, 0.38 and 0.39 were
skipped: four minors and six patches shipped in five days with no checklist pass. 0.39.5 is the
catch-up, one cleanup release for all four, following the checklist under "Cleanup releases".

**Shared in-flight steps (#796, 0.39.4).** Kept on under `serve` and experimental: two runs of
one server that need the same asset step under the same run hash compute it once. The non-goal
above is amended to allow it. A cancelled run goes on with the steps another run is waiting
for; what remains, tracked in #654: a run that would reach the step later does not keep it
alive, and a step stopped in `parallel()` is executed again by the waiting run. A setting to
turn it off is new surface and belongs to a minor.

**The UI.** The UI is a vocabulary-faithful view of the ledger. It uses the CLI's state words
(`cached`, `stale`, `unsynced`, `blocked`, `never_run`, `partial`, `always_runs`, `unknown`)
and no others, maps each state once from the shared `CacheState` enum via generated types, and
shows exactly what `barca status --json` shows, with client-side muting removed. The current UI
does not meet this, so the redesign is scoped after 0.39.6 (its prototype is PR #818,
`feat/ui-chains`); #807 tracks the stale Playwright specs, fixed in 0.39.6.

Amended 2026-11-17 (#953, for 0.44.0). The health words (`failing`, `blocked`, `suspect`,
`behind`, `undecided`, `never_run`, `ok`) and the cause buckets (`catching_up`, `queued`,
`no_refresh_path`, `overdue`, `failing`, `undecided`) are barca vocabulary too: defined once in
Rust (`barca-analysis`), carried by `barca status --json` and the `barca.*` tables, and shown by the
CLI and the UI alike, beside the cache state and never in place of it. The UI still adds no
word of its own: the seven health words it shipped in TypeScript in 0.43 move to Rust. Four
layers, each with one job: **records** (the scheduler writes what it decided and computes no
analytics), **classification** (`barca-analysis` derives health, cause, refresh path and
estimates), **aggregation** (`barca sql` tables in the `barca` schema, queried with DuckDB over
rows Rust hands it) and **presentation** (the CLI and the UI render; TypeScript derives
nothing). Health is judged by when a node will next be fresh: a stale node the next tick
refreshes is catching up, not a problem; one that ticks passed over (overdue) or that nothing
will refresh (no refresh path) is. Specification: [health.md](specs/behavior/health.md),
approved intent until the 0.44.0 issues implement it.

**Metadata durability (2026-11-04, #810).** The metadata database keeps SQLite's full
synchronous mode. The 0.39.4 benchmark attributes 3 to 4 ms of a 32 ms trivial run to WAL
fsyncs; `synchronous=NORMAL` would recover them at the cost of losing the last commits on power
loss. The database is the ledger, so the milliseconds are not worth a durability caveat. Revisit
only with a measured need and a persistence-spec change.

**Store inspection (0.36.0, #706).** Artifact integrity evidence is bounded and reused without
making `cached` mean unchecked: local digest and shape evidence is keyed by file identity and
dropped when the file changes, cloud availability and remote shape observations live five
minutes, and required reads, transfers and ledger acceptance always verify directly
(`specs/behavior/inspection.md`, "Artifact inspection evidence"). The cost of cold inspection
as the database grows is still unmeasured and stays with #656.

## Decided, October 2026

**After 0.35.1 (2026-10-29, #707).** The RFCs record the accepted 0.36.0 designs;
implementation is merged except the final store-inspection gate; release validation and
publication are still required:

- Backups: `[remote] backup_interval` / `BARCA_BACKUP_INTERVAL`, default `"1m"`, with `"off"`
  for external volume backups; retain the shutdown backup. Explain whole-DB copy/upload cost.
  RFC-0015 chooses separate reporting of recognized local backups outside the cache budget,
  retaining the five-copy rotation. Routine served-run backups share the cadence gate;
  standalone final backups remain. Publication as part of 0.36.0 is still required.
- Credentials: support URL userinfo and `BARCA_SERVER_TOKEN` bearer headers on every request,
  including health, streams, cancellation and ledger traffic. Tokens can be generated in the
  UI and validated by barca in an opt-in mode with no user-account system. #187 is reopened
  for this scope. RFC-0016 specifies local bootstrap, tab-scoped browser bearer access,
  token persistence and revocation, without account or cookie-session systems. Implementation and conformance are merged; publication remains required.
- Streams: `Last-Event-ID` resume replaces treating every dropped connection as an infra error.
  RFC-0016 binds cursors to an attempt and bounds replay. After expiration, execution clients
  follow the existing run's canonical outcome with a gap notice; they do not resubmit work.
- Partial failure: a failed key does not stop other keys' downstream work (#666).
- Fuzzing is deferred. Incremental fan-ins (#674) need more discussion before scheduling.

**HTTP aliases (0.32.0, #606).** Keep the deprecated `POST /run`, `POST /run/{target}`,
`POST /get/{target}`, `DELETE /run/{run_id}`, `GET /status/{run_id}` and
`GET /events/{run_id}` routes: the public Python `Client` still uses them. New integrations
use `/runs`. There is no scheduled removal; a future removal must migrate `Client` first
and announce the breaking change in a minor release.

The design decisions behind items 2 to 4, settled on 2026-10-14. The RFCs carry the detail; this is the list to check a proposal against.

**Freshness.** A scheduled tick brings its node and every `Always` node below it up to date in one run, and with them the `Always` nodes below every unscheduled sensor that run polls: a change barca has seen propagates (what is below a sensor with its own `Schedule` follows that sensor's ticks). An `Always` node that is neither below a scheduled node nor below an unscheduled sensor some tick polls has no refresh path. `Manual` means refreshed by hand only: it is never recomputed by a tick or by a downstream `get`, and it does not block what is below it, which reads its current result. A `Manual` node that has never been computed makes a downstream request a usage error with a remediation line. A failed node retries at every tick up to `Schedule(..., max_failures=N)`. A new task fires at the first tick that reaches it. Propagation is on by default, with a Breaking line.

**Output.** `barca get` prints artifact paths by default; `-o value` prints the value and `-o path` the path, with a small human preview and no size flag. Agents are expected to compose `barca sql` and the paths. Partitions are selected with `--partition key=value,value`, or a JSON object for compound keys; a partitioned target returns every selected key. A step's prints go to stderr prefixed with the node id, never to stdout under `--json`; `barca logs <run_id>` shows the captured lines. Partial failure of a partitioned target has no new surface yet: failed keys have no artifact and are recomputed by the next request.

**Store and backup.** A store without a server is this machine's backup and read-through cache. The metadata database is backed up on the minute checkpoint and at run end, from `serve` too, five copies rotating in the store and in `.barca/backups/`. `barca state restore [--from N]` is explicit, never automatic, and moves the current database aside first. `optimistic` mode and pull-before-run are removed with a Breaking line. `cached` with a store means local exists, the store object exists and the content hashes agree; anything else is `unsynced` with a reason, and `get` repairs it from the owner's copy without recomputing.

**Logs under serve.** Structured logs are a `serve`-only opt-in, `BARCA_LOG=json`: one JSON object per line with `level`, `run_id`, `node` and the trace and span ids when telemetry is on, on stdout. The CLI contract for `get` and `run`, progress and errors on stderr, is unchanged. Settled 2026-10-20 (#434).

**Cache size.** `.barca/` has a budget, `[cache] max_size` or `BARCA_CACHE_MAX_SIZE`, defaulting to 10% of its filesystem; `"off"` removes it. Past it barca evicts leftovers, superseded results, local copies the store holds, then the least recently read results, down to 80% of the limit (a fixed low watermark, not configurable), and never the command's own outputs, in-flight inputs, a storeless `Manual` result or a pending upload. No free-space floor. Settled 2026-10-20 (RFC-0012).

**Slack.** `BARCA_SLACK_WEBHOOK_URL` turns on posts to a Slack incoming webhook; the default mode is `changes` (a job starts failing, or recovers); a job that keeps failing is reminded every 24 hours, fixed; no post on an unclean `serve` restart; no job filter in v1. Shipped in 0.26.0. Settled 2026-10-20 (RFC-0010).

**Signed URLs.** `barca.signed_url(uri)` returns a link that expires after 1 hour by default and at most 7 days, with `Content-Disposition: attachment; filename=<node>.<ext>`; `barca.get` keeps returning values. Shipped in 0.26.0. Settled 2026-10-20 (RFC-0011).

**Store reasons and partial keys.** A result only on this machine is `unsynced` with `cache.reason: "local_only"` in status JSON (RFC-0009's `why` wording is amended to match). A partitioned target with failed keys exits 1 and returns only the keys that succeeded, experimentally. Settled 2026-10-20.

**Heavy steps.** A per-node `weight=N` (default 1) on `@asset`, `@task` and `@sensor`, against a capacity that is the pool size unless `[execution] capacity` or `BARCA_CAPACITY` sets it; not a concurrency group, not a memory budget from recorded RSS. A step heavier than the capacity runs alone, with a warning; the ready queue stays first come, first served, so a heavy step is not overtaken; partition keys and `parallel()` branches take their node's weight. Experimental. Settled 2026-10-21 (#436).

**Memory in scheduling.** Reverses "not a memory budget from recorded RSS" above: memory is wanted in scheduling. Each node gets a memory estimate from its recorded peaks (a recent peak, not the high-water mark), shown in `--dry-run` and `GET /queue`; an opt-in `[execution] memory_budget` (a run) and `[server] memory_budget` (a server's runs, a ledger beside the shared capacity, not a shared pool) admit a step only when its estimate also fits. Off by default. The ready queue stays first come, first served; splitting batches by memory and reordering or backfilling the queue (#1152 items 3 and 4) are not decided. Decided 2026-12-02 (#1152).

**Server mode.** Sharing state means a server. The server owns the ledger (run hashes, artifact paths, run history, schedules), holds the deployed code and runs schedules from it, and is the only writer of metadata. `barca get` runs locally by default: it asks the server's ledger, fetches hits from the store, computes misses locally, uploads them to the store and then posts the rows; the server checks the object and its checksum before accepting a row. `--server` runs the job on the server. A configured server that cannot be reached is exit 3 naming it; `--local` runs against the local ledger with nothing pushed. A connection dropped mid-run is an infra error naming the run id. Otherwise local and server runs print the same thing.

## Heard, not planned

Named refresh groups; a schema contract on sinks; OTLP export; email notifications; user-recorded metrics; TTL and code-insensitive freshness; filtered `collect()`; tag and resume-from scopes; a per-project setup hook; real-cloud CI. Each has a closed issue labelled `parked` with the original write-up. Reopen one when it becomes the next most important thing, not before.

## How work is tracked

- An issue states one observable problem and what done looks like. No process vocabulary, no ledger of CI runs.
- Labels: `bug` or `enhancement`, one `area:*`, `parked` for closed ideas. Nothing else.
- Milestones are releases, one per row of the release sequence, with a due date. The priorities above are the order within and between them, not milestones. A decision in "Decided" is the answer to a design question; reopen it with a reason, not a re-ask. A question nobody has answered is listed under "Open questions" with the release it must be decided by.
- Design that touches the public surface is an RFC on the site. A design PR is decided within a week: merged as Accepted, or closed with a sentence saying why.
- `specs/README.md` inventories the behavioral and interface specifications, proposed designs and engineering notes. Implementation evidence lives in the PR that made the change.
