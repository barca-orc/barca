---
title: "Forcing a Recompute"
description: "barca get --refresh, --refresh-all and --no-cascade: what reruns, refreshing selected partition keys, Manual upstreams, and --dry-run."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/refresh.md
---

<!-- Generated from crates/barca-cli/docs/refresh.md (barca docs refresh). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

A step that is cached is not run again ([The Cache: At a glance](/reference/cache/#at-a-glance)). Below:
forcing one to run anyway: `--refresh` and `--refresh-all`, what they do to what is downstream,
refreshing selected partition keys, `Manual` upstreams, and `--dry-run`, which shows what a
command would run without running it.

## Commands at a glance

| Goal | Command |
|---|---|
| Normal, cache-aware | `barca get target pipeline.py` |
| Recompute everything in the cone | `barca get target pipeline.py --refresh-all` |
| Recompute chosen assets and everything downstream of them | `barca get target pipeline.py --refresh a,b` |
| Recompute only the chosen assets | `barca get target pipeline.py --refresh a,b --no-cascade` |
| Recompute some keys of a partitioned target | `barca get sales pipeline.py --partition region=emea --refresh sales` |
| Run a task, cached upstream | `barca run task pipeline.py` |
| Run a task, refresh chosen upstream assets and everything downstream of them | `barca run task pipeline.py --refresh a,b` |
| Run a task, refresh only the chosen assets | `barca run task pipeline.py --refresh a,b --no-cascade` |
| Run a task, refresh all upstream assets | `barca run task pipeline.py --refresh-all` |

`barca get` and `barca run` take the same three flags. On `get` the target is an asset, so
`--refresh` may name it too. In Python, use `barca.get(..., refresh_all=True)` or
`refresh=[...]`.

### Exactly what `--refresh` does

- `--refresh a,b` re-materializes the assets you name **and every asset downstream of them** in
  the target's cone (the cascade), so the refreshed data reaches the target. A step re-run by the
  cascade reports `reason: "refresh_cascade"` and a `detail` naming the asset it cascaded from.
- It takes one comma-separated list; `--refresh a b` is an error, although `get` and `run` take
  targets separated by spaces: `barca get total --refresh a b pipeline.py` exits 2 with "'b'
  follows --refresh a", and `barca get total pipeline.py --refresh a b` with "'b' is not a .py
  file"; both say to write `--refresh a,b`. A
  name that is not an asset in the target's cone is an error that lists the valid names, so a
  typo never silently does nothing.
- It does **not** rebuild the upstream of what you name, or assets in the cone that do not depend
  on it. Those keep serving from cache.
- It does **not** reach assets outside the target's cone. When a refresh writes new bytes, a
  consumer that another target reads keeps its run hash and its old result, and `barca status`
  reports it `cached`: refresh again with a target below it, or name it in `--refresh`
  ([Batched Partitions: When a consumer's keys are stale](/reference/batched-partitions/#when-a-consumers-keys-are-stale)).
- The cascade stops at an `@asset(cutoff=True)`: what reads it is decided by the bytes the
  refresh wrote ([External Data and Early Cutoff: Early cutoff](/reference/external-data/#early-cutoff-assetcutofftrue)). Same bytes, it stays cached and carries no warning; new
  bytes, it runs as `not_materialized`. Name it in `--refresh`, or use `--refresh-all`, to
  recompute it anyway.
- `--no-cascade` re-materializes **only** the assets you name. Run hashes cover definitions and
  upstream hashes, not output contents, so a cached downstream asset still matches and the
  refreshed data never reaches it. Barca prints
  `warning: 'mid' was served from cache but depends on refreshed 'src' ...` when this happens.
  Partitioned consumers report this once per node when any cached keys depend on the
  refresh, and the warning propagates through cached consumers to downstream fan-ins.
  Dry-run reports carry the same warning.
  `--no-cascade` without `--refresh` is a usage error (exit 2).
- With `--partition`, only the selected keys of every partitioned node with that dimension are
  planned, upstream and downstream, so `--refresh` of any of them recomputes only those keys. A
  `collect()` fan-in over them is skipped, and naming it in `--refresh` is a usage error
  ([Partitions: Selecting keys](/reference/partitions/#selecting-keys)).

### Refresh selected keys in a complete DAG

Use keyed selectors to refresh one key or a set independently of the output domain:

```bash
barca get final pipeline.py --refresh 'source[account=A]'
barca get final pipeline.py --refresh 'source[account=A],source[account=C]'
barca run publish pipeline.py --refresh 'source[account=A],source[account=C]'
```

Each selector names one dimension and value; it selects every source key with that coordinate.
Combine selectors with commas to select a set. Bare asset names still refresh all planned keys.
A malformed selector or a selector matching no planned key is a usage error. Quote brackets
so the shell does not expand them. With `--partition`, selectors must match the narrowed domain.

The full target DAG and partition domain remain planned. Only selected keys and their aligned
cascade recompute; fresh siblings keep their hashes and artifacts. An invalidated `collect()`
reads all current keys, combining refreshed keys and cached siblings. Missing or stale siblings
follow normal cache validation and artifact recovery; a failure blocks publication rather than
omitting an input. `batch="all"` receives the keys that need work. `--no-cascade` and cutoff
semantics apply as above. A cutoff whose bytes stay unchanged leaves its consumers cached;
a dry run reports consumers of a running cutoff as `unknown` / `cutoff_pending`.

`--dry-run --json` reports selected work and sibling cache counts in `partitions`, including
`will_run_keys`; `reason` distinguishes `refresh` and `refresh_cascade`. The publisher's step
reports whether the complete fan-in runs or stays cached. A real report has the corresponding
`status` and counts. A cached consumer after the refreshed cutoff reports that propagation
stopped at unchanged cutoff bytes.

Python uses `refresh=["source[account=A]", "source[account=C]"]`; POST `/runs` uses the same
strings in its `refresh` array. Both use the CLI's cache engine.

For external data that changes in place (a blob overwritten at the same path), the canonical
answer is a sensor ([External Data and Early Cutoff](/reference/external-data/)). Without one, `--refresh`
the asset that reads it with a target downstream of everything built from it: what is built from
it in that target's cone re-runs.

Never delete files under `.barca/` to force a recompute: `--refresh` also keeps the metadata DB
consistent. To look at a cached result, use `barca sql` ([barca sql](/reference/cli/sql/)).

### Run options in the web UI

A plain **Run** brings the asset DAG up to date. **Including Manual**, unchecked by default,
also brings Manual assets up to date and runs Manual upstream tasks. Current asset results
still use the cache; tasks execute when included.
**Hard refresh** is the explicit `--refresh-all` operation: it recomputes the whole cone,
including Manual nodes, regardless of the cache. Its confirmation lists the Manual nodes in
scope. It is not needed to make a plain run fresh.

Server requests hold paused upstreams, including during hard refresh. A paused input without
a readable result fails the run instead of computing it. Confirming a run of a paused target
allows that target only; other paused inputs stay held. Paused targets in whole-file/project
runs are skipped. Assets pinned with `barca pin` remain pinned under every option.

The HTTP request uses `include_manual: true` for Including Manual and `refresh_all: true` for
hard refresh. Dry runs and requests recovered after a server restart use the same rules.

### A `Manual` upstream is read as it is

A `Manual` asset or task (`@asset(freshness=Manual)`) is refreshed by hand only. When
`barca get` or `barca run` reads one on the way to the target, it is not recomputed, even when
its inputs or code changed: the run reads its latest successful result, and does not plan
anything above it. Its step is `cached` with a `detail` saying so (`Manual: its last result is
read as it is`, or `Manual and stale: ...`). Nodes below it are hashed against that result:
its run hash and, as for a sensor, the SHA-256 of its bytes. They are served from cache until it
changes, and once it has a new result they are stale relative to it, also when a refresh by hand
gives new bytes for the same code and inputs (a reference table that reads external data):
`barca status` reports them `stale` (reason `changed`), `--dry-run` predicts that they run, and
the next `barca get` of one of them, or the next tick that reaches them, recomputes them. A
refresh that gives the same bytes changes nothing below it. Until then `barca status` reports
the `Manual` node `stale` when its inputs or code moved on, and the nodes below it `cached`,
each naming it in `detail` as what is held back ([barca status: Cache state](/reference/cli/status/#cache-state)). When it is stale, stderr says how to
recompute it:

```text
[barca] note: baseline is Manual and stale; barca get baseline pipeline.py --refresh baseline to recompute
```

- Only naming it in `--refresh` recomputes it: `--refresh baseline` (with the cascade,
  everything below it in the cone too) or `--refresh-all`. That holds when it is the target too:
  `barca get baseline` without `--refresh baseline` returns its current result, with the same
  note when it is stale. A `Manual` task named as the target of `barca run` runs, since
  `--refresh` names assets only.
- `--refresh` cannot name an asset behind it: the run does not plan it, so the name is a usage
  error that lists the assets you can refresh.
- A `Manual` node that has never been computed cannot be read: the command exits 2 and the
  remediation is the command that computes it. `--dry-run` predicts the same.
- Sensors are polled whenever a run needs them, whatever their freshness (under `barca serve`,
  a request reads what the scheduler polled: [Scheduling With Cron](/scheduling/)). A partitioned `Manual`
  node is not pinned yet: it is checked like any other asset. Its keys' bytes count below it as
  an unpartitioned one's do, so refreshing one key with new bytes
  (`--partition region=emea --refresh sales`) makes that key of what reads it stale.
- A `Manual` asset runs in a phase of its own, before what reads it, as a sensor does.
- On `barca serve`, `POST /runs` (what `--server` sends) and ticks read them as they are, as
  `barca get` does ([Scheduling With Cron](/scheduling/)); the older aliases `POST /get/{target}`,
  `POST /run/{target}` and `POST /run` compute `Manual` upstreams as before.

## Seeing what will happen: `--dry-run`

`barca get` and `barca run` take `--dry-run`. It reports, for exactly that command and flags, which
steps would be served from cache and which would run, and why. It executes nothing and writes
nothing: no `.barca` directory is created and no run is recorded. A sensor is not run either:
its last recorded value is assumed, unless `--poll-sensors` evaluates it ("Evaluating the
sensors" below).

```bash
barca run report pipeline.py --dry-run --json          # JSON on one line
barca run report pipeline.py --dry-run --pretty        # a table for humans
barca run report pipeline.py --dry-run --refresh src   # preview a refresh and its cascade
barca get total pipeline.py --dry-run --refresh-all
```

```json
{"dry_run": true, "command": "run", "target": "report",
 "steps": [{"id": "pipeline.py:src", "kind": "asset", "action": "cached",
            "run_hash": "…", "artifact": ".barca/artifacts/…"},
           {"id": "pipeline.py:report", "kind": "task", "action": "run",
            "reason": "task", "detail": "tasks always re-run"}],
 "summary": {"will_run": 1, "cached": 1, "unknown": 0}, "up_to_date": false}
```

`up_to_date` is `true` when the command would compute nothing: every asset and task is `cached`
(a fan-in `--partition` leaves out counts as nothing to compute) and nothing is `unknown`.
Sensors do not count, since a sensor always runs; a task always runs, so a `run` is never up to
date. With several targets each entry of `targets` has its own `up_to_date`, over that target's
cone. It is as true as the sensor values the prediction used: `sensors.values` says which
those were.

Each step has an `action`:

| `action` | Meaning |
|---|---|
| `cached` | Served from the cache (`artifact` is the file). |
| `run` | Will execute; `reason` says why (below). |
| `partial` | A partitioned asset where some keys are cached; `partitions` lists the counts and the keys that will run. |
| `unknown` | Cannot be known without running: a dynamic partition (`partitions_from`) whose source has to run first to produce its keys (`reason: "partitions_unknown"`), an asset reading a sensor with no recorded output (`reason: "sensor_output_unknown"`), an asset reading a sensor that failed under `--poll-sensors` (`reason: "sensor_failed"`), or an asset reading an `@asset(cutoff=True)` that would run first (`reason: "cutoff_pending"`, [External Data and Early Cutoff: Early cutoff](/reference/external-data/#early-cutoff-assetcutofftrue)), and anything that depends on any of them. |

`reason` is one of `task` and `sensor` (always run), `refresh` (named in `--refresh`),
`refresh_cascade` (downstream of an asset named in `--refresh`), `refresh_all` (`--refresh-all`),
`not_materialized` (no cached result for this code and these inputs: never run, or the code, an
upstream or a sensor's output changed; when the step succeeded before, `changed` lists what
differs from that success and `detail` reads `changed: code (+1 more)`, with the entries
[barca status](/reference/cli/status/) describes; for a partitioned step, those of its first key that runs),
`artifact_missing` (the result is cached, but its
artifact is gone and something needs to read it) or `evicted` (the same, because the cache size
limit deleted it). A `cached` step of an asset pinned with `barca pin` has `reason` `pinned`
([barca pin and unpin](/reference/cli/pin/)). Under `--no-cascade`, a cached step downstream of a refreshed asset carries a
`warning`. A step that reads a sensor is predicted from the sensor's last recorded output, and
its `detail` says so (`assumes sensor 'etag' returns the same value as its last run`); under
`--poll-sensors` it is predicted from what the sensor returned, and says that. `summary` counts
steps, one per partition key.

A dry run makes the same decisions a real run makes (it calls the same code), and the test suite
checks that `will_run` equals the real run's `steps_executed` across cold, warm, `--refresh`,
`--refresh --no-cascade` and `--refresh-all` runs.

### Evaluating the sensors: `--dry-run --poll-sensors`

Experimental. A plain dry run cannot say whether an asset below a sensor is up to date: it
assumes the sensor's recorded value, and the only way to learn the value was a real `get`,
which also computes. `--poll-sensors` runs the sensors of the plan (their functions, on
workers, as a real run does first) and predicts with what they return. No asset or task runs.

```bash
barca get total pipeline.py --dry-run --poll-sensors --json
barca get total,orders pipeline.py --dry-run --poll-sensors    # per target: targets.NAME.up_to_date
barca run deploy pipeline.py --dry-run --poll-sensors --pretty
```

```json
{"dry_run": true, "command": "get", "target": "silver", "up_to_date": false,
 "sensors": {"values": "evaluated", "evaluated": 1, "changed": 1, "failed": 0, "seconds": 0.04,
             "nodes": [{"id": "pipeline.py:etag", "value": "evaluated", "changed": true,
                        "observed_at": "2026-12-05 10:00:00.123456789", "seconds": 0.001}]},
 "steps": [{"id": "pipeline.py:etag", "kind": "sensor", "action": "run", "reason": "sensor"},
           {"id": "pipeline.py:bronze", "kind": "asset", "action": "run",
            "reason": "not_materialized", "changed": ["sensor pipeline.py:etag"],
            "detail": "changed: sensor pipeline.py:etag; sensor 'etag' was evaluated: its value changed since its last run"}],
 "summary": {"will_run": 3, "cached": 0, "unknown": 0}}
```

- **`sensors`** is in every dry run whose plan has a sensor, with or without the flag.
  `values` is `evaluated` under `--poll-sensors` and `recorded` without it. Each entry of
  `nodes` has the sensor's own `value`: `evaluated`, `recorded` (its last recorded value is
  assumed), `none` (no recorded run and not evaluated: its readers are `unknown`) or `failed`.
  `changed` (evaluated sensors) says whether what it returned differs from its last recorded
  run, `true` also when it has none; for a partitioned sensor, whether any key's does.
  `observed_at` is when its last recorded run observed it (UTC), which is how old a
  `recorded` value is; it is absent for a sensor with no recorded run and for a partitioned
  sensor. `seconds` is the time the sensor's function took, and `sensors.seconds` the time
  evaluating them took in all, worker start included. `evaluated`, `changed` and `failed`
  count sensors.
- **The steps are the plain dry run's**, decided with the new values: a sensor's own line is
  still `action: "run"`, `reason: "sensor"` (a real run runs it), and what reads a changed
  sensor is `run` with `changed: ["sensor ID"]`. A dict `partitions_from` source is expanded
  from what it returned now, so `partitions.will_run_keys` are the keys a real `get` then runs.
  An explicit `False` keeps the recorded observation, `True` counts as changed, as in a run.
- **Nothing is recorded.** The values are held in memory for the prediction and dropped. The
  metadata database, the artifacts and everything else under `.barca` are left byte for byte
  as they were (the test suite compares them), and a project with no `.barca` directory still
  has none. In particular the dry run writes no materialization or observation of the sensor,
  no run, no logs, no cost or memory estimate, no read stamp; it starts no transfer helper,
  uploads nothing, posts nothing to a server's ledger and takes no backup. The sensors write
  their output files into a scratch directory under the system's temporary directory, removed
  when the command ends. So a real `get` afterwards behaves as if the dry run had not
  happened: it polls the sensors again and finds the same change.
- **What does happen** is the sensors' own code: a sensor that writes somewhere, or calls a
  metered API, does so. Workers start (0.04 s for two sensors, 0.11 s for forty, here), a sensor's
  stdout is printed on stderr as `[ID] line`, and Python may write `__pycache__` beside your
  modules, as in any run.
- **A sensor that fails**, or runs past its `timeout_seconds=`, does not stop the prediction:
  its entry has `value: "failed"` and `error`, the sensors that answered still decide what
  reads them, and what reads the failed one is `unknown` with `reason: "sensor_failed"`. The
  JSON is printed on stdout as usual and the command exits 1 with the `step_failed` envelope
  naming the sensor, which is what a real run of it would end with. Ctrl-C stops the sensors
  and exits 130. A slow sensor is waited for, up to its `timeout_seconds=` (300 by default);
  `seconds` shows where the time went. `retries=` apply as in a run.
- **Which sensors**: the ones a real run of the same command would run. The sensors above an
  asset pinned with `barca pin` are not planned, so they are not evaluated.
- **With a server** (`--server`, a configured server, or this project's `barca serve`) the
  flag is a usage error (exit 2): a server's dry run starts nothing, a poll included. It reads
  the sensors as the server last recorded them, which under its scheduler is the last tick
  that polled each one ([Scheduling With Cron](/scheduling/), "A request reads what the scheduler polled"),
  and reports `sensors.values: "recorded"` with each sensor's `observed_at`, so a caller can
  tell how old the answer is. `--local` evaluates them on this machine instead.
- **Cost**: the prediction itself is unchanged. On a generated project of 199,763 steps and
  40 sensors (`benchmarks/scale/generate.py issue1160`, release build, one machine) a dry run
  of one end output took 2.0 to 2.9 s and 307 MiB on 0.57.0 and the same with this flag off;
  with it on, evaluating the 40 sensors added 0.11 s. Those sensors do no work, so a real
  project adds what its sensors take, run together as in a run.
- **Known limitations**: `barca status` has no such flag and still assumes recorded values.
  Tasks and forced refreshes below a failed evaluated sensor are `unknown` with reason
  `sensor_failed`, because refreshing cannot bypass a failed input. With a remote artifact
  store, a `partitions_from`
  sensor that reports "no change" (`False`) while its recorded output is not on this disk
  leaves its consumers `partitions_unknown`, as a plain dry run does.

## Restarted and queued requests

A refresh is satisfied by a successful result with the current run hash recorded at or after
the request was accepted. The original acceptance time survives server retries. This applies
per asset and per partition key, including results another run computed while this request
waited. Fully cached steps satisfied this way have reason `refreshed_by_this_run`; earlier
results and changed hashes still run. Selective cascade and cutoff rules remain unchanged.
Tasks outside scheduled ticks can repeat after a restart, including completed side effects;
refresh does not promise exactly-once task execution. See [Operating barca serve](/reference/serve-ops/).

That acceptance time is this machine's, for the database the run records in. With a
configured server the refresh is also sent to the server's ledger before anything runs, and
there it has no cutoff: the server invalidates every result it holds for the refreshed steps
when the request arrives, one another machine posted after this command started included. A
refresh that is killed or fails before it computes a step leaves that step invalidated on the
server, and the next machine that needs it computes it; sending the request again before the
run is recorded invalidates again. See [Server Mode: a Shared Ledger and --server](/reference/server-mode/).

See also: [The Cache](/reference/cache/), [Partitions](/reference/partitions/), [barca status](/reference/cli/status/), [The Run Hash](/reference/hashing/).

---

*The same text is in your terminal: `barca docs refresh`.*
