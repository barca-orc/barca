# Scheduling and `barca serve`

With scheduling enabled, every minute the server checks `Always` assets outside
the reach of explicit schedules. One cache-aware run refreshes these assets and
their eligible sinks. It never targets tasks. Paused assets and manual boundaries
stay held. A missed interval has no backlog. Use `barca serve --no-schedule` for
a request-only server.

Freshness says when each node is brought up to date, and `barca serve` is the process that
acts on it: cron schedules, an HTTP API and the web UI, running the deployed code on one machine.
From another machine, `barca get daily_report --server <url>` (and
`run`, `status`, `list`, `history`, `stats`) runs a command there and prints it here as a local
run would (`barca docs server-mode`); the HTTP API (`POST /runs`) is underneath. A configured server runs `barca get` and `barca.get()` by default. Use `--ledger` for shared local computation and `--local` for independent execution.
Deployment instructions: https://barca.sh/deploying/.

Freshness says when each node is updated. Under `barca serve` (RFC-0008):

| Freshness | Meaning |
|---|---|
| `Schedule("<cron>")` | Fires on a cron schedule while `barca serve` is running. |
| `Always` (default for assets/tasks) | Brought up to date at each tick of a scheduled node above it, and at each tick that polls an unscheduled sensor above it, in that tick's run. |
| `Manual` (default for sensors) | Refreshed by hand only: never by a tick, and never by a request for something below it, which reads its current result. A sensor is the exception: a run that needs its value polls it, whatever its freshness (on a server, a request reads what the scheduler polled: see "A request reads what the scheduler polled"). |

```python
from pathlib import Path

from barca import asset, sensor, task, Manual, Schedule


@sensor(freshness=Schedule("*/5 * * * *"))      # the only schedule
def inbox() -> str:
    return Path("inbox.txt").read_text()


@asset(inputs={"files": inbox})                  # Always (the default)
def orders(files: str) -> dict:
    return {"files": files}


@asset(inputs={"orders": orders})                # Always
def hourly_summary(orders: dict) -> dict:
    return {"summary": orders["files"]}


@task(inputs={"orders": orders})                 # Always
def send_report(orders: dict) -> None:
    print("report", orders["files"])


@asset(freshness=Schedule("0 5 * * *"))          # 5-field cron: daily at 05:00
def daily_report() -> dict:
    return {"rows": 1}


@task(freshness=Schedule("*/15 * * * * *"))      # 6-field cron: every 15 seconds
def heartbeat() -> None:
    print("tick")
```

- Cron has 5 fields (`minute hour day-of-month month day-of-week`) or 6 with a leading seconds
  field. The scheduler evaluates at 1-second resolution. There is no year field.
- Schedules only fire while `barca serve` is running; `barca get` never fires them.
- `Schedule` takes the cron expression by position and one keyword, `max_failures` (below).
  `Schedule(cron="0 5 * * *")` and any other keyword are errors when the file is read, exit 2
  (`barca docs assets`, "Accepted arguments").

### What a tick does

A tick of a scheduled node is one run with several targets: the scheduled node, then every
`Always` node below it and every `Always` node below an unscheduled sensor (one with no
`Schedule` of its own) that the run polls ("A sensor a tick polls", below). The walk down, from the scheduled node or from a polled sensor,
goes past a `Manual` asset or task (which is not updated) and stops at a node with a `Schedule`
of its own (which follows its own ticks). An `Always` node that is neither below a scheduled
node nor below an unscheduled sensor some tick polls is never touched by a tick. A tick brings each target up to
date; it does not force it:

- The scheduled node: a **sensor** is polled; an **asset** and its cone are checked, each asset
  running only if there is no cached result for its current code and inputs (`barca docs cache`);
  a **task** runs.
- An `Always` **asset** among the targets is up to date when it has a cached result for its
  current run hash; otherwise it is computed. A sensor that returns to an earlier value brings
  back the result computed then.
- An `Always` **task** among the targets fires when its last successful run used other versions of its
  inputs than the current ones (other code, another result of an asset it reads, another value
  of a sensor it reads), when a task it reads has run successfully since, or when it has never
  run. Otherwise it is up to date and does not run.

In the pipeline above, every five minutes `inbox` is polled. When it returns the same value
nothing else runs. When it returns a new one, the same run computes `orders` once, then
`hourly_summary` and `send_report`. Upstream inputs that no scheduled node is above (a plain
asset a target reads) are computed as part of the run when they have no cached result.

### A sensor a tick polls

A run polls every sensor its targets read, whatever the sensor's own freshness (`Always`,
`Manual`, or a `Schedule` of its own), and records the value. A new value changes the run hash
of every node below the sensor. No tick is ever started for a `Manual` or `Always` sensor, so
the tick that polls one brings those nodes up to date too: the `Always` nodes below a polled
sensor that has no `Schedule` are targets of the tick, like the ones below the scheduled node.

```python
@sensor()
def feed() -> str: ...

@asset(inputs={"v": feed}, freshness=Schedule("*/5 * * * *"))
def fast(v: str) -> str: ...

@asset(inputs={"v": feed})        # Always, below a sensor the tick of `fast` polls
def side(v: str) -> str: ...
```

Every five minutes the tick of `fast` polls `feed`; its targets are `fast` and `side`. When
`feed` returns a new value both are recomputed in that run. When it returns the same value the
poll is the only step that runs: `fast` and `side` are cache hits.

- **The targets are fixed by the graph**, not by whether the value changed: `GET /runs/{run_id}`
  lists `side` as a target of every tick of `fast`, and an unchanged value costs a cache check.
- **The walk from a polled sensor follows the rules above.** It passes a `Manual` asset or task
  without updating it and stops at a node with a `Schedule` of its own. To keep a node below a
  polled sensor on a slower rhythm than the ticks that poll the sensor, give that node its own
  `Schedule`.
- **It repeats.** `side` is a target, so the sensors `side` reads are polled by the tick of
  `fast` as well, and the `Always` nodes below the unscheduled ones are its targets in turn. Only a sensor does
  this: an asset that a target reads is computed when it has no cached result, and what else
  reads that asset is not a target.
- **Each node says which schedule reaches it.** `refresh_path` in `barca status --json`, `GET
  /state` and `GET /nodes` is this target list read back per node: the schedule whose tick has
  the node as a target, its next tick, and how many finished ticks did not leave the node
  fresh; `null` for a node no tick targets (`barca docs status-fields`, "Refresh path"). A
  node that is not fresh also says why (`cause`) and what explains it (`root`): a chain no
  schedule reaches reads `no_refresh_path` with the root `no_schedule` at its topmost node,
  which is where a `Schedule` would have to go.
- **`Manual` on a sensor** (the default) means no tick is started for it: it is polled only
  when a run needs its value, and each tick that polls it brings the `Always` nodes below it up
  to date. `Always` on a sensor behaves the same way.
- **A sensor with a `Schedule` of its own is the exception.** Its ticks bring the `Always`
  nodes below it up to date, and a tick of another node that reads it polls it without
  targeting them. So when the sensor's schedule is slower than a tick that reads it, a node
  below the sensor can be out of date for up to one of the sensor's intervals after the faster
  tick saw the change; and two schedules on the same cron, one on the sensor and one on a node
  that reads it, do not both compute what is below the sensor.
- **An `Always` task below a polled sensor** fires under the task rule above: when the version
  of something it reads changed since its last successful run, not at every tick.
- **Paused and pinned nodes are left alone**, as for any target: a paused node is a skipped
  step (`barca docs incidents`) and a pinned asset is read as its pinned result
  (`barca docs pins`).
- **Two schedules can have the same target** (both poll the same unscheduled sensor, or one
  node is below two scheduled nodes). When their ticks do not overlap, the second finds
  a cached result and a task that is up to date. When they fire in the same second, a shared
  asset is still computed once (the second run waits for the first, or takes the result it just
  finished), but each run fires a shared task: a task is never shared between runs. Put one
  schedule on the sensor, or give the task a `Schedule` of its own, when a task must fire once
  per change.
- A failure of any target counts as a failed tick of the schedule ("Failures and
  `max_failures`").

`barca get` and `barca run` are unchanged: a request computes its target and what the target
reads, never what is beside it.

### A request reads what the scheduler polled

Under `barca serve` with the scheduler running, a run someone asked for (`POST /runs`, the web
UI, a `--server` client, a `barca get` or `barca run` beside the server) does not poll a sensor
the scheduler keeps polled. It reads the sensor's last observation: the sensor's step is
`cached`, with the detail `polled by the scheduler since its last tick was due: that
observation is read as it is; name it in --refresh to poll it now`, and what is below the
sensor is decided against that observation.

- **Which sensors.** A sensor with a `Schedule` of its own, and a sensor that a tick's run
  polls ("A sensor a tick polls", above). A sensor no schedule polls is polled by every request.
- **When.** The observation was recorded at or after the latest instant one of those ticks was
  due. With two schedules polling the sensor that is the later of the two. When the
  observation is older (the tick is still queued or running, was skipped, failed, or its
  schedule is paused), the request polls the sensor itself.
- **What a request then sees** is the data as of the last tick: behind by at most one interval
  of the fastest schedule that polls the sensor. Schedule the sensor as often as a request
  must be current.
- **A request with `--refresh` or `--refresh-all` polls** every sensor it needs.
- **Everything else polls as before**: a tick, a run outside a server (`--local`, or no server
  running), a server started with `--no-schedule` or `--read-only`, and a partitioned sensor.
- `--dry-run` and `barca status` do not apply this rule: they report the sensor's step as one
  that runs (`sensor`). A dry run on the server polls nothing and decides with each sensor's
  last recorded value; `sensors.nodes[].observed_at` in its JSON says when that was, so a
  caller sees how old the answer is. `--poll-sensors` is a usage error with a server
  (`barca docs refresh`, "Evaluating the sensors").
- `timings.sensors` in the run's JSON counts the sensors that were polled, so a request that
  read all of them reports 0.

The cache is keyed by the sensor's value, not by time. A sensor that returns to a value it had
before (a row count, a status flag) brings back the result computed for that value. Return
something that identifies the version of the data, such as an etag or a last-modified time. A
scheduled asset that fetches data in its own body, with no sensor upstream, has nothing on its
input side that can change: it is computed once and then served from cache on every tick, until
its code or a declared `env=` variable changes or it is named in `--refresh`.

With `--watch`, an edit to an `Always` node changes its run hash; the next tick that targets it
recomputes it. Nothing happens between ticks.

A tick's run is recorded with `triggered_by: "schedule"`, the tick it was started for
(`scheduled_at`) and the schedule (`schedule_id`, the scheduled node's id), in
`barca history --json`, `GET /runs/{run_id}` and the `barca.run` span (`barca docs telemetry`),
whose resource names every target of the tick, sorted (`get hourly_summary,inbox,orders,send_report`).
Its `job` is the scheduled node.

### `Manual` pins itself

A `Manual` asset or task is never run by a tick, and a `barca get` or `barca run` of something
below it does not recompute it: whatever reads it reads its latest result, even when its inputs
or code have changed since. Nodes below it are hashed against that result (its run hash and its
bytes), so they are not recomputed because of it until it changes, and are recomputed once it
has a new result: a refresh by hand that gives new bytes makes them stale even when its code
and inputs did not change. Only naming it in `--refresh` gets it recomputed:
`barca get baseline pipeline.py --refresh baseline` (or `--refresh-all`). That holds when it is
the target too: `barca get baseline pipeline.py` returns its current result, with the stale
note, and exits 2 when it was never computed. A `Manual` task named as the target of
`barca run` runs. The next tick then finds what reads it out of date and updates it.

```python
from pathlib import Path

from barca import asset, sensor, task, Manual, Schedule


@sensor(freshness=Schedule("*/5 * * * *"))
def prices() -> str:
    return Path("prices.txt").read_text()


@asset(inputs={"etag": prices}, freshness=Manual)
def baseline(etag: str) -> dict:                 # only an explicit request updates it
    return {"baseline": etag}


@asset(inputs={"baseline": baseline, "etag": prices})
def report(baseline: dict, etag: str) -> dict:   # recomputed when prices changes
    return {"baseline": baseline["baseline"], "etag": etag}


@task(inputs={"baseline": baseline})
def publish(baseline: dict) -> None:             # fires only when baseline is refreshed
    print("publish", baseline["baseline"])
```

When `prices` changes, `report` is recomputed reading the pinned `baseline`, and `publish` does
not fire. `barca get report` prints a note when it reads a `Manual` node that is stale:

```text
[barca] note: baseline is Manual and stale; barca get baseline pipeline.py --refresh baseline to recompute
```

`barca status` reports such a `baseline` as `stale`, and decides `report` against the result
every run reads: once `report` is up to date against it, it is `cached` and its `detail` names
`baseline` as what is held back (`barca docs status`, "Cache state").

A `Manual` node that has never been computed cannot be read. `barca get report` is then a usage
error (exit 2) whose remediation is that command; under a tick, the nodes that read it are
reported `blocked` in the run (a `skipped` step with reason `blocked`) and the tick is not an
error. Sensors are polled whenever a run needs them, whatever their freshness (on a server, a
request reads what the scheduler polled, below). A partitioned
`Manual` node is not pinned yet: it is computed like an `Always` node.

`POST /runs` (and `--server`) runs what `barca get` or `barca run` would run, so a `Manual` node
is read as it is there too. The older aliases `POST /get/<node>`, `POST /run/<task>` and
`POST /run` compute what they are asked for as before, `Manual` upstreams included;
`POST /run/<task>` recomputes every upstream asset.

### Failures and `max_failures`

A node that fails in a tick's run stops only what depends on it; the other targets still run.
It is still out of date, so the next tick tries it again. `Schedule(cron, max_failures=N)`
(default 5) caps consecutive failed ticks of a scheduled node: past it the node's ticks are
skipped and `GET /schedule` reports `failing: true` with `failures` and `max_failures`. The count
is kept in the metadata DB across restarts. It resets on a successful tick, and when something
the tick failed on succeeds in another run: an explicit request for the scheduled node or for a
node that failed (`barca get`, `barca run`, `POST /runs`), or a new result of one of that node's
inputs. Ticks skipped while the job is paused, or while a run of its node is in flight, are not
failures and are not counted.

```text
@sensor(freshness=Schedule("*/5 * * * *", max_failures=3))
```

```text
[barca] pipeline.py:inbox failing: 3 consecutive failed ticks (max_failures=3); skipped until an explicit request or a change in its inputs
```

From the CLI, `barca status --problems` lists a failing (or paused) schedule with the error of
its last run, and `schedule` in `barca status --json` has the same `failures`, `max_failures`,
`failing`, `paused` and `next_fire` as `GET /schedule`; `barca doctor` with a server fails its
`server_scheduler` check while one is failing (`barca docs status`, "Schedules").

A tick is skipped, not queued, while a run of the same node is pending or running, whoever
started it: an earlier tick, `POST /runs` naming the node, or a `POST /runs` of every asset and
sensor (it does not hold back a scheduled task). A `barca get` or `barca run` started from a
shell on the same project (the same `.barca/`) counts the same way: `barca get <node>`,
`barca run <task>`, or a `barca get` of every asset and sensor. The server finds it in the
metadata database as a `running` run whose process is alive; a `running` row left by a run that
was killed does not hold a tick back, nor does one whose process cannot be checked from here
(another machine's run in a restored backup). The skip is a line on stderr naming the run
in flight, `last_skipped`, `skip_reason: "in_flight"` and `skipped_for` in `GET /schedule`
(kept in memory: a restart clears them), and, with telemetry on, a `barca.run` span with status
`skipped` (`barca docs telemetry`).
The next tick after the run ends fires as usual. Only a run of the node itself counts: a run of
a node downstream of it does not hold the tick back, though it computes the same upstream cone.
Two scheduled nodes that share an upstream, or a target below an unscheduled sensor both poll, run
separately. If their ticks coincide, an asset they share is computed by one run and taken by
the other, a task they share fires in both, and the sensor is polled by both: schedule the
sensor once and let the `Always` nodes below it follow instead.

```text
[barca] scheduled run pipeline.py:orders skipped — run 1b942bb33182 of the same node still in flight
```

## A schedule that missed its slot

After a delayed wakeup, each existing schedule fires at most once for its latest missed cron slot. Pauses, failure limits and runs already in flight still apply. A busy metadata store postpones admission. Other admission errors degrade health and the scheduler retries that job's slot up to three attempts before logging that it gave up. Other jobs keep ticking. Startup also coalesces downtime into one catch-up per existing schedule, and anchors new schedules at startup. A backward clock step resets future cursors to the corrected time.

Where a schedule stands is decided once, on the server, and every surface reads that answer:
`GET /schedule`, the `schedule` block of `GET /state` and of `barca status --json` (`GET
/nodes`), and the web UI, which shows the values and compares no times itself.

- `last_fired` is its newest tick: the slot of the newest run the schedule started or queued.
  `last_run_id` is that run and `last_status` its status as `barca history` words it, `pending`
  while it waits in the run queue. The node's own last result is not the schedule's last run:
  a tick that found the node up to date ran and wrote nothing.
- `late_since` is the first elapsed slot after the latest recorded scheduler decision. A
  slot skipped while a run was in flight counts as a decision. This field is `null` while
  on time, paused or held, and when no decision or run is recorded.
- `late` is true when `late_since` is further back than the schedule's grace plus its queue
  wait. The grace is 60 seconds, or half the interval for a schedule more frequent than every
  two minutes. The queue wait is the median wait, from slot to start, of the schedule's newest
  20 runs or, when longer, the wait of its newest tick's run. So a tick whose run waits for a
  run slot does not make its schedule late: the run queue is behind, and `GET /queue` says by
  how much. A paused schedule is never late.
- `typical_queue_wait_seconds` is how long the schedule's ticks typically wait for a run slot:
  the median, in whole seconds, of the queue waits its newest 20 fired ticks recorded (0 with
  none). `typical_run_seconds` is how long their runs typically take from start to end: the
  median of the newest 20 that succeeded, `null` with none. `queue_bound` is true when the
  typical wait exceeds the schedule's interval: its ticks wait for a run slot longer than they
  are apart, and more run slots (`--max-runs`) or a slower schedule is what helps.

A schedule reports `held` after its consecutive failures reach `max_failures`. Its cron slots continue, but it skips them until recovery. In-flight skips count as scheduler decisions. Three or more in the latest twenty decisions give an otherwise on-time schedule the state `overrunning`. The schedule registry and node status expose `state` and `state_detail`, and the refresh path carries the same `state`.

These feed two estimates, both computed on the server and both rounded up to 5 seconds. A run
waiting in the queue has `estimated_start_at` in `GET /queue` (`barca queue --json`): each of
the `max_runs` slots frees when its run ends (its start plus its schedule's typical run time,
never before now), and a waiting run takes the slot that frees first, in queue order; a run
no schedule started takes the median of the schedules' typical run times. `wait_seconds` is
how long the run waits for a slot, to its start or to that estimate. And every node that is
not fresh has `expected_fresh_at` or only `recheck_at` in `barca status --json`, `GET /state`
and `GET /nodes`: the next tick that reaches it, the wait ahead of that tick's run, and the
typical durations of the steps before the node (`barca docs status-fields`, "Times").

### When ticks wait for a run slot

A server runs at most `--max-runs` runs at once (`[server] max_runs`; `barca docs
server-mode`), and a tick's run waits in the run queue for a slot. When schedules overlap
(one run slot, two schedules whose runs together take longer than they are apart), a schedule
keeps firing on time while its nodes are brought up to date late, and nothing about the
schedule itself is wrong. Status says so: a node that is not fresh, on a refresh path whose
schedule is queue-bound or whose newest tick is waiting for a slot now, has `cause: "queued"`
and the root `{"kind": "queue", "node": "<the scheduled node>"}` (`barca docs status-fields`,
"Cause" and "Root"). The root in `barca status --rollup` names the wait and the setting:

```text
1. run queue: pulse
     holds 6 nodes (6 assets): 6 queued; 20m of gap across nodes (node-time)
     why:  pulse's ticks wait about 2m for a run slot, every 1m: max_runs is 1
     do:   raise max_runs: barca serve --max-runs N or [server] max_runs in barca.toml, or space the schedules
```

The action is `raise_max_runs` for a queue-bound schedule and `wait` for one whose tick is
only waiting now. The two fixes: more run slots, when the machine has the capacity for runs
side by side; or schedules spaced so their runs do not overlap (`*/5` and `2-59/5` instead of
two `*/5`), or slower ones. Nothing new is recorded for this: the wait is the tick record's
`queue_wait_seconds`. `max_runs` is named with its number by a server, and by `barca status`
on a machine whose `barca.toml` sets it. What a run costs outside its steps (startup, the
dry run, bookkeeping), which is part of why short runs overlap, is measured in
https://github.com/barca-orc/barca/issues/951.

```bash
barca status --server --json | jq -r '.nodes[] | select(.cause == "queued") | [.name, .root.node] | @tsv'
barca status --rollup --server --json | jq '.roots[] | select(.kind == "queue") | {node, detail, action}'
```

The web UI's Schedules page shows a late schedule as `late by 12m`, late ones first, instead of
a countdown to a next slot it will not keep, and the Assets page lists it among the causes with
the same words. A `--read-only` server gives the same answer from the shared metadata:
schedules fire on the server that owns the scheduler, and the read-only one only reads their
runs and the queue. Without a server, `barca status --json` reads the same from this
machine's `.barca/`.

```bash
curl -s localhost:8274/schedule | jq '.[] | select(.late) | {id, late_since, last_fired, last_status}'
barca status --json | jq '.nodes[] | select(.schedule.late) | {id, schedule}'
```

Known limitation: the queue wait is read from the runs a schedule started, so a schedule whose
run history was deleted (`barca gc`) has a typical wait of 0 until it runs again.

## Pausing one schedule

To hold one job back for a maintenance window or a planned manual rebuild, pause it; the rest of
the schedule keeps firing. From the CLI (experimental, new in 0.44), name the scheduled node:

```bash
barca pause --schedule daily_report --server                              # until resumed
barca pause --schedule daily_report --until 2h --server                   # for two hours from now
barca pause --schedule daily_report --until 2026-10-21T06:00:00Z --server # until a time (RFC 3339)
barca resume --schedule daily_report --server
barca pause --server --json   # what is paused: {total, paused: [...], schedules: [{id, paused_at, until}]}
```

The same over HTTP; the id is the node's full id (percent-encode a `/` in it) or its name:

```bash
curl -X POST http://127.0.0.1:8274/schedule/daily_report/pause                              # until resumed
curl -X POST 'http://127.0.0.1:8274/schedule/daily_report/pause?until=2026-10-21T06:00:00Z'  # until a time (RFC 3339)
curl -X POST 'http://127.0.0.1:8274/schedule/daily_report/pause?until=2h'                    # for a duration from now
curl -X POST http://127.0.0.1:8274/schedule/daily_report/resume
```

`--until` (and `?until=`) takes a duration from now on the server's clock (`45s`, `30m`, `2h`,
`7d`, `2w`) or an RFC 3339 time; anything else, or a time that is not in the future, is a usage
error (exit 2, `400`). A name that is not a scheduled node is a usage error too (`404`), and
the commands need a server, as `barca pause` does (`barca docs incidents`).

Each answers the job's `GET /schedule` entry, which `--json` prints as it is (without `--json`:
one line, `pipeline.py:daily_report: paused until resumed · cron 0 6 * * * · next fire ...`,
and a note on stderr). It reports `paused` and `paused_until` (RFC 3339 UTC, `null` for a pause until resumed). `barca pause` with no target lists the paused
schedules under `schedules` beside the paused nodes, and `barca status --problems` lists a
paused schedule's node. While a job is paused its due ticks are
skipped: a line on stderr, `skip_reason: "paused"` in `GET /schedule`, and with telemetry on a
`barca.run` span with status `skipped` and reason `paused`. A pause ends at `until`, or when the
job is resumed; the ticks skipped while it was paused are not caught up.

A pause is kept in the metadata DB (`schedule_state`), so a restart, such as a deploy, does not
resume a job someone paused. A pause on a node that is no longer scheduled is kept and applies
again if the schedule comes back. A `--read-only` server refuses both routes with `403`.

Cron is evaluated in one timezone for the whole server, set with `--timezone`: `local` (the
default: the zone of the machine or container), `utc`, or an IANA name such as
`America/New_York`. `local` and `utc` are accepted in any letter case; IANA names are spelled as
in the tz database. Any other value is a usage error: the server exits 2 and names the value.
A named zone's rules come from the copy of the database inside the binary (release 2026f), on
every machine; `local` asks the machine. A zone whose rules change after that release follows
them when barca ships the newer database.

`barca list` talks to no server and does not know its `--timezone`. Its next fire times (the
`NEXT FIRE (LOCAL TIME)` column, `next_fire` in JSON) are the next match of the cron expression
in the local time of the machine `list` runs on. For a server started with another zone, ask the
server: `GET /schedule` returns `next_fire` as RFC 3339 UTC, computed in the server's zone.

```bash
curl -s http://127.0.0.1:8274/schedule         # [{"id": ..., "next_fire": "2026-10-09T05:00:00Z", "failures": 0, "failing": false, ...}]
```

```bash
barca list pipeline.py                         # shows each schedule and its next fire time
barca serve pipeline.py                        # HTTP API + scheduler + web UI on 127.0.0.1:8274
barca serve pipeline.py --timezone utc         # evaluate cron in UTC (default: local)
barca serve pipeline.py --no-schedule          # API only, no scheduler
barca serve pipeline.py --watch                # dev: re-parse the DAG when files change
barca serve pipeline.py --read-only            # inspect only: no runs, no scheduler
barca serve pipeline.py --host 0.0.0.0         # listen on every interface (containers, VMs)
```

`--read-only` serves the API without the ability to change anything: run, cancel, pause and reset
endpoints return `403`, the scheduler never starts, and every read of the metadata DB goes through a
private copy, so it is safe to point at a project another process is running.

### The metadata DB at startup

`serve` names the database it uses on its first line, after the environment and the artifact
store, with the format it is in:

```
[barca] env prod (--env); artifact store local (.barca/envs/prod/artifacts); metadata .barca/envs/prod/metadata.db (db format 1)
```

A writer server (not `--read-only`) sets that database up before it binds the port, migrating an
older one in place (with no database yet the line says `(not created yet)`, and the first run or
the scheduler creates it). When it cannot, it exits 3 instead of serving with its scheduler off, naming
the file and what to do:

```
the metadata DB .barca/envs/prod/metadata.db cannot be used: it does not start with a SQLite header

Not a problem in your code. If a newer barca wrote this database, upgrade barca. Otherwise put a backup back with `barca state restore` (it moves .barca/envs/prod/metadata.db aside first), or start an empty history with `barca state reset` (the Reset database button in the web UI of a running `barca serve`), which moves .barca/envs/prod/metadata.db aside and prints how to undo it.
```

A database barca cannot use is one that is not a SQLite file, was written in a newer format, or
has a malformed schema. An empty file (0 bytes) holds no history, so it is not one: a `touch`, a
backup tool or a script that opened the path before barca created the database leaves one, and a
writer initializes it as a new database, with one line on stderr naming it (`[barca] note: the
metadata DB .barca/metadata.db was empty (0 bytes); initialized it as a new database`). `get` and
`run` do the same. A lock another process holds is waited for (up to 60
seconds) before the port is bound; a failure to open or write the file is exit 3 too. `get` and
`run` give the same error, exit 3, with `reason` `metadata_unusable` in the JSON envelope.

A `--read-only` server never writes the file. It reads an empty one as no history yet (its
startup line says `(not created yet)`, after a note) and leaves it for a writer to initialize.
For a file it cannot use it keeps serving: its startup line says
`(unusable)`, a warning follows, `GET /health`
reports the error in `metadata_error`, and every route that reads history answers `500` with the
error envelope, `reason` `metadata_unusable` and the remediation. `metadata_error` goes back to
`null` once a read succeeds again (after the writer migrated the file, or it was restored).

`GET /health` also has `scheduler_enabled`: `false` with `--no-schedule` or `--read-only`, and
while stopped on a metadata error. It returns to true after a successful restart.

A writable scheduler publishes the experimental `scheduler_liveness` object on
`GET /health`. Request `GET /schedule?include_liveness=true` for the same object
beside the `jobs` array. The default `GET /schedule` response is the jobs array.
`heartbeat_at_ms` and `operation_started_at_ms` are absolute Unix milliseconds;
the loop publishes its heartbeat every 20 seconds. Subtract the operation start from the
current time to measure how long `operation` has waited. The normal wait for the next
cron second leaves `operation` null.
`last_due_slot` and `last_enqueue` are Unix seconds. Values are null until observed.
Health returns HTTP 200 with `status: degraded` and a liveness `reason` during
restart backoff or after 60 seconds without a loop heartbeat (120 seconds during
startup). Retries start one second after an unexpected exit, double up to sixty
seconds, and reset to one second after ten minutes of uptime. `restart_count` and
`last_exit_reason` survive task restarts within the process. Draining takes precedence.
Servers without a local scheduler omit liveness on health and return null in the schedule envelope.

A writable server checks the metadata WAL every minute. `GET /health` reports the last
measurement under `metadata_wal`: remaining bytes, the threshold (64 MiB), whether the WAL
exceeded it before the check, frame counts, and any blocker. Above the threshold the server
also tries TRUNCATE with a 100 ms busy timeout. An external transaction can keep the WAL
growing until its reader closes. If another database operation holds the file lock
for 100 ms, the server reports `busy: true` with `frames` and `checkpointed` set to
`-1` because it could not measure them. The next check retries.


With `--env <name>` the database is `.barca/envs/<name>/metadata.db`. If `.barca/metadata.db` (the
default environment's) is also there but empty or not a database, often left by a container that
started once without `--env`, `serve` warns once, naming both files. A valid one is the default
environment's history and is left alone.

```bash
barca serve pipeline.py --env prod             # the startup line names .barca/envs/prod/metadata.db
curl -s http://127.0.0.1:8274/health           # {..., "scheduler_enabled": true, "metadata_error": null}
```

`serve` binds to `127.0.0.1` by default, and authentication is off unless you turn on project
tokens (`--auth token`; `barca docs server-mode`, "Opt-in project tokens"). `--host 0.0.0.0` (or `::`)
listens on every interface, which a container or VM needs for the port to be reachable from
outside; barca then prints a warning on stderr, because anyone who can reach the port can trigger
runs when authentication is off. Turn on tokens, or keep it on a private network or behind a
proxy that authenticates. Open
`http://127.0.0.1:8274/` for the web UI. Endpoints are documented at
https://barca.sh/reference/server-api-endpoints/; the normative wire contract is
https://github.com/barca-orc/barca/blob/main/specs/interfaces/server-api.openapi.yaml. Handler errors are
JSON, while malformed request parameters can produce plain-text extractor errors.
`GET /schedule` reports live schedule status. Behind
nginx or Traefik (any path prefix, live logs included): https://barca.sh/deploying/.
Full model: https://barca.sh/scheduling/.

The UI shows what is running now on every page, whoever started it (the scheduler, another
client, a `barca get` in a shell on the same `.barca/`): a running node pulses on the graph and
the pipeline page, the assets list shows a Running badge with the elapsed time (and keys
done/total for a partitioned node) linking to the run, each pipeline and group counts its
running nodes, and Runs in the sidebar shows how many runs are in progress. It reads `GET /state`,
whose `running` field names the run working on each node, every 2 s while anything runs.
`GET /runs?status=running` lists the runs in flight with the nodes each is working on
(`barca history --status running --server`).

The Runs page's strip is `activity` of `GET /runs` (`barca history --activity --server`): the
runs started in each of the last 24 hours, counted by the server over every recorded run of
the window, whatever the list has loaded, with each hour's median time and leading failure in
its bar's tooltip. Every filter of the page is the server's, by the name of `barca history`'s
flag: the status chips (`status=not_successful`, `status=running`), a bar (`since` and `until`
of its hour), the search (`search`, over run id, target and job) and "Hide schedule runs"
(`not_triggered_by=schedule`). The list, its count and the strip are of the runs the filters
keep, in every recorded run and not only the ones loaded.

The page hides a schedule's runs until asked: on a server that ticks every minute they are
nearly all of the history, and the runs someone started are what the page is opened for. What
that hid in the last 24 hours is said under the strip with how many did not succeed
(`activity.excluded`), and "Show schedule runs" lists them; the browser remembers the choice.
A run that recorded no trigger (from before barca stored it) is never hidden. Runs in progress
come first in the list whatever its length, so a long backfill stays in view behind any number
of newer ticks.

The UI's Runs view shows persisted CLI, scheduled and HTTP runs, plus queued/live server
runs, with what started each. Select a run to inspect its status, timing, steps, errors and
logs. After triggering a node in the graph, use View run to open its details; even a cache hit
records a new run. The same inspection is available through `GET /runs?limit=100` and
`GET /runs/{run_id}`, which read the metadata DB beside the runs writing it (a `--read-only`
server reads private copies). A run the server started keeps its full
outcome in the DB, so `GET /runs/{run_id}` gives the same answer after a restart.

What a run keeps is bounded by what it computed, not by how many keys it served from cache
(0.30.2, #623):

- Its outcome lists at most 1000 keys of a partitioned target; past that, the keys it
  computed and a count of the others (`barca docs partitions`, "Many keys").
- `GET /runs/{run_id}` lists at most 1000 of its recorded steps (`?limit=N` for another
  number, `?all=true` for every one; failed steps are kept first), with `steps_page: {total,
  truncated}`; `barca history RUN_ID` takes `--limit N` and `--all` the same way. A run records
  a step per key it computed, never per cached key.
- The server keeps a finished run's outcome and event stream in memory for an hour, and at most
  64 MB of them: past that the oldest finished runs are dropped first (their record stays in the
  DB, where `GET /runs/{run_id}` reads it; `GET /runs/{run_id}/events` is then `404`). The run
  that finished last is always kept. After each run the server hands the memory the run freed
  back to the system, so its resident size returns to its idle size between ticks.

## Calling the server

Deploy the project code and its Python dependencies on the server, keep `.barca/` on
persistent storage, and start `barca serve pipeline.py`. Workers execute on that machine.
From another terminal, trigger a deployed asset or task:

```bash
curl -X POST http://127.0.0.1:8274/runs -d '{"command": "get", "targets": ["daily_report"]}'  # an asset and its dependencies
curl -X POST http://127.0.0.1:8274/runs -d '{"command": "run", "targets": ["publish"]}'       # a task
curl -N http://127.0.0.1:8274/runs/RETURNED_RUN_ID/events   # its progress lines and outcome, as they happen
curl http://127.0.0.1:8274/runs/RETURNED_RUN_ID/logs        # what its steps wrote so far (`barca logs`)
curl http://127.0.0.1:8274/runs/RETURNED_RUN_ID             # the run and its outcome; also after a restart
curl http://127.0.0.1:8274/runs/RETURNED_RUN_ID/output      # the final artifact's bytes
```

Replace the target names with functions in the deployed pipeline. `POST /runs` takes the flags
of `barca get` and `barca run` as JSON (`targets`, `refresh`, `refresh_all`, `cascade`,
`dry_run`, `agent`) and answers `202` with the run id at once, which is the id
`barca history` shows, and the run's place in the run queue (`barca docs serve-ops`, "The run queue"). The targets are checked first, in the CLI's words: a request a local
command would refuse starts nothing. The event stream sends each stderr line a local run
prints (`line`, tagged `when: agent` or `always`), each line a step writes (`log`, with its
`stream`, `stdout` or `stderr`, and `ts`, when it was written), each step's
result (`step_finished`, with `cached: true` for a cache hit), and `run_finished` with the
outcome: the exact `barca get --json` body on success, the failed-run body and the error
envelope on failure. Reconnecting replays the run from its first event (the CLI's clients skip
what they already printed, and ride through a restart: `barca docs serve-ops`, "Clients ride through a restart"). Remote clients use the URL of the private server or its authenticating proxy in
place of the loopback address above. The older `POST /get/<target>`, `POST /run/<target>`,
`POST /run`, `GET /status/<id>` and `GET /events/<id>` routes stay for one more minor release.

From Python, `barca.get("daily_report", server="http://127.0.0.1:8274")` (or `server=True`
with `BARCA_SERVER` or `[server] url` set) runs it on the server and returns its value.
`barca.Client`, the older standard-library HTTP client, is deprecated: it warns when
constructed, with no scheduled removal (a removal lands in a minor release).

With a remote store configured, `barca serve` uploads artifacts and backs its metadata DB up
every minute it changed (`barca docs backup`); `barca state restore`
and `barca state reset` refuse to run while it is up. To start its metadata DB over (one it
cannot read, say), use the web UI's **Reset database** button or `POST /state/reset`: it moves the
database aside to `metadata.db.reset-<UTC>` and starts empty, refused with `409` while a run is
pending or running:

```bash
barca serve pipeline.py                  # local ledger; artifact uploads and backups enabled
```

Other machines share the server's results by pointing `[server] url` (or `BARCA_SERVER`) at
it. With `--ledger` local runs read cache hits from the server and post their results. By default `get` and `run` execute on that server (`barca docs server-mode`).

## Operating the server

The run queue and `barca queue`, stopping the server and its drain, restarting without losing
work, the stop grace a supervisor needs, containers with a memory limit, a capacity shared by
every run and the run timeout are in `barca docs serve-ops`.

## Source load failures

A broken source does not disable unrelated schedules. Serve excludes its definitions
and graph-dependent nodes while retaining healthy definitions, even in a file with a
blocked sibling node. Startup logs and the UI report unloaded sources and affected
node IDs; `GET /health` exposes the same `load_errors`. With `--watch`, repaired
configured sources and schedules rejoin automatically. One-shot commands stay strict.


A task may raise `barca.Skip("reason")` when external work makes this tick unnecessary.
It records a skipped attempt without retry, output or freshness advancement. Skips preserve
consecutive failure counts: they neither increment nor reset them. The next scheduled tick
runs normally, unless the schedule was already held. See `barca docs tasks`.

See also: `barca docs serve-ops`, `barca docs server-mode`, `barca docs telemetry`, `barca docs assets`.
