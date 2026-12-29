---
title: "Operating barca serve"
description: "Operating barca serve: the run queue, stopping and restarting without losing work, the stop grace a supervisor needs, a shared capacity and the run timeout."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/serve-ops.md
---

<!-- Generated from crates/barca-cli/docs/serve-ops.md (barca docs serve-ops). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

A running server accepts runs into a durable queue, drains when told to stop and resumes the
queue when it starts again. For whoever deploys and restarts it: the run
queue and `barca queue`, what each signal does and the exit code it ends with, the stop grace a
supervisor must allow, memory limits in containers, a capacity shared by every run, and the run
timeout. What a schedule does is [Scheduling With Cron](/scheduling/).

## Commands typed in the server's project

The server listens on a Unix socket in its project, `.barca/serve.sock`, beside its metadata
database, and says so when it starts:

```
[barca] project socket .barca/serve.sock (barca commands in this project use this server; --local runs them here)
```

A `barca` command run in that directory (by an operator over SSH, a cron job, a deploy script)
goes to the server through it: `get` and `run` join the run queue below, `status`, `history`,
`logs` and the rest are answered by the server, and `gc` runs inside it. The socket is
owner-only (mode `0600`) and asks no token, so run those commands as the user the server runs
as.
`barca state restore` and `barca state reset` refuse while the server is up. The whole table,
`--local`, and what a killed server's leftover socket does: [Server Mode: a Shared Ledger and --server: In the server's own project](/reference/server-mode/#in-the-servers-own-project-the-project-socket).

## The run queue

Every run the server accepts joins its run queue: `POST /runs` and the older trigger routes, a
`--server` client, the web UI, and each scheduled tick. The run is recorded in the metadata DB
(`run_queue`) under its run id before the server answers, so a restart does not lose it. Runs
start in the order they were accepted, at most `--max-runs` at once (`[server] max_runs` in
`barca.toml`, default one per core); the others wait with status `pending`. `POST /runs` answers
`202 {"run_id", "status", "position", "waiting_for"}`: `running` when it started at once, or
`pending` and its place in the queue (1 = next); `waiting_for` is `"restart"` when the server is
draining (below) and `null` otherwise. A run someone asked for (API, UI, CLI) starts ahead of waiting scheduled runs, and while a
scheduled run holds a slot and every slot is taken, it may use one extra slot of its own. A
request can give that place up (`--queue last`) or, where the server allows it, ask for the
front (`--queue first`); both are below.

An evaluation (`POST /evaluate`, `barca evaluate`; experimental) joins the queue too, as a
requested run: it takes a run slot and waits for the shared capacity, and may ask for the
front. Its queue row carries no given value (the values stay in the server's memory), so it
is the one kind of run a restart does not resume: a server that stops ends it `cancelled`
([barca evaluate](/reference/cli/evaluate/)).

### Queue a run last: `--queue last`

A requested run can give that place up (experimental). `barca get` / `barca run` with `--queue
last`, or `"queue": "last"` in the body of `POST /runs`, joins the queue behind every run that
waits, the scheduled ones included, and is ordered with scheduled work from then on. Use it to
start a large backfill by hand without delaying the schedules.

```bash
barca get sales --server --queue last --refresh-all   # behind the server's waiting runs
barca run backfill --queue last                       # in the project a `barca serve` runs in
curl -X POST http://127.0.0.1:8274/runs -d '{"command": "run", "targets": ["backfill"], "queue": "last"}'
```

- **For a run slot**: the requests that did not ask for it start first, in the order accepted;
  then the scheduled runs and the runs queued last, together, in the order accepted. A run
  queued last is behind the scheduled runs accepted before it and ahead of the ones accepted
  after it, so a steady stream of ticks does not starve it. It takes no slot past `max_runs`,
  and a default request made while it holds a slot may use the extra slot, as beside a
  scheduled run. With a free slot it starts at once: there is nothing to wait behind.
- **For the shared capacity** (`--capacity`, below): its steps wait in line as a scheduled
  run's do, behind requested steps and, among scheduled runs, in the order the runs first
  asked. A step that has waited `scheduled_max_wait_seconds` goes ahead of requested ones, as a
  scheduled step does. `capacity.waiting[].origin` reads `scheduled` for it.
- **Where it shows**: `queue` is `"last"` in the answer of `POST /runs`, on the run's entry in
  `GET /queue` (`barca queue --json`; the table ends its row with `queued last`) and in
  `GET /runs/{run_id}` while the run waits or executes. It is `null` for every other run, and
  in `GET /runs/{run_id}` once the run has finished: the place is kept in the queue's record
  (it survives a restart while the run waits), not with the finished run.
- `--queue next` is the default, spelled out. `--queue` is a usage error (exit 2) when the
  command runs on this machine (no server, `--local`, or a configured server used only as the
  ledger): a run there starts at once and has no queue.
- Nothing running is stopped, and the order among scheduled runs is unchanged. The web UI has
  no control for it yet.

### Queue a run first: `--queue first`

A request can also ask for the front of the queue (experimental, #1434), on a server that
allows it. `barca get` / `barca run` with `--queue first`, or `"queue": "first"` in the body of
`POST /runs`, starts ahead of every run that waits, the requests accepted before it included.
Use it for a short run a person waits on while a large requested run and the schedules hold
the server.

```toml
# barca.toml of the server
[server]
queue_first = true     # accept "queue": "first"; without it such a request is refused (403)
capacity = 4
first_headroom = 1     # optional: weight the steps of first runs may take above the capacity
```

```bash
barca get validated --server --queue first     # ahead of every waiting run
barca run hotfix --queue first                 # in the project a `barca serve` runs in
curl -X POST http://127.0.0.1:8274/runs -d '{"command": "get", "targets": ["validated"], "queue": "first"}'
```

- **Who may ask**: only a server started with `[server] queue_first = true` (default
  `false`). If every caller may send `first`, it is the same queue again, so the setting is
  the server's. Without it the request is refused with `403` and nothing is queued: `error:
  this server does not accept "queue": "first" (--queue first)`, with the setting named in
  the remediation; `barca get` / `barca run` exit 2, as for a read-only server's refusal.
  With token authentication every caller that may start runs may ask: there is no per-caller
  rule.
- **For a run slot**: the runs queued first start before every other waiting run (requested,
  scheduled, queued last), and several of them in the order accepted. When every slot is
  taken, a run queued first may use the one extra slot of its own that a default request may
  use beside a scheduled run, whatever holds the slots, another run queued first included: with
  `--max-runs 1`, two runs queued first execute at once. It is one slot: a third waits for
  it, or for a slot to come free.
- **For the shared capacity** (`--capacity`, below): its steps are ahead of every waiting
  step, requested or scheduled, including a scheduled step that has waited
  `scheduled_max_wait_seconds` and one owed its `scheduled_share`. Several first runs go in
  the order they first asked, each finished before the next. `capacity.waiting[].origin`
  reads `first` for its steps. The same holds under `admission = "first_come"`: the steps of
  first runs go ahead, and the others keep their arrival order behind them. With `capacity =
  1` and no headroom, a steady stream of first runs keeps scheduled steps waiting for as long
  as it lasts: the bound and the share do not apply against them.
- **Nothing running is stopped.** A first step still waits for the steps that hold the
  capacity. `[server] first_headroom = N` (a weight, a whole number of at least 0, default 0)
  lets it start anyway: a step of a first run is admitted while the weight in use and its own
  add up to at most the capacity plus `N`. Only steps of first runs may use the headroom, so
  while the weight in use is above the capacity every other step waits. With `capacity = 1`
  and `first_headroom = 1`, one first step of weight 1 runs beside a long step; a second
  waits for one of the two to end. The headroom is weight only: a memory budget (below) still
  applies to a first step. `first_headroom` needs `queue_first = true` and a shared capacity:
  without `queue_first` barca.toml is refused (a usage error, exit 2, by `barca serve` and by
  the other commands that resolve the configuration, such as `barca get`), and without `[server] capacity` or `--capacity`, `barca serve` refuses to start
  (exit 2). A step heavier than the capacity counts as all of it, so it starts once the
  weight in use is at most the headroom.
- **Where it shows**: `queue` is `"first"` in the answer of `POST /runs`, on the run's entry
  in `GET /queue` (`barca queue --json`; the table ends its row with `queued first`) and in
  `GET /runs/{run_id}` while the run waits or executes, as `"last"` is, and `null` in
  `GET /runs/{run_id}` once the run has finished. `capacity.first_headroom` of `GET /queue`
  is the headroom, and `capacity.in_use` can exceed `capacity.total` by up to it.
- **An evaluation** takes it too: `barca evaluate ... --queue first`, or `"queue": "first"` in
  the body of `POST /evaluate`, under the same setting and the same `403`. `last` is refused
  there: a caller waits for an evaluation.
- **A replay** (`POST /runs/{run_id}/replay`) keeps the recorded place, `first` included, and
  is refused with the same `403` when the server no longer allows it. A run queued first that
  waits across a restart keeps its place on the next server, whatever that server's setting:
  it was accepted.
- As with `--queue last`, `--queue first` is a usage error (exit 2) when the command runs on
  this machine. The web UI has no control for it; a step of such a run that waits for the
  capacity reads `first` under Origin on the Runs page.

```bash
barca serve pipeline.py --max-runs 2           # two runs at a time; the rest wait, in order
barca queue --server                           # the configured server's queue: running and queued runs
barca queue --server http://127.0.0.1:8274 --json   # {paused, paused_at, draining, max_runs, running, queued}
barca queue pause --server                     # nothing new starts; runs in flight go on
barca queue resume --server                    # queued runs start again, in order
```

`barca queue` reads the server named by `--server`, `BARCA_SERVER` or `[server] url`; without one
it is a usage error (exit 2). The same is `GET /queue`, `POST /queue/pause` and
`POST /queue/resume`, and the web UI's Runs page shows the queue with a Pause / Resume button.
`GET /health` has `queue: {paused, queued, running, max_runs}`.

Each run of `GET /queue` (`barca queue --json`) has `started_at` once it is running and, while
it waits, `estimated_start_at`: when a run slot is expected to free for it, from the typical
run time of the runs ahead of it over the `max_runs` slots, rounded up to 5 seconds
([Scheduling With Cron](/scheduling/), "A schedule that missed its slot"). `wait_seconds` is how long it
waits for a slot, to its start or to that estimate. Both are `null` while the queue is paused
or draining and from a `--read-only` server; the table's `START` column shows them, an
estimate with `~`.

While the queue is paused, runs in flight finish, new runs are still accepted and wait, and a
scheduled tick joins the queue too. The rule for a tick whose node already has a run pending or
running holds: one tick waits, the ticks after it are skipped (`skip_reason: "in_flight"`), so a
long pause leaves one run per scheduled node, not one per tick. The pause is kept in the metadata
DB (`server_state`), like a schedule's pause: a server restarted while paused stays paused and
prints `[barca] the run queue is paused (since ...)`. A `--read-only` server refuses pause and
resume with `403` (`barca queue pause` exits 2); its `GET /queue` shows what the metadata DB
records. `DELETE /runs/{id}` on a queued run takes it off the queue and records it `cancelled`.
`barca state reset` (and `POST /state/reset`, refused while a run is queued) clears the pause
with the rest of the database.

When the server starts it resumes the runs it finds queued, in their order and under their run
ids, before its scheduler catches up, and prints `[barca] resuming 3 queued runs`. A client that
holds a run id sees the run go `pending` → `running` → `success` across the restart. A run the
previous server had started and never finished recording is not started again when the server
died on its own (SIGKILL without a stop signal first, such as the OOM killer, or a crash): it is
reported once on startup and recorded as interrupted (`error` when it never wrote a row), because
a run that kills its server would otherwise kill every server after it.

A run that was in flight when the server was told to stop is different. The first SIGTERM or
SIGINT marks every run in flight `draining` in the queue before anything else; if whatever sent
the signal kills the server before the drain ends (a supervisor whose grace period is too short),
the next server finds the run still `draining`, prints `[barca] run RUN_ID was in flight when the
last server was killed during its drain (SIGKILL after SIGTERM: the stop grace period ran out);
it is put back in the queue and starts again`, and starts it again first, under the same id, as
if the drain timeout had passed. This happens once per run: a run that is in flight through two
killed drains in a row is recorded as interrupted, so a run that keeps its server from stopping
cannot loop. The predecessor's queue ownership is authoritative: recovery records an
existing running row as interrupted even when its PID or host cannot be checked.

A resumed run counts as in flight for its node until it has run, so the catch-up and the ticks
of that node are skipped meanwhile, each with a line naming the resumed run
([Scheduling With Cron](/scheduling/)). The run the dead server was executing does not: it is `interrupted`
before the catch-up, which starts a new run of its node when a tick elapsed. With `--max-runs 1`
the resumed runs start one at a time, so a first run that does not end holds back the nodes of
every scheduled run queued behind it, as it does without a restart: `barca queue` lists it
under `running`, `barca cancel RUN_ID` ends it and the next one starts. A run someone asks for
is not held back by a resumed run of the same node; it starts beside it.

The recorded queue is a dead server's only when no server holds the environment. A server
started beside a live one on the same project (it cannot take `.barca/serve.lock`) resumes
none of the queued runs and interrupts none of the running ones, and prints
`[barca] warning: another server holds this environment (...)`. It then tries for the lock
every 2 seconds. When the holder exits, drained or killed, it takes the lock, prints
`[barca] the server that held this environment has exited; this server holds it now and takes
over the run queue it left`, and does what a server started at that moment does, once: a run
the holder was executing when it was killed is recorded `interrupted` and not started again,
a run its drain put back and the runs it left queued are resumed in their order behind this
server's own queued runs, and the lines are those of a startup (`resuming N queued runs`).
The runs this server accepted itself are left as they are. Its scheduler has run since it
started, so there is no catch-up: the ticks of a resumed run's node are skipped until it has
run, as after a restart. When several servers wait, one takes the lock and the others go on
waiting for it. A draining server takes nothing over. The server that took over opens the
project socket then ([Server Mode: a Shared Ledger and --server](/reference/server-mode/)) and prints its `[barca] project socket` line,
so `barca queue`, `barca queue pause` and `barca cancel` in the project reach it, also when
the first server is started again (it starts as the second server and opens none). Between
the holder's exit and the takeover, up to 2 seconds, the project has no socket: a command
run then finds no server. A server that takes over
with other files than the holder served fails the holder's queued runs it cannot find
(`Asset 'one' not found`), where the holder restarted would have run them. A `--read-only`
server holds the lock too but no queue, so a writer started beside one resumes as usual; a
`--read-only` server that did not get the lock at startup never takes it. A `--read-only`
server of barca 0.63.5 or earlier does not say in the lock that it is read-only, so a writer
beside it waits as it does beside a writing server, and resumes the queue when that server
exits.

Every writing server also holds a lock of its own for its lifetime, on
`.barca/servers/<pid>.<ms>.lock`, and a queue row names the server that accepted it by that
file. A server that reconciles the queue, as it starts or when it takes over, leaves the rows
of a server whose lock is held: with three servers, the one that takes over from a killed
holder does not interrupt the third server's executing run or start its queued run. The
server that acts as the holder looks at the other servers' files every 2 seconds; when one of
them is gone it reconciles the queue again, so the runs of a server killed beside the holder
are dealt with by the holder (`interrupted`, or resumed) within a few seconds, with the lines
of a startup. A file nobody holds is removed by the holder once that server's rows are dealt
with; the last server's own file stays until the next one starts. A row written by barca
0.63.7 or earlier names no server and is taken by whichever server reconciles the queue, as
before. That includes the rows of a 0.63.7 server that is still running beside newer ones:
it has no file, so its queued run can start a second time and its executing run can be
recorded `interrupted`, and the queue is now reconciled when any other server exits, not
only when the holder starts. Upgrade every server of a project together. When a server's file was deleted while it runs, its rows are judged by its pid on the
same host (a pid in use by another process reads as alive, and the rows wait); on another
host they count as a dead server's.

The pause is one recorded value for the project. A server reads it as it starts, whoever
holds the lock, and while another writing server runs on the project every server reads it
again every 2 seconds: `barca queue pause` and `barca queue resume` sent to either server
pause and resume both, the other one up to 2 seconds later (it prints `[barca] the run queue
is paused (since ...)` or `[barca] run queue resumed (N queued)`), and a run of its own can
start in that time. A server that takes over keeps the recorded pause.

Deleting `.barca/serve.lock` while its holder runs does not hand the environment over. The
waiting server creates the file again and takes it, finds that a live server still says it
holds the environment, prints `[barca] warning: .barca/serve.lock was removed or replaced
while the server that held it is still running (...)` once, and goes on waiting for that
server: no run is resumed or interrupted and the holder keeps the project socket. It takes
over when the holder exits. A server started after the file was deleted does the same. A
server started third then waits for the one that has the new file. A holder of barca 0.63.7
or earlier says nothing a newer server can check, so this protection needs both servers on
this version. A lock that cannot be opened while a server waits for it (a file of mode `000`)
is reported once, `[barca] warning: could not take .barca/serve.lock (...) while waiting for
the server that holds it`, and tried again every 2 seconds; nothing is taken over meanwhile.

When `serve.lock` cannot be opened or locked for another reason (seen with a file of mode
`000`), the server prints `[barca] warning: could not take
.barca/serve.lock (...)`, resumes the recorded queue as a server alone does and does not try
again: a second server in the project is then not detected, and `barca state restore` and
`barca state reset` do not see this one.

A killed server's workers are stopped with it (`kill -9`, the OOM killer, a stop grace period
that ran out): the server has a guard process (`barca __worker-guard` in `ps`, one for the
server's life) that stops every worker, the step it was executing and the processes that step
started when the server is gone ([Where Things Live: While a run is going, and after one is killed](/reference/layout/#while-a-run-is-going-and-after-one-is-killed), which also states what the guard does not reach). The step is interrupted where it
is, with no chance to clean up. The run is recorded `interrupted`, and a catch-up run or a
tick of the same node, on the next server or on the one that takes over, then starts after
the dead run's step has been stopped. Measured from `kill -9` of a server to its worker and a
process of its step being gone, 10 times: 2 ms median (6 ms at most) on macOS, 4 ms (10 ms)
on Linux. Through 0.63.7 the worker went on with its step, beside the next server's run of
the same node: 22 s of a 25 s task, with a server killed 3 s into the step (#1352). Nothing
holds the new run back until the old worker is gone: the order comes from the guard taking
milliseconds and a takeover or restart taking longer. The server starts its guard half a
second after it starts its first worker, so a server killed within its first run's first
half second leaves that worker to finish its step. Stop a server with SIGTERM and give it its
drain ("Stopping the server" below) where a step must not be interrupted.

A server that is process 1 of its container needs no init process for the guard: the server
reaps its workers and its guard itself. After 200 runs of a server started as process 1
(successes, a worker that exits in its step, cancelled runs, step timeouts and reloads), with
`--pids-limit 60`: no zombie, one guard, and as many processes as after the first run.

Two writing servers on one project remain unsupported. Each schedules and queues on its own. A writer
started while a `--read-only` server holds the lock is not the holder: it opens no project
socket and never takes the lock. Run the second server `--read-only`.

Each requeue preserves the stopped execution, its logs, step evidence and stop reason under
a linked attempt ID. `barca history RUN_ID --json` exposes `previous_attempts` (each with
`run_id`, `attempt` and `stop_reason`); the UI links those executions from the original run.
An archived execution exposes `parent_run_id`, `run_attempt` and `stop_reason`. Run lists,
activity and schedule counts count the accepted request, not its archived executions.
The original ID and acceptance time stay unchanged; each new execution has its own results.
`barca logs RUN_ID` reads all execution attempts in order ([barca logs](/reference/cli/logs/)).

### Runs share the steps they have in common

Experimental (new in 0.39.4). Known gaps: a cancelled run keeps a step going only for the runs already waiting for it, and not a step stopped in `parallel()` (#654, below), and a run that overlaps more than 262,144 steps other runs finish can execute one of the oldest again.

Two runs of the server that need the same asset step at the same time compute it once: the same
node, the same partition key and the same run hash (code, inputs and everything else that goes
into it). The run that reaches the step second waits for the first and reports it `cached`, with
the detail `computed by another run of the server at the same time`; only the run that computed
it records a row, and its `steps_executed` counts it. Steps the runs do not have in common run
concurrently: `barca get part --partition k=1` and `barca get part` share key 1 only.

A run waits for another run's step from the moment the step is next in its own queue, whether
or not it could have started it: the wait takes none of the run's capacity, none of the
server's `--capacity` and no worker. So a run whose next step another run is computing is not
in the line for the shared capacity (`capacity.waiting` of `barca queue --server --json`), and
the next step in its queue takes its turn.

The waiting run is given the step when the computing run's row for it is in the metadata
database, not when the worker reports it: up to about half a second later (the computing run
writes its finished steps at most twice a second), longer when that write is slow or fails and is
tried again. A run that starts in between waits for the row too.

The wait for the row is bounded. A write that fails is tried again every half second, and the
server says so once for the run on stderr (`could not record its finished steps`, with the
error). When the writes have failed for 5 s, counted from the start of the first that failed (the
time a connection waits for a locked database), the computing run stops holding the steps other
runs wait for: each waiting run computes the step itself, and the server says that once for the
run too (`has not recorded its finished steps for 5 s`, or the longer time it took). The 5 s is
not configurable. A write takes time to fail: up to 5 s when another connection holds the
database, so the waiting run then starts the step within about 11 s of the first failed write;
up to 60 s when another barca process holds the database's file lock (`.barca/metadata.db.lock`),
and the server's writers wait for it in turn, so with that lock held throughout a first step
was released after 60 s and a second after 180 s. The computing run goes on, and still records
the step if a later write succeeds; the step was then computed once by each run that needed
it. The same happens when the computing run
ends without having recorded the step (its last write failed): the waiting run computes it.

```bash
barca get report --server   # in one terminal
barca get report --server   # in another, meanwhile: waits for the first run's steps, all cached
```

Not shared: tasks (each `barca run` is its own invocation), sensors, `parallel()` branches, steps
under different run hashes, and runs outside this server (a CLI run in the same project, or a
local run against the server's ledger). When the run computing a step fails it, or its worker
dies, one waiting run computes the step itself and the others wait for that run in turn.

A run that is cancelled (by `barca cancel` or its run timeout) while another run waits for a
step it is computing goes on with that step, and with nothing else: its other workers are
stopped at once and none of its own steps starts. When the step finishes, the cancelled run
records it, the waiting runs take it as `cached`, and the run ends `cancelled` (`failed` for a
run timeout), so the step was computed once. Until then the cancelled run is still `running`
in `barca queue` and `barca history`, and the server says once on stderr which steps
go on (`run <id> is cancelled; another run waits for <steps>, which goes on until it ends or
nobody waits for it`). The step is stopped, and the run ends, when nobody waits for it any more:
the waiting runs were cancelled or ended (looked for ten times a second), or the server stops.
If the kept step fails or its worker dies, the cancelled run ends and one waiting run computes
the step itself.

A step of the cancelled run that nobody waited for is stopped, and another run that wants it
starts it as soon as the worker that ran it is gone: it does not wait for the kept step to end,
and the two attempts never run at the same time.

Limits, stated plainly:

- **The cancelled run keeps its place.** While it keeps a step it is `running` and holds one of
  the `--max-runs` places and the step's capacity, so cancelling it does not let a queued run
  start at once. That lasts until the kept step ends, at most the step's own timeout
  (`timeout_seconds`). Cancelling it a second time changes nothing. To end it sooner, cancel
  the runs that wait for the step.
- **Only runs already waiting for the step count.** A run that has not reached the step when
  the owner is cancelled does not keep it going: one that is still planning or computing
  something upstream of it (a run submitted a moment before the cancel, for one). The step
  is stopped, and that run computes it from the start, so it runs twice. Seen for a run
  submitted up to a quarter of a second before the cancel: 20 times of 50 (measured in
  0.64.0). A run that has the step next in its queue does count, with or without capacity or
  a free worker for it (up to 0.64.1 a run whose step waited for the shared `--capacity`,
  or for its own capacity or a worker, did not). Two cases of it are left, neither
  reproduced. A run whose shared step stands behind a step of its own that cannot start yet
  (no capacity or worker for it) does not count until that step starts: only the step next
  in the queue is looked up. And a run that had the step next in its queue before the other
  run started it, and has waited for capacity since, looks again only when capacity is
  released or the line moves, and does not count until then.
- **`parallel()`.** A step that called `parallel()` and is waiting for its branches is not
  kept: the waiting run executes it from the start. Its worker is stopped only when the
  cancelled run ends, so if the cancelled run also keeps another step, a run that wants the
  `parallel()` step waits until then to start it.
- A worker that was handed several steps at once and holds a waited one also runs the steps
  before it.

A step the cancelled run's worker had already reported is recorded as the run ends, and the
waiting runs take it.

## Stopping the server

Workers and their ordinary subprocesses have private process groups. Cancelling a run,
reaching the drain deadline, or forcing a stop resumes stopped `parallel()` callers and
sends TERM to each group, then KILL after a shared 200 ms grace period. This also removes
children whose worker has already exited, without stopping the server or another run.
Children that deliberately daemonize, create a new session, or change process group escape
this ownership boundary; their launcher must arrange their cleanup.

SIGINT (Ctrl-C) and SIGTERM (`kill`, `docker stop`, systemd) stop the server the same way: the
first one starts a drain, which loses nothing the server accepted. Server workers remain
outside the terminal’s process group, so terminal Ctrl-C starts this drain without interrupting
their running steps. A second signal still cancels the remaining runs.

```bash
barca serve pipeline.py                      # on SIGTERM, runs in flight get 30 seconds
barca serve pipeline.py --drain-timeout 300  # give them 5 minutes
barca serve pipeline.py --drain-timeout 0    # stop them at once and requeue them
```

```toml
# barca.toml (the flags win)
[server]
drain_timeout = 300
max_runs = 4
```

During the drain the server prints `[barca] SIGTERM received: draining — the queue is paused
and new runs are queued for the next start; waiting up to 30s for 1 run in flight` and:

- starts no queued run, and keeps accepting new ones: `POST /runs` (and the older routes)
  answer as usual, with `status: "pending"`, and the run waits in the queue for the next server
  (`draining: true` in `GET /queue`). Each queued run says so: `waiting_for: "restart"` in the
  `POST /runs` answer, its `GET /queue` entry and `GET /runs/{run_id}` (`null` on a server that
  is not draining; experimental), and a `--server` client prints `[barca] run RUN_ID is queued
  behind a restart`. A run accepted during the drain waits for all of it: a long drain timeout
  (given so a long run can finish) makes every request that arrives during a restart wait that
  long too, up to the drain timeout plus the restart. With no next server it stays queued in the
  metadata DB until a server starts on it;
- stops the scheduler (`[barca] scheduler stopped: the server is draining`). A tick that falls
  in the drain starts nothing; the next server's startup catch-up fires the job once;
- reports `"status": "draining"` on `GET /health` (still `200`);
- keeps answering reads, `GET /runs/{id}`, its `/events` and `DELETE /runs/{id}` (and their
  older aliases); `POST /state/reset` and ledger posts answer `503` with `Retry-After`;
- waits for the runs in flight, their artifact uploads included, to finish and be recorded.

When they have all finished it prints `[barca] drained: every run finished; shutting down` (and
how many runs wait in the queue), ends the open `/events` streams and exits 0. With nothing in
flight that takes well under a second.

When the drain timeout passes before the runs in flight have finished, no new step starts: not
the next step of a run, not a step of another run waiting for the shared capacity or memory, not
a `parallel()` branch. The steps already running get a grace to finish, the first half of the
time the runs have to stop (below), leaving the runs at least 2 seconds to stop: a quarter of
the drain timeout, at most 5 seconds, from a drain timeout of 8 (5 with the default 30); half
the drain timeout less 2 seconds between 4 and 8 (0.5 at 5); none at 4 or less.

```text
[barca] the drain timeout (30s) passed: no new step starts; waiting up to 5s for the steps running to finish
```

A step that finishes in the grace is recorded, and the run put back in the queue reuses it after
the restart instead of executing it again. The grace ends as soon as no run has a step running,
so a run waiting only for capacity, or a step stopped in `parallel()` waiting for branches that
cannot start now, does not hold it. The grace comes out of the stop budget, so the stop grace a
supervisor must give is unchanged; a drain whose runs still have a step running at the deadline
ends up to the grace later than before. One limitation: short steps sent to a worker together
in one batch (barca groups steps of a few milliseconds) run to the end of that batch.

Then the runs are stopped and put back at the head of the queue: `[barca] the drain timeout
(30s) passed: stopping 1 run and putting it back in the queue`. Their workers are stopped (a
step still running is cancelled, and executes again after the restart), completed asset
results are kept (and reused when their code and inputs still match), and the stopped attempt
is not recorded as a run that ended: its row and lines are replaced by the next attempt's. The
server exits 0, and the next server starts them again from the beginning, first, under the
same run ids.

A refresh-all or selective refresh keeps its original acceptance time across attempts. A
successful asset result with the current run hash recorded at or after that time satisfies
the refresh, including an individual partition key or a result another run produced while
this request waited. Older results and changed hashes still run; selective cascade and cutoff
rules still apply. Fully cached steps satisfied this way report `refreshed_by_this_run`.

This is not exactly-once task execution. Outside a scheduled tick, completed tasks can run
again after a restart, including their side effects. Make retried task effects idempotent;
interrupted tasks and sensors can also execute again.


With a store, a step that finished counts as kept even when its upload was still in flight at the
drain timeout: the upload is stopped and kept pending, as a failed one is ([Remote Storage](/reference/remote-storage/),
"When an upload fails after the steps succeeded"). The next server's attempt prints
`[barca] uploading 1 pending result to <store> from an earlier run (9 B), beside this run's
steps`, uploads it from this machine's `.barca/artifacts/` while it executes the steps that had
not finished, and waits for it with its own uploads when they are done.

Pending uploads never hold a run's steps back (#1323). The first run a server starts that
executes takes every result earlier runs left pending and uploads them while its steps
execute; other runs start beside it and leave those uploads to it. A `get` the server proves
cached is answered without a worker and without opening the store (it holds no run slot), so
it takes none: after one, the pending results were still pending, and the next `get` that
computed a step uploaded them. Up to 0.63.6 that run uploaded them and waited
for all of them before it started a worker: 262 results (1.8 GB) over a 3 MB/s link held a
server's runs for 11 minutes, with `capacity.in_use` 0 and nothing saying why. What still
waits is the end of the run that took them, when its steps succeeded. It stays `running` until
the store has answered for each (confirmed, or failed and kept pending). A run whose step
failed waits for its own uploads only and leaves the rest pending for the next run that
executes. An upload of an earlier result that fails again is given back when it fails, not
when the run that took it ends, so the next run that executes takes it. `barca queue` and `GET /runs/{id}` show
`running` and nothing else for that time (`steps_executed` is written when the run ends); what
it is waiting for is in the server's log and, the first line, in the run's own logs
(`barca logs RUN_ID`), followed there by what became of them (`[barca] uploaded 262 pending
results`):

```
[barca] uploading 264 artifacts to <store> (timeout 600s per attempt), 262 of them from an earlier run; waiting for confirmation of 201 (1.4 GB)
[barca] still waiting for artifact uploads to <store> (15s): 70 of 264 confirmed (412 MB of 1.8 GB)
```

While it waits it uses none of the server's capacity, and other runs start and finish. A
scheduled tick of a node that run covers is still skipped as in flight until it ends
([Remote Storage: When an upload fails after the steps succeeded](/reference/remote-storage/#when-an-upload-fails-after-the-steps-succeeded), has the limits).

A second SIGTERM or SIGINT during the drain cancels the runs in flight instead: each run is
recorded as `cancelled` in `barca history`, with `[barca] run cancelled: server shutdown` in its
logs (`barca logs RUN_ID`) and `barca.reason: server shutdown` on its `barca.run` telemetry span.
The server exits 1, after an error naming how many runs were cancelled, so a supervisor or
deploy script can tell a forced stop from a clean one. The queued runs are kept either way.
Stopped runs get 10 seconds to stop their workers and record themselves, and connections still
open after that get 2 more (shorter with a drain timeout under 10 seconds: below).

### At least once

A run the drain timeout requeued runs again from its start, planned on the code the restarted
server has. Assets that finished are cache hits then while their code and inputs are unchanged; one
a deploy changed runs again under its new run hash, as in a new run. If a previously failed
key succeeds after requeue, its success is recorded under the same run id and run hash and is
cached normally; the earlier failure remains in history. A step that was interrupted
runs again, and a task runs again from its beginning
(including what it did before it was stopped, such as an email or an insert). So a run the server
accepted is executed at least once, not exactly once. A task with side effects should be safe to
repeat (an upsert, a key that makes a second send a no-op), or give the drain long enough for it
to finish (`--drain-timeout`), or cancel it with a second signal when a repeat would be worse
than no run.

SIGHUP and SIGQUIT are not handled. Outside a container they end the process at once, and a run
in flight is then reported as `interrupted` ([The Cache](/reference/cache/)); `nohup barca serve` keeps
ignoring SIGHUP. A process that is process 1 of a container never receives them. SIGKILL cannot
be handled by any program: the queued runs survive it, the runs in flight are interrupted.

## Restarting without losing work

A deploy, a reboot or a config change restarts the server. Nothing it accepted is lost:

```bash
barca queue pause --server       # optional: let nothing new start before the restart
systemctl restart barca          # or: docker restart barca
barca queue --server             # after: the queue resumed (still paused if you paused it)
barca queue resume --server      # if you paused it
```

1. Pausing first is optional. It lets the runs in flight finish while nothing new starts, so the
   stop that follows waits only for them.
2. The supervisor sends SIGTERM: the server drains (above), the runs in flight finish or, at the
   drain timeout, go back to the queue, and it exits 0. Clients following a run reconnect.
3. The new server prints `[barca] resuming N queued runs` and starts them in order.

Give the supervisor a stop grace period of at least the drain timeout plus what the server takes
after it. Otherwise it kills the server mid-drain; the runs in flight are then put back in the
queue by the next server, once (above), but they lose the time the drain gave them. After the
drain the server takes:

| Part | Drain timeout 10 s or more | Drain timeout under 10 s |
|---|---|---|
| The steps running finish (the first half), then stopped runs terminate their workers and record themselves | half the drain timeout, at most 10 s | half the drain timeout, at least 2 s (at least 2 s of it to stop) |
| Open connections finish | 2 s | 1 s |
| The last metadata backup (only with a store) | 31 s | the drain timeout, at least 5 s, plus 1 s |
| The telemetry flush (only with `BARCA_TELEMETRY`) | 3 s | 3 s |

So 42 seconds with the default drain timeout of 30 and no store, 73 with a store; 9 seconds with
`drain_timeout = 5`, which fits Docker's default of 10; 3 with `drain_timeout = 0`. Under a
supervisor, `barca serve` prints the number for its configuration when it starts: as process 1
of a container, under systemd (`INVOCATION_ID` is set) and under Kubernetes
(`KUBERNETES_SERVICE_HOST` is set):

```text
[barca] stop grace: the container runtime must allow at least 9s between SIGTERM and SIGKILL (drain timeout 5s + 4s for stopping runs and closing connections); set docker stop -t or stop_grace_period (Docker's default is 10s)
```

With the default 30-second drain timeout, 45 seconds or more without a store (42 plus a margin),
and 75 or more with one (73 plus a margin); the table gives the no-store numbers:

| Supervisor | Setting | Default | With `drain_timeout = 30` |
|---|---|---|---|
| systemd | `TimeoutStopSec=` | 90 s | 90 s is enough |
| Docker | `docker stop -t`, `stop_grace_period` in Compose | 10 s | `stop_grace_period: 45s` |
| Kubernetes | `terminationGracePeriodSeconds` | 30 s | `45` |

For systemd, set `KillMode=mixed` in `[Service]`. It sends the initial SIGTERM only to the
main server, so Barca can drain its workers and transfer helper. The default `control-group`
signals every child immediately, interrupting their work before the drain can finish. With
`mixed`, systemd still sends SIGKILL to remaining children when the main process exits or
`TimeoutStopSec` expires; keep that timeout above the printed stop grace.

Docker sends the initial stop signal to the container’s main process. The documented exec-form
`CMD ["barca", "serve", ...]` makes Barca that process, so `docker stop` starts its drain. A shell
wrapper must use `exec barca serve ...` to forward that responsibility. Keep
`.barca/` on persistent storage: the queue is in its metadata DB.

### Clients ride through a restart

A `--server` client following a run (`barca get ... --server`, `barca run ... --server`) and
`barca logs -f --server` keep following it when the server goes away: they print `[barca] lost
the event stream of run RUN_ID (...); waiting up to 60s for the server to come back`, ask the
server again every half second, and once it answers follow the same run id there (`[barca] the
server restarted; following run RUN_ID there`). A run the server stopped and requeued is shown
again from its new start; a run that ended meanwhile is read from `GET /runs/{id}`. When the
server does not come back within the window, the command ends as before: exit 3, naming the run
and how to read it later. `BARCA_SERVER_RECONNECT` sets the window in seconds (0: do not wait).

```bash
BARCA_SERVER_RECONNECT=300 barca run publish --server   # wait up to 5 minutes for a restart
BARCA_SERVER_RECONNECT=0 barca logs -f --server         # give up at once, as before 0.29.4
```

## Containers with a memory limit

Each step runs in its own worker process, and `serve` runs independent steps at the same time,
up to the pool size. Under a hard memory limit (`mem_limit` in Compose, a pod's memory limit),
heavy steps that become ready together (a cold cache after a deploy, say) can add up past it:
the kernel kills one, and the step fails with
`worker for pipeline.py:train exited with SIGKILL (possibly the OOM killer)`. The same step
succeeds alone.

Give the heavy steps a `weight=` (experimental, [Assets, Sensors and Inputs: Heavy steps](/reference/assets/#heavy-steps-weight)): the steps
running at once add up to at most the capacity, the pool size unless `[execution] capacity` in
barca.toml or `BARCA_CAPACITY` sets it. With

```toml
# barca.toml
[execution]
capacity = 4
```

and `@asset(weight=2)` on the heavy assets, at most two of them run at once, and light steps
still use what is left. `barca doctor` reports the capacity in effect and the pool size. The
pool is the cores, or the capacity when it is smaller (`[execution] pool_size` or
`BARCA_POOL_SIZE` set it outright), so `capacity = 1` starts one worker, not one per core. That
capacity is per run: two schedules that fire together run with a capacity each. To limit the
server as a whole, give it a capacity of its own (below).

## A capacity shared by every run

Experimental. `barca serve --capacity N` (or `[server] capacity = N` in barca.toml; the flag wins)
admits the `weight=` of the steps of every run on the server against one budget. A step starts
only when it fits its own run's capacity and the server's. Use it instead of `--max-runs 1` to
keep a light, frequent job running while a long heavy rebuild holds the rest:

```toml
# barca.toml
[server]
capacity = 4      # the steps of every run together weigh at most 4
```

```python
from barca import Schedule, asset

@asset(freshness=Schedule("* * * * *"))   # the one-minute sync: weight 1
def sync() -> dict:
    return {"rows": 1}

@asset(weight=3)                          # the rebuild's heavy steps: 3 of the 4
def rebuild_customer() -> dict:
    return {"rows": 2}
```

```bash
barca serve pipeline.py --capacity 4           # the same, from the command line
barca queue --server --json                    # capacity: {total, admission, in_use, runs, waiting}
```

While a rebuild step of weight 3 runs, the sync's weight-1 steps run beside it, one at a time;
a second weight-3 step waits. How a step is admitted:

- **A line, with the head reserved.** A run asks for the step at the head of its own ready
  queue once that step fits the run's own capacity. If nothing waits and it fits what is left,
  it starts. Otherwise the run waits in line, one place per run. Only the run at the front of
  the line can be admitted, when its step fits; nothing behind it goes first, even a lighter
  step that would fit. So a heavy step is never starved by a stream of light ones: the weight
  that comes free is kept for it until it fits. Steps within one run keep the order of their
  run's queue, as before.
- **Requested runs first.** By default a run someone asked for (`POST /runs`, the web UI, a
  `--server` client or agent; anything a schedule's tick did not start) is ahead in the line
  of a scheduled run, whenever it asked. Runs of one kind go in the order they first asked:
  an earlier request is finished before a later one gets the capacity, and the same between
  scheduled runs. Nothing running is stopped: a request that asks while a scheduled step runs
  waits for that step to end (and for earlier requests, and a scheduled step that has waited
  out the bound below). A run hands the weight of a step that ended back in the same call that
  asks for its next step, so a scheduled run cannot take it in between.
- **A bounded wait for schedules.** A scheduled run's step that has waited
  `scheduled_max_wait_seconds` (default 120) goes ahead of the requested ones, so a stream of
  requests cannot starve a schedule. The bound is per step: under requests that never stop, a
  scheduled run advances about one step per bound.
- **A share for schedules.** While requested and scheduled steps both hold or wait for the
  capacity, scheduled runs get at least `scheduled_share` of its time (default 0.25, from
  0.51.0, #1105): when the capacity time scheduled steps have held since the two began to
  compete is less than that share of all of it, the next scheduled step goes ahead of the
  requested ones. Time is weight times seconds held. Nothing running is stopped, so a share is
  met over steps, not within one: behind one long requested step a schedule still waits for
  it to end. The tally starts again whenever only one kind of work is left. `scheduled_share =
  0` gives schedules no share, the behaviour of 0.45.0 to 0.50.0 (the bound alone).
- **A request queued last counts as scheduled.** A run started with `--queue last`
  (`"queue": "last"`) waits in this line as a scheduled run does, bound included ("Queue a run
  last", above).
- **First come, first served on request.** `admission = "first_come"` puts the oldest waiting
  step at the front whatever started its run, the order before 0.45.0 (a requested run that
  overlaps a scheduled run then takes turns with it step by step).
- **A request queued first is ahead of all of them.** On a server with `[server] queue_first =
  true`, the steps of a run started with `--queue first` (`"queue": "first"`) go ahead of every
  waiting step under either order, and may take `first_headroom` above the capacity ("Queue a
  run first", above).

```toml
# barca.toml
[server]
capacity = 1
admission = "requested_first"     # the default; "first_come" restores arrival order
scheduled_max_wait_seconds = 120  # the default; at least 1, only with requested_first
scheduled_share = 0.25            # the default; 0 to 1, only with requested_first
queue_first = false               # the default; true accepts "queue": "first" (--queue first)
# first_headroom = 1              # weight first steps may take above capacity; needs queue_first = true
# given = ["raw_form"]            # the nodes POST /evaluate may be given a value for; none by default (barca docs evaluate)
```

- **No deadlock.** Only running steps hold weight, and they finish, fail or are cancelled. A
  step heavier than the server's capacity counts as all of it: it runs alone on the server, with
  `[barca] warning: 'x' has weight=8, more than the capacity 4 (--capacity); it runs alone` when
  its run is planned. A step that calls `parallel()` gives its weight to its branches while it
  waits for them and takes it back when it resumes, even if that briefly goes over.
- **Per-run capacity.** `[execution] capacity` still limits each run. The pool of each run is
  the cores, bounded by the smaller of the two capacities. Runs keep their own worker pools; a
  run waiting for the server's capacity holds no worker for the step it waits with.
- **`--max-runs`** still limits how many runs execute at once; a run waiting for capacity holds
  its run slot. With a server capacity, `--max-runs` can be larger than you would otherwise set
  it: the capacity, not the number of runs, bounds the load.
- **The run queue** is unchanged: runs leave it as before, and the capacity is held in memory, so
  a restart starts with nothing in use.

### A memory budget shared by every run

Experimental (#1152). With a shared capacity, `[server] memory_budget` (or
`BARCA_SERVER_MEMORY_BUDGET`, which wins) also counts the memory estimates of the steps every
run of the server is running ([Assets, Sensors and Inputs: Memory: estimates and a budget](/reference/assets/#memory-estimates-and-a-budget)): a step is
admitted only when its weight fits what is left of the capacity and its estimate fits what is
left of the budget. Off by default; without `[server] capacity` or `--capacity`, `barca serve`
refuses to start with it (exit 2).

```toml
# barca.toml
[server]
capacity = 4
memory_budget = "24GB"   # the container's limit, less headroom for what is not a step
```

The same line, order and wake-ups as the weights: a run whose step waits for memory asks again
when another run's step ends. A step with no estimate reserves nothing, or `[execution]
memory_default` when that is set ([Assets, Sensors and Inputs: A step that has never been measured](/reference/assets/#a-step-that-has-never-been-measured-memory_default));
one estimated above the
budget counts as all of it and runs once no step holding memory runs. Each run's own
`[execution] memory_budget`, when set, still applies to the run. The budget is a sum of
estimates from earlier peaks: steps that are larger this time, or memory that is not a step's
(the server itself, idle workers), are not covered, so leave headroom.

`GET /queue` (and `barca queue --server --json`) has `capacity: {total, source, admission,
scheduled_max_wait_seconds, scheduled_share, scheduled_share_used, in_use, first_headroom, runs,
waiting}`:
the order in effect, the share scheduled runs are given and the share they have had since
requested and scheduled work began to compete (`null` while they do not), the weight in use
(above `total` by up to `first_headroom` while first steps use the headroom), the headroom
(`[server] first_headroom`, 0 when not set),
the weight each run holds, and the steps waiting in admission order with their run, weight,
`waiting_seconds` and `origin` (`requested`, `scheduled` for a tick's run and for a run queued last, or `first` for a run queued first); `null` without a server capacity.
With a memory budget it also has `memory_budget`, `memory_budget_source` and `memory_in_use`
(the sum of the estimates admitted, not a measurement), each run's `memory_bytes`, and each
waiting step's `memory_bytes` (its estimate, or the `memory_default` it reserves; `null` when it has neither) and `waiting_for`:
`weight`, `memory`, or `turn` (it fits and waits for a step ahead of it). `waiting_for` is set
without a memory budget too. `GET
/health` has `queue.capacity: {total, in_use, waiting}`. The web UI's Runs page shows `weight 3
of 4 in use · 1 step waiting` and the waiting steps.

## Run timeout

A run under `barca serve` has no time limit by default. `--run-timeout SECONDS` (or `[server]
run_timeout_seconds` in barca.toml; the flag wins) stops a run that takes longer, and
`Schedule(cron, timeout_seconds=N)` sets it for one schedule's ticks, over both. 0 means no
limit at any of them. The time counts from when the run leaves the queue.

```bash
barca serve pipeline.py --run-timeout 3600     # stop any run after an hour
barca serve pipeline.py --run-timeout 0        # no limit (the default)
```

```python
@asset(freshness=Schedule("*/5 * * * *", timeout_seconds=240))   # a tick's run may take 4 minutes
def sync() -> dict:
    return {"rows": 1}
```

A run that times out is stopped like a cancelled one (its workers are terminated; steps that
finished assets can be reused when their hashes match; tasks may repeat) and is recorded as `error` in `barca history`, with the reason in its
outcome: `run timed out after 240s (Schedule(timeout_seconds=) of sync)`, naming the setting
that applied. Before 0.31.0 every run under `barca serve` stopped at 600 seconds, a limit that was
not configurable; `--run-timeout 600` restores it.

See also: [Scheduling With Cron](/scheduling/), [Server Mode: a Shared Ledger and --server](/reference/server-mode/), [Telemetry (Datadog)](/reference/telemetry/),
[CLI Contract](/reference/cli-contract/).

---

*The same text is in your terminal: `barca docs serve-ops`.*
