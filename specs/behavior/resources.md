# Project resource bounds

## Scope and status

Specification version: 5. Status: approved requirements; implementation remains incomplete.
Version 3 replaces first come, first served admission with requested runs first and a bounded
wait for scheduled runs, implemented for the capacity a server's runs share (#1003).
Requirements are still being elicited. This is not a new supported TOML section or a claim
that existing capacity/weight controls enforce CPU or memory quotas. Current measured
budgets and gaps remain in [performance](performance.md).
Scope: aggregate project resource allocation, admission and exhaustion.

## Entities and state

The budget scope is one project on one machine, including its coordinator processes, CLI/server
work, workers and children. Ready work waits for admission; admitted jobs consume aggregate CPU
and memory. Hard enforcement and best-effort enforcement are distinguishable outcomes.

## Rules and transitions

### Scope and defaults

A resource budget applies to the whole project on one machine: overlapping CLI invocations,
server requests, scheduled runs, managed background work, workers and their children share
it. Starting another run must not silently multiply the project's allocation. Independent
projects are separate scopes; this does not introduce a cross-machine execution budget.

Follow familiar DuckDB-style defaults: use the CPU allocation available to Barca and 80% of
the available memory allocation, respecting tighter container/OS limits. Resource settings are
optional. Users can override
the project budget explicitly. Here allocation means the resource entitlement, not a promise
to repeatedly resize a budget using momentary free-memory readings.

The CPU unit is a core-equivalent: two CPU-seconds per wall-clock second, aggregated across
the project, including internal DuckDB/NumPy threads and subprocesses. It is actual CPU
consumption, not merely a worker count, concurrency admission weight, or library thread hint.
The configurable job-memory budget covers Python workers, child processes and user-job data.
Coordinator overhead has the separate tighter bounds below; accounting must also ensure the
combined project respects its parent allocation.

CPU and memory limits must be truthful about enforcement. DuckDB's buffer-manager memory
setting alone cannot establish the hard job-memory bound. Enforcement mechanisms, supported
platforms, accounting details and quota granularity remain implementation/design work. Use
the strongest available enforcement; when hard enforcement is unavailable, proceed with
best-effort controls and clearly expose the limitation in human and structured status.

### Coordinator cost

| Scope | Approved bound |
| --- | --- |
| Really simple work | <20 MB total project Rust coordination memory |
| Demanding/worst-case coordination, including cold planning and inspection | <100 MB total project Rust coordination memory |
| Ordinary operations | Target <50 ms of Barca's own overhead, excluding Python startup and user-job execution |

These are approved targets, not newly passing whole-engine benchmarks. Count all project
coordination processes; measuring one CLI or server process alone cannot establish the
project bound. Define native/private/shared memory accounting explicitly and report peak
and settled values. The existing measured budgets use decimal bytes; MB in this target is
20,000,000 / 100,000,000 bytes, rather than a larger undocumented allowance.

Ordinary-work acceptance includes a simple task/asset request, a no-work check, an aligned
one-key update, a bounded discovery/inspection page and run-status interaction. Measure
native CPU and added latency separately; distinguish resource/queue wait and external I/O
from useful computation without hiding unexplained coordination overhead. Cold/full-domain
work needs its own scaling evidence rather than extrapolation from one-key results.

### Admission, sharing and exhaustion

Runs share available capacity. A large partitioned run must not reserve the whole machine
until it ends or enqueue all future work ahead of later runs. Already-running work finishes
rather than being preempted for another caller's priority.

Requested runs first is the default (decided 2026-11-17, #1003). Ready work of a requested run
is admitted before ready work of a scheduled run. Humans, agents, the CLI and the UI are all
requests and are not ranked against each other. Requested runs are admitted in the order they
first asked, not interleaved with each other, and likewise among scheduled runs. A scheduled
run's ready step that has waited a bound (120 seconds by default) is admitted next, so a
stream of requests cannot starve schedules. Nothing is preempted, so the longest a request
waits for the work running when it asks is the rest of that work. An operator can restore
first come, first served for requests and schedules alike.

Motivation, measured on 0.43.1 with `barca serve --capacity 1` and sleep steps: a requested
run of 85 steps overlapping a scheduled run of 110 steps took 202 s under first come, first
served against 43 s alone, because the two alternated step by step; with requested runs first
it took 44 s and the scheduled run's wall time was unchanged (within 2.5 s).

As implemented (#1003): the order applies to the capacity a server's runs share
(`[server] capacity`, `barca serve --capacity`), with `[server] admission =
"requested_first"` (default) or `"first_come"` and `[server] scheduled_max_wait_seconds`
(default 120). A run's origin is scheduled when a schedule's tick started it and requested
otherwise. A run gives back the weight of a step that ended in the same call that asks for its
next step, so another run cannot be admitted to it in between. `GET /queue`
`capacity.waiting` lists the waiting steps in admission order with each step's `origin`. The
bound applies to each scheduled step, not to the scheduled run: under an unbroken stream of
requests a scheduled run advances one step per bound. From 0.51.0 (#1105, owner decision
2026-11-22) scheduled work also has a share: while requested and scheduled steps both hold or
wait for the capacity, a scheduled step goes ahead of requested ones whenever the capacity time
(weight times seconds) scheduled steps have held since the two began to compete is less than
`[server] scheduled_share` (default 0.25) of all of it. Running steps are not preempted, and
the tally starts again when one kind of work is gone. The default is a starting point to
validate with workload measurements. Conformance:
`scheduled_runs_get_their_share_of_the_time_while_requests_compete` and
`the_share_counts_only_the_time_both_kinds_compete` in
[the shared capacity's tests](../../crates/barca-service/src/serve/capacity/tests.rs). The server's run queue already started
requested runs ahead of waiting scheduled runs; the bound does not apply there. A run without
a shared capacity is admitted against its own capacity only and has no line.

A request may decline its priority (decided 2026-11-19; `queue: "last"` of `POST /runs`,
`--queue last` of `barca get` and `barca run`, experimental). Such a run is ordered with
scheduled work wherever requested and scheduled work are ranked: for a run slot it starts
after the requests that did not decline, among the scheduled runs in the order the server
accepted them, and it does not use the slot past `max_runs`; for the shared capacity its
origin is scheduled, the bound included. The default is unchanged, as is the order among
scheduled runs. The choice is part of the queue's durable description of the run, so it
holds across a restart while the run waits; it is not recorded with the finished run. A
command that runs on the caller's machine has no queue and refuses the option as a usage
error. Conformance: `python/tests/test_serve_queue_last.py`.

A request may also ask for the front (decided 2026-12-29, #1434; `queue: "first"` of
`POST /runs`, `--queue first` of `barca get` and `barca run`, experimental), where the server
allows it: `[server] queue_first = true`, default false. A server that does not allow it
refuses the request (`403`, naming the setting) and queues nothing. The rules:

- For a run slot a run queued first starts ahead of every waiting run (requested, scheduled,
  queued last); several go in the order the server accepted them. When every slot is taken it
  may use the one extra slot a default request may use beside scheduled work, whatever holds
  the slots. It is the same single slot.
- For the shared capacity its steps are ahead of every waiting step, including a scheduled
  step that has waited `scheduled_max_wait_seconds` and one owed its `scheduled_share`, under
  either `admission` order; several such runs go in the order they first asked. In the share's
  tallies its time counts as requested. With no headroom a steady stream of such runs can
  therefore starve scheduled steps: the setting that allows the place is the control.
- Nothing running is stopped. `[server] first_headroom = N` (a weight, default 0) admits a
  step of a run queued first while the weight in use plus its own is at most the capacity plus
  `N`; no other step may use the headroom, so while the weight in use is above the capacity
  every other step waits. It needs `queue_first = true` and a shared capacity; either missing
  is a usage error. A memory budget is not widened by it.
- The capacity's snapshot (`GET /queue`) reports the headroom, and its weight in use may
  exceed its total by up to the headroom.
- A replay keeps the recorded place and is refused when the server no longer allows it. A run
  queued first that waits across a restart keeps its place: it was accepted.
- As with `last`, the place is part of the queue's durable description, is not recorded with
  the finished run, and is a usage error on a command that runs on the caller's machine.

Conformance: `python/tests/test_serve_queue_first.py`, `a_run_queued_first_matches_contract`
in [the router's tests](../../crates/barca-server/tests/openapi.rs), and the `first` tests of
[the shared capacity](../../crates/barca-service/src/serve/capacity/tests.rs).

An evaluation (`POST /evaluate`, experimental) queues as a requested run: it takes a run slot
and the shared capacity under these rules, may ask for `first` under the same setting, and is
refused `last`, because its caller waits. Its deadline is counted from acceptance, time in the
queue included. What it computes and records is owned by [evaluations](evaluate.md).

Hold back new work as a job-memory budget fills. If running jobs exceed a configured hard
memory budget, report a resource-limit failure and preserve completed results. Resource
exhaustion must not erase successful peers or masquerade as a cache hit. Identify the
affected attempt and allow unrelated work to continue. Internal ownership,
backpressure, estimation and process-control mechanisms remain open.


### Ordinary server cache hits

Ordinary server `get` requests whose selected plan is provably cached use the same
retained-artifact read operation, under request freshness rules. They do not wait for a run
slot or allocate a pipeline worker. Four artifact reads may proceed at once per server,
shared with explicit cached-only reads and independent of execution capacity. Store fetches
count as reads and refresh their retention stamps; active reads pin their selected artifacts
and retain completed inodes in process-owned staging through concurrent GC.

A miss, stale result, explicit refresh, or a plan requiring sensor execution or dynamic key
resolution follows normal execution admission. Targets with non-static partition domains
are rejected from the fresh-read shortcut before per-key prediction, so this admission
check does not expand a recorded dynamic domain merely to reject it.
Executable pickle reconstruction also follows
normal admission; the read path never imports project code. Static selections, including whole-file requests, traverse artifact metadata in pages of
128 keys with one retained inode at a time. The existing output listing limit affects only
presentation: a larger unselected cache hit returns its usual partition counts, while an
explicit selection returns every selected key. Freshness and selection semantics are unchanged. Cached-only reads continue to return latest successful
results even when stale.

Conformance: `python/tests/test_cached_admission.py` exercises a saturated server, freshness
controls, independent I/O admission and concurrent GC.

## Invariants

- **INV-RESOURCE-01:** Starting another invocation does not multiply the project resource budget.
- **INV-RESOURCE-02:** Unavailable hard enforcement is exposed as a limitation, never reported
  as an enforced hard limit.
- **INV-RESOURCE-03:** Resource exhaustion preserves completed results and identifies the
  affected attempt.

## Failures and recovery

Hold new work when job memory fills. A running job exceeding an enforced hard limit fails with a
resource-limit cause while completed peers survive. Where hard enforcement is unavailable,
expose the effective best-effort limitation in human and structured status; do not claim an
enforced quota.

## Acceptance and evidence

Requested runs first (#1003) is checked by the
[shared capacity's unit tests and simulation](../../crates/barca-service/src/serve/capacity/tests.rs)
(order, aging bound, first-come opt-out, weights above 1, the handoff race), the
[engine's handoff test](../../crates/barca-engine/src/io_loop/tests.rs)
(`a_step_that_ends_gives_its_weight_back_with_the_next_ask`) and
[real servers](../../python/tests/test_serve_runtime_limits.py) at capacity 1 and 2 with a
scheduled run and an overlapping request.

Exercise overlapping CLI/server/scheduled/background work, a large run followed by a small run,
multithreaded libraries and children, memory growth and effective-limit diagnostics. Measure
aggregate coordinator memory, CPU and latency for cold, inspection, concurrent and long-lived
workloads. These are outstanding acceptance obligations, not passing quota conformance.

## Open questions and gaps

- Exact memory accounting/enforcement seam and quota burst/measurement intervals.
- Defaults and diagnostics for temporary disk and file/connection pressure.
- Exact cancellation/termination deadlines; graceful then forced cleanup is approved.

[Operations](operations.md) owns approved artifact retention, cleanup and process lifecycle.

Best-effort fallback must be visible; it must not claim an unenforced hard limit or introduce
undocumented priorities.

### Cached-result reads

Cached-only disk hits and store fetches count as artifact reads for GC. A completed inode is
retained in process-owned staging (protected for the process lifetime, not a timed grace)
before hash validation or deserialization so atomic replacement cannot substitute
bytes during a read. GC racing acquisition yields a miss; access/hash failures yield errors.
Across filesystems the read copies from one opened source handle into private staging before
validation. Path output is a GC-managed reference with the SQL-cache five-minute grace, not a permanent
lease. Copies and fetched files count against the cache budget. Conformance:
`python/tests/test_cached_only.py`.
