# Phase barriers (#1192)

Non-normative. The rules are in [execution](../../specs/behavior/execution.md#phases-and-readiness).

Until 0.52 a run executed its plan one phase at a time (`barca-run` `drive_phases`): a phase
was decided, expanded, recovered, grouped into batched calls, loaded into one `Coordinator` and
run to its end before the next phase was looked at. Inside a phase the coordinator already had
a per-step (and per-key) ready queue. So a phase barrier cost exactly the wait of a step whose
own inputs were done behind steps of the earlier phase that it did not read. Two changes
removed it: the planner one below, then overlapping phases.

## Why a phase boundary exists

What the run does only between phases, and what of it needs the *whole* earlier phase:

| Done between phases | Needs | Can it be per step? |
| --- | --- | --- |
| `partitions_from` expansion (`dispatch::expand_pending_partitions_filtered`) | the source's output file | yes: only the source |
| `collect()` provided inputs (`dispatch::build_provided_inputs`) | every key of the collected node | yes: only that node |
| Cache decisions (`decide_phase`, `cache::decide_step`) | upstream run hashes; a sensor's, `Manual` or `cutoff=True` asset's *output* | run hashes are known before the upstream runs, so in-phase is fine; folded outputs need only that upstream |
| Freshness proofs (`incremental::prune`, `observe`) | each upstream's change, in DAG order | in-phase upstreams are pruned first already; observation needs only the upstream |
| Blocked keys and dropped dependents (`narrow_blocked_keys`, `recover::drop_blocked`) | the failures so far | inside a phase the coordinator's cascade does it, key for key |
| Recovery of missing inputs (`recover_phase_inputs`, `Work::Recompute`) | cached inputs' files | per step |
| Store fetches (`recover::lost`) | the inputs' files | per step |
| Batched-call grouping (`plan_calls`, `assign_calls`) | the keys of the node that run | per node |
| Sink republication (`Work::Republish`) | the cache hits of a phase | per node, after it |
| Recording, progress, Datadog | each finished step | already per step (`on_step`) |
| Stopping a single-target run after a whole failure | the phase that failed | a policy, not a data need |
| Cancellation | none | already checked inside the phase |

None of them needs every step of the earlier phase: each needs only the upstreams of the steps
being prepared.

## What shipped first: the planner

`planner::assign_phases` puts a chain in the phase of an upstream it reads through an edge the
coordinator orders within a phase (`needs_barrier` false): both unpartitioned, or both
partitioned with the same declaration (`key k` waits for `key k`). Every other edge still starts
a later phase: a `partitions_from` source, a `collect()`, a folded output (sensor, `Manual`,
`cutoff=True`), partitions that differ (an unpartitioned producer of a partitioned node
included, #170, or other `partitions_from` sources), a partitioned reader's `_`-prefixed
parameter, a batched consumer (`batch=`: its calls are grouped from the keys that run when its
phase starts; in its input's phase a failed input key would still be in a call, changing
`will_run` and the calls, `test_batched_partitions.py`). Nothing in the run loop or the
engine changed: phases with in-phase reads across chains were already possible (chains,
`merge_single_stream_phases`, pending expansions bin-packed across streams), and every per-phase
pass walks the phase in DAG order.

Measured on [`benchmarks/phase_barriers`](../../benchmarks/phase_barriers/generate.py) (macOS
arm64, `fast` build; steps are `time.sleep`, so the build does not matter):

| Scenario | Workers | Before | After | By inputs alone | Busy workers |
| --- | --- | --- | --- | --- | --- |
| `chains`: 6 diamonds beside an unrelated 4 s step | 4 | 7.4–9.2 s | 4.3 s | 4.3 s | 1.0–1.2 → 2.15 |
| `keys`: 6 layers × 2 steps × 4 keys, key for key fan-ins | 4 | 25.2–28.6 s | 14.4–14.9 s | 9.1 s | 2.0–2.3 → 3.9 (pool bound) |
| `keys` | 8 | 24.1–24.3 s | 9.1 s | 9.1 s | 2.4 → 6.3 |
| `hard`: sensor, `partitions_from`, `collect()` | 4 | 5.4–5.6 s | 5.4–5.7 s | 4.3 s | unchanged |

## What shipped next: overlapping phases (this change)

A step now starts when the steps it reads are done. The plan and its phases are unchanged;
what changed is that the run no longer finishes one before it looks at the next.

**Engine.** One `Coordinator` for the run. `load_phase` gives every node (base id) of a load a
`Tag`; an item counts toward its node's tag, a `parallel()` branch toward its caller's. When
every item of a tag is terminal the tag closes (`take_closed`). `WorkerPool::run_until_closed`
is `run_phase` that also returns when a tag has closed, with the other leases in flight: the
workers' messages wait in the pool's queue until the next call. Items of one load depend only
on each other, so a load's items are dropped (`release`) when its last node is read, as a
phase's coordinator was (#655). The settings that were per coordinator (`drop_extra_keys`,
`sort_by`, `require_calls`) accumulate; unassigned calls and call attempts are read
incrementally.

**Run loop** (`barca-run` `execution.rs` `drive_phases`, `execution/frontier.rs`). The
frontier holds the planned nodes and their upstreams in the plan. A node is startable when
each upstream is finished, or is in the same planned phase and startable with it. The startable
nodes of one planned phase make a *batch*: the planned phase itself when they are all of it
(borrowed, not copied), otherwise its streams filtered to those steps. A batch goes through the
same passes a phase did (`select_work`, `recover_phase_inputs`, `plan_calls`), with a work queue
of its own for what those passes add (a missing input computed again before it, its cache hits'
sinks republished after it), and is loaded into the coordinator. Several batches are in flight
at once. When a tag closes, the run reads that node (`collect_items`: outputs, call attempts,
failures and skips, the freshness proof) and marks it finished, in dependency order when
several closed together; the nodes of a batch that were not loaded (cache hits, proven fresh,
blocked) are finished when the batch is loaded.

Why this keeps each rule a barrier existed for: every pass still sees, for each step it
prepares, either an upstream that is over (its outputs merged, its failed and blocked keys
recorded, its observation folded into `sensor_outputs`, its proof observed) or an upstream
prepared in the same pass and loaded in the same `load_phase`, which is what a phase gave it.
So a `partitions_from` reader expands from a finished source (#97, #170), a `collect()` gets
every key (#331), a sensor's, `Manual` or `cutoff=True` asset's reader is hashed after it ran
(#183, #548, #628), and a batched step's calls are grouped after its input's failures are
known (`test_batched_partitions.py::test_a_failed_key_blocks_only_its_own_key_down_the_chain_and_a_fan_in_whole`).

Decisions made on the way:

- **Recovery is exclusive.** While a batch computes a missing cached input again
  (`Work::Recompute`), no other batch is prepared: the step being computed again is neither in
  `cached_node_ids` nor in `results.outputs`, and a batch prepared then that reads it would be
  handed nothing. Steps already loaded go on.
- **Infrastructure and usage errors drain.** A transfer error or a `batches_by` error used to
  be found between phases, with nothing running. Now steps may be running: nothing more is
  prepared, what is loaded finishes and is recorded, then the run ends.
- **A step that fails whole** in a single-target run: see below.
- **The reported failure** (`failed_node`) is the one in the earliest planned phase, not the
  first in time, so it is the one a phase-by-phase run would have stopped at.
- **Progress.** The "still running" report keeps one timer for the run (in the pool): made anew
  on every call, a run that returns more often than the interval would never print it.

### After a step fails whole

Before: a single-target run stopped at the end of the failed step's phase, having started
nothing of a later one. Phases no longer end, so the rule is restated on the plan: once a step
has failed whole in planned phase `p`, steps of phases up to `p` still start (each when its
inputs are done), steps of later phases do not, and whatever is running finishes, including
steps of later phases that started early. Every step that ran under the old rule still runs;
steps of later phases whose inputs were done before the failure now run too. Whether the run
should instead start nothing at all after the failure is a maintainer's decision (it would run
fewer steps than before in the failed phase).

### Measured

[`benchmarks/phase_barriers`](../../benchmarks/phase_barriers/generate.py); the `hard` scenario
now also has a batched consumer (14 steps and keys, 4 planned phases). Linux x86-64, `fast`
build, 3 runs each, against the commit before this change:

| Scenario | Workers | Before | After | By inputs alone | Busy workers |
| --- | --- | --- | --- | --- | --- |
| `hard`: sensor, `partitions_from`, batched step, `collect()` beside an unrelated 4 s step | 4 | 5.65–5.68 s | 4.32–4.33 s | 4.25 s | 1.30 → 1.71 |
| `chains` | 4 | 4.32–4.35 s | 4.32–4.33 s | 4.25 s | 2.12 |
| `keys` | 4 | 14.4 s | 14.4 s | 9.0 s (pool bound) | 3.99 |
| `keys` | 8 | 9.1 s | 9.1 s | 9.0 s | 6.3 |

`chains` and `keys` are one phase each since the planner change and did not move. Not measured:
the reporter's pipeline (420 steps, 57 phases).

## What remains

- **Preparing is not concurrent with running.** The run prepares a batch between worker
  events: during a slow preparation (a store fetch, a `batches_by` subprocess, cache lookups
  for many keys) finished steps are not read and idle workers get nothing new. It was the same
  at a phase boundary; it now happens more often and with steps running. Making it concurrent
  needs the session's borrows split so that the step callback and a preparation can hold it at
  once.
- **Key for key across loads.** A node that becomes startable after an upstream of its own
  phase was already loaded waits for that whole upstream. Resolving its keys against items of
  an earlier load would keep it key for key.
- **Key for key across a hard edge.** A batched step still waits for every key of its input
  before any of its calls is grouped, and a `collect()` for every key (by definition). A
  batched step could group and start a call when that call's keys are done.
- **One ready queue for the graph** (option d): with the above, phases would only be a way to
  lay out `barca plan`.
