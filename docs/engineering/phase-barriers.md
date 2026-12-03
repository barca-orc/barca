# Phase barriers (#1192)

Non-normative. The rules are in [execution](../../specs/behavior/execution.md#phases-and-readiness).

A run executes its plan one phase at a time (`barca-run` `drive_phases`): a phase is decided,
expanded, recovered, grouped into batched calls, loaded into one `Coordinator` and run to its
end before the next phase is looked at. Inside a phase the coordinator already has a per-step
(and per-key) ready queue. So a phase barrier costs exactly the wait of a step whose own inputs
are done behind steps of the earlier phase that it does not read.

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

## What shipped (planner, this change)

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

## What remains: the hard edges

A `partitions_from` reader, a `collect()` fan-in, a folded-output reader and a batched step still
wait for the whole phase before them. In the reporter's run of #1192 the fan-ins and `partitions_from`
stages are many of its 56 phases, so this change removes the barrier wait only where its edges
are plain or key for key; how much of the 330 s that is depends on the pipeline's shape and is
not measured here.

Removing the rest means overlapping phases (option b of the issue), then a ready queue over the
whole graph (d). The shape of (b):

1. One `Coordinator` for the run instead of one per phase (items keep their ids; outputs and
   failures are read incrementally, `collect_outputs`/`collect_failures` over what finished
   since the last read).
2. `WorkerPool::run_phase` returns when a watched item finishes (not only at the phase's end),
   leaving leases in flight; the run loop resumes it after loading more work.
3. The run loop keeps a frontier of planned phases and prepares (`select_work`,
   `recover_phase_inputs`, `plan_calls`) the steps of the next phase whose hard upstreams are
   done, as a sub-phase, while the rest of the earlier phase runs; `load_phase` resolves
   dependencies on items of earlier loads as already-done or pending ones.
4. A whole failure in a single-target run stops starting new items (today: stops after the
   phase). That is a behaviour decision for a maintainer: it changes which unrelated steps run
   after a failure.

The work is in `barca-run/src/execution.rs` (the loop owns `&mut RunSession` while the pool
runs; the step callback borrows the store, recorder and publisher for the phase's duration, so
preparing a phase while one runs needs those borrows split or moved into the session), in
`execution/select.rs` (each pass must accept a subset of a planned phase), and in the engine
(`run_phase` early return, `load_phase` across loads). The `Work` queue (recompute, republish,
returned) has to keep its ordering against items still running.
