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
every item of a tag is terminal the tag closes (`take_closed`). `EngineLoop::run_until_closed`
is `run_phase` that also returns when a tag has closed, with the other leases in flight: the
workers' messages wait in the pool's queue until the next call. Items of one load depend only
on each other, so a load's items are dropped (`release`) when its last node is read, as a
phase's coordinator was (#655). The settings that were per coordinator (`drop_extra_keys`,
`sort_by`, `require_calls`) accumulate; unassigned calls and call attempts are read
incrementally.

**Run loop** (`barca-run` `execution/drive.rs` `drive_phases`, `execution/frontier.rs`). The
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

- **Recovery was exclusive** (no longer, see the follow-ups below). While a batch computed a
  missing cached input again (`Work::Recompute`), no other batch was prepared: the step being
  computed again is neither in `cached_node_ids` nor in `results.outputs`, and a batch prepared
  then that reads it would be handed nothing. Steps already loaded went on.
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

## What shipped after: key for key, preparation and recovery beside running steps

Four waits were left by the change above. Each is on recorded step spans in
`python/tests/test_phase_barriers.py`.

**Key for key across loads.** The coordinator kept dependencies inside one load, so a step
loaded after its upstream had to wait for the whole upstream. It now keeps the items of every
load that is not released by node (`by_display`): `load_phase` resolves an input that is not in
the load against them, as a `Data` dependency like any in-load one (`foreign` marks the items
other loads read; `hand_over` gives a finished item's output path to its readers of later
loads, `take_input` when the item finished before the reader was loaded). A reader of an item
that had already failed or been skipped is skipped when it is loaded and cascades, as it would
have been had it been loaded with it. In the run loop the frontier has a stage between
"waiting" and "finished": a node is `Loaded` when its batch was handed to the coordinator, and
a reader over an edge the coordinator can order (`planner::reads_in_step`: every case that is
not a barrier in the plan) is startable then. A closed tag is read only after the tags of the
nodes it reads, so a blocked key's report names the key that failed.

**A chain of partitioned steps.** Found on the way: in a planner chain (`a -> b -> c`, one
stream) the coordinator made `b[k]` wait for every key of `a` in its chunk, an ordering gate
that predates data dependencies. A key that reads its own key of the previous step of its
stream no longer takes the gate. This is the reporter's wide stage (54 steps × 29 keys): step
`i` of a key no longer waits for step `i - 1` of the slowest key.

**A batched reader beside its input.** The plan still puts a batched step in a later phase (a
maintainer pinned that, `planner::tests::a_batched_consumer_stays_a_phase_barrier`); the run
treats the edge as in step when the calls do not depend on which keys run
(`execution/drive.rs` `reads_in_step`): `batch=1`, `batch="all"`, `batches(...)` not `strict`,
`batches_by(...)` without `max_size`. The calls are grouped from the keys handed to the node
when its input is loaded, each call waits for its keys in the coordinator as before, and a key
whose input failed is left out of its call by the coordinator, as for a call loaded with its
input; `will_run` is
corrected when the node is read. Counted groupings (`batch=N`, `max_size`) are not: with a key
left out every later key moves to another call, so the calls a phase-by-phase run made would
change. `strict` groups are not either: their usage error is raised from the keys that run.

**Preparation beside the pool.** `EngineLoop::run_beside` drives the coordinator as
`run_until_closed` does and polls one more future at its top-level `select!`: the preparation
of the next batch (`execution/advance.rs` `prepare_beside`). The preparation has the session; the pool's
step and event callbacks cannot, so while a preparation runs they are buffered (`Reported`)
and replayed in order when it returns. That delays the recording and the progress line of a
step that finished during a preparation by at most that preparation, not the step's workers:
they are leased the next ready step at once. `prepare` no longer touches the coordinator or
the pool: it returns what to load (`Front::Load`), and loading is done by the run loop.

**Recovery beside other steps.** A batch computing a lost input again no longer stops the
others: `held_by_recovery` holds a batch only when it reads, or would itself compute again, a
node another batch is computing again (in flight in any batch, or queued by an earlier one, so
two batches that lost the same input do not wait for each other). `recover_phase_inputs` and
`build_provided_inputs_beside` take the nodes still running so that they are not taken for lost
or for a `collect()` over nothing.

### Measured

`wide`: 12 steps × 8 keys of a `partitions_from` source, each step reading the one before key
for key, every third step batched (a named group per key) and reading the step two before it
too, which makes it a later phase of the plan (6 phases), the middle one also reading an
unrelated step; in step `i` one key takes 2 s and the others 0.1 s (32.4 s of steps: 8.1 s is
the least 4 workers can take). `prep`: a chain of 12 steps of 0.1 s beside
a batched step whose `batches_by` function takes 2 s to label its keys. Linux x86-64, `fast`
build, 3 runs each, against the commit before this change:

| Scenario | Workers | Before | After | By inputs alone | Busy workers |
| --- | --- | --- | --- | --- | --- |
| `wide` | 8 | 10.93–10.97 s | 5.17–5.18 s | 5.10 s | 3.0 → 6.3 |
| `wide` | 4 | 18.66–18.79 s | 8.66–8.83 s | 5.10 s (8.1 s with 4 workers) | 1.76 → 3.7 |
| `prep`: the chain's last step ended at | 8 | 3.34–3.50 s | 1.22–1.24 s | 1.20 s | |
| `prep`: every step | 8 | 3.34–3.50 s | 2.32–2.35 s | 2.2 s (`names`, 2 s of labels, a call) | |

The figures are first step start to last step end. Before, each batched step of `wide` waited
for the slow key of both steps it reads, and in the chains between them a key waited for every
key packed in its chunk (with 4 workers, two keys a chunk). `hard`, `chains` and `keys` did not
move (4.25 s, 4.25 s, 14.3 s with 4 workers and 9.0 s with 8). Not measured: the reporter's
pipeline (420 steps, 57 phases), and a `batch=N` step, which this change does not start
earlier.

## What it cost at scale, and the fix (#1237)

Reading a node as it ends made three things run once per node that had run once per phase.
Each walked every node still loaded, so a phase of N unpartitioned steps (one node each, all
loaded together) paid N walks of up to N:

- `collect_closed` asked `Coordinator::open_tags()`, a sorted copy of every open tag, twice,
  only to learn whether any was open (`has_open` answers that);
- for each upstream of the node being read, it looked for that upstream among the open nodes
  of every batch by comparing names, to read a node after the nodes it reads;
- `Coordinator::take_closed` looked through every open tag for one that had been given no
  item.

A `perf` profile of the steps of a 20,000-node layered DAG on 0.54.0 had 32% of the
coordinator's CPU in the sort, 28% in the name comparisons and 4% in `take_closed`; the CPU
per 2,000 nodes read fell from 1.16 s at the start of the run to 0.24 s at its end, as the
open set shrank. `timings.steps_seconds` went from 8 s to 37 s at 50,000 nodes and from 16 s
to 203 s at 100,000.

Now the run loop keeps the set of nodes loaded and not read (`running` in `drive_phases`,
added to when a batch is loaded, taken from when a node is read) and both the preparation and
`collect_closed` ask it; `take_closed` looks only at the tags made since it was last called
(a tag gets its items in the load that makes it); the count of cache hits the progress line
asks for with every node is kept as it changes (`Incremental::cached_total`). Nothing about
which step starts when, or in which order nodes are read, changed. The numbers are in
[RESULTS.md](../../benchmarks/RESULTS.md) ("Unpartitioned DAGs after #1237"), and what the
loop looks at to follow its nodes is counted (`OpenNodes::work`, `Coordinator::tag_work`;
`run_loop_work` under `BARCA_TRACE_TIMING`): about 5 per node read, where a walk makes it the
number of open nodes. `python/tests/test_run_loop_work.py` and the merge gate
(`scripts/perf-gate.py` `unpartitioned`,
[performance](../../specs/behavior/performance.md#gates)) hold it under 10.

Still per node and proportional to something larger than the node: `collect_closed` finds a
closed tag's batch by asking each batch in flight, which is the number of batches loaded at
once, not the number of nodes.

## What remains

- **Counted calls: done for `batch=N` and `max_size`.** Such a step is loaded beside its
  input with its calls left open (`plan_calls`, `PlannedCalls::deferred`), and the
  coordinator cuts them from the settled prefix of its keys (`Coordinator::defer_calls`): a
  call of N is fixed once its N keys, and every key before them in key order, are known to
  run or not. That keeps the calls a whole wait makes
  (`deferred_calls_are_the_calls_of_a_grouping_made_after_every_input_was_over`). What it
  leaves: a slow early key holds every later call; `strict` groups still wait for the whole
  input; a step cut by count in one planned phase with its input keeps the calls made at
  load, with a failed key counted off its call rather than moving the later keys.
- **A reader of a windowed node: from its proven keys.** #655 loads a dispatch of more than
  10,000 steps in windows and releases each when it is read, so for most of the node's run
  the coordinator holds only some of its keys, and a reader loaded then would find nothing to
  wait for. The frontier now announces the first window, and indexed key preparation
  waits for each reader key's held input or settled value. Other readers still prove their
  full requested coverage. After the last window, each key of the node is either recorded
  (`results.outputs`, so the reader is given it as an input of an
  earlier phase, or dropped for a failed key when it is prepared) or held (the reader's key
  depends on the item, `Coordinator::holds`). The reader's own load is cut with
  `window::split_beside`: every step that reads a held item goes in the first window, since a
  held item is released with its load and nothing loaded later could wait for it; the other
  windows read records only, and their nodes are read without waiting for the windowed node
  to be over (`Batch::reads_recorded`). Multi-key readers still prepare as a whole under
  their coverage and grouping rules; indexed per-call preparation remains unfinished.
- **Recovery inside a batch.** The steps prepared together with the step that found its input
  missing wait while it is computed again, also those that do not read it: the recomputation
  is queued in front of the whole batch. Splitting the batch at that point (the readers of the
  lost node, the rest) would let the rest load.
- **One preparation at a time.** `run_beside` polls one preparation; a second batch that
  becomes startable during it waits for it. Preparations share the session's results, which is
  what keeps them serial.
- **Matching dimensions after load.** A static-key reader of a derived-key producer can
  now prepare after the producer is loaded, even when their declarations differ. The planner
  retains its phase layout; the runtime uses `planner::reads_loaded_in_step` after the
  upstream domain is known and covers every static reader key. The coordinator already
  resolves exact dimension keys. Missing keys still wait for the whole-result fallback, and
  readers whose own dynamic domain is not yet expanded retain the completion wait. A
  baseline/candidate comparison caught the absent-key fallback during this change; equal,
  subset, missing, empty and failed domains now agree on cold/warm reports, hashes and bytes. A
  two-input fixture failed twice in 5.1 s waiting for an unrelated slow key; it passes in
  0.11 s after the frontier admits the reader. This is a dependency-order regression fixture,
  not an end-to-end benchmark.
- **Hard edges stay whole**: a `collect()` needs every key by definition; a `partitions_from`
  reader's key set, a folded output (sensor, `Manual`, `cutoff=True`) and an input with different
  dimension names or an `_`-prefixed parameter need the upstream's whole result.
- **One ready queue for the graph** (option d): with the above, phases would only be a way to
  lay out `barca plan`.


## Per-key preparation of folded inputs

Unbatched and `batch=1` readers now register a complete domain, then decide ready keys
independently. `execution::key_prep` indexes dependency waiters and removes each ready key
from its pending-domain index; it does not scan every remaining key per completion. Sensors,
Manual assets and cutoff assets publish selected settled-key notifications. Other runs keep
the coordinator's node-level notifications. Settled values are folded before a reader hash
is computed, and ordinary aligned descendants wait for their own held input and hash.

The cache accepts partial-key decisions only after explicit full-domain registration. The
existing whole-phase completeness controls still reject missing upstream chunks. `collect()`
and absent-key fallback reads retain the full proof. A fragment is not node completion;
whole-node readers are released only once every fragment is held/cached or finished.

The causal two-key sensor fixture failed in 5.16 seconds before this change and passes with
warm reuse and one-key invalidation. Equivalent Manual/cutoff chains, failure isolation and
cancel/resume controls exercise the same interface. These are ordering and correctness
checks, not throughput measurements.

Dynamic reader domains use a separate domain-expansion result from `select_work`: membership
sources retain normal seeding, artifact fetch/recompute, selection, pin pruning, sink membership
and progress reconciliation. Data inputs are not seeded or hashed during this stage. The full
resolved domain then enters the same indexed key preparation as static readers. Empty domains
retain the ordinary no-keys decision path.

The first producer window now announces held inputs. Aligned readers with a declaration
that prevents a combined ordinary load enter indexed preparation, as do folded readers and
their descendants. Each key waits for its own held item or settled value. A later window
reconsiders full-coverage readers without weakening whole-load call constraints. Ordinary
same-phase chains keep their combined dispatch. The causal first-window fixture failed in
5.57 seconds before this extension; it blocks two initial windows on unrelated keys while a
reader of one available key completes. Multi-key calls remain unfinished.


## Remaining 0.59 work after first-window preparation

The full release scope in `DIRECTION.md` remains open. Native pandas/Arrow/Polars tables
with contiguous string/integer key runs now split into shared value-buffer views, with one
native empty-table encoding per call. Interleaved Arrow/Polars inputs are grouped once and
use the same native writer, so layout alone does not select a different artifact encoder.
The benchmark reports split and installation separately: grouped tables benefit, while the
interleaved Arrow control currently costs more through installation than the DuckDB baseline.
On the shared Fedora host, 100,000 rows, 40 value columns, 16 keys and five measured runs,
split plus local serialization/copy had medians 92 -> 66 ms grouped and 91 -> 118 ms
interleaved. [Grouped samples](../../benchmarks/batched_bookkeeping/results/fedora-native-slices-grouped-2026-12-06.json),
[interleaved samples](../../benchmarks/batched_bookkeeping/results/fedora-native-slices-interleaved-2026-12-06.json).
This is not a claim that every table split is faster. DuckDB relations, explicit Arrow/Polars
sorting and unsupported Arrow/Polars dimensions still use COPY. RFC-0017's shared call artifact
changes reader, hash, eviction and remote contracts and remains a draft; its implementation
is not implied by this milestone.

Per-key cache preparation also needs a call-forming stage for multi-key readers. Count-cut
calls must consume the known prefix of keys that actually miss the cache; cached and failed
keys cannot silently shift already emitted calls. Explicit groups and strict label validation
must retain their declared membership and error behavior. The first-window path now covers unbatched, `batch=1` and count-cut `batch=N` readers:
a complete domain is registered once, and the coordinator holds future members across loads
until cache pruning or input failure removes them, or their prepared item arrives. No load
rescans pending domains. The causal matrix covers sensors, Manual/cutoff inputs, static and
derived/inherited domains, dispatch windows, warm reuse, sparse invalidation, missing-input
recovery and failed keys.
Explicit groups and `batch="all"` coalesce their potential selected members into one
preparation fragment per ready set of groups. They preserve membership through cache pruning
without accumulating one in-flight batch per member. A strict reader first decides selected
keys outside its declared groups; covered ready keys are held until those prove cached or
blocked, or a known miss fails before any reader call. `batches_by` (including `max_size`)
waits for cache decisions for its selected domain, then labels only actual misses and validates
all labels before any call. It does not wait for unselected producer keys. The causal matrix
covers warm reuse, sparse invalidation, invalid labels, missing-input recovery, failed members
and an `all` call larger than a dispatch window.

Per-key preparation bounds open fragments by worker-pool capacity; count-cut preparation
admits the known domain prefix so later keys cannot occupy every slot while an earlier key
needed to complete their call is still waiting. Static groups coalesce before admission.
Terminal failed/blocked folded keys notify their readers before unrelated producer keys end.
Settlement notifications are consumed before collection releases their coordinator items.

A `partitions_from` declaration over a partitioned producer inherits that producer's domain
in `barca_python::link::resolve_partitions_from`. It does not require reading every producer
value as a new membership source. An unpartitioned membership source still must finish before
its returned keys can be expanded. Keep that distinction in the readiness regression matrix.
