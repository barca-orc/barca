# Execution, batches and run ownership

## Scope and status

Specification version: 30. Status: implemented rules; shared in-flight asset steps between a server's runs are implemented
as experimental with known gaps (Open questions and gaps); the rest of shared computation
is approved design only.
Scope: logical work, batch completion, run recovery, and process ownership.
Terms: [glossary](../../GLOSSARY.md). Python module/connection state is owned by [Python
runtime](python-runtime.md).
Wire fields remain owned by [OpenAPI](../interfaces/server-api.openapi.yaml),
[worker protocol](../interfaces/worker-protocol.md), and the [CLI
contract](../../crates/barca-cli/docs/contract.md).

Tasks are leaves for data. An underscore input can order two tasks without passing
the first result. Reading or collecting task output as data is a graph error.

## Entities and state

A run owns a request, progress and outcome. Logical steps identify canonical node/partition
work; one batch call can complete multiple steps, and one worker executes multiple calls. Runs
can be queued, active, terminal or diagnosed interrupted; exact wire states belong to the
interface contracts.

## Rules and transitions

### Requests and computations

A recorded run retains its execution scope: command, targets, files, partition selection,
refresh selection/cascade, batch overrides, Manual/pause rules and tick context. Replay uses
that scope with a new identity and acceptance time. Cache policy can remain original, become
cache-aware, or refresh the whole selected cone. A single-step retry narrows to that recorded
node/key and resolves its current kind, including task followers of scheduled sensors. It
must not expand a partition-scoped request to all keys. Narrowing a tick selects the retried
step as its root: an explicitly retried task executes, while other upstream tasks retain
tick freshness. Older history without scope cannot
be replayed by guessing from display labels. Conformance: `test_server_replay.py`.

Cancellation authority belongs to the server's live registry, never to a PID read from
history. Run detail exposes `control.cancellable`, a descriptive owner, and a reason when
unavailable. Unowned live runs and interrupted rows return distinct 409 explanations on
DELETE; interrupted rows point to history reconciliation. Read-only/auth checks still apply.

A run has its own request, progress and outcome. A partitioned step identifies a node and
canonical partition key. A function call may execute several such steps in one batch.
Neither a partition key nor a logical step implies a separate Python process. Progress totals
count these steps/keys, not nodes. Cached decisions advance live progress under the
[cache recording rules](cache-decisions.md#live-cached-progress).

A scheduled downstream task can be up to date under tick rules; this is different from an
explicit task invocation. A sensor is polled as required, not served as a cached action,
except by a requested run of a server that reads what its scheduler polled
([freshness](freshness.md), the Sensor rule).
Ordering inputs receive `None`; data dependencies receive results. Ordering-only failure
behavior follows the coordinator dependency rules, not ordinary data-failure propagation.

### Run lifecycle

| Event | Required transition/effect |
| --- | --- |
| Server accepts a request | Persist its queue entry, or its completed cache-read outcome, before acknowledging its run identity |
| Admission/capacity permits execution | Begin work under that run's cancellation and progress ownership |
| Work succeeds | Commit completed results and progress; a final successful outcome does not invent computations for cache hits |
| A key fails | Preserve completed peers; skip data dependents that cannot proceed: only the same key of a dependent that reads it key for key (reported `upstream_key_failed`), the whole of one that reads every key (`upstream_failed`); the run goes on to later phases; finish the run with its real failures |
| A scheduled tick meets a paused node (`asset_pauses`, `barca pause`) | Do not compute it: a paused target is reported `skipped` with reason `paused`; a paused node upstream of a target is read as its latest result, and a target reading a paused node that has never been computed is `skipped`, reason `paused`. A request naming a paused node is refused (usage) unless it allows paused targets |
| Server request includes Manual nodes | `include_manual: true` removes the implicit Manual hold; current cached results remain reusable. `refresh_all: true` retains hard-refresh semantics regardless of this option |
| Server request meets a paused input | Hold its last readable result even for hard refresh or Including Manual; without a readable result, fail without computing it. `allow_paused: true` overrides only explicitly targeted paused nodes, not paused upstreams. Untargeted paused nodes in a whole-file/project request stay skipped. These rules persist in the queue across restart and are used by dry-run prediction |
| Caller cancels | Stop owned work, persist truthful progress/outcome and reap owned helpers |
| Server drains/restarts | Apply queue requeue/interruption rules and reuse already committed successes |

An evaluation (`POST /evaluate`, `barca evaluate`; experimental) is a run with two exceptions
to this table, owned by [evaluations](evaluate.md): its results are committed to a scratch
state and not to the project's, and its queue entry holds no given value, so a drain or a
restart ends it instead of requeueing it.

A cancelled, interrupted, or infrastructure-error run cannot infer cache hits from planned
nodes with no recorded result: an interrupted call may have started without completing.
Run inspectors preserve recorded results and label dispatch counts as started, not successful.
The run inspector offers confirmed cancellation while queued or running and reports the
request separately from the eventual terminal state.

Wire and metadata status spellings are intentionally left to their owners; queued, live,
terminal and historical states are not interchangeable. See the [run
queue](../../crates/barca-server/src/queue.rs)
and [durability rules](cache-decisions.md#recording-progress).

### Phases and readiness

A step starts when the steps it reads are done (and the pool's workers, capacity and memory
budget admit it), whatever else is still running: a run does not finish one phase of its plan
before it starts the next (#1192). One coordinator holds the steps of a run that are loaded and
not over, from any phase.

The plan's phases say how a step is handed to that coordinator. The planner puts a node in its
upstream's phase when that upstream is unpartitioned and so is the node, or both are
partitioned alike (the same dimensions and keys, read key for key). Steps of one phase that
read each other are prepared and loaded together, and the coordinator starts each step, and
each key of a partitioned step, as soon as its own inputs are done. The planner puts the node
in a later phase than its upstream when preparing the node reads that upstream's result:

- it takes its keys from that upstream (`partitions_from`): the keys are read from its output.
  A key that a list source repeats, or that a `partitions([...])` list repeats, is one key at
  its first position (a number and its text are the same key), so a step never has two
  items for one key (#1342; `python/tests/test_repeated_partition_keys.py`);
- it collects it (`collect()`): the fan-in is handed every key of the upstream;
- it reads a sensor, a `Manual` asset or a `cutoff=True` asset: that output is part of the
  reader's run hash;
- it reads an upstream partitioned differently from itself (other dimensions or keys, or other
  `partitions_from` sources), an unpartitioned producer of a partitioned node included, or reads
  an upstream through a `_`-prefixed parameter while partitioned;
- it is batched (`batch=`): its keys are grouped into calls from the keys that run.

Such a node is prepared (expanded, decided against the cache, its missing inputs recovered, its
batched calls grouped) and loaded once every node it reads through such an edge is over,
except the key-for-key and settled-key rules below: ran,
failed, served from cache or not going to run. It does not wait for any other step, of its
upstream's phase or of its own.

**Key for key.** A node that reads an upstream unpartitioned like itself, or partitioned like
itself key for key, does not wait for that upstream to be over, whatever phases the two are in
and whenever each was loaded: it is loaded once the upstream is, and each of its keys starts
when its own key of the upstream is done. So a node of an upstream's phase that became ready
after that upstream was loaded (it also reads something else) starts key for key, and so does
each key of a chain of partitioned steps, without waiting for the other keys of the step
before it. A key whose own key of the upstream failed is skipped, as it is when both are
loaded together, and is not among the keys the node reports (`partitions.total`) nor among those
it reports it runs (`will_run`), whether the failure was known before the node was prepared or
happened after.

What a reader of a whole result waits for is that result and nothing else:

| Reader | Waits for | Why it cannot be less |
|---|---|---|
| `partitions_from(<unpartitioned source>)` | the source's one step | its keys are the source's output |
| `partitions_from(<partitioned step>)` | key for key: its own key of the step | it has the step's keys, known when the step is loaded; it is the key-for-key reader below |
| `collect(<step>)`, whatever the reader's own partitions | every key of the step | it is handed all of them; a partial list would be read as the whole |
| an aligned reader with a resolved domain of a partitioned sensor, `Manual` asset or `cutoff=True` asset | each key's settled observation/output before that reader key is decided; complete selected groups where grouping requires them | a full domain is registered; count cuts consume the settled prefix, and fixed/label calls retain the membership and validation rules below; ordinary aligned descendants prepare key for key |
| a static-key reader with matching dimension names and every requested key present in the loaded upstream domain | its own key of the loaded upstream | loading fixes the domain; the coordinator resolves exact keys independently of their declarations |
| a reader with different dimension names, or a partitioned reader of an unpartitioned input | the whole upstream | it does not read the same dimension key |

A `collect()` is a whole-result read whatever the reader's partitions are: an unpartitioned
reader, a reader on other dimensions and a reader with the dimensions and keys of what it
collects are each handed the list of every key's value, in the order of a `collect()` (keys
as text), and each of their keys has a run hash that covers every key of what is collected.
No key of a `collect()` is resolved as an aligned key, in the provided inputs, the run hash,
a refresh cascade, a prediction or a freshness proof; an input of the same upstream named
without `collect()` beside it is still read key for key. In a batched call a `collect()` is
that list, once per call, not a dict of the call's keys (#1411;
`python/tests/test_collect_same_keys.py`).

Aligned readers of folded outputs register their complete expanded domain before any
subset is decided. A key waits for every folded input it reads. Ordinary descendants need
their own upstream key's hash and held item; they do not need unrelated observations. An
unregistered ordinary phase, a `collect()` and an absent aligned key retain whole-upstream
hash completeness checks. The per-key path is explicit; it cannot make ordinary phase or
prediction cache decisions accept an incomplete upstream manifest.

Fragments preserve per-key failures, retries and cancellation. A successful key is recorded
without waiting for unrelated keys; a skipped key waits for its input failure to be recorded
first. Readers permitted by the existing in-step rule are reconsidered once every fragment is
held/cached; whole-result reads still wait for completion.
Dynamic reader domains expand after their membership sources are available, with normal
artifact recovery, selection and pin rules, before any per-key cache decision. An empty
domain follows the normal no-keys decision path.
Unbatched and `batch=1` aligned readers can prepare their own keys after the first producer
window is loaded. Folded inputs still require settled values; ordinary inputs require held
items and known hashes. Later windows wake coverage checks. Ordinary same-phase chains keep
their existing combined loads. Multi-key grouping retains the stronger waits described below;
an absent aligned key retains the completed producer's whole-result fallback. That fallback is
decided for each key: a key with no aligned producer key is handed every key of the producer
(the order of a `collect()`), whatever the other keys of its chunk read, the pool size, and
whether the producer ran in this run or was cached; its run hash covers the same keys. A
producer with no key at all gives each such key an empty list, under one run hash whether it
was found empty in this run or an earlier one. A key that reads the producer whole is decided
again whenever any key of the producer changed, was added or was removed, also when a recorded
freshness proof stands for the reader's other keys; a key that reads its own producer key is
decided again only for that key. A producer whose changed keys were all removed keeps its
remaining keys: what reads it whole (such a key, a `collect()`) is hashed from them, never as
the reader of a producer with no key (#1410). A step with another number of keys than the
partitioned step before it in its chain is planned with each key in one chunk. In a batched
call an input read key for key is a dict of the call's keys whatever they read: an absent
aligned key is there with the producer's list, and under a lazy table annotation it fails the
call. An ordering-only (`_`) input is passed as `None` to every key. A step whose declared
input has no value when it is dispatched is not called: the run ends as an internal failure
(exit 3) naming the step, the parameter and the upstream id; no specified case reaches it.
Under `--partition` a selected key with no aligned producer key reads the same whole result:
the producer keeps every key, as what a fan-in above a target collects does, and its keys
outside the selection are cache hits or run under `--with-upstream`. Alignment is decided
before the run from the declared keys (a `partitions([...])` list, or the node a
`partitions_from` chain of partitioned nodes starts at), for the selected keys; a producer
whose keys are known only once a list ran is read whole unless the reader takes its keys
from the same list, and with no target the reader is skipped as a fan-in is (#1403).
Conformance:
[`test_partition_unaligned_keys.py`](../../python/tests/test_partition_unaligned_keys.py),
`a_selected_key_the_upstream_lacks_reads_it_whole`,
[`test_unaligned_partition_inputs.py`](../../python/tests/test_unaligned_partition_inputs.py),
[`test_stale_whole_upstream_reader.py`](../../python/tests/test_stale_whole_upstream_reader.py),
`a_key_that_reads_its_upstream_whole_is_decided_again_when_any_key_of_it_changes`,
`a_key_added_to_or_removed_from_the_upstream_decides_the_keys_that_read_it_whole`,
`a_key_with_no_aligned_upstream_key_reads_the_whole_result_at_every_pool_size`,
`a_step_with_an_input_nothing_supplies_is_an_internal_error_not_a_call`,
[`test_what_each_reader_of_a_whole_result_waits_for`](../../python/tests/test_phase_barriers.py),
[`test_key_readiness.py`](../../python/tests/test_key_readiness.py),
[`test_folded_key_readiness.py`](../../python/tests/test_folded_key_readiness.py) and
[`test_first_window_readiness.py`](../../python/tests/test_first_window_readiness.py).

A batched node is loaded that way, beside the input it reads key for key, when its calls do not
depend on which of its other keys run: a call per key (`batch=1`), one call for every key
(`batch="all"`), calls by name (`batches(...)`, not `strict`) or by label (`batches_by(...)`
without `max_size`). A call starts when the keys it holds are done in the input. A key whose
input failed is left out of its call: the call runs with the keys that remain, and no call runs
when none remains.

A node whose calls are cut by count (`batch=N` above 1, or `max_size` within each label) is
loaded beside its input too, when no node of its own planned phase is among its inputs. Its
calls are those of the keys that run, cut in key order, where a key whose input failed does not
run and so moves every later key up: exactly the calls a grouping made once every key of the
input was over gives. The coordinator cuts them as the run goes: a call exists, and starts, once
every key up to its last one is known to run or not (its input's key done, failed or skipped),
and the last call once every key is. A call's id is set aside when the node is prepared, one
for each call its keys make if all run, so an id can be left unused. A node whose groups are
`strict`, and a node cut by count that reads a node of its own planned phase or a node loaded
in windows, is grouped as before: `strict` once every key of its input is over, the other from
every key decided to run when its phase is loaded.

A node loaded in windows ([performance](performance.md), "Cold runs over many keys") has only
some of its steps held until its last window loads. Indexed aligned readers admit keys from
the first window once each own input is held or settled. Other readers require coverage of
their complete requested domain, and whole-load call constraints still apply. A recorded
input is read from the record; a held input is ordered by the coordinator. A reader's own
large dispatch puts every key waiting for a held input in its first window, since nothing
loaded after releasing that input could wait on it.

A step's run hash, cache verdict, keys and calls do not depend on which phase it is in, nor on
what else was running when it was prepared.

**Preparation.** While a node is prepared (cache lookups, a `batches_by` or key resolver
subprocess, a fetch from the store), the steps already loaded go on: workers that finish are
read and given the next step that is ready. One node or group of nodes is prepared at a time.

**Recovery.** While a missing cached input is computed again (`artifact_missing`), a step that
reads the node being computed again, or that would compute it again itself, is not prepared
until it is back; any other step is prepared and started meanwhile. The steps handed to the
coordinator together with the step that found its input missing wait with it.

### Native batch table splitting

Native pandas, Arrow and Polars results with string/integer dimensions use slices of
contiguous key runs without copying value buffers. Interleaved Arrow/Polars results group
by dimension columns before slicing, preserving row order within each key. Their native
artifact writer is the same for either layout. Explicit Arrow/Polars `sort_by` and unsupported
Arrow/Polars dimension types retain the DuckDB path; pandas retains its existing groupby
fallback. DuckDB relations remain streamed through COPY.
Absent keys in the native-slice path share one empty table and one Parquet encoding per call. Other output
formats receive the native empty table. Profiling a native Arrow/Polars split records its
library, row/key counts and whether grouping copied value buffers, without changing its
writer. Conformance: `test_batch_slices.py`, `test_batch_key_order.py`.

### Batches and partial failure

A count-cut reader of settled per-key inputs registers its full selected domain before
cache pruning. Preparation may arrive in separate loads; a missing future member remains
pending until loaded or explicitly decided cached/blocked. Calls consume the known prefix of
keys that actually run, in domain order, so cached and failed keys cannot change an already
emitted call. The final partial call waits until every earlier member is decided. Producer
windows do not impose a whole-input preparation barrier for these readers. Explicit groups
and `batch="all"` coalesce complete potential call membership before preparation, then
intersect it with the keys left after pruning. Strict keys outside explicit groups are prepared first: cached/blocked keys are valid,
and a miss fails with usage before any reader call runs. Covered ready keys are held while
these decisions remain unknown, then released once without rescanning the domain. Label
grouping waits for its selected domain's cache decisions, labels only actual misses and
validates every label before any reader call. Unselected producer keys do not hold this
preparation. Registered static and dynamic domains remain active until their final fragment
is read, including while a label reader forms count-cut calls. Known failed keys propagate
through aligned inputs even before those inputs' skipped items have been collected; absence
of that intermediate row does not turn a partial failure into a whole-node failure.
Pool capacity bounds the number of open per-key fragments. Open key membership
is also bounded per node: two preparation windows, enlarged when necessary to keep twice
pool capacity in complete count calls. Ordinary and
count-cut fragments contain at most one execution window of keys; count-cut admission follows
the known domain prefix and may admit the next fragment before the previous one completes,
so a call spanning the boundary can obtain all its members. Fixed and label groups retain
complete potential membership. New definitions, cold domains and full refreshes use this
preparation for ordinary partitioned nodes too. A known ordinary asset's freshness proof
retains the early fresh/sparse path before expansion. A registered domain's proof count
covers the full selected membership, while cached counters and reports accumulate only the
keys in each disjoint fragment; pruning every key removes the step, never turns it into an
unpartitioned invocation. Ready fragments retain plan order. Full-domain registration and retained run hashes/output
references remain outside this preparation bound (#655). Failed/blocked folded keys notify readers without waiting for unrelated
keys, and settlement notifications are read before their coordinator items are released.
Conformance: [multi-key preparation](../../python/tests/test_multikey_preparation.py),
[explicit groups](../../python/tests/test_group_preparation.py),
[label preparation](../../python/tests/test_label_preparation.py) and
`count_cut_members_wait_across_loads_and_cached_keys_take_no_place` and
`a_ready_domain_is_prepared_in_bounded_fragments_without_losing_keys` and
`disjoint_fragments_account_only_their_keys_and_never_become_unpartitioned` and
`count_fragments_bound_open_keys_as_well_as_fragment_count`,
`test_a_slow_first_key_holds_every_call_cut_by_count`,
`test_calls_cut_by_count_are_what_they_would_be_after_a_failed_key` (static and runtime
memberships), `a_key_for_key_consumer_loses_only_the_failed_keys_and_a_fan_in_is_whole`, and
`unrecorded_shared_paths_preserve_keys_and_whole_input_barriers`.

Batch selection groups stale keys without changing their individual result identities.
Explicit selection narrows keys before grouping. A JSON array passed to `--partition` names
exact key combinations, not the cross-product of their dimension values. Prediction, execution,
refresh, and queue persistence preserve those combinations. Upstream nodes with fewer named
dimensions receive their projection; unrelated dimensions remain unrestricted. Reports include
`exact_keys` so a dimension summary cannot be mistaken for the selected combinations. Controls:
[`test_partition_selection.py`](../../python/tests/test_partition_selection.py),
`queue::tests::queued_exact_keys_do_not_widen_after_reload`, and the key-explorer browser tests.
 Group order and explicit `batches(...)`
boundaries must not depend on how a worker pool happens to divide streams. Packing chunks
into the same stream must not introduce dependencies between unrelated nodes or between
chunks of the same node: a call can span those chunks and waits for all its keys to be ready.
Declared input dependencies still govern readiness (#1100).

A table result (DuckDB, Arrow or polars) is grouped by partition key only and split into one
artifact per key. Value columns are not sorted by default, consistently with individual
partition execution. Row order within a key is not canonicalized: changing it can change
artifact bytes and invalidate content-based downstream cache decisions. An explicit
`sort_by=["column", ...]` orders each key by those columns; a total order is the producer's
responsibility. The split leaves the worker's DuckDB settings as it found them. Values that
compare equal but differ in representation are not normalized; that is the step's job.

A step whose function is called once per unit (no `batch`) stores what it returned in the order
it returned it: barca applies no canonical row order to a table (#1272). With
`sort_by=["column", ...]` (#1294) a returned pandas, Polars or Arrow table or DuckDB relation
is sorted by those columns, ascending with nulls last, before its artifact and file sinks are
written (a dataset sink is not written in that order); a DuckDB relation and a Polars LazyFrame are sorted by their engine when the artifact
is written. A value that is not a table is not reordered. A total order is the producer's
responsibility here too: rows equal in every named column have no promised order. Conformance:
[`test_sort_by_unbatched.py`](../../python/tests/test_sort_by_unbatched.py).
Conformance: [`test_batch_key_order.py`](../../python/tests/test_batch_key_order.py) and
[`test_batched_partitions.py`](../../python/tests/test_batched_partitions.py).

The durable unit remains a key's result, not the entire batch. Failures are reported through
existing exit codes and per-key history. `Failed(reason)` expresses a key-level failure;
it does not turn an invalid/missing batch result into a success.

### Completion, cancellation and restart

Artifacts are finalized before metadata refers to completed results. Checkpoint and terminal
writes preserve successful work across interruption according to [cache
decisions](cache-decisions.md)
and [upload receipts](../interfaces/artifact-upload-receipts.md). Completion recording is at
least once;
replay must not duplicate the same run/key result. A failed outcome from an earlier requeued
attempt does not suppress a later success under the same run hash; each distinct outcome is
retained, and replay of that success does not append another row (#929). Conformance:
`test_requeued_failed_key_records_success_under_the_same_hash` in
[server queue tests](../../python/tests/test_serve_queue.py) and
`terminal_retry_records_success_after_failure_and_remains_idempotent` in
[terminal persistence tests](../../crates/barca-run/src/persist/persist_tests.rs). This is not an exactly-once promise for
user side effects or external sinks.

Workers retain private process groups from spawn to shutdown. Cancellation, drain timeout,
forced stop and normal pool teardown resume each group (including stopped `parallel()`
callers), send TERM, allow one shared 200 ms grace window, then KILL remaining group members.
Leader exit does not end descendant ownership. Retirement and replacement cleanup is awaited
before pool shutdown completes. Local terminal SIGINT and coordinator SIGTERM still cancel
with exit 130; workers do not receive terminal SIGINT directly. Deliberately daemonized,
re-sessioned or re-grouped children are outside this boundary and require launcher cleanup.
A coordinator that ends without that teardown (SIGKILL, the OOM killer, a crash) still ends
its workers, through its guard: one child process per coordinator process (the same binary,
started as `barca __worker-guard`, in a process group of its own) whose stdin is a pipe whose
write end only the coordinator holds. The coordinator writes `+<pgid>` for each worker after
it has spawned it and `-<pgid>` before any call that can reap that group's leader. At
end-of-file the guard applies the same resume, TERM, 200 ms, KILL sequence to every group it
was told and not told to forget, drops a group as soon as it is empty, and exits; it signals
nothing before end-of-file, ignores INT, HUP, TERM and QUIT, holds no descriptor of the
coordinator's but the pipe, and takes no group id of 1 or below or its own. The coordinator
starts the guard 500 ms after it starts its first worker (a later worker starts it at once
when there is none), and at its own exit, after pool teardown, closes the pipe and waits for
the guard: a coordinator that exits by itself leaves no guard, running or zombie, and none
is started by a command that ends within the 500 ms. A worker's stdin is `/dev/null`. Not
covered: a coordinator killed within 500 ms of starting its first worker; a coordinator
whose guard was killed, until it starts its next worker; and the descendants of a leader the
coordinator has already reaped, for the rest of the coordinator's own 200 ms grace.
End-of-file comes when the kernel has closed the dead coordinator's descriptors, which waits
for a coordinator thread inside an uninterruptible system call (seen: `fsync` of the
metadata database, up to 3.6 s). This
orders nothing: a later run of the same node is not held until the group is confirmed empty.
Conformance:
[worker lifeline](../../python/tests/test_worker_lifeline.py) kills real `barca run` and
`barca serve` processes mid-step, with a step child, a TERM-ignoring child, a stopped
`parallel()` caller and a re-sessioned child (which survives), checks that a coordinator
that exits has reaped its guard and left no zombie, and drives the guard binary alone;
[guard protocol](../../crates/barca-proc/src/worker_guard/tests.rs) covers told, forgotten
and end-of-file, the start delay and a guard that died or takes no line.
Conformance: [worker descendants](../../python/tests/test_worker_descendants.py)
(`test_shutdown_leaves_no_worker_descendants`) exercises real PIDs, TERM-ignoring children,
stopped parallel callers, unrelated processes and a subsequent server run; the existing
[Ctrl-C tests](../../python/tests/test_ctrl_c_worker.py) cover startup and idle workers.

An explicit cancellation stops that run's work and reaps its owned helpers. A step that
finished before the cancellation stays recorded even when its upload to a store was abandoned;
the upload is kept pending ([upload receipts](../interfaces/artifact-upload-receipts.md), #1002). A server records
why it cancelled a run (`runs.cancellation`): a request or its own stop, the token of the
request, and whether the run had started; one cancelled while it waited in the queue executed
nothing and names the runs it waited behind, among them one doing the same work. A server does
not deduplicate identical requests: each is a run, and the later one waits in the queue or
shares the earlier one's in-flight asset steps. A server drain
stops admission and waits; its configured deadline/requeue rules determine interrupted work.
At the deadline no step starts (the next step of a run, another run's step waiting for the
shared capacity or memory, a `parallel()` branch), and the steps already running get a bounded
grace to finish: the first half of the stop budget's part for runs, so the supervisor's grace
period is unchanged. A step that finishes in the grace is recorded and reused by the requeued
run; one that does not is cancelled with its run (#951,
`test_a_step_finishing_in_the_drain_grace_is_kept_and_nothing_new_starts` and
`test_a_step_longer_than_the_drain_grace_is_stopped_and_runs_again` in
[the run queue](../../python/tests/test_serve_queue.py)).
A terminal SIGINT reaches the server but not its workers: server-owned workers remain outside
the terminal process group so the first Ctrl-C drains, and the second cancels through the
server. Local `get`/`run` workers retain their terminal interruption behavior (#926).
Conformance: `test_a_stop_signal_drains_the_runs_in_flight_and_exits_0`,
`test_the_drain_timeout_requeues_the_runs_left_and_exits_0`, and
`test_a_second_signal_stops_the_drain_at_once` in
[server robustness](../../python/tests/test_serve_robustness.py), plus
[local Ctrl-C](../../python/tests/test_ctrl_c_worker.py).
Retry after a user exception may use the same worker. Crash, timeout, `sys.exit()` and failed
import retries use a replacement worker. Backoff is enforced, not merely declared.
These are physical step retries under the declared budget, not new invocation attempts.
The step report's maximum attempt count includes successful, failed and explicitly skipped
executions from this run; a synthetic failure before execution adds no physical attempts.
Conformance: `test_failed_attempts_are_reported_even_beside_a_successful_key` and
`python/tests/test_retries.py`.
The approved invocation-recovery intent and its open physical task-retry policy are separated
in [operations](operations.md#invocation-retry-and-snapshots).

`parallel()` has its own lifetime: a suspended parent can require a replacement worker.
Ordinary pool bounds must not be advertised as a bound on all nested parallel process counts.
Remote transfer uses a separate helper. Worker pools are currently run-owned.

### A command beside a server

Approved 2026-11-19 (#1056 track A, #1054) and implemented. One process owns a project
environment's metadata database while `barca serve` runs on it: the server. A `barca` command
started in that project does not open the database beside it; it finds the server and sends its
work there.

The server announces itself with a Unix socket beside the environment's metadata database
([layout](../interfaces/dot-barca-layout.md): `.barca/serve.sock`, or
`.barca/envs/<env>/serve.sock`), on which it serves the same HTTP API as on its TCP address
([OpenAPI](../interfaces/server-api.openapi.yaml), `x-project-socket`). Only the server that
holds the environment's `serve.lock` opens it: a second server on the same environment (a
read-only one beside a writer) serves on TCP only. A writing server that takes the environment
over when the holder exits ([operations](operations.md)) opens it then, replacing the one the
holder left. The socket is removed when the server exits.
Access is by file permission and needs no token ([authentication](server-authentication.md)).
A path too long for a Unix socket (107 bytes on Linux, 103 on macOS and the BSDs) leaves the
server without a socket: it says so in a warning at startup and serves on TCP only.

A command checks for the socket after entering the project root, for the environment it uses
(`--env`, `BARCA_ENV`, else barca.toml's `default_env`, else `default`). No socket file: nothing
else happens. The check is one `stat` when the environment is named on the command line or in
`BARCA_ENV`, and two otherwise (`.barca/envs`, then the socket); barca.toml is read for
`default_env` only in a project that has a named environment. A socket nothing listens on (a
killed server's) refuses the connection and is ignored without a word. A socket that accepts
but does not answer `GET /health` within 5 seconds is ignored with a warning on stderr. In
both cases the command runs on this machine as if there were no server.

With a live socket, and neither `--local` nor `--server` on the command line:

| Command | Where it runs |
| --- | --- |
| `status`, `history`, `stats`, `logs`, `queue`, `pause`, `resume`, `pin`, `unpin`, `cancel` | answered by, or sent to, the server over the socket, as with `--server` |
| `sql` | the server resolves the views and answers a query over barca's own tables; a query over results runs in the command's process, over the artifacts in this project |
| `get`, `run` | submitted to the server's run queue, as with `--server`: the server executes its deployed files, and the command follows the run and prints its result |
| `gc` | run by the server (`POST /gc`), between its own writes |
| `state restore`, `state reset` | refused (exit 3) while the server holds the environment, naming the server and what to do; this does not depend on the socket |
| `list`, `plan`, `doctor`, `docs`, `tokens`, `state backups`, `history --reconcile`, `serve` | on this machine, as without a server |

The command prints once on stderr that the project's server is used. A command that names no
file uses every file the server has deployed; a file the server has not deployed is a usage
error naming the deployed files. `--local` runs any of these on this machine as before the
socket existed (and then waits on the database lock like any second process); `--server URL`
names a server explicitly. The socket takes precedence over a configured server (`BARCA_SERVER`,
`[server] url`): the server in this project owns this project's database.

A `--read-only` server opens the socket as any other and answers on it exactly as on its TCP
address: the reads are answered, and every write (`get`, `run`, `gc`, `pause`, `resume`, `pin`,
`unpin`, `cancel`, `queue pause`) is refused with its read-only error (403, exit 2), whose
remediation names `--local`. The command does not fall back to this machine on its own.

There is no route for taking a metadata backup on request: no command takes one on demand, and
the server takes its own (RFC-0015).

#### The database lock

The cross-process lock on a metadata database is `<db>.lock`, held for each operation. A
process that waits 60 seconds for it fails with an infrastructure error that names the process
holding it at that moment (pid and command line, read from the kernel's lock table; Linux
only, and "could not be named" elsewhere) and points at the server. The table is read up to
five times, because one read can skip a lock that is held while others come and go, and a
process a matching line names is the holder only if it has the lock file open (the table
identifies a file by inode, which another filesystem repeats). A lock found free during the
look is taken, and the operation proceeds. A holder the table does not name (a process outside
this container, or on another machine that shares the directory) is reported as that, not as
"could not be named". Nothing is written to disk to make the holder known. `BARCA_TRACE_TIMING` prints, at the end of a run, how many of the
process's lock acquisitions had to wait, their total wait and the longest.

### Process storage overrides

`BARCA_REMOTE=off` selects local artifacts and local history, overriding configured remote
locations/options without rewriting historical rows. Recorded remote results are not fetched
or inspected while off. A matching recorded local result may be reused; otherwise it is
computed locally. Empty/unset values retain configuration and other values are usage errors.
The selected local environment is unchanged. This does not block network I/O in user code.
The removed `BARCA_STATE=off` spelling and shared-history pull are not current alternatives.

### Explicit task skips

Raise `barca.Skip(reason)` in a task body when it has no work to perform, for example when
another process holds its advisory lock:

```python
from barca import Skip, task

@task
def copy_data():
    if another_copy_is_running():
        raise Skip("another copy holds the lock")
    copy_rows()
```

The attempt is recorded as `skipped` with `skip_reason`, with no result, artifact, cache
entry, upload or ledger publication. It does not refresh the node. The existing history
table stores the attempt; that row is not a successful materialization. `Skip` is task-only:
raising it from an asset, sensor, import, or parallel branch is an ordinary exception.
Returning a `Skip` instance does not skip. A skip is never retried, even with `retries=`.

Scheduled skips neither increment nor reset the failure streak. Five skipped ticks do not
hold the schedule; the next tick may run normally. There is no `max_skips` setting.
`GET /schedule` reports `last_status: skipped` and `last_task_skip_reason` for the latest
fired task run. The task reason is omitted after a success, failure, or newer scheduler-only
decision. Its existing `skip_reason` describes scheduler decisions such as `in_flight`
and `paused`, separately from the task's reason.

A run is `skipped` only when it contains explicit skips and no successful executed work.
Cached inputs do not change that outcome. Successful work plus skips is `success`; any
failure makes the run `failed`. Explicit skipped steps carry `skip_reason`; downstream
steps blocked by them have reason `upstream_skipped` and do not copy that reason. Skipped
runs exit zero. History counts executed skips separately from `ok` and `not_reached`.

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

- **INV-TASK-01:** Distinct explicit task invocations execute separately; an asset cache hit
  does not turn a requested task into a cached action.

- **INV-POOL-01:** Ordinary partition execution reuses the configured worker pool across the
  run's phases. Processes are started on demand, not per partition.

- **INV-READY-01:** A step that reads an upstream key for key (or both unpartitioned) starts
  when that upstream (the same key, for steps partitioned alike) is done, never before,
  whichever was loaded first. A step that reads an upstream's whole result (the edges listed
  under "Phases and readiness") is prepared and starts after that upstream is over, every key
  of it, never before. Neither waits for a step it does not read.

- **INV-PROGRESS-01:** Completed work, failures, cache reuse and skipped dependents must be
  accounted for in the run; cached references do not create fictitious computations.

- **INV-BATCH-01:** Successful keys in a partially failed batch retain their results and may
  advance downstream work; one key's failure does not discard its successful peers.

- **INV-BATCH-02:** A later cache-aware request reuses matching successful keys and retries
  keys still needing work. Explicit refresh can intentionally recompute successes.

- **INV-BATCH-03:** A raised call fails all unfinished keys in that call. Worker death cannot
  silently count uncompleted keys as successful.

- **INV-OWNER-01:** While a server holds an environment and its socket answers, a `get`, `run`
  or `gc` started in that project without `--local` or `--server` is executed by the server; the
  command's process writes nothing to that environment's metadata database.

- **INV-OWNER-02:** A project with no server pays no more than two `stat` calls for the check,
  and a socket that does not answer never fails a command: it runs on this machine.

## Failures and recovery

A completed run retains each step's first worker-fatal error independently of its final
materialization. The run summary identifies whether that step recovered after worker
replacement and, if it ultimately failed, its later error. Independent failing steps remain
separate; skipped dependents remain not reached, not additional root causes. This diagnostic
is recorded at run completion, not guaranteed after an abruptly killed coordinator. Old runs
without the evidence do not infer it from a retry count. The wire owner is `RunExplanation`
in the [HTTP contract](../interfaces/server-api.openapi.yaml).

A failed key preserves successful peers and blocks applicable data dependents: the same key of a
dependent on exactly the same dimensions that reads it as a plain input, down the chain, and the
whole of a dependent that reads every key (a `collect()` fan-in, an unpartitioned node, other
dimensions). `barca status` reports a node with keys blocked this way `blocked`. A step that
fails whole stops a single-target run at its planned phase: steps of that phase and of the
phases before it still start, each when its own inputs are done, and the steps that were
already running finish, those of later phases started early included; no other step of a later
phase starts. Of whole or key failures in several phases the run reports the one in the
earliest phase (`failed_node`), whichever happened first. Cancellation
stops run-owned work and persists completed progress. Restart follows durable queue and
owner-diagnosis rules; it does not establish exactly-once external side effects. The completion
and lifecycle rules below define the precise existing behavior.

A run does not wait for what cannot arrive (#1342). When steps remain and none is ready,
leased, waiting for a retry or for another run's claim, and no worker is starting or suspended
and the run is not waiting for shared capacity, no event can make a step ready: the run ends
with an internal error (exit 3) that counts the steps. A run whose loop ends, with no failure,
cancellation or stop, while keys registered for preparation were never handed over ends the
same way, naming their nodes, instead of reporting success. Both are defects in barca when
they happen; the checks exist so that such a defect is an error and not a hang or a silent
partial run. Conformance: `a_wait_that_no_event_can_end_is_an_error`,
`a_wait_for_a_leased_step_is_not_an_error`.

## Acceptance and evidence

Exercise explicit tasks, cached assets, per-key partial batch failure, worker death/retry,
cancellation, durable queue acknowledgement and drain/restart. Assert actual executions
separately from cache hits and preserve completed peers.

Conformance (worker-fatal summaries, recovery and terminal retry):
[worker-fatal tests](../../python/tests/test_duckdb_invalidated.py). These raise DuckDB's
exception to exercise Barca's reporting path; they do not reproduce a native invalidation.

Conformance: [task CLI](../../python/tests/test_task_logs.py),
[scheduler](../../python/tests/test_serve_schedule.py),
[coordinator](../../crates/barca-engine/src/coordinator.rs),
[worker ownership](../../crates/barca-engine/src/io_loop.rs),
[progress](../../python/tests/test_progress_counts.py).

Conformance: [batched partitions](../../python/tests/test_batched_partitions.py),
[stable partition artifacts](../../python/tests/test_partition_artifact_stability.py),
including `test_a_call_that_raises_fails_every_key_and_a_retry_reruns_only_failed_keys`
and `test_worker_death_retries_every_unfinished_key_of_the_call`.
Grouping syntax and experimental status:
[RFC-0013](../../site/src/content/docs/rfcs/0013-batched-partitions.md).

Conformance: [incremental persistence](../../python/tests/test_incremental_persist.py),
[run queue/restart](../../python/tests/test_serve_queue.py),
[runtime limits](../../python/tests/test_serve_runtime_limits.py),
[worker failures](../../python/tests/test_worker_survives_exceptions.py),
[helper shutdown](../../crates/barca-proc/src/helper_proc.rs).

Conformance (cancellation records, #925): [token, reason and a queued cancellation](../../crates/barca-server/tests/auth.rs)
(`a_run_records_its_requesting_token_and_reason_and_who_cancelled_it`) and
[the same work already running](../../crates/barca-server/src/runs/tests.rs)
(`a_queued_cancellation_names_the_same_work_already_running`).

Conformance (a command beside a server): [project socket](../../python/tests/test_project_socket.py)
(the socket is created owner-only and removed; a killed server's is ignored and replaced; every
routed command reaches the server; `--local` does not; `gc` beside a recording run is run by the
server; restore and reset refuse; a token-mode server asks no token on it; a read-only server
refuses writes; named environments; a subdirectory; a socket that accepts and never answers),
[the socket file](../../crates/barca-server/src/project_socket.rs), [`POST /gc`](../../crates/barca-server/tests/openapi.rs)
and [the lock's holder and wait count](../../crates/barca-db/src/db/mod.rs). Not exercised: the
path-length warning end to end (unit-tested only), a second local user, and macOS.

Conformance (phases and readiness): [step spans](../../python/tests/test_phase_barriers.py)
(a chain of fan-ins beside an unrelated slow step, key for key readiness, the sources, fan-ins and
sensors that still end before their readers, failures, several targets, a recomputed input, a
server's shared capacity), [the planner](../../crates/barca-compile/src/planner/tests.rs).

Conformance: [process storage overrides](../../python/tests/test_process_storage_overrides.py).
Configuration details: [remote manual](../../crates/barca-cli/docs/remote.md).

## Open questions and gaps

Readiness (#1192, "Phases and readiness"). Readers outside indexed per-key preparation retain
whole-input strict-group validation. Label validation requires all selected cache decisions
before any call, because one invalid label fails the node. A call cut by count waits for every key before its own
in key order, so one slow early key holds the calls after it. One node or
group of nodes is prepared at a time, so a second slow preparation waits for the first. The
steps loaded together with a step whose cached input is missing wait while it is computed
again, also those that do not read it.

Runs of one `barca serve` share the asset steps they have in flight
([#654](https://github.com/barca-orc/barca/issues/654), [`claims.rs`](../../crates/barca-service/src/serve/claims.rs)):
a step is claimed under its display id (partition key included) and run hash when one of the
run's workers leases it, and another run that reaches the same step while the claim is held
waits instead of executing it, then reports it `cached` and records no row of its own. A run
reaches a step when the step is at the head of its ready queue: it looks for another run's
claim then, before the step is admitted by the run's capacity, its memory budget or the
server's shared capacity and before a worker is free for it, and the wait takes none of them
(the step leaves the queue, and the next one is the head). The
waiting run is given the result when the owner's row for the step is written to the metadata
database (by the owner's recorder, within about half a second of the worker's report, or by the
owner's last write as its run ends), not when the worker reports it; until then the claim stays
held, so a run that starts between the report and the row waits on it too. The hold is bounded:
when the owner's recorder has failed to write its rows for 5 s, counted from the start of the
first write that failed (the time a connection waits on SQLite's locks; a write that first waits
for the database's file lock, held by another barca process, takes up to 60 s to fail), that failed write
and each one after it end the owner's claims on reported steps that a run is waiting for, without
a result, and the server says so once for the run on stderr; a reported step nobody waits for
stays claimed for the row that may still be written. Two runs that each reported a step the other
waits for therefore end when no row can be written. A run
that was already going when the step finished and reaches it afterwards takes that result the
same way (the last 4096 finished steps are kept for this); a run that starts later looks it up
in the cache. Tasks,
sensors and `parallel()` branches are never shared; different run hashes and keys the runs do
not have in common are independent. A claim ends without a result when its step fails an
attempt, loses its worker, or its run ends before its worker reported the step, or when its run
ends without having recorded a step its worker reported (its last write failed); one waiting
run then claims and executes the step, and the others wait on its claim.

A cancelled run (a run timeout cancels it too) goes on with the steps another run is waiting
for at that moment, and with nothing else (INV-CANCEL-01): the workers that hold no such step
are stopped at once, no step starts (not the run's own next steps, not a `parallel()` branch),
and the run drops its own waits on other runs' steps, so two cancelled runs never keep each
other going. A kept step that finishes is recorded by the cancelled run and its waiters take
it; one that fails or loses its worker is released to one waiter, and the cancelled run
retries nothing. Ten times a second the run looks whether each kept step is still waited for,
and stops the ones that are not (their waiters were cancelled or ended). The run ends, as
cancelled, when no worker of it holds a step another run waits for; until then it is
`running`, holds its place among the server's concurrent runs and its step's capacity, and
says once on the server's stderr which steps go on. A cancellation therefore does not free the
run's place at once: it frees it when the kept step ends, at most that step's own timeout
later, and a second cancellation of the run changes nothing. Every wait here ends: the cancelled run
waits only for its own workers, each kept step is bounded by its own timeout and by the runs
waiting for it (a run timeout, a cancellation and a server's stop all end their wait), and a
server that stops cancels every run, so nobody is left waiting and each kept step is stopped
within a tenth of a second. A cancelled run records the steps its workers had reported, and its
waiters take those. The
claim on a step the cancelled run stopped ends when the worker that ran the step is gone (its
process group killed and the worker reaped), not before and not at the run's end: another
run's attempt never overlaps the cancelled one's, and another run that wants the stopped step
executes it while the cancelled run still keeps a different one. The claim on a step stopped
in `parallel()` ends when the cancelled run's pool does, since that worker is stopped only
then. Conformance: [shared steps](../../python/tests/test_serve_shared_steps.py)
(a waiting run is not told `cached` while the owner's row cannot be written; a step its
cancelled owner had finished is recorded and not computed again; a step another run waits for
survives its owner's cancellation and its owner's run timeout and is computed once, for one
waiter and for two; the cancelled owner stops it once its waiter is cancelled too and when the server stops, stops at
once the step nobody waits for, which a third run then executes while the other step is still
kept, and a kept step that fails or loses its worker is executed by the waiter),
[the loop](../../crates/barca-engine/src/io_loop/tests.rs) (`a_cancelled_run_*`,
`a_kept_step_that_fails_*`, `a_stopped_steps_claim_is_released_when_its_worker_is_gone_*`,
against a runtime that starts no process and says when a stopped worker is gone),
[claims](../../crates/barca-service/src/serve/claims.rs),
[the recorder](../../crates/barca-run/src/persist/persist_tests.rs) (the host is told of a row
once it is written, and not of a write that failed; it is told to release the run's steps once
the writes have failed for the bound, not before). The shared steps tests also run two runs
that wait on each other's reported steps while no row can be written, a run waiting behind a
long owner whose writes fail, an owner whose last write fails, and a run submitted between a
report and its row.

Known gaps against [the approved design](current-state-and-execution.md), for INV-CANCEL-01:
a cancelled run keeps a step only for the runs waiting for it when it is cancelled or while it
goes on. A run that has not reached the step then does not count, and computes the step
itself, so the step runs twice: a run still planning or computing something upstream of it (a
run submitted a moment before the cancellation; seen 20 times of 50 for one submitted up to
0.25 s before it). A run whose step waited in the line for the shared capacity was such a run
up to 0.64.1, when a step was looked up only as it was leased; it now waits for the owner
(above; [shared steps](../../python/tests/test_serve_shared_steps.py), a run that had no
capacity for the step). What is left of that: a run whose step was at the head of its queue
before the owner claimed it, and has waited for capacity since, looks again only when it is
woken (capacity released or the line moving, or an event of its own), and is not a waiter
until then; and a run whose shared step is behind a head step of its own that cannot start is
not a waiter until that step starts. Neither was reproduced. A step stopped in `parallel()` when its run is
cancelled is not kept, since its branches would have to start: the waiting run executes it
from the start, and when the cancelled run keeps another step, only once that one has ended
(its claim ends with the pool, above). A worker that was handed several steps in one batch and holds a waited one
also runs the steps before it in that batch. The computation still lives in the cancelled
run's worker pool: nothing can end that run sooner than the step, short of cancelling the runs
that wait for it or stopping the server, and until then it holds its place among the server's
concurrent runs. A kept step that loses its worker is run end to end
(`test_a_kept_step_that_loses_its_worker_is_executed_by_the_waiter`: the owner ends cancelled
and the waiter executes the step). The handoff waits for the owner's row
(above). Not exercised end to end: a step whose row the owner's last write records, not its
recorder (unit-tested in the claims), and a write that fails because the database stays locked
by another process for 5 s or more (the tests refuse the rows with an index). A run that
decided a step
before another run finished it, and leases it after that run's claim ended, takes that run's
result: a finished step is kept for as long as a run that was going when it finished is still
going (0.51.0; before, only the last 4,096 finished steps were, so a run that overlapped a
larger one executed some again). Past 262,144 kept steps the oldest are forgotten, and such a
run can still execute one of those again.
Independent CLI processes, and local runs against a server's ledger, share nothing.

A command beside a server: the lock itself is unchanged (#1056 A7, A8): `--local` beside a busy
server, and `history --reconcile`, `doctor` and `state backups`, still take turns on it from
outside. A command a step starts in the project (through `barca.get()`, say) is not sent to the
server: it runs in the step's process, since on the server it would wait for a run slot its own
caller holds.

Full bootstrap and validation still retain work proportional to partition count:
[#655](https://github.com/barca-orc/barca/issues/655). Bounded scheduling is an accepted target,
not a current whole-engine memory guarantee. Performance workload scope and budgets are
owned by [the performance contract](performance.md).

Worker-fatal diagnostics retain at most 64 affected steps per run and 8 KiB per error,
with a `[barca] diagnostic truncated` marker when error text is shortened. The list is
not exhaustive at its limit; ordinary step outcomes still report independent failures.

### Cached-only reads (#1085)

Implemented experimental in 0.47: a cached-only get is a read, never a run. It statically
loads source, selects exact node/key identities, and reads each latest successful row in the
chosen environment. Failed and in-progress rows do not supersede success. It executes no
sensor, asset, task or partition expression, records/enqueues no run and publishes nothing.
Disk precedes the store; local-only excludes every store call. Stale hits explicitly expose
freshness and source. Every selected key has an outcome; any missing key fails the call with
CacheMiss/exit 1. Missing objects differ from authorization, corruption and transport failures.
Literal or recorded keys supply discovery; explicit coordinates cover unknown dynamic keys.
Conformance: `python/tests/test_cached_only.py`; wire ownership: CLI contract and `/cached`
in OpenAPI. Deferred: exposed content digest, bounded remote binary access and other-machine
results absent from this environment's metadata. Cached value reads reject executable pickle
reconstruction with typed infra reason `cached_value_unsupported`; verified artifact path
access remains available, without importing project source or invoking pickle reducers.
