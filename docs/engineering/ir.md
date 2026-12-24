# The intermediate representation (#1056, D2 and D3)

Status: built, 2026-11-19; since C6 the graph container is `barca_model::dag` and the frontend
is the crate `barca-python` ([crate-split-2.md](crate-split-2.md)). Non-normative. **No external format exists.** Nothing reads or
writes the IR as a file, no command takes one, and the JSON in the round-trip test is serde's
derive of internal Rust types that change whenever the code does. This page says what the IR
is, so that a format could one day be designed from it.

## What it is

The IR is the graph barca plans and runs: nodes, the edges between them, and the groups over
them. A **frontend** reads a project in some language and produces it; the graph, the planner,
the scheduler and every crate above them read the IR and never the frontend. There is one
frontend, for Python.

```text
Python source ──parse, cone, definition──▶ ExtractedNode ──link──▶ Dag (IR) ──▶ plan, hashes, runs
                 the Python frontend (barca-python)                 barca_model::ir + barca_model::dag
```

| Type | Where | Holds |
|---|---|---|
| `DagNode` | `barca_model::ir` | one node: `id`, `decl`, `resolved_inputs`, `resolved_collected`, `fingerprint`, `invoke`, `location`, `lazy_inputs`, `findings` |
| `NodeDecl` | `barca_model::ir` | the declaration |
| `Fingerprint` | `barca_model::ir` | the definition hash and its components, opaque |
| `Invocation` | `barca_model::ir` | what the step does: a `runtime` name and an opaque `content` payload |
| `SourceLocation`, `LazyInput` | `barca_model::ir` | where a node is defined, for people; an input that is not loaded whole |
| `PythonFunction` | `barca_model::python_content` | the Python runtime's payload: the one module that knows its shape |
| `NodeFindings` | `barca_model::ir` | what the frontend's analysis noticed |
| `NodeGroup`, `EdgeKind` | `barca_model::ir` | groups; `direct`, `collect`, `partition_source` |
| `Dag` | `barca_model::dag` | the validated graph (petgraph) and its traversals |
| `DagParts`, `Edge` | `barca_model::dag` | the same graph as plain data: `nodes`, `edges`, `groups`, `cannot_run` |

`Dag::from_parts(DagParts)` is the one way a graph is made. It checks what holds in any
language: ids are unique, an edge joins two of the nodes, a sensor has no inputs, a task feeds
no asset or sensor, a partitioned node is read whole only through `collect()`, there is no
cycle. `Dag::to_parts()` is its inverse.

### Where the types live, and why

The node types are a module tree in `barca-model` (`crates/barca-model/src/ir/`), which also
re-exports the values a declaration is made of (`NodeKind`, `Freshness`, `PartitionSpec`,
`SinkDecl`, `BatchSpec`, ...) from `barca_model::model`. `barca-model` and not the lower rows
of `barca-compile`, because `barca-db`, `barca-engine` and `barca-model` itself (reports, the
ledger's post) read nodes and do not depend on `barca-compile`.

The graph container is `barca_model::dag` too (since C6; it was `barca_compile::dag`), so
`barca-model` links petgraph. It uses `barca_model::ir` and `barca_model::names` and nothing
else. With it there, the frontend (`barca-python`) and planning (`barca-compile`) are side by
side above `barca-model` and neither names the other. A `barca-ir` crate, if one is ever
wanted, is cut as `barca_model::ir`, the declaration values of `barca_model::model`,
`barca_model::dag_error`, `barca_model::names` and `barca_model::dag`.

## The four groups

Every field of what was `ExtractedNode`, `DagNode` and `Dag`, sorted.

### (a) Declaration: what a scheduler needs, in no language

`DagNode.id`, the edges, and `NodeDecl`:

| Field | Meaning |
|---|---|
| `id` | identity (the continuity key) |
| `decl.kind` | asset, sensor, task |
| `decl.explicit_name` | the name the declaration gives (`name=`), when it gives one |
| `decl.description`, `decl.tags` | for people |
| `decl.freshness`, `max_failures`, `schedule_timeout`, `schedule_batch` | the schedule and its options |
| `decl.partitions`, `inherited_partitions` | dimensions and their keys; which were taken from a partitioned upstream |
| `decl.batch` | how keys are grouped into calls |
| `decl.sinks`, `artifact_serializer` | where results also go, and how they are written |
| `decl.env` | declared environment variables (in the run hash) |
| `decl.timeout_seconds`, `retries`, `retry_backoff_seconds`, `weight` | execution limits |
| `decl.deterministic`, `cutoff` | caching declarations |
| `resolved_inputs`, `resolved_collected` | parameter to upstream node id; inputs are resolved before the graph exists |
| edges (`Direct`, `Collect`, `PartitionSource`) | in `Dag`; `DagParts.edges` as positions |
| `Dag.groups` | group membership, by node id |
| `Dag.cannot_run` | nodes that are in the graph and cannot run, each with the message a command that plans one stops with |

### (b) Fingerprint: opaque data the frontend supplies

`fingerprint.definition_hash` and `fingerprint.components` (name and digest pairs). barca
compares them for equality, folds the hash into run hashes, records the components with each
materialization and shows the names of those that changed. It never recomputes them and reads
no meaning into a name. For Python they are computed in `link::to_ir` from the canonical
definition text, the dependency cone and the kind (`definition`, `cone`, `hash`).

### (c) Invocation: content, which barca carries and does not read

`invoke` is a runtime name and a payload (#1205, stage 2): `Invocation { runtime, content }`,
where `content` is JSON that only that runtime's frontend and its worker read. The graph
compares it for equality, the planner copies it into each step (`StreamStep.invoke`) and the
engine hands it to the worker; none of them looks inside. It is in no hash: the fingerprint is
what identifies a definition.

For Python the runtime is `python` and the content is `{source_file, function_name,
param_types, return_type}`, the fields a worker's step frame names at its top level.
`barca_model::python_content` is the one module that knows this shape: `barca-python` writes
it (`PythonFunction::into_invocation`) and the engine's Python runtime spreads it into the
frame (`frame_fields`). It is in `barca-model` because both crates are above it; it belongs to
the Python runtime's crate when there is one.

What barca itself needs from a definition is structure, beside the invocation and typed:

| Field | Meaning |
|---|---|
| `location` | optional `SourceLocation { file, line, symbol }`: where the node is defined, for messages and `barca status`, and the name it has there (the function's), which `--batch` and status accept beside the id. In no hash |
| `lazy_inputs` | parameter to `LazyInput { reader, ranged }`: the inputs the step does not load whole. `ranged` means its reader reads a remote artifact by range, so the planner does not fetch it first; `reader` words the unused-input warning. Empty for a frontend that says nothing |

One generic place still reads Python content, through `python_content` and given `None` for
another runtime: the file and frame library the dataset-sinks helper is sent (`barca-run`,
`execution/republish.rs`). It goes when that helper is behind the runtime.

The rest is the Python runtime's own (stage 3). The step frame
(`barca-engine`, `runtime/python/frame.rs`) and a `parallel()` branch, which a worker names as
`<file>:<function>` (`runtime/python.rs`, `event_of`), are read only inside
`barca_engine::runtime::python`. The module a `batch=by(...)` expression is evaluated in is
read by the frontend: the engine's `batch::Labels` evaluator is handed the step's invocation
and `barca_python::batch_spec::evaluate_labels_of` takes the file from it.

## The runtime contract

`barca_engine::runtime` is what the engine's loop asks of whatever executes steps, derived
from what it asked of the Python worker pool and nothing more:

| Operation | Meaning |
|---|---|
| `start_workers(n)`, `starting()`, `poll()` | ask for `n` more workers, none waited for; how many have not joined; the ones that joined since the last call |
| `dispatch(worker, Batch)` | hand a worker units of work (`Work`): several steps, or the keys of one batched call (`Call`) |
| `suspend(worker)`, `resume(worker, children)` | a unit asked for children (`Event::Children`) and waits for them; then how each ended |
| `retire(worker)`, `lost(worker, running)`, `shutdown()` | a surplus worker goes; a worker that is gone is reaped and how it ended is said in words; the run is over |

A runtime reports through `Events`, each event with the worker it is about: `Completed`,
`Failed`, `Skipped`, `Blocked`, `Children`, `BatchDone`, `Gone`, `Log`, `Repeated`, and `Poll`
(a worker joined). A worker is a `WorkerId` the runtime chose; the loop keeps a lease table
per worker and knows nothing else of it. `Work` is an item's structure with its inputs
resolved to artifacts (`io_loop/work.rs`, `work_of`): the step id, the invocation (not read),
kind, inputs, direct arguments, timeout, serializer, sinks, run hash, and where a child
writes its result.

The loop holds a registry (`Runtimes`, by name) and sends each item to the runtime its
invocation names. Capacity, the memory budget, the shared capacity, retries, leases, groups
and the result journal are the loop's and count across runtimes; `pool_size` is the strength
of each. The loop looks at the head of the ready queue only, and a batch is of one runtime.

`barca_engine::runtime::python::PythonPool` is the first implementation: it starts
`python -m barca._worker --daemon`, owns the socket and its frames (`PROTOCOL_VERSION`),
freezes a worker in `parallel()` with SIGSTOP and thaws it with SIGCONT, and words a worker's
exit. A run registers it in `barca-run` (`execution/workers.rs`). The loop's tests
(`io_loop/fake_runtime.rs`) drive a second implementation with no process through
dependencies, a failure that is retried, a batched call and a request for children.

A plan with a step of a runtime the run has not registered is refused before anything
starts (`execution/prepare.rs`, `refuse_other_runtimes`): a usage error, exit 2, naming the
step and the runtimes there are. A child whose runtime is not registered cannot be known
then; the loop fails it and tells its caller.

### (d) By-products of analysing Python: not the graph

| Was | Now |
|---|---|
| `ExtractedNode.inputs` (references as written), `source_text`, `cone_hash`, `cone_parts`, `byte_offset`, `is_unsafe`, `parallel_calls` | stay on `barca_python::extracted::ExtractedNode`, the parser's own type; nothing after `link` reads them |
| `Dag.broken_imports` (a file, a `SyntaxProblem`, who imports it) | the frontend turns it into `Dag.cannot_run`, a message per node; the graph holds no syntax problem |
| `ExtractedNode.unused_inputs`, `env_reads` | `findings`: reported as plan warnings, in no hash; a frontend without such analysis leaves them empty |
| `Dag.files_read`, `Dag.files_seen` | still fields of `Dag`, marked as not the graph's and not in `DagParts`: see "What is left" |
| which definitions to leave out when some are broken (`isolate`), `partitions_from` of a partitioned asset, reference resolution | `barca_python::link` |

## What a second frontend would supply

A `DagParts`: for each node an id, a `NodeDecl`, its inputs as node ids, a `Fingerprint` it
computes however its language allows (the only requirement is that the hash changes when the
step's result could), an `Invocation` (its runtime's name and whatever payload that runtime
reads), optionally a location and its lazy inputs, and the edges. `Dag::from_parts` validates it; planning,
hashing, the dry run and status then work unchanged, which is what
`crates/barca-service/src/ir_roundtrip_tests.rs` shows for a graph that went through JSON.

What it could not supply today, because the field's meaning is Python:

- **No runtime but `python` is registered.** A graph that names another one plans (a test in
  `barca-compile` plans one with no frontend) and its run is refused as a usage error: the
  engine's loop would run it on a runtime of that name ("The runtime contract"), and a run
  registers only the Python worker pool.
- **`PartitionSpec::Dynamic { source_text }`, `BatchSpec::GroupsExpr { source_text }` and
  `BatchSpec::By { source_text }`** hold Python expressions that barca evaluates in a Python
  subprocess (while loading, or when the keys that run are known). They round-trip as text;
  another language would need its own evaluator or would have to supply keys and groups already
  evaluated (`Static`, `Groups`).
- **`PartitionSpec::DerivedFrom { source_ref }`** is a `NodeRef`, a reference as Python source
  writes it. The graph does not resolve it (the `PartitionSource` edge is the resolution), but
  the planner prints its name; another frontend would write `NodeRef::Canonical(<node id>)`.
- **`decl.schedule_batch`** is the text of a `--batch` value, parsed when a tick runs.

## What does not round-trip

One thing, by decision: `Dag.files_read`, with `Dag.files_seen` (the state of each of those
files just before the load read it; a path that had no file has none). They describe the load (which files to watch), not the graph, and `DagParts` leaves
them out. Everything planning, hashing and the dry run read is in
`DagParts` and comes back equal: the test compares the plan JSON at three pool sizes and
narrowed to a key, `barca status` for every node, and six dry runs.

## What else would have to be a contract before another language could run

The IR is the smaller half. A step in another language also needs:

- **The worker protocol** (`specs/interfaces/worker-protocol.md`): today the coordinator starts
  `python -m barca._worker` and speaks a protocol whose task messages carry a Python file and
  function name and frame types. A second runtime needs the protocol to name the runtime and
  carry its invocation.
- **Artifact formats** (`specs/interfaces/artifact-formats.md`): json and parquet are readable
  anywhere; pickle is Python's, and the default for values that are not JSON or tables.
- **The helpers Rust starts** (`python -m barca._transfer`, `_inspect`, `_value`, `_sql`, the
  key and batch evaluators): language-neutral in what they do, Python in how they are started.
- **The definition fingerprint's guarantee**: what "changes when the result could" means for a
  language without barca's cone analysis.

## What is left

- `Dag.files_read` (and `Dag.files_seen`) belongs in what `load` returns, beside the graph. `load::build_dag` returns a
  `Dag` to about thirty holders in `barca-service`, `barca-run`, `barca-cli` and `barca-server` (the server keeps
  an `Arc<Dag>` and reads `files_read` from it in `read_cache::source_paths`, `sources` and `watch`);
  changing that return type was out of scope while those files were being restructured.
- Done in C6: what were `Dag::build`, `Dag::isolate` and `Dag::isolate_with` (inherent methods
  defined in the frontend) are the functions `build`, `isolate` and `isolate_with` of
  `barca_python::link`; a graph is made from Python source by `barca_python::link::build(&nodes)`.
- `DagError` words some rules in Python's terms (`partitions_from(...)`, `collect(...)`).
