# Structure and content: a graph barca runs without reading what it runs

Status: design, 2026-12-03 (#1205). Nothing here is built except stage 1, which is written and not
merged. Non-normative. No external graph format exists yet; the one sketched below is a
proposal, and when it becomes public surface it moves to `specs/`.

## The goal

Two reasons, from the maintainer:

1. Modularity. The simple core (load a graph, plan it, run it, record it) should be separable
   from what was added to optimize large volumes of runs.
2. Another application should be able to use barca's orchestration without writing Python.
   The example: an application keeps its DAG as rows in a Postgres table, hands it to barca,
   and barca runs and manages it.

The rule that follows: **barca reads structure and carries content.**

- Structure is how barca likes work to be shaped: nodes and their kind, the edges between
  them, partitions and their keys, how keys are grouped into calls, freshness and schedules,
  limits (weight, retries, timeout), caching declarations and a fingerprint.
- Content is what a step does: a Python function, a DuckDB query, later perhaps a Spark job on
  another machine. barca names the runtime that understands it, hands it over and reads
  nothing in it.

Everything that is not Python stays on the structure side: scheduling, cache decisions, run
hashes, the metadata database, status, schedules, garbage collection.

Decided so far:

- DuckDB is the first non-Python content, because it is the easiest to prototype with. SQL
  dialects, Polars plans and remote engines are later.
- The DuckDB runtime is linked into the binary for the prototype. A separate worker binary is
  a later question.
- Python stays the default runtime of the Python package. A build that needs no Python package
  is an addition, not a replacement.
- "Simple core" is an internal boundary, not a user-visible mode.
- Batched calls and `parallel()` groups stay in the scheduling kernel as what they are in
  structure: groups of items leased together.
- Crate names may change.

## Three contracts

### 1. The graph: a frontend to barca

Today `barca_model::dag::DagParts` is the graph as plain data, and
[ir.md](ir.md) records that it round-trips through JSON with identical plans. It becomes a
versioned format. Producers: the Python parser (`barca-python`), a JSON or YAML file a person
writes, or an application that reads its own tables and emits one.

What has to change before a producer that is not Python can fill it:

| Today | Becomes |
|---|---|
| `Invocation::Python(PythonFunction { source_file, function_name, line, param_types, return_type })`, the only variant, read through `invoke.python()` at about 19 call sites in eight crates | a runtime name and an opaque payload. Frame types are part of Python's payload |
| `PartitionSpec::Dynamic { source_text }`, `BatchSpec::GroupsExpr`, `BatchSpec::By`: Python expression text barca evaluates in a Python subprocess | "computed by the node's runtime" (the runtime contract gets a resolve operation), or supplied already evaluated (`Static`, `Groups`) |
| `PartitionSpec::DerivedFrom { source_ref: NodeRef }`: a reference as Python source writes it | a node id |
| `Fingerprint` always computed by the Python frontend from its cone analysis | supplied by the frontend, or, when it supplies none, a hash of the runtime name and the payload |
| `NodeFindings` (unused inputs, environment reads) | unchanged: optional, empty for a frontend that does no such analysis |
| `DagNode::function_name()` and `source_file()` | gone; a node has an id and, for people, an optional location its frontend supplies |

A sketch of one DuckDB node, to fix ideas and nothing more:

```json
{
  "id": "daily_revenue",
  "decl": { "kind": "asset", "partitions": { "day": { "derived_from": "days" } } },
  "inputs": { "orders": "orders" },
  "invoke": { "runtime": "duckdb", "content": { "sql": "select day, sum(amount) from orders group by 1" } }
}
```

### 2. The runtime: barca to whatever executes

A runtime is given a step's content, its input artifacts, its partition key and where to
write, and returns an artifact reference and measurements. Optionally it resolves computed
partition keys and batch labels, and describes an artifact for `barca status`.

- The Python worker pool is the first runtime: spawning `python -m barca._worker`, the step
  frame (`step_json.rs`), the wire tables, the `parallel()` freeze and dataset sinks all move
  behind it.
- DuckDB linked into the binary is the second: each input is a view over its upstream's
  Parquet file, named by the input's parameter; the query's result is written as Parquet.

The worker protocol (`specs/interfaces/worker-protocol.md`) is the Python runtime's own
transport. It is not the runtime contract, which is a Rust trait first.

### 3. Artifacts: one runtime to another

Parquet and JSON are readable by any runtime. Pickle is Python's. An edge from a node whose
artifact is pickle into a node of another runtime is an error when the graph is planned.

## Where Python is below the frontend today

Measured on origin/main at ebfc825d.

- **The scheduler's item.** `NodeSpec` and `ItemSpec` in `barca-engine/src/coordinator.rs`
  hold the function, file, frame types, sinks and a sensor's previous output. Stage 1 below
  makes the coordinator read a trait instead.
- **The plan.** `StreamStep` (`barca-compile/src/planner.rs`) has `function_name`,
  `source_file`, `param_types` and `return_type` as fields.
- **The engine.** `IoConfig.python`, the worker spawn in `io_loop/lifecycle.rs`, and
  `barca_python::batch_spec` in `batch.rs`.
- **Frontend calls in generic crates.** Production code in `barca-run` (`execution.rs`,
  `execution/blocked.rs`, `mismatch.rs`, `persist.rs`), `barca-store` (`gc/mod.rs`,
  `pauses.rs`, `pins.rs`) and `barca-service` names `barca_python`. `barca-compile`,
  `barca-decide` and `barca-analysis` already use it in tests only.
- **Helpers Rust starts as Python modules.** `_worker`, `_transfer`, `_inspect`, `_value`,
  `_sql`, `_sql_server`, `_sinks`, `_state`, `_doctor`, from twelve Rust files in
  `barca-engine`, `barca-run`, `barca-store`, `barca-service` and `barca-server`.

A build with no Python therefore starts with local artifacts only: no remote store (the
transfer helper is fsspec), no artifact inspection, no `barca sql`, no dataset sinks, no
metadata backup to a store. Each is language-neutral in what it does and Python in how it is
started; each gets a native implementation or stays a Python-package feature, one decision
per helper.

## The prototype

A graph file of three DuckDB query nodes, one of them partitioned, run by `barca` on a machine
with no Python. Done when:

- the second run executes nothing (all cache hits);
- editing one query reruns that node and what reads it, and nothing else;
- `barca status` reports the nodes, their keys and their last results;
- the same binary still passes the Python suite unchanged.

Scope: assets, static partitions and `partitions_from`. No sensors, tasks, sinks, batching,
`parallel()`, schedules or server mode. The entry point is experimental and behind a cargo
feature, so the default wheel links no DuckDB.

## Stages

The vertical slice comes first, because running a second runtime will correct the graph
format before crates are cut around it.

| # | Stage | Done when |
|---|---|---|
| 1 | The coordinator reads a trait (`Schedulable`: weight, retries, backoff) and nothing else of an item. Written: branch `refactor/sched-item-payload` | merged; a test schedules work that is no barca step |
| 2 | The invocation is opaque in the graph and the plan: `runtime` + `content`; `StreamStep` carries it | the planner and `barca-model` name no Python field |
| 3 | A runtime trait under the engine loop, the Python pool as its first implementation | the engine's scheduling tests run against a fake runtime with no process |
| 4 | The DuckDB runtime, a graph-file loader, an experimental entry point | the prototype's four conditions |
| 5 | The generic crates stop naming the frontend; each Python helper is behind an interface or declared a Python-package feature | `barca-run`, `barca-store` and `barca-engine` do not depend on `barca-python` |
| 6 | Crates cut on the new lines: a graph crate out of `barca-model`, a scheduling kernel out of `barca-engine`, one crate per runtime | the kernel depends on ids and nothing else of barca |
| 7 | The optimizations become policies with a default that does nothing, as `RunHost` is today: cost history and batch-pull sizing (`engine/cost.rs`), sizing and failed-batch splitting (`decide/sizing.rs`, `decide/recover.rs`), freshness proofs (`run/incremental.rs`) | a run with every policy off passes the core tests |

Stage 7 is independent of the rest and the least understood: `barca-run/src/execution.rs`
calls each of these directly, and how cleanly they lift out has not been traced.

## Decided on 2026-12-03

- **Two steps.** A frontend produces the graph; barca runs it with the runtime each node
  names.
- **A client sends a whole graph, in this format, to barca.** That is how the Postgres example
  works: the application builds the graph from its rows and hands it over. It is not a file
  the server finds in its project directory.
- **Prototype scope** as above.

### What sending a graph changes

`DIRECTION.md` listed "running code sent by a client on the server (experiments, overlays,
namespaces)" as a standing non-goal. A graph whose content is a DuckDB query is code sent by a
client, so the maintainer changed the non-goal (2026-12-03): a client sends a graph in this
format and nothing else. barca parses the Python of its own project and never Python a client
sent.

What the restriction has to be is part of the design, not a detail:

- A DuckDB query can read and write any file the server's user can, and reach the network,
  unless the connection forbids it. `python/barca/_sql_server.py` already runs client SQL with
  no file access and barca's own tables only; a runtime that accepts client graphs needs the
  same kind of fence, with the node's input artifacts as the only files it may read and its
  output as the only one it may write.
- A runtime says whether it may run content a client sent. Python does not. DuckDB does, under
  the fence above.
- Sending a graph needs a credential (the project tokens of 0.36) when the server has any.

The prototype is local (`barca` reads a graph file or stdin), so none of this blocks it; it
blocks the server route.

## Open

1. **Graph identity over time.** A Python project is files barca watches. A graph an
   application sends again has no such anchor: what makes two graphs "the same pipeline,
   edited" (node ids, presumably) needs stating before caching across sends can be promised,
   and so does what happens to the nodes a new graph no longer has.
2. **One graph or several per server.** `DIRECTION.md` also rules out more than one project
   root per server. Whether a sent graph replaces the server's graph, lives beside the Python
   project's, or is a named graph of its own is undecided.
3. **A sent graph that names the Python runtime.** A client's graph could name functions
   already in the server's project. Proposed and not decided: refuse it, so a sent graph uses
   only runtimes whose content is in the graph itself.
4. **`DIRECTION.md`.** The non-goal is amended and stages 1 to 3 are 0.56.0 there. Stage 4
   adds experimental surface and needs a line of its own under "Now, in order".

## Milestones

Opaque content is the 0.56.0 milestone (2026-12-04). The other two are proposed and have no
release.

| Milestone | Stages | Surface change |
|---|---|---|
| Opaque content (0.56.0) | 1 to 3 | none |
| DuckDB prototype | 4 | experimental, behind a cargo feature |
| Recomposition | 5 to 7 | none |

Since the inventory above was measured, the cleanup of 0.55.1 (#1239) did part of stage 5:
`barca-store` uses the frontend in tests only (gc is handed the reader of `Manual` nodes), and
the uses in `barca-engine` (`batch.rs`) and `barca-run` are being cut the same way. The Python
helpers Rust starts are untouched.
