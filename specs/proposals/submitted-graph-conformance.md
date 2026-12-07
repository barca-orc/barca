# Submitted graph conformance fixture

Status: unapproved. Draft acceptance specification for [#1304](https://github.com/barca-orc/barca/issues/1304).
The [example graph](../../python/tests/fixtures/graph_conformance/graph.json) uses the version 1
structure from the proposed graph document model. The [decorated Python project](../../python/tests/fixtures/graph_conformance/pipeline.py)
executes today. Graph submission, revision pinning, and the mixed-runtime graph run are future
conformance work under [#1205](https://github.com/barca-orc/barca/issues/1205).

## Fixture and bindings

The graph always has five definitions. Delivery count changes the domain at runtime.

| Node | Key domain | Runtime input and output |
| --- | --- | --- |
| `manifest` | Unpartitioned, scheduled once per second | Reads a mapping of delivery IDs to integer revisions. Returns the mapping with content-comparison semantics. |
| `decode` | Dimension `delivery` sourced from current `manifest` keys | Receives its delivery and that key's integer revision in the argument `manifest`. Emits a one-row Parquet artifact with `delivery` and `revision`. |
| `score` | Inherits `delivery` from `decode` | Binds the matching Parquet input as `decode`. DuckDB projects `delivery` and `revision * 10 AS score`. Each invocation gets only its member keys and matching inputs. Split its output on `delivery` into independently reusable Parquet artifacts. |
| `summary` | Unpartitioned | Collects exactly one current `score` artifact per delivery as `scores`. Produces a JSON map of delivery to score, so equality checks membership as well as values. |
| `publish` | Unpartitioned | Binds the current `summary` artifact and appends its decoded JSON to the effect log on each explicit request. Manual freshness keeps it out of scheduled targets. |

A domain source and an input binding are separate declarations. A `source` partition
selects membership and a `keyed` input reads one entry. A `direct` input to a
partitioned node reads the artifact for the matching key. A `direct` input from
unpartitioned `manifest` to a consumer outside that source relationship reads the
whole mapping and depends on its whole observation. `collect` binds a set of artifacts, one for every applicable
current upstream key. [Freshness](../behavior/freshness.md) defines comparison, explicit
advance, retention, first-poll behavior, and historical selection. The fixture exercises
content comparison.

### Multiple dimensions

The version 1 model can declare a Cartesian product of named static dimensions.

```json
{
  "delivery": {"type": "static", "values": ["A", "C"]},
  "model": {"type": "static", "values": ["baseline", "candidate"]}
}
```

For a future dynamic variant of `score`, inherit `delivery` and declare an independent literal
`model` dimension with `["baseline", "candidate"]`. With deliveries A and C, the
result identities are the four tuples `(A, baseline)`, `(A, candidate)`,
`(C, baseline)`, and `(C, candidate)`. The ordinary `decode` binding matches only
`delivery`. Both model results for A read A's decode artifact. A change to A's revision
invalidates those two score identities. A consumer under `model=candidate` can collect
over the unmatched delivery dimension, receiving A and C's candidate artifacts. An
unpartitioned collect receives all four identities. Batch output must identify enough
dimensions to assign each result to its full tuple. This variant illustrates the proposed
dimension and binding semantics. The current model limits inherited domains to a
single dimension. The dynamic variant is outside the executable test.

## Expected observations and results

Use an isolated cache with artifacts retained for the sequence. Let the starting
deliveries be A, B, and numbered deliveries starting with `d000000`, all at revision 1.
Use six deliveries in CI or 100,000 in the scale run. Start with a maximum of two keys
per score call.

| Request and source observation | Execution and reuse | Observable result |
| --- | --- | --- |
| Request `summary` with the starting observation | Poll `manifest`. Run decode and score for every current key, then summary once. | Every initial key appears exactly once with score 10. No publish effect. |
| Poll the same observation on the next due tick | Poll once. Reuse all asset results. | Same summary artifact. |
| Set A to 2, remove B, add C at 3. Request `summary`. | Poll once. Decode and score A and C. Reuse the other current chains and run summary once. | A scores 20, C scores 30, B is absent from the collect, and B's successful results remain in history. |
| Revert A to 1 and request `summary`. | Poll once. Reuse A's available historical results. Run summary with the selected current score results. | A scores 10, C scores 30, B is still absent. |
| Change only score batch size to 1 and request `score[delivery=A]`. | Poll as needed. The selected A chain stays eligible for reuse. | The selected result is A's original score artifact. |
| Set A to 4, C to 5, and `d000000` to 6. Request `score[delivery=A]`, then request unscoped `summary`. | The scoped request computes only A. The summary request computes C and `d000000` in separate score calls and reuses all other chains. | Summary includes all current keys, with A at 40, C at 50, and `d000000` at 60. It has no B entry. |
| Request `publish` twice with unchanged input. | Execute the task once per request and reuse the summary artifact both times. | Two log entries containing the final summary. |

Compare inputs, decisions and results by node and full key. Call order across independent
keys is unspecified. Per-key result identities survive regrouping. Two frontends may use
different physical artifact paths and hashes, so compare reuse relationships and decoded
values across frontends. Within a frontend, repeated reads of a reused result should identify
the same materialization. The [execution contract](../behavior/execution.md) owns batching
and explicit task invocation. The [artifact contract](../interfaces/artifact-formats.md)
owns supported formats.

## Model API for graph parity

The model entry point is `barca_model::graph_document::parse_json(&str)`. It
resolves the graph into a `Dag`. The execution adapter supplies runtime support
and run evidence. A conformance driver needs operations equivalent to the following. These are test adapter
operations, with no implication for the public API's wire shape.

| Operation | Inputs and observations |
| --- | --- |
| `observe(mapping)` | Stage the next input read by the sensor. A poll updates observed membership. |
| `request(target, delivery=None)` | Run an explicit request. Report the requested selection, resolved dependency edges and named bindings, and per-key execution or reuse with a stable result reference. |
| `tick(instant)` | Drive the next scheduled poll. Record the poll and asset decisions separately from explicit requests. |
| `set_batch_size(size)` | Replace only the score batch control. A graph driver submits a complete revision with the same graph and node IDs and reports the pinned revision on each run. |
| `calls()`, `summary(result)`, `history(node, delivery)`, `published()` | Observe invocations since the last read, decoded summary, retained successful records, and cumulative task effects. |

Record bindings with consumer node, consumer key or batch keys, input name, upstream node
and key or collected key set, and the decoded keyed value or selected artifact reference.
For batch calls, record invocation membership separately from the keyed result records.
A graph driver should run the same scenario twice in isolated projects, loading the
complete document from a file and from stdin with the same fixture directory as content
base. If a capability needed by this fixture is unavailable, report the node and field
responsible and which observations could be checked.

## Executable evidence and gaps

The [pytest driver](../../python/tests/test_graph_conformance.py) exercises the sequence
through real Python CLI runs. Its `PythonProject` adapter records actual function calls,
selected output references, retained successful materializations, decoded summaries,
and published values. It verifies one real server tick on unchanged input and uses local CLI
requests for the other steps.
The Python score runs DuckDB inside the Python worker. A separate DuckDB runtime, graph
transport parity, pinned revision reporting, and comparison of normalized plan and
runtime binding traces await the graph adapter. For a Python-only graph smoke
test, replace only score's runtime with `python` and use this score payload.

```json
{
  "source_file": "pipeline.py",
  "function_name": "score",
  "param_types": {"decode": "duckdb"},
  "return_type": "duckdb"
}
```

Use a producer code digest for this replacement and update it when result-affecting
Python source or helpers change. The example's `*-v1` digests are fixture revision labels.

Run the small case with `pytest python/tests/test_graph_conformance.py`. To run the scale
case, set `BARCA_GRAPH_DELIVERIES=100000` and pass `--timeout=0` to pytest. The scale case
creates 200,000 initial keyed results in a temporary project and is opt-in.
