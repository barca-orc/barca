---
title: "barca graph"
description: "Plan or run a JSON graph locally, or submit it to a server."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/graph.md
---

<!-- Generated from crates/barca-cli/docs/graph.md (barca docs graph). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

`barca graph` is an experimental way to plan or execute a complete JSON graph on this
machine, or submit a graph to a server with `--submit`. For local execution, supply its targets and optional partition keys on the command line. The graph
document describes the definitions and dependencies.

```sh
barca graph pipeline.json summary --plan
barca graph - summary --partition region=emea < pipeline.json
barca graph pipeline.json summary publish
```

A UTF-8 file and stdin use the same parser and planner. Relative Python content references
resolve from the project root for both. Barca finds the project root from the working
directory and opens the graph file relative to the directory where you invoked the command.
Environment, artifacts and history use the local project's configuration. Local execution starts no schedule loop.

## Submit a graph

```sh
barca graph flowers.json --submit
barca graph - --submit=https://barca.example.com < flowers.json
```

Submission sends the exact UTF-8 document to `POST /dynamic`. Bare `--submit` uses
the configured server. It replaces the document for its `graph_id` and prints
`graph_id`, `revision` and `nodes` as JSON. An empty node list removes the graph.
Supply no targets, `--partition` or `--plan`. Use `get` or `run` separately.
Only deployed operations can be referenced. See "Submitted graphs" in
[Server Mode: a Shared Ledger and --server](/reference/server-mode/) for the server configuration and `flowers.json`.

## A minimal document

Save this as `pipeline.json`:

```json
{
  "schema_version": 1,
  "graph_id": "demo",
  "nodes": [
    {
      "id": "result",
      "kind": "asset",
      "runtime": "python",
      "content": {
        "source_file": "fixture.py",
        "function_name": "result",
        "param_types": {},
        "return_type": null
      },
      "output_format": "json",
      "code_digest": "fixture-v1"
    }
  ]
}
```

Create `fixture.py` in the project root:

```python
def result():
    return 42
```

```sh
barca graph pipeline.json result --plan
barca graph pipeline.json result
```

Use a new `code_digest` when you change the Python function or result-affecting code it
uses. The producer is responsible for this digest.

Local Python documents can declare terminal publications alongside `nodes`.
For example, add `"sinks":[{"asset":"summary","destination":{"path":"out.json"}}]`
to the document for an asset named `summary`. Changing the destination leaves
the computation cache intact. Submitted documents cannot introduce sinks.

## Selecting a publication

Run `barca graph pipeline.json sink=report.parquet` to publish just that
destination. Use the exact declared path as the sole target. Barca resolves
the producer, computes any stale inputs and publishes from cache when possible.
Other destinations on the producer and its inputs stay untouched. The usual
publication settings still apply.

## Local DuckDB assets

With the DuckDB CLI on PATH, a local document can compute tables without starting a
Python worker. Each call runs in its own DuckDB process. Inputs become temporary
views named after the input parameters. For example, save this as `tables.json`
and run `barca graph tables.json doubled`.

```json
{
  "schema_version": 1,
  "graph_id": "tables",
  "nodes": [
    {"id":"numbers","kind":"asset","runtime":"duckdb","output_format":"parquet",
     "content":{"sql":"SELECT 21 AS n"}},
    {"id":"doubled","kind":"asset","runtime":"duckdb","output_format":"parquet",
     "inputs":{"numbers":{"node":"numbers","format":"parquet"}},
     "content":{"sql":"SELECT n * 2 AS answer FROM numbers"}}
  ]
}
```

Use one trusted query per asset. Each Parquet input becomes a temporary view.
Partitioned steps read their key with `getvariable('barca_area')` for a dimension
named `area`. Use `mode: "collect"` to read all selected input partitions together.
`sort_by` orders the output. File sinks support Parquet, including a separate
file per key. In an SQL-only graph the JSON result describes the Parquet artifacts,
including a reference per listed partition. Read these files with DuckDB.

For a partitioned asset, set `"batch":{"type":"size","size":16}` or
`"batch":{"type":"all"}` to run the selected keys in one DuckDB process per batch.
The query runs once per key with its own input views. The SQL expression
`getvariable('barca_batch_size')` returns the number of keys in this call.
Each result has its own cache entry. A query failure fails that batch.

A path ending in `/` writes a Parquet dataset. For example,
`"destination":{"path":"sales/","partition_by":["category"],"rows_per_file":5000}`
writes Hive directories for asset dimensions, then for category. Return at least one
data column besides these fields. Every full run of a static key set prunes
obsolete key directories. A narrowed run leaves other keys alone.
The writer refuses foreign directories and incompatible layouts. Remote artifact
storage and redirected publication can require Python helpers.

Local SQL runs with your account’s access to files and services. For submission,
list a trusted query file such as `approved.sql` in `[server] operations` and use
`"content":{"source_file":"approved.sql"}`. The server rejects inline SQL and
reads the query from its own deployment. Submitted nodes cannot declare sinks.

## Results and errors

`--plan` prints the same JSON layout as `barca plan`, for the requested targets and keys.
It starts no steps and writes no run record. Execution prints JSON with the run and its
step outcomes. Several targets share one execution of their common dependencies.

A planned step that names an unregistered runtime
produces a usage error identifying the step and the available runtimes. Diagnostics are
written to stderr. Invalid documents, unknown targets and invalid selections exit with
code 2.

See also: [CLI Contract](/reference/cli-contract/) for run failure and cancellation codes.

---

*The same text is in your terminal: `barca docs graph`.*
