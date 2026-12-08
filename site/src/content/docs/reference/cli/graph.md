---
title: "barca graph"
description: "Plan or run a local experimental JSON graph document."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/graph.md
---

<!-- Generated from crates/barca-cli/docs/graph.md (barca docs graph). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

`barca graph` is an experimental way to plan or execute a complete JSON graph on this
machine. Supply its targets and optional partition keys on the command line. The graph
document describes the definitions and dependencies.

```sh
barca graph pipeline.json summary --plan
barca graph - summary --partition region=emea < pipeline.json
barca graph pipeline.json summary publish
```

A UTF-8 file and stdin use the same parser and planner. Relative Python content references
resolve from the project root for both. Barca finds the project root from the working
directory and opens the graph file relative to the directory where you invoked the command.
Environment, artifacts and history use the local project's configuration. The command has
no server route, including when a server is configured. It starts no schedule loop. To run a
document on a server, submit it: see "Submitted graphs" in [Server Mode: a Shared Ledger and --server](/reference/server-mode/).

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

## Results and errors

`--plan` prints the same JSON layout as `barca plan`, for the requested targets and keys.
It starts no steps and writes no run record. Execution prints JSON with the run and its
step outcomes. Several targets share one execution of their common dependencies.

The current build runs Python functions. A planned step that names an unregistered runtime
produces a usage error identifying the step and the available runtimes. Diagnostics are
written to stderr. Invalid documents, unknown targets and invalid selections exit with
code 2.

See also: [CLI Contract](/reference/cli-contract/) for run failure and cancellation codes.

---

*The same text is in your terminal: `barca docs graph`.*
