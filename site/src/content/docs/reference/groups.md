---
title: "Groups"
description: "Organize pipeline nodes in the UI and CLI without changing execution or caching."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/groups.md
---

<!-- Generated from crates/barca-cli/docs/groups.md (barca docs groups). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

`group()` organizes assets, tasks and sensors in the UI and CLI. It never adds a
step, dependency, execution boundary or cache key. A group's output identifies
an existing node; it does not hide other dependencies crossing the group.

```python
from barca import asset, task, group

@asset
def rows():
    return [1, 2, 3]

@asset(inputs={"data": rows})
def model(data):
    return {"count": len(data)}

@task(inputs={"result": model})
def validate_model(result):
    assert result["count"] == 3

training_data = group("Training data", members=[rows], output=rows)
training = group(
    "Training",
    members=[training_data, model, validate_model],
    output=model,
    description="Preparation, fitting and checks",
)
experiment = group("Experiment", members=[training], output=training)
```

Declare groups at the top level of the file, after their referenced
functions/groups, using a literal name, list or tuple of members, output
reference, and optional literal description. Assign a group to a variable to
nest it in another group; a bare `group(...)` statement is registered too, under
its name, and can only be a root. Groups can nest to any depth. Each node or
group has at most one parent. Duplicate membership, unknown references, cycles
and outputs outside the group's descendants are errors. Nodes may remain ungrouped.
Members may reference imported nodes from discovered pipeline files, and a group file
named alone brings the files that define its imported members along
([Discovery](/reference/discovery/)); nested groups
are currently referenced by their variable in the same file. Computed membership,
loops, conditional declarations, strings as references and starred arguments are
not supported. Groups cannot be used as `inputs=` or execution targets.

```bash
barca list pipeline.py --groups          # hierarchy, with members and outputs
barca list pipeline.py --groups --json   # {groups: [{id, name, description, members, output}]}
barca list pipeline.py                   # unchanged flat executable-node listing
```

Group IDs are `group:<file>:<variable>` (`group:<file>:<name>` for a group that is not
assigned to a variable), separate from `<file>:<function>` node IDs. Two groups in a
file cannot share an ID.
The server exposes the same metadata at `GET /groups`. The UI collapses roots and
opens their contents on double click or Enter, retaining nesting across List/Graph.
Health aggregates all descendant nodes: any failed member makes its ancestors red,
even when the output is cached successfully. CLI group listings show organization;
use `barca status` to inspect execution health.

In serve mode, group metadata uses the same retained graph as node inspection.
Groups that reference excluded definitions are omitted and reported through
`/health.load_errors`; healthy executable nodes and other files remain available.
One-shot CLI commands continue to reject invalid group declarations.

A member that cannot be found is named as it is written: `unknown or ambiguous member
combos (from pipeline.combos)` for `from pipeline.combos import combos`. On a server this
is also what a group file says while the member's module is missing or does not parse, for
example partway through a checkout update. The file is loaded again when the module
appears or changes: by the next request that reads the graph, and with `--watch` when
the change is seen ([Discovery](/reference/discovery/)).

A member from a pipeline file the server was not started with is read from that file with
what it depends on, and is then a node of the server's graph: it is listed, and its
`Schedule(...)` or sensor runs. The other nodes of that file are not loaded until a restart.
A member whose file is outside the project root is not followed by a server: the group is
reported as not loaded, and the message says the file is outside the project root.

See also: [Assets, Sensors and Inputs](/reference/assets/), [Scheduling With Cron](/scheduling/).

---

*The same text is in your terminal: `barca docs groups`.*
