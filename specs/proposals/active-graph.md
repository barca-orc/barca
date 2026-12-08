# One active graph per server

Accepted design. In v0.61.0, posting a graph document stores its revision.
This proposal specifies activation and execution on the server.

## Registration

The server has one asset namespace. Its active graph combines its configured
project sources with one current contribution per submitted graph_id. A server
can start with zero project nodes. Once POST /dynamic succeeds, plain
barca.get("counts", server=url) resolves counts in the active graph. The client
can discard the receipt. Retrying a successful submission is idempotent.

A submission replaces its own complete contribution. Resolve input bindings,
partition sources, and group references against the combined definitions using
stable IDs. Validate ownership, missing references, cycles, node kinds, data
formats, and runtime capabilities before activation. Report conflicting owners
and offending references. Rejecting a candidate preserves the prior active
graph, including its schedules. Cross-source references may point in either
direction. A Python node waiting for its submitted input must retain its
declaration and binding so activation can resolve it.

Runtime implementations are supplied by the server. Submitted Python nodes
bind to explicitly exposed operations with host-controlled code fingerprints.
Admission also enforces runtime capabilities on sinks, environment reads,
serialization and other host effects. The empty-project case requires an
available implementation for each operation even when no assets are deployed.

## Where Python and JSON meet

Today both frontends produce the resolved IR in `barca-model`. The Python
loader calls [the Python linker](../../crates/barca-python/src/link.rs), which
resolves Python references and constructs `DagParts`. The
[graph document parser](../../crates/barca-model/src/graph_document.rs)
resolves node IDs against the nodes in its document and constructs the same
`DagParts`. Both call [`Dag::from_parts`](../../crates/barca-model/src/dag.rs),
which validates the resolved graph, including its edges and acyclicity.
Python compilation uses this internal IR directly. JSON is a submission format.

## Implementation plan

1. Collect declarations from the configured Python files and the retained
   documents. For an update, substitute the incoming document for the previous
   contribution with that graph ID. Preserve bindings whose targets can be
   supplied by another source. In particular, Python's partial-load path must
   preserve a consumer that refers to a submitted node until combined linking.
2. Give both frontends a common in-memory input to linking: declarations with
   stable IDs, named input bindings and partition/group references, plus source
   context for diagnostics. Keep Python import and alias interpretation in the
   Python frontend. Resolve the graph references against one combined namespace
   and build the existing resolved IR. A Python-only project takes the same
   path and preserves existing reference resolution and fingerprints.
3. Validate the entire candidate before activation. A missing reference,
   duplicate definition or cycle rejects the whole update. Return a diagnostic
   naming the affected definitions. Preserve the active graph and schedules
   both in memory and after restart. Persist successful updates before returning
   success so ordinary get, run, plan, and scheduling see the accepted graph.
4. Pass the resolved graph through the existing execution paths. Keep graph
   selection consistent for an admitted run and preserve per-node cache
   semantics. Users continue to address assets by their ordinary project names.

## Acceptance cases

1. Start with zero project assets and expose the Iris operations. Submit a
   two-node graph over 150 Iris rows. Restart the server. A plain server get
   of counts runs the two steps, records their run, and returns 50 each for
   setosa, versicolor and virginica. A repeat reuses eligible results.
2. Supply iris from Python, counts from JSON and summary from Python. One
   server get of summary traverses both boundaries. Verify the same values,
   actual step IDs, cache behavior and server history as for the equivalent
   all-Python DAG.
3. Queue a get, replace the counts definition, and restart before dispatch.
   The queued request uses the old revision and the next get uses the new one.
4. Submit a conflicting ID, create a cross-source cycle, or remove an input
   still used by another owner. Each fails atomically; subsequent gets use the
   previous definitions.
5. Exercise the scheduled sensor, derived partitions, per-key updates and
   complete fan-in from the submitted-graph conformance fixture in the
   combined graph. Verify that restart and resubmission do not duplicate ticks.

6. Run the same Python-only project through combined linking with zero submitted
   contributions. Compare node IDs, named bindings, edge kinds, fingerprints
   and plan to the existing Python path. For the mixed Iris case, verify both
   cross-source edges are present in the resolved IR before executing it.
