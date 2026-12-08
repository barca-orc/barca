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

## Revision and run semantics

Keep the existing immutable document revision for retrieval. Atomically persist
the accepted composition before acknowledging activation. Concurrent submissions
for different owners must preserve both contributions. Restore the active
composition after a restart. Source reloads validate the same combined graph.

Resolve a get, run, plan, or schedule tick against one combined revision.
Record that selection when admitting a run. Queue recovery must resume the same
selection after restart. A later activation can add, remove or rewire nodes
without changing work already admitted. Execution, inspection, cache decisions,
refresh, per-key invalidation, batching, fan-in, retries, cancellation and run
history use the normal server paths. Revision selection alone does not invalidate
unrelated cached assets. Replace schedule registrations on activation so a
definition has one schedule owner and removed definitions stop receiving ticks.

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
