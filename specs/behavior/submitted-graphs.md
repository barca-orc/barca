# Submitted graphs

## Scope and status

`barca graph SOURCE --submit[=URL]` submits the exact bytes of a file or stdin to
`POST /dynamic` and prints its receipt. This operation requires explicit submission.

Specification version: 2. Status: implemented, experimental.
Scope: what `POST /dynamic` does on a `barca serve`: which nodes a submitted graph adds, what
code it may call, which graph a run uses and what survives a restart. The document's grammar is
owned by [graph documents](../interfaces/graph-document.md); the routes by the
[HTTP contract](../interfaces/server-api.openapi.yaml).

## Entities and state

A server has one active graph: the nodes of its project files plus the nodes of one document per
submitted `graph_id`. A server may start with no project nodes at all.

An operation is a public top-level Python function (no leading `_`) or a DuckDB query.
List the deployed source files in `[server] operations` in `barca.toml`. A submitted node
names the operation. The server supplies the code.

A revision is the SHA-256 of the submitted bytes. `.barca/dynamic/<revision>` holds each accepted
document and `.barca/dynamic/active-<env>.json` says which revision of each `graph_id` is in force
in an environment.

## Rules and transitions

**Accepting.** A document is parsed, linked against the project and the other active documents,
and checked as a whole before anything changes. It is refused with 400, naming the node, when:

- an input, partition source or group member names nothing, or the combined graph has a cycle;
- a node id equals the id or the short name of a project node, or an id another document owns;
- it removes a node that something outside it reads;
- the project lists no operations;
- a node declares sinks or requests anything other than a listed Python function
  or a listed DuckDB query file. For `runtime: "duckdb"` the content must contain
  only `source_file` naming a deployed `.sql` operation. The deployed query text
  participates in cache identity. Inline queries are rejected.

An accepted document replaces its own `graph_id`'s previous revision, and is on disk before the
response: 201 when these bytes are new, 200 when they were submitted before. A document with an
empty `nodes` array removes that graph.

**Names.** Submitted ids are plain identifiers (`species`); project ids are `file.py:function`.
A submitted input names a submitted node, else a project node by id or unambiguous short name.
Project Python reads a submitted node with `asset_ref("species")`.

**Running.** Submitted nodes go through the same planning, caching, scheduling, history and
inspection as decorated ones: `barca.get(name, server=url)`, `POST /run`, schedules, sensors,
partitions, batching, fan-in, `/cached` and `/sql/query`.

**Fingerprints.** The server folds the operation's own source and the project code it depends on
into each submitted node's definition fingerprint, as for a decorated function. Editing an
operation makes its results stale without a new submission and without a client `code_digest`.

**Revisions and runs.** A run uses the revisions in force when it was accepted, including after a
restart that requeues it. It reads the project's files as they are when it starts, as any queued
run does.

**Authority.** The server's authentication and `--read-only` apply to submission as to every other
mutation. A submitter chooses which operations run and how they are wired, and static partition
keys reach a function as arguments, so an operation must be safe to call with any value. Without
`--auth token`, anyone who can reach the server can submit.

## Invariants

- **INV-SUBMIT-ATOMIC-01:** A refused submission changes neither the active graph nor its
  schedules, before or after a restart.

- **INV-SUBMIT-CODE-01:** A submission can make the server call only operations: no code in a
  document is evaluated, and no unlisted file, private function or imported name is called.

- **INV-SUBMIT-REVISION-01:** An accepted run keeps the submitted revisions it was accepted with.

- **INV-SUBMIT-PROJECT-01:** A submitted document that can no longer be linked never removes the
  project's own definitions.

## Failures and recovery

A later change to the project can invalidate an active document: an operation is renamed or
unlisted, or the project gains a node with a submitted id. That document is left out of the graph
and reported by `/health` in `load_errors` as `graph:<graph_id>`; the rest keeps working. It joins
again once it links, or is replaced by a new submission.

Submissions live in `.barca/`. The metadata backup in an artifact store does not carry them: a
server on a new disk starts without them until they are submitted again. While any are active,
garbage collection treats no result as known not to be `Manual`, so it keeps more.

## Acceptance and evidence

[Server tests](../../python/tests/test_submitted_graphs.py):
`test_a_submitted_graph_runs_survives_a_restart_and_is_reused`,
`test_editing_an_operation_recomputes_without_a_digest_from_the_client`,
`test_python_and_submitted_nodes_depend_on_each_other`,
`test_a_refused_submission_leaves_the_graph_in_force`,
`test_a_queued_run_keeps_the_graph_it_was_accepted_with`,
`test_only_listed_public_functions_can_be_called`,
`test_a_server_with_no_operations_runs_no_submitted_graph`,
`test_a_read_only_server_refuses_a_submission`,
`test_token_authentication_covers_submitted_graphs`,
`test_a_removed_operation_drops_its_graph_and_nothing_else`.

[Equivalence and schedules](../../python/tests/test_submitted_graph_deliveries.py):
`test_a_submitted_graph_behaves_as_the_same_decorated_python` runs a keyed, batched, collected
pipeline both ways and compares the calls made after each change (200 keys by default,
`BARCA_SCENARIO_KEYS` for more).
`test_a_scheduled_submitted_sensor_ticks_once_a_minute_across_restarts` runs on real minutes and
only with `BARCA_REAL_TICKS=1`.

## Open questions and gaps

- `partitions_from()` in project Python cannot name a submitted node.
- Commands that load files on their own machine (`list`, `plan`, `get` without a server) do not
  see submitted nodes, and fail on project Python that reads one.
- Overviews that group nodes by file list each ungrouped submitted node on its own; a document's
  `groups` array organizes them.
- A document is limited to the standard 2 MiB request.
- Graph documents and this behavior are experimental and may change in any release.
