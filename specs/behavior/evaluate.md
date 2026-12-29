# Evaluations

## Scope and status

Specification version: 1. Status: implemented, experimental (#1434).
Scope: what `barca evaluate`, `barca.evaluate` and `POST /evaluate` compute and read, what they
refuse, where they record, and what a server keeps of one. The command's flags and JSON are
owned by the [CLI contract](../../crates/barca-cli/docs/contract.md); the route and its schemas
by the [HTTP contract](../interfaces/server-api.openapi.yaml); the scratch directory's place
under `.barca/` by the [layout](../interfaces/dot-barca-layout.md); the run queue, the place
`first` and the shared capacity by [resources](resources.md); how a held node is decided by
[cache decisions](cache-decisions.md). The manual is `barca docs evaluate`.

## Entities and state

An evaluation is a request with *targets* (assets to return) and *given* values (a value for
each of one or more other nodes). It is a run with a run id.

- The **slice** is every node that reads a given node, directly or through other nodes of the
  slice, within what the targets read. The walk up from the targets stops at a given node: its
  own inputs are not part of the request.
- A **boundary** node is an input of a slice node that is neither given nor in the slice. The
  run holds it at a hash of its recorded run hash and of which materialization is read (the
  recorded hash of its bytes, else its row), so a result written again under the same run
  hash is another input. That hash exists only in the scratch.
- A **given value** is JSON, or a parquet or csv file (on this machine only). Its run hash is
  the SHA-256 of `barca-given\0`, the format, `\0` and the bytes; JSON is hashed in its compact
  re-serialized form, in which the keys of every object are sorted, and that is the form the
  step reads. Rows converted to a table are hashed as their JSON under `<format>-rows`, so
  they are not the file whose text is that JSON. It never equals a computed run hash or an
  uploaded pin's.
- The **scratch** is `evaluate/` beside an environment's metadata database: generations
  `g<unix seconds>/`, each with a metadata database, an artifact directory and the given
  values of its own. An evaluation holds a shared lock on its generation.
- On a server, the **given values and the returned values live in the accepting process's
  memory**, attached to the queued run: the given values until the run has written them to
  the scratch (at the latest until it ends), the returned values as below ("On a server").

## Rules and transitions

**Deciding.** A given node and each boundary node are held for the one run, as a pinned asset
is held for every run ([cache decisions](cache-decisions.md)): the given node at the supplied
value, a boundary node at the result the project's runs read it at (its pinned
materialization, else its latest successful result), stale or not. Held nodes are not computed
and nothing above them is planned. The nodes of the slice are decided through the cache
against those held results and computed when they miss; several targets are one plan. The
answer does not say which boundary inputs were stale.

**Refusing.** A request is refused as a usage error, naming the node and the rule, before
anything runs, when:

- a slice node is not an asset, is partitioned, reads a `collect()`, is batched, has a sink,
  is `deterministic=False`, is `freshness=Manual`, or is pinned;
- a given node is not an unpartitioned asset, or writes pickle (declared, or by its latest
  recorded result), text or yaml; or the value's format is not the node's (JSON rows for a
  parquet or csv node are converted, not refused);
- a boundary node is partitioned, has no recorded result, or its recorded file is not on the
  local disk (nothing is fetched from a store, and a packed copy of a store object is not
  resolved);
- a given node is read by no target, a target reads no given node, a target is itself given,
  or a node is given twice (also twice under one name in the `given` object of a request
  body, where a JSON reader would keep the last);
- there is no target or no given value, a value is over 16 MiB, a `@path` value has an
  extension other than `.json`, `.parquet`, `.csv` or is not a regular file (the extension
  and the size are checked before the file is read);
- a JSON value holds an integer outside -2^63 to 2^64-1: it would be read as a float and
  reach the step rounded, where the pipeline's own JSON artifact keeps the integer.

`NODE=VALUE` is split at its first `=`; the value is a file only when it starts with `@`.

Targets resolve as `get` targets do, so a task, an unknown name and an ambiguous name are the
errors of `get`.

**Recording.** The run executes with the scratch as its state: its run row, its steps'
results and their artifacts are written there, and so are the given values. The scratch has no
ledger, no store and no backup, so nothing of an evaluation is uploaded or posted. The
project's metadata database and artifact directory are read and not written. On this machine
that is everything; `barca history` does not list an evaluation.

**No effect outside the scratch.** The run writes no sink: its sinks mode is off whatever the
project's is, so the sink of a held node (which a cache hit would otherwise publish again,
the scratch having no record that it was published) is left as the project's runs left it.
It reports to no telemetry integration, whatever the environment and `barca.toml` switch on:
no Slack post, no Datadog trace of the run or of a step, no notification state. On a server
too.

**The scratch's bound.** An evaluation uses the newest generation while it is at most an hour
old and not marked full, and starts a new one otherwise; a generation found over 1 GiB when an
evaluation opens the scratch is marked full. A generation is measured at most once in 30
seconds (measuring walks its files). Every other generation whose lock can be taken
exclusively (no evaluation holds it) is deleted then; a generation is deleted only by a
holder of its exclusive lock, and an evaluation uses one only after it has checked, with the
shared lock held, that the generation is still there (it chooses again otherwise). The
scratch is the environment's: evaluations on this machine and a server's in the same project
share it, so a value evaluated by one is a cache hit for the other. So a result computed from a given value
is a cache hit for at most an hour, a generation can exceed 1 GiB by what the evaluations under
way write, and the last generation stays until the next evaluation. `barca gc` and the size
check after a command do not walk the scratch: it is not in the budget, not reported and
never evicted.

**On a server.** `POST /evaluate` is a mutation: authentication, `--read-only` and draining
apply as to `POST /runs`, and are checked before the body is parsed. Each given node must be
listed in `[server] given` (403 otherwise, checked before the names are resolved): by the name
the setting has, or by another name of the same node (its full id for a listed short name);
no other spelling (case, whitespace, a `./` prefix, the empty name) is taken. The list is the
server's and does not apply to an evaluation in a process of the caller's own. The given
values of the evaluations that have not finished are at most 256 MiB together (429 past
that, with `Retry-After`); a finished evaluation holds none. An evaluation joins the run queue as a requested
run, takes a run slot and the shared capacity, and may ask for the place `first` under
`[server] queue_first`; `last` is refused. It shares no in-flight step with another run and
is in flight for no node of the pipeline. The request waits for the answer until
`timeout_seconds` (default 60, at most 86400), counted from acceptance; at the deadline the
evaluation is cancelled, recorded `failed`, and answered 504; one that ended just after its
deadline is recorded `failed` too, as its caller was told. A client that goes away while it
waits cancels it. With `wait: false` the answer is 202 and the result is the run's outcome
while the server keeps the run in memory.

**Who can read the values on a server.** The values a waited evaluation returns are in its
answer and nowhere else: the run's outcome in `GET /runs/{run_id}` and its `run_finished`
event hold no `values`. With `wait: false` they are in both, for as long as the server keeps
the finished run in memory (an hour, or less once the finished runs hold more than 64 MiB),
and every caller that may read the server can read them: there are no token scopes, and `GET
/runs?triggered_by=evaluation` lists the ids. The output lines of an evaluation's steps are
in the run's events and logs like any run's, so a step that prints its input shows the given
value to those callers.

**A failed step.** The answer is still the evaluation's document: `status` is `failed`,
`values` holds the targets that succeeded, and each target that failed or was skipped behind
the failure names the failed node and its error. Over HTTP that is 200. The command prints the
document and exits 1; `barca.evaluate` raises and returns no partial result.

**What a server keeps.** The run's row in the project's database: `command` `evaluate`,
`triggered_by` `evaluation`, the principal and reason, no scope, how it ended, and the outcome
without `values`. No materialization row. Its queue row carries no value and is deleted when
the run ends. Run lists, the activity and the totals leave evaluations out unless
`triggered_by=evaluation` is asked for. A replay is refused (409: no recorded scope).

## Invariants

- **INV-EVALUATE-PROJECT-01:** An evaluation writes no result, pin, materialization row or
  artifact into the project's own state: `get` returns afterwards what it returned before.

- **INV-EVALUATE-BOUNDARY-01:** An evaluation computes only nodes of its slice. A node outside
  it is read as recorded or the request is refused; it is never computed and never fetched.

- **INV-EVALUATE-VALUES-01:** A given value and a returned value are never written to the
  project's metadata database, the ledger, the artifact store or a backup. They exist in the
  scratch of the machine that evaluated and, on a server, in the accepting process's memory.

- **INV-EVALUATE-GIVEN-01:** A server gives a value only to a node listed in `[server] given`.

- **INV-EVALUATE-PICKLE-01:** No pickle supplied by a caller is loaded: a node that writes
  pickle cannot be given, and a `.pkl` value is refused by its extension.

- **INV-EVALUATE-SCRATCH-01:** A scratch generation is not deleted while an evaluation holds
  it, by another evaluation or by `barca gc`.

- **INV-EVALUATE-EFFECTS-01:** An evaluation writes no sink (file, dataset or remote) and
  sends nothing to a telemetry integration, whatever the project and the environment
  configure.

- **INV-EVALUATE-INPUT-01:** A result computed from a boundary input is a cache hit only
  while that input's recorded materialization is the one it was computed from.

## Failures and recovery

Three refusals depend on recorded state and are found when the run starts, after a server has
admitted it: a boundary node with no recorded result, a pinned slice node, and a value the
node cannot take. A waiting request gets 400; with `wait: false` the run ends `failed`.

A given or boundary file removed while the run reads it fails the evaluation with an error
naming the node; nothing is recomputed.

An evaluation is not resumable, because its values are in memory. A server that stops ends the
evaluations waiting in its queue `cancelled` (a waiting request gets 503) and lets a running
one finish within the stop grace or ends it `cancelled`; the next server starts none of them.
After a killed server, the next start records the evaluation that was running as `failed`
(`evaluation interrupted: the server stopped while it ran, ...`, an infrastructure error) and
starts nothing.

A failed step's error text is recorded with the run on a server, and may quote the data the
step failed on.

A scratch generation left by a killed process holds no lock and is deleted by the next
evaluation.

## Acceptance and evidence

[The command](../../python/tests/test_evaluate.py):
`test_a_sink_of_an_input_read_as_recorded_is_never_written`,
`test_an_evaluation_reports_to_no_telemetry_integration`,
`test_a_boundary_input_refreshed_in_place_is_read_anew`,
`test_an_inline_value_is_split_at_the_first_equals_sign_only`,
`test_a_file_store_is_read_from_and_never_written`,
`test_an_integer_json_cannot_keep_exactly_is_refused`,
`test_one_target_is_computed_from_the_given_value`,
`test_several_targets_are_one_evaluation_and_a_shared_node_is_computed_once`,
`test_a_boundary_input_is_read_as_recorded_even_when_it_is_stale`,
`test_a_boundary_input_that_never_ran_is_a_usage_error`,
`test_the_same_value_again_is_a_cache_hit`,
`test_the_projects_own_state_is_untouched`,
`test_what_cannot_be_evaluated_is_a_usage_error_naming_the_node`,
`test_a_given_value_must_be_json_or_a_data_file`,
`test_a_pinned_node_between_the_given_value_and_the_target_is_refused`,
`test_a_pinned_boundary_input_is_read_at_its_pin`,
`test_a_failing_step_exits_1_and_returns_the_targets_that_succeeded`,
`test_given_files_are_read_where_the_command_is_typed`,
`test_a_table_is_given_as_rows_or_as_a_file_in_the_nodes_format`.

[A real server](../../python/tests/test_evaluate_server.py):
`test_a_node_given_twice_or_an_integer_that_would_be_rounded_is_refused`,
`test_the_setting_lists_a_node_by_its_name_or_its_full_id_and_no_other_spelling`,
`test_the_values_of_a_waited_evaluation_are_in_its_answer_and_in_no_view_of_the_run`,
`test_the_given_values_held_for_unfinished_evaluations_are_bounded`,
`test_a_request_that_waits_is_answered_503_when_the_server_drains`,
`test_a_server_killed_while_an_evaluation_runs_records_it_failed`,
`test_on_a_server_the_command_names_its_own_flags`,
`test_an_evaluation_answers_with_the_targets_for_the_given_values`,
`test_a_failed_step_is_an_answer_with_status_failed`,
`test_what_cannot_be_evaluated_is_refused`,
`test_a_name_that_matches_several_nodes_is_a_conflict`,
`test_a_body_over_the_limit_of_the_route_is_refused_whole`,
`test_a_read_only_server_refuses_an_evaluation`,
`test_queue_first_is_taken_by_a_server_that_allows_it`,
`test_an_entry_of_the_setting_that_cannot_be_given_is_a_load_error`,
`test_without_wait_the_answer_is_the_run_and_its_result_is_read_from_it`,
`test_at_the_timeout_the_evaluation_is_cancelled_and_the_answer_is_504`,
`test_a_client_that_goes_away_cancels_its_evaluation`,
`test_an_evaluation_leaves_the_projects_records_as_they_were`,
`test_an_evaluation_and_a_run_of_the_same_step_do_not_share_it`,
`test_an_evaluation_that_waits_is_cancelled_when_the_server_drains`,
`test_the_command_evaluates_on_a_server_and_prints_as_it_does_here`,
`test_local_beside_a_running_server_evaluates_on_this_machine`,
`test_on_this_machine_the_command_has_a_timeout_and_no_queue`,
`test_a_server_without_the_route_is_refused_before_anything_is_sent`,
`test_the_python_function_evaluates_here`,
`test_the_python_function_evaluates_on_a_server`.

The slice, the scratch generations (their lock, how often one is measured), the given hash,
the hash a boundary node is held at and the integers refused:
[the service's tests](../../crates/barca-service/src/evaluate/tests.rs). The given values a
server holds and for how long, the answer kept for the waiting request, and an evaluation
that ends at its deadline: `evaluating_tests` in
[the run model](../../crates/barca-server/src/run_model.rs). The default run list without
evaluations and with the rows that recorded no trigger:
`the_default_list_leaves_out_evaluations_without_reading_them_and_keeps_legacy_rows` in
[the database's tests](../../crates/barca-db/src/db/runs/tests.rs). The scratch and
`barca gc`: `the_evaluation_scratch_is_not_measured_and_never_evicted` in
[the gc tests](../../crates/barca-store/src/gc/tests.rs). The route against the OpenAPI
document: [the router's tests](../../crates/barca-server/tests/openapi.rs). The manual's
example, on this machine, from Python and over HTTP: `test_evaluate_topic_example` in
[the manual's examples](../../python/tests/test_docs_examples.py). The command's JSON:
the `evaluate` and `evaluate_failed` snapshots of
[the CLI contract](../../python/tests/test_cli_contract.py).

Not covered by a test: a boundary result recorded only in a remote store (a `file://` store
is covered); the scratch's deletion under concurrent evaluations in several processes (the
service's tests cover one process); an evaluation that ends in the instant its deadline
passes, on a real server (the run model's test covers the decision).

## Open questions and gaps

Decided by the implementation, among the questions the proposal left open (the proposal and
the shapes considered are in the history of PR #1435):

- A stale input outside the slice is read anyway. The answer does not list which were stale,
  which the proposal drafted.
- A failed step over HTTP is 200 with `status: "failed"`.
- A step of a run queued `first` goes ahead of a scheduled step past its wait bound
  ([resources](resources.md)).
- The scratch: generations of an hour and 1 GiB. History keeps the run without its values and
  leaves it out of lists by default; the web UI has no page for evaluations.
- The names: `evaluate`, `given`, `[server] given`, `"queue": "first"`.

Differences from the proposal:

- A repeated value is a cache hit inside a run: it still joins the queue and takes a run slot.
  The proposal had it served without a slot, as cached reads are.
- A run started by an evaluation is told apart by `triggered_by: "evaluation"`, not by an
  `origin`.
- Additional refusals: a pinned or `Manual` slice node, a given node that writes text or yaml,
  a partitioned boundary node, a boundary result that is not on the local disk.
- The bound on the scratch is checked when an evaluation opens it, not continuously, and no
  timer deletes a generation: the last one stays until the next evaluation.

Still open:

- An integer outside 64 bits is refused, not kept: keeping it needs `serde_json`'s
  `arbitrary_precision`, which changes how every number of the workspace is held. A value a
  step *returns* with such an integer still comes back as a float in the answer.
- On a server, the values of a `wait: false` evaluation and every evaluation's step output
  are readable by any caller that may read the server ("Who can read the values on a server").

- Partitioned nodes: giving a value for one key, and a slice that fans in.
- Named evaluations declared in `barca.toml`, on top of this.
- A token scope for who may call `/evaluate` and ask for `first`; today a server setting
  decides, for every caller that may start a run.
- Multipart or binary values over HTTP (a table is rows of JSON there).
- Replay of an evaluation, which would need the given values kept.
- Expiry by time: a generation's age is checked only when an evaluation starts.
- A boundary input recorded only in a store, or packed there, is refused, not fetched.
- The command, the route and this behavior are experimental and may change in any release.
