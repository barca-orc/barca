# Request inputs

Status: unapproved, unimplemented. [#1434](https://github.com/barca-orc/barca/issues/1434)
tracks it. Nothing here is a current contract: no command, flag, argument, route, body field,
`barca.toml` key or storage location it names exists on `main`, and no user should write code
against it. Agreed in discussion on 2026-12-28 and 2026-12-29: it runs on a server (and the
same way on one machine), as a verb of its own beside `get`, here `evaluate`; results from a
given value are scratch; a request may ask for the front of the queue; and what it is not
for. Every name, default and limit is a draft to decide, and the open questions are at the
end. The owners it would change are [execution](../behavior/execution.md),
[cache decisions](../behavior/cache-decisions.md), the
[server API](../interfaces/server-api.openapi.yaml), the
[`.barca/` layout](../interfaces/dot-barca-layout.md) and the CLI contract.

## The problem

A rule a pipeline applies to its data (a validation, a scoring step, a normalisation) is often
needed again where a person is waiting, such as a backend handling a submitted form. Today the
rule is written twice, in the pipeline and in the backend, and the two copies drift.

When the assets between an input and a result are pure, the same nodes can answer the
question: put the caller's value in place of one asset, compute the assets that read it, and
return the result. The backend can already import a single function and call it, because the
decorators return the function unchanged. What it cannot do is run a chain of nodes with the
pipeline's own wiring, or read what the pipeline currently knows (a reference table, a
threshold computed last night).

## What it is, and is not

It is a way to ask the pipeline a question with the caller's own input, for calls made at the
pace of a person, that need the pipeline's data.

It is not a serving layer. Every call is a run on one machine with a worker started for it.
[DIRECTION.md](../../DIRECTION.md) rules out warm workers across runs and distributing a run,
and this proposal does not reopen either. A check that depends on nothing but the submitted
values is simpler and faster as an import of the function into the backend.

No code crosses the wire. As with a [submitted graph](../behavior/submitted-graphs.md), the
caller chooses arguments for functions the project already has.

## `evaluate`

`get` returns an asset. `evaluate` returns what assets would be for values the caller gives in
place of other assets: *given these upstream values, give me these assets*.

```python
barca.evaluate("validated", given={"raw_form": payload}, server=URL)     # the value

out = barca.evaluate(
    ["validated", "risk_score"],
    given={"raw_form": payload, "applicant": applicant},
    server=URL,
)
out["validated"]    # {"ok": False, "errors": ["email"]}
out["risk_score"]   # 0.9
```

```json
POST /evaluate
{"targets": ["validated", "risk_score"],
 "given": {"raw_form": {"email": "a@example"}, "applicant": {"age": 31}},
 "queue": "first", "timeout_seconds": 10}
```

```json
200
{"run_id": "1c259c1aa69b", "status": "success", "elapsed_seconds": 0.05,
 "values": {"validated": {"ok": false, "errors": ["email"]}, "risk_score": 0.9},
 "targets": {"validated": {"status": "success"}, "risk_score": {"status": "success"}}}
```

```bash
barca evaluate validated risk_score --given raw_form=@form.json --given applicant=@a.json --json
```

The three surfaces are those of `get`: targets are named the same way, `server=` (`--server`)
sends it to a server, and without one it is evaluated on this machine with the same rules and
a local scratch directory, so a backend's tests need no server.

### What it does

A given value is a pin ([`barca docs pins`](../../crates/barca-cli/docs/pins.md)) that lasts
one request:

- **The given node is not computed**, and a node only it reads is not planned.
- **What reads it is hashed against the supplied bytes.** The run hash of a given value is a
  hash of its bytes under a prefix of its own, as an uploaded pin's is. The same value given
  twice is a cache hit, and is served without a run slot as other cached reads are.
- **Several targets are one evaluation.** Their cones are planned together, so a node two
  targets read is computed once.
- **Every other input of the slice is read as the server has it**: the latest successful
  result, as `cached_only` reads, and never computed (see the open questions for a stale
  one).
- **The request changes nothing for anyone else.** No pin is recorded, no other run reads the
  given value, and a schedule's tick is unaffected.

### Inputs and outputs

- **A value is written plainly.** A JSON value for a node that writes json; a list of row
  objects for a table, which the server encodes as the node's parquet or csv. There is no
  `{"format", "value"}` wrapper: the server knows the node's format. Bytes in a binary format
  wait for a multipart body.
- **A given value replaces a node's whole output.** Where the pipeline's node is a table of
  every form and the backend has one form, the backend gives a table of one row and reads a
  table of one row back.
- **`values` is always keyed by target** over HTTP and in `--json`, one target or several. In
  Python the return follows the argument: a string returns the value, a list returns a dict,
  a list of one included.
- **A given value no target reads is a usage error** naming the node, as an `inputs=` key
  that is not a parameter is today. It is most often a misspelled name.
- **A step that fails**: Python raises `BarcaError` and returns no partial result, as
  `barca.get` does. The HTTP answer is still `200`, with `"status": "failed"`, the step's
  error, a status for each target under `targets`, and under `values` only the targets that
  succeeded. The CLI exits 1.

### Waiting

- **It waits by default.** The request is held until the result or `timeout_seconds`; at the
  timeout the evaluation is cancelled and the answer is `504`, because nobody is left to read
  it. Today no request to a server waits for a result: `POST /runs` always answers `202`.
- **`"wait": false`** answers `202 {"run_id"}` for a caller that polls `GET /runs/{run_id}`.
- **It is a run inside**: one id space, so `GET /runs/{run_id}`, the event stream, `DELETE`
  and `barca queue` work, with `"origin": "evaluation"`. History and the UI leave such runs
  out unless asked.
- **Its options are its own**: `targets`, `given`, `queue`, `timeout_seconds`, `wait`,
  `reason`. None of `get`'s cache options (`refresh`, `cached_only`, `with_upstream`, ...)
  exists here.

### What may be evaluated

| Rule | Reason |
| --- | --- |
| A given value is data in the format the node writes (`json`, `parquet`, `csv`); a node that writes pickle cannot be given | Unpickling bytes a client sent is running the client's code |
| Every node between the given nodes and the targets is an `@asset`: no sensor, task or sink, and none with `deterministic=False` | The slice must be a function of its inputs, with no effect outside the run |
| A node outside the slice is never computed; one with no result fails the request | An evaluation must not start pipeline work |
| A node can be given only if `barca.toml` lists it | Anyone holding a token could otherwise put any value into any node, as the submitted-graph rule already warns for operations |
| A partitioned node in the slice, a `collect()` and a batched node are refused | Not designed; a first version is unpartitioned assets |
| A body over a size limit is refused with 413 | As an uploaded pin's is (256 MiB there; far less here) |

A refusal is a 400 naming the node and the rule (exit 2), and nothing runs.

```toml
# barca.toml (draft spelling)
[server]
given = ["raw_form", "applicant"]
```

The list is read when the project loads: a listed name that is not an unpartitioned asset
with a data format is reported in `/health` under `load_errors`, as a submitted graph that
stops linking is, so the mistake shows at deploy and not on the first request.

## Scratch storage

A distinct value in every call would otherwise leave an artifact, a materialization row, a
ledger entry and a run in history for each, and a submitted form's contents would be uploaded
to the store and offered to other machines.

Results computed from a given value, and the given value itself, are scratch:

- kept on the server's own disk, in a directory of their own under `.barca/`, addressed by run
  hash, so a repeated value is still a cache hit;
- not in the ledger, not uploaded to the store and not in its backup;
- removed after a short lifetime and bounded in size, by the server, without `barca gc`.

To decide: the lifetime and bound, and what history and the UI show for such a run (the run
and its steps without the values, the values too, or nothing).

## A place at the front of the queue

A run a person asked for already starts ahead of scheduled runs, for a run slot and for the
shared capacity. Among requested runs the order is the order accepted, so a short call made
behind a large requested run waits for it. `--queue last` (`"queue": "last"`) already lets a
request give its place up; this adds the opposite:

```python
barca.evaluate("validated", given={"raw_form": payload}, server=URL, queue="first")
```

- **For a run slot**: a `first` run starts ahead of every waiting run. When every slot is
  taken it may use one extra slot, as a default request may beside a scheduled run today.
- **For the shared capacity**: its steps are ahead of every waiting step, requested or
  scheduled. Several `first` runs go in the order they asked.
- **Nothing running is stopped.** With `capacity = 1` a `first` step still waits for the step
  that is running. An order alone cannot change that, so a second setting lets `first` steps
  exceed the capacity by a fixed weight (default 0, which is today's bound).
- **Who may ask**: a server setting. If every caller may send `first`, it is the same queue
  again.
- It is not tied to `evaluate`: `get` and `run` may ask for it where the server allows.

```toml
# barca.toml (draft spelling)
[server]
queue_first = true        # accept "queue": "first"; refused with 403 otherwise
first_headroom = 1        # weight a first step may take above capacity
```

To decide: whether a `first` step goes ahead of a scheduled step that has waited
`scheduled_max_wait_seconds`. Going ahead suits short calls a person waits on; with
`capacity = 1` and no headroom, a steady stream of them then starves the schedules.

## Shapes considered

`evaluate` was chosen on 2026-12-29 over these. The mechanism (a pin for one request, scratch
storage, a place in the queue) is the same under each.

- **An option of `get`** (`barca.get("validated", given={...})`, `"given"` and `wait` on
  `POST /runs`). The least new surface. Not chosen: `get` would stop meaning one thing
  (the pipeline's `validated`, or the value it would have for an input the pipeline never
  saw, under the same name); nine of `get`'s options would each need a refusal; a replay of
  such a run would need the given values kept; and the answer would keep `get`'s two shapes
  (a top-level `final_output` for one target, `targets: {name: {final_output, status}}` for
  several).
- **Named evaluations declared in `barca.toml`** (`[server.evaluations.validate_form]` with
  `given` and `returns`; `POST /evaluations/validate_form` with only the values). It checks
  the slice at load and gives a backend a contract that survives a refactor of the pipeline.
  Not chosen first: it is a declaration to write before the first call, nothing is ad hoc,
  and it is a fourth place where part of the graph is described. It is `evaluate` with the
  arguments saved under a name, so it can be added on top without changing anything here.
- **A submitted graph with a literal node** (`POST /dynamic`). A submission is a durable
  definition: it changes the server's one graph, is kept across restarts, and cannot use the
  name of a project node, so it cannot stand in for one. A graph per request is the wrong
  lifetime.
- **In the backend's own process**, with no orchestrator. Not chosen: the slice could not read
  what the pipeline currently knows, and the backend would have to be Python and carry the
  pipeline's dependencies. A single function is still importable and callable as it is today.

"Call" already means one invocation of a function by a worker (a batched call), which is why
the verb is not `call`.

## Checked against today's pins

The semantics can be had, slowly and not safely for concurrent callers, with a pin from a
file followed by a `get` (0.63.0, on one machine without a server, four assets, two targets):

| Step | Wall time | Steps executed |
| --- | --- | --- |
| `barca pin raw_form --from-file a.json` | 38 ms | none |
| `barca get validated risk_score -o value --json` | 46 ms | 2 |
| pin `b.json`, then the same `get` | 38 ms, 54 ms | 2 |
| pin `a.json` again, then the same `get` | 38 ms, 10 ms | 0 (both cached) |

So the planner and the cache already do what a given value needs: readers are hashed against
the supplied bytes, and a repeated value is a cache hit. What a pin lacks is the scope (it
holds for every run until removed) and the storage (it is an artifact of the asset, kept).

## Measurements

barca 0.63.0 (`fast` profile), a local server over TCP on one machine, a project of two
unpartitioned assets, wall time of `barca get --server -o value` per call. `--refresh` of the
target stood in for a new given value: one step executes.

| Request | Wall time |
| --- | --- |
| Cached result | 12–14 ms |
| One step executes, idle server | 49–58 ms |
| One step whose function imports `pyarrow` | 95–148 ms |
| One step, while another run is 2 s into a 20 s step, default capacity | 51–57 ms |
| The same with `--capacity 1` | 18.1 s |

The queue is not the cost: beside a busy run the call takes what it takes on an idle server.
An import is paid on every call, because each run starts its own worker. The one slow case is
a full capacity, which is what the headroom setting is for.

Not measured: a large project, where each call pays the plan and cache decisions of its
target's cone (#951 reported 1.5–1.8 s from queued to run start at about 87,000 planned steps
on 0.42.1); a remote server; several callers at once; and 0.64.x.

## Open questions

1. **A stale input outside the slice.** The draft reads the latest successful result even
   when it is stale, as `cached_only` does, and the answer would say which inputs were stale.
   The stricter rule fails the request. A form should probably not be refused because a
   reference table is a minute behind its source.
2. **A failed step over HTTP**: `200` with `"status": "failed"` as drafted (the request was
   served, and a multi-target `get` reports a status per target), or an error status with the
   envelope (a caller that checks only the status code is not misled).
3. The names: `evaluate`, `given`, `"queue": "first"`, `[server] given`, `queue_first`,
   `first_headroom`. `inputs` was not used for the map because `inputs=` on the decorator maps
   a parameter to an upstream, not a node to a value.
4. Whether a `first` step overtakes a scheduled step past its wait bound.
5. Scratch lifetime and bound, and what history and the UI show.
6. Whether a token scope, not only a server setting, decides who may call `/evaluate` and
   send `first`.
7. Partitioned nodes: giving a value for one key, and a slice that fans in.
8. Whether named evaluations are wanted on top, and when.
