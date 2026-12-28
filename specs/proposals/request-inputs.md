# Request inputs

Status: unapproved, unimplemented. [#1434](https://github.com/barca-orc/barca/issues/1434)
tracks it. Nothing here is a current contract: no flag, argument, body field, `barca.toml` key
or storage location it names exists on `main`, and no user should write code against it. The
structure was agreed in discussion on 2026-12-28 (a request-scoped input on a server, scratch
storage, a front place in the queue, and what it is not for); every name, default and limit is
a draft to decide. The API shape is not agreed: ["API shape"](#api-shape-four-alternatives)
has four alternatives and a recommendation, for review. The examples before that section are
written in the first of them (`given` on `get`) only to have a spelling. The owners it would change are [execution](../behavior/execution.md),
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

## A given value

A request names nodes and a value for each:

```python
barca.get("validated", server=URL, given={"raw_form": payload})
```

```json
{"command": "get", "targets": ["validated"], "given": {"raw_form": {"format": "json", "value": {"email": "a@example.com"}}}}
```

The rule is a pin ([`barca docs pins`](../../crates/barca-cli/docs/pins.md)) that lasts one
request:

- **The given node is not computed**, and a node only it reads is not planned.
- **What reads it is hashed against the supplied bytes.** The run hash of a given value is a
  hash of its bytes under a prefix of its own, as an uploaded pin's is. The same value given
  twice is a cache hit, and is served without a run slot as other cached reads are.
- **Every other input of the slice is read as the server has it.** A node between the given
  nodes and the target that also reads a node outside the slice gets that node's current
  result.
- **The request changes nothing for anyone else.** No pin is recorded, no other run reads the
  given value, and a schedule's tick is unaffected.

Both the blocking call and the accepted run handle (`202` and `GET /runs/{run_id}`) work as
they do for any `POST /runs`.

### What a request with a given value may do

| Rule | Reason |
| --- | --- |
| A given value is `json`, `parquet` or `csv`, in the format the node writes; never pickle | Unpickling bytes a client sent is running the client's code |
| Every node between the given nodes and the target is an `@asset`: no sensor, task or sink, and none with `deterministic=False` | The slice must be a function of its inputs, with no effect outside the run |
| A node outside the slice that is stale or missing fails the request; it is not computed | A validation call must not start pipeline work |
| A node can be given only if the server's `barca.toml` lists it | Anyone holding a token could otherwise put any value into any node, as the submitted-graph rule already warns for operations |
| A partitioned node in the slice, a `collect()` and a batched node are refused | Not designed; a first version is unpartitioned assets |
| A body over a size limit is refused with 413 | As an uploaded pin's is (256 MiB there; far less here) |

A refusal is a 400 naming the node and the rule, and nothing runs.

```toml
# barca.toml (draft spelling)
[server]
given = ["raw_form"]
```

### Scratch storage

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
barca.get("validated", server=URL, given={"raw_form": payload}, queue="first")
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
- It is not tied to `given`: any request may ask for it where the server allows.

```toml
# barca.toml (draft spelling)
[server]
queue_first = true        # accept "queue": "first"; refused with 403 otherwise
first_headroom = 1        # weight a first step may take above capacity
```

To decide: whether a `first` step goes ahead of a scheduled step that has waited
`scheduled_max_wait_seconds`. Going ahead suits short calls a person waits on; with
`capacity = 1` and no headroom, a steady stream of them then starves the schedules.

## API shape: four alternatives

The mechanism above (a pin for one request, scratch storage, a place in the queue) is the same
under each. They differ in what the caller names and in which operation carries it. The
question each must answer cleanly: *given these upstream values, give me these assets*.

What exists today and bears on the choice:

- `POST /runs` always answers `202` with a run id; the caller follows `/runs/{run_id}/events`
  or polls. There is no request that waits for the result.
- The result of a run changes shape with the number of targets: one target has a top-level
  `final_output`, several have `targets: {name: {final_output, status}}` and no top-level one.
- `barca.get()` takes one target; the CLI and `POST /runs` take several.
- `POST /cached` is a precedent for a read with its own route and answer (`outcomes`,
  `final_output`), separate from `/runs`, because it is not a run.
- "Call" already means one invocation of a function by a worker (a batched call), so no
  alternative below uses it as a name.

### A. An option of `get`

```python
barca.get("validated", server=URL, given={"raw_form": payload})
```

```json
POST /runs?wait=10
{"command": "get", "targets": ["validated", "risk_score"], "values": true,
 "given": {"raw_form": {"email": "a@example"}}, "queue": "first"}
```

One new field and one new query parameter; everything a run has (events, cancel, `reason`,
the queue) comes with it.

Against it:

- **`get` stops meaning one thing.** `barca.get("validated")` is the pipeline's `validated`.
  With `given` it is the value `validated` would have for an input the pipeline never saw:
  a different object under the same name and verb, stored elsewhere, absent from the ledger.
- **Most of `get`'s options do not apply**: `refresh`, `refresh_all`, `cascade`, `cached_only`,
  `with_upstream`, `batch`, `include_manual`, `allow_paused`, `dry_run`. Each needs a refusal
  and a line in the contract.
- **A replay** (`POST /runs/{run_id}/replay`) of such a run needs the given values kept, which
  is what scratch storage exists to avoid.
- The answer keeps the one-target and several-target shapes.

### B. A verb of its own

A second operation beside `get`, here called `evaluate`: `get` returns the asset, `evaluate`
returns what the assets would be for the values given.

```python
barca.evaluate("validated", given={"raw_form": payload}, server=URL)            # the value
barca.evaluate(["validated", "risk_score"], given={"raw_form": payload})        # {name: value}
```

```json
POST /evaluate
{"targets": ["validated", "risk_score"],
 "given": {"raw_form": {"email": "a@example"}},
 "queue": "first", "timeout_seconds": 10}
```

```json
200
{"run_id": "1c259c1aa69b", "status": "success", "elapsed_seconds": 0.05,
 "values": {"validated": {"ok": false, "errors": ["email"]}, "risk_score": 0.9}}
```

```bash
barca evaluate validated risk_score --given raw_form=@form.json --json
```

- **It waits by default.** The request is held until the result or `timeout_seconds`; at the
  timeout the run is cancelled and the answer is `504`, because nobody is left to read it.
  `"wait": false` answers `202 {"run_id"}` for a caller that polls.
- **`values` is always keyed by target**, one target or several. Python returns the bare value
  for a string and a dict for a list.
- **It is still a run inside**: one id space, so `GET /runs/{run_id}`, the event stream,
  `DELETE` and `barca queue` work, with a marker (`"origin": "evaluation"`). History and the
  UI leave such runs out unless asked.
- **It has only its own options**: `targets`, `given`, `queue`, `timeout_seconds`, `wait`,
  `reason`. Nothing to refuse.
- **It works without a server.** `barca.api` runs the binary, so `barca.evaluate(...)` with no
  `server=` evaluates on this machine with the same rules and a local scratch directory. A
  backend's tests do not need a server.
- **Access attaches to the route**: a server setting (and later a token scope) for
  `/evaluate` alone, apart from who may start runs.

Against it: a command, a route and a Python function more, each with help, examples, manual
and contract snapshots.

### C. Named evaluations, declared with the project

The slice is declared once, with a name; the backend calls the name with the values.

```toml
# barca.toml
[server.evaluations.validate_form]
given = ["raw_form", "applicant"]
returns = ["validated", "risk_score"]
queue = "first"
```

```json
POST /evaluations/validate_form
{"raw_form": {"email": "a@example"}, "applicant": {"age": 31}}
```

```json
200
{"validated": {"ok": false, "errors": ["email"]}, "risk_score": 0.9}
```

```python
barca.evaluation("validate_form", server=URL)(raw_form=payload, applicant=applicant)
```

- **The slice is checked when the project loads**, not on each request: a task in the way, a
  node that is not an asset, a partitioned node or a missing name is a load error in
  `/health` at deploy, as a submitted graph that stops linking is.
- **The list of what may be given and the definition are one thing.** No separate
  `[server] given` list: only declared evaluations exist.
- **The backend's contract survives a refactor.** Renaming a node inside the slice changes
  `barca.toml`, not the backend.
- **`GET /evaluations` can describe each one**: the names and, from the functions'
  annotations, the types of what is given and returned.

Against it: a declaration to write before the first call; nothing ad hoc; a fourth place
(after decorators, `[server] operations` and graph documents) where part of the graph is
described.

A variant declares it in Python beside the assets. It would need a new statically read
construct, and the declaration is server policy more than pipeline logic, so `barca.toml`
is the first choice.

### D. A submitted graph with a literal node

`POST /dynamic` already wires project functions from JSON. A literal node kind would let a
request submit `raw_form` as a value and `validated` over it, then `get` the result.

Not proposed. A submission is a durable definition: it changes the server's one graph, is
kept in `.barca/dynamic/` across restarts, shares the node id space, and cannot use the name
of a project node, so it cannot stand in for one. A graph per request is the wrong lifetime,
and the request would have to restate the wiring the pipeline already has.

### Compared

| | A. option of `get` | B. `evaluate` | C. named |
| --- | --- | --- | --- |
| New surface | one field, `wait` | a command, a route, a function | a `barca.toml` table, two routes, a function |
| What the caller names | nodes | nodes | one name |
| One request, one answer | with `wait` | by default | always |
| Slice checked | on each request | on each request | at load |
| Options that must be refused | nine | none | none |
| Ad hoc use | yes | yes | no |
| Who may give what | a list in `barca.toml` | a list in `barca.toml` | the declarations |
| Without a server | yes | yes | yes, from the same `barca.toml` |

### Recommendation

B, with C built on it later if backends want a fixed contract.

B is the smallest surface in which each verb means one thing, and it answers the question as
asked: nodes and values in, values out. C is the better interface for a backend team, but it
is B with the arguments saved under a name: the same planning, eligibility rules, storage and
queue. Building B first loses nothing, and C then adds a table and a lookup. A is the least
code and the least clean: it is cheap because it borrows `get`, and `get` pays for it.

### Decisions that hold under any of them

1. **How a value is written.** A plain JSON value for a node that writes json; a list of row
   objects for a table (the server encodes parquet or csv). No `{"format", "value"}` wrapper:
   the server knows the node's format. Bytes in a binary format wait for a multipart body.
2. **What the slice reads outside itself.** This draft's table says a stale node outside the
   slice fails the request. The alternative is what `cached_only` does: the latest successful
   result, even stale, and a failure only when there is none. A form should probably not be
   refused because a reference table is a minute behind its source; then the answer should
   say which inputs were stale.
3. **A step that fails.** `200` with `"status": "failed"` and the step's error (the request
   was served), or a `4xx/5xx` with the error envelope (a caller that checks only the status
   code is not misled). C's bare answer has no place for a status, so it needs the second.
4. **The name of the map.** `given` is used here. `inputs` would collide with `inputs=` on
   the decorator, which maps a parameter to an upstream, not a node to a value.
5. **The unit of the value.** A given value replaces a node's whole output. Where the pipeline's
   node is a table of every form and the backend has one, the backend gives a table of one
   row and reads a table of one row back. No rule here turns a row into a table.

### Checked against today's pins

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

1. The API shape, A, B or C above, and the five decisions listed under it.
2. The names: `given`, `evaluate`, `"queue": "first"`, `[server] given`, `queue_first`,
   `first_headroom`.
3. Whether a `first` step overtakes a scheduled step past its wait bound.
4. Scratch lifetime and bound, and what history and the UI show.
5. Whether `barca get --given node=@file.json` exists on the CLI, or only the Python API and
   HTTP body.
6. Whether a value passed between the nodes of a slice needs anything more than the formats
   they already write; a given value arrives as bytes in the node's format, so the slice reads
   it as it reads any artifact.
7. Whether a token scope, not only a server setting, decides who may send `given` and `first`.
8. Partitioned nodes: giving a value for one key, and a slice that fans in.
