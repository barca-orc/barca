# Request inputs

Status: unapproved, unimplemented. [#1434](https://github.com/barca-orc/barca/issues/1434)
tracks it. Nothing here is a current contract: no flag, argument, body field, `barca.toml` key
or storage location it names exists on `main`, and no user should write code against it. The
structure was agreed in discussion on 2026-12-28 (a request-scoped input on a server, scratch
storage, a front place in the queue, and what it is not for); every name, default and limit is
a draft to decide. The owners it would change are [execution](../behavior/execution.md),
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

1. The names: `given`, `"queue": "first"`, `[server] given`, `queue_first`, `first_headroom`.
2. Whether a `first` step overtakes a scheduled step past its wait bound.
3. Scratch lifetime and bound, and what history and the UI show.
4. Whether `barca get --given node=@file.json` exists on the CLI, or only the Python API and
   HTTP body.
5. Whether a value passed between the nodes of a slice needs anything more than the formats
   they already write; a given value arrives as bytes in the node's format, so the slice reads
   it as it reads any artifact.
6. Whether a token scope, not only a server setting, decides who may send `given` and `first`.
7. Partitioned nodes: giving a value for one key, and a slice that fans in.
