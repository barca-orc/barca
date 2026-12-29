---
title: "barca evaluate"
description: "Return what assets would be for values given in place of other assets, without recording anything in the project (experimental)."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/evaluate.md
---

<!-- Generated from crates/barca-cli/docs/evaluate.md (barca docs evaluate). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

Experimental (#1434): the command, its flags, its JSON, `barca.evaluate`, `POST /evaluate`,
`[server] given` and the scratch directory may change after field use.

`barca get` returns an asset as the pipeline has it. `barca evaluate` returns what assets
*would be* if other assets had the values you give: the assets that read a given value on the
way to a target are computed, every other input is read as the project last recorded it, and
the project's own results are left as they were.

```bash
barca evaluate validated --given raw_form=@form.json
barca evaluate validated risk_score --given raw_form=@form.json
barca evaluate validated --given raw_form=@form.json --given blocked_domains=@domains.json
```

It is for a rule the pipeline already applies to its data (a validation, a score, a
normalisation) that is needed again where a person is waiting, such as a backend handling a
submitted form, and that reads what the pipeline currently knows (a reference table, a
threshold computed last night).

It is not a serving layer. Every evaluation is a run on one machine, with a worker started for
it, so each call pays the worker's start and the imports of the steps it runs ("Measured"
below). A check that needs nothing but the submitted values is simpler and faster as an import
of the function into the backend: the decorators return the function unchanged. No code is
sent: a caller chooses values for nodes the project already has.

## An example

```python
from barca import asset


@asset()
def raw_form() -> dict:
    return {"email": "ada@example.com", "age": 36}


@asset()
def blocked_domains() -> list:
    return ["spam.example"]


@asset(inputs={"raw_form": raw_form, "blocked_domains": blocked_domains})
def validated(raw_form: dict, blocked_domains: list) -> dict:
    errors = []
    domain = raw_form.get("email", "").rpartition("@")[2]
    if not domain or domain in blocked_domains:
        errors.append("email")
    if raw_form.get("age", 0) < 18:
        errors.append("age")
    return {"ok": not errors, "errors": errors}


@asset(inputs={"validated": validated})
def risk_score(validated: dict) -> float:
    return 0.1 if validated["ok"] else 0.9
```

With `form.json` holding `{"email": "eve@spam.example", "age": 17}`:

```bash
barca get risk_score pipeline.py
barca evaluate validated risk_score pipeline.py --given raw_form=@form.json
```

The `get` is the pipeline's own run: it computes all four assets (`validated` is
`{"ok": true, "errors": []}`). The evaluation then prints, on stdout:

```json
{
  "run_id": "d29f46d38e33",
  "status": "success",
  "elapsed_seconds": 0.039504997,
  "steps_executed": 2,
  "values": {
    "validated": {
      "errors": [
        "email",
        "age"
      ],
      "ok": false
    },
    "risk_score": 0.9
  },
  "targets": {
    "validated": {
      "status": "success"
    },
    "risk_score": {
      "status": "success"
    }
  },
  "warnings": []
}
```

`raw_form` was not computed (its value was given), `blocked_domains` was read as the `get`
recorded it and not computed, and `validated` and `risk_score` were computed from them. A
`barca get validated pipeline.py -o value` afterwards still prints the pipeline's own
`{"ok": true, "errors": []}`. The same evaluation again reports `"steps_executed": 0`: its two
steps are cache hits in the scratch state ("Scratch storage" below).

Before the `get`, the evaluation is refused (exit 2) and nothing runs: `blocked_domains` is not
given and has no recorded result, and an evaluation never computes such an input. The error
says `Compute it first: barca get blocked_domains`.

## What is computed and what is read

A given value is a pin that lasts one request ([barca pin and unpin](/reference/cli/pin/)):

- **A given node is not computed**, and neither is anything only it reads: its own inputs are
  not looked at.
- **The slice is computed.** The slice is every node that reads a given node, directly or
  through other nodes of the slice, on the way to a target. Each is hashed against the given
  bytes, so the same value given again is a cache hit and a different value is not. JSON is
  hashed in a canonical form: key order and whitespace do not change the hash.
- **Every other input of the slice is read as recorded**: the result the project's runs read
  it at, which is its pinned materialization if it is pinned and its latest successful result
  otherwise. It is read **stale or not**, and it is **never computed**: an evaluation starts no
  pipeline work. The answer does not say which inputs were stale. One with no recorded result
  refuses the request. One whose recorded file is not on this machine's disk (evicted, or
  recorded only in a remote store) refuses it too, naming `barca get NODE` to bring it back:
  an evaluation fetches nothing from a store, and does not read a result `barca gc` moved
  into a pack when the result is recorded at a store. With a `file://` store the recorded
  file is on this machine and is read. An input computed again since (`barca get --refresh
  NODE`, also when its code is unchanged and its run hash the same) is another input: what
  was evaluated from its earlier result is not a cache hit.
- **Several targets are one evaluation**: a node two targets read is computed once.
- **Nothing changes for anyone else.** No pin is recorded, no run of the project reads the
  given value or a result computed from it, and a schedule's tick is unaffected.
- **Nothing leaves the scratch.** No `@sink` is written, of a node computed (one with a sink
  is refused) or of an input read as recorded: an evaluation runs with sinks off whatever
  `--sinks`, `BARCA_SINKS` or barca.toml say. Nothing is sent to a telemetry integration,
  whatever `BARCA_TELEMETRY`, `BARCA_SLACK_WEBHOOK_URL` and the `DD_*` variables switch on:
  no Slack post for a failed evaluation, no Datadog trace of the run or of a step. On a
  server too.

## What may be evaluated

Each refusal is a usage error (exit 2; over HTTP the status in "Over HTTP") that names the node
and the rule, and nothing runs.

| Refused | Why |
|---|---|
| A node of the slice that is a task or a sensor, is partitioned, reads a `collect()`, is batched, has a sink, or is `deterministic=False` | The slice must be a function of its inputs with no effect outside the run; partitions are not designed yet |
| A node of the slice with `freshness=Manual`, or one that is pinned | It is read as it was last computed (or as pinned) whatever is given; `barca unpin NODE` removes a pin |
| A given node that is not an unpartitioned asset | Only an unpartitioned asset can be given a value |
| A given node that writes pickle (declared, or by its latest recorded result), text or yaml | Loading a pickle a caller sent runs the code it names; a value is given as json, parquet or csv |
| A value in another format than the node writes | Readers must get what they would from the real node |
| A partitioned input outside the slice | Not designed yet |
| An input outside the slice with no recorded result, or whose file is not on this disk | An evaluation never computes or fetches an input |
| A given node no target reads; a target that reads no given node (use `barca get`); a target that is itself given; a node given twice | Most often a misspelled name |
| A value over 16 MiB | An evaluation is for values the size of a request |
| A JSON value holding an integer outside -9223372036854775808 to 18446744073709551615 | It would be read as a float and reach the step rounded (`12345678901234567890123` as `1.2345678901234568e+22`); give it as a string, or as a float (`...0.0`) if the rounding is meant |
| No target, or no `--given` | Without a given value there is nothing to evaluate |

Targets are named as for `barca get`: a task is refused, an unknown name and a name that
matches several nodes are the errors `get` gives (name one by its full id, `pipeline.py:validated`).

## Values

- `--given NODE=@path` reads a file: `.json`, `.parquet` or `.csv` by its extension; any other
  extension is refused. The path is relative to the directory the command is typed in. It
  must be a regular file of at most 16 MiB, which is checked before it is read.
- `--given NODE=<json>` is an inline JSON value: `--given threshold=0.75`, or quoted for your
  shell, `--given 'raw_form={"email": "ada@example.com", "age": 36}'`. The entry is split at
  its first `=`, and only a value that starts with `@` is a file: `--given 's="k=@v"'` gives
  the string `k=@v`.
- A JSON value reaches the step as barca stores it: compact, with the keys of every object
  in sorted order (a step that depends on the order of a dict's keys sees them sorted).
  Integers from -9223372036854775808 to 18446744073709551615 are kept exactly; one outside
  that range refuses the request.
- A node that writes json takes a JSON value. A node that writes parquet or csv takes a file in
  that format, or its rows as a JSON list of objects, which barca writes in the node's format
  (this needs pyarrow). A file must load: a `.parquet` that is not one is refused.
- A node whose format is not known (no `serializer=`, never run) is stored as supplied.
- A given value replaces the node's whole output. Where the pipeline's node is a table of
  every form and the caller has one form, give a table of one row.
- The values returned are read as `barca get -o value` reads them: a table comes back as a list
  of row objects. A target whose value cannot be read is an error (exit 3), not an artifact
  pointer.
- With a server (`--server`, or this project's `barca serve`) a `@path` must be a `.json` file:
  a server takes values as JSON.

## The answer

Always JSON on stdout, pretty-printed, in a terminal or not; `--json` and `--pretty` are
accepted and change nothing. Progress and errors go to stderr.

- `values` is keyed by target as typed, in the order asked, one target or several. It holds
  only the targets that succeeded.
- `targets` has a `status` for each target. When a step failed, `status` at the top is
  `"failed"`, and each target that failed or was skipped behind the failure has `"status":
  "failed"`, `failed_node` (the node whose step failed) and `error`.
- `steps_executed` counts the steps that ran; a cache hit in the scratch state is not one.

Exit codes: 0; 1 a step failed (the answer is still on stdout, and the step's error envelope on
stderr); 2 a usage error or a refusal; 3 the timeout or an infrastructure failure; 130
cancelled (Ctrl-C, which also cancels it on a server).

`--timeout SECONDS` (default 60; more than 0, at most 86400) is how long the evaluation may
take, on this machine and on a server. Past it the evaluation is cancelled and the command
exits 3. `--env NAME` reads the other inputs from that environment's results.

## In Python

```python
import barca

form = {"email": "eve@spam.example", "age": 17}
barca.evaluate("validated", "pipeline.py", given={"raw_form": form})
# {"ok": False, "errors": ["email", "age"]}

out = barca.evaluate(["validated", "risk_score"], "pipeline.py", given={"raw_form": form})
out["risk_score"]  # 0.9
```

`barca.evaluate(targets, *files, given, server=False, queue=None, timeout=None)` runs the
command. A `str` target returns the value; a list returns a dict of target to value, a list of
one included. Each given value is written with `json.dump(allow_nan=False)`: NaN and infinity
raise `ValueError`, and so do an empty `given` and an empty list of targets. A failed step
raises `barca.BarcaError` with `kind == "step_failed"` and returns no partial result; a refusal
raises it with `kind == "usage"`; the timeout with `kind == "infra"`. `server=True` is
`--server`, `server="https://..."` that server; `queue="first"` is `--queue first`.

## On a server

```bash
barca evaluate validated --given raw_form=@form.json --server
barca evaluate validated --given raw_form=@form.json --server=https://barca.example.com --queue first
barca evaluate validated pipeline.py --given raw_form=@form.json --local
```

With `--server` the evaluation runs on that server, against its deployed code and its recorded
results; files are optional. In a project whose own `barca serve` is running, the command goes
to it by its socket, as `get` does; `--local` evaluates in this process instead. A server that
is only configured (`BARCA_SERVER`, `[server] url`) is **not** used without `--server`: the
evaluation then runs on this machine. A server that does not report `capabilities.evaluate` in
`GET /health` (an older barca) is refused before anything is sent.

A server lets a node be given only if its barca.toml lists it:

```toml
[server]
given = ["raw_form"]
```

Without the list, or with an empty one, the server refuses every evaluation (403): a token
alone would otherwise let a caller put any value into any node. The list does not apply to an
evaluation on this machine (no server, or `--local`), where the user owns the project. An entry
that names no node or several, or a node that cannot be given (partitioned, not an asset, a
declared format that is not json, parquet or csv) is reported under `load_errors` of
`GET /health` as file `barca.toml`, error `[server] given: '<name>' cannot be given: <why>`;
the server keeps running.

On a server an evaluation is a run: it joins the run queue, takes a run slot and waits for the
shared capacity like any run, shows in `barca queue` and `GET /runs/{run_id}`, and is cancelled
by `barca cancel RUN_ID`. `--queue next` (the default) starts it ahead of scheduled runs;
`--queue first` ahead of every waiting run, on a server with `[server] queue_first = true`
([Operating barca serve](/reference/serve-ops/)); `--queue last` is refused, because a caller waits for an evaluation.
`--queue` on this machine is a usage error. A running evaluation shares no step with another
run or evaluation, and it is left out of the nodes' "running" marks and of
`GET /runs?status=running`.

## Over HTTP

```bash
curl -s -X POST https://barca.example.com/evaluate -H 'Content-Type: application/json' -d @request.json
```

The request (unknown fields are refused):

```json
{
  "targets": ["validated", "risk_score"],
  "given": {"raw_form": {"email": "eve@spam.example", "age": 17}},
  "timeout_seconds": 10
}
```

| Field | |
|---|---|
| `targets` | Required, not empty: the assets to return |
| `given` | Required, not empty: node to JSON value; a list of row objects for a node that writes a table. A node written twice is refused (400), not read as its last value |
| `files` | Optional: the deployed files to read; all of them when absent or empty |
| `queue` | `"next"` (default) or `"first"` |
| `timeout_seconds` | Default 60; more than 0, at most 86400. Counted from when the request is accepted, time in the queue included |
| `wait` | Default `true`: the answer is the result. `false`: the answer is `202` and the run |
| `reason` | Optional text recorded with the run |

The answer `200` is the JSON above on one line: `run_id`, `status` (`success` or `failed`),
`elapsed_seconds`, `steps_executed`, `values`, `targets`, `warnings`. **A failed step is
still `200`**, with `"status": "failed"`: check `status`, not only the status code.

With `"wait": false` the answer is `202` with `run_id`, `status`, `position`, `queue` and
`waiting_for`; the result is `run.outcome` of `GET /runs/{run_id}`, for as long as the server
keeps the run in memory (the values are not recorded, so a restarted server has the run
without them). The timeout applies all the same. Who else can read that outcome is under
"What a server keeps" below.

| Status | When |
|---|---|
| 400 | A body that is not the request; no target or no given value; a node given twice; a value with an integer outside 64 bits; `"queue": "last"`; a timeout out of range; a slice that cannot be evaluated; an input outside the slice with no recorded result |
| 403 | A read-only server (before the body is read, so whatever the body is); `"queue": "first"` without `[server] queue_first`; a given node not in `[server] given` (checked before the graph is read, so also for a name that is no node) |
| 404 | An unknown target or given node |
| 409 | A name that matches several nodes; an evaluation another request cancelled |
| 413 | A body over 64 MiB, or one value over 16 MiB |
| 429 | The evaluations of this server that have not finished already hold 256 MiB of given values; `Retry-After` is set |
| 503 | The server is shutting down: a new request, and a request that was waiting for an evaluation the stopping server cancelled |
| 504 | The timeout: the evaluation was cancelled; the message names the run id, and the run is recorded `failed` (also when it ended in the instant after its deadline) |

Errors are the usual envelope ([CLI Contract](/reference/cli-contract/)). Three refusals depend on recorded state
and are found once the run has started: an input outside the slice with no recorded result, a
pinned node of the slice, and a value the node cannot take. A waiting request gets them as
`400`; with `"wait": false` they are a failed run. A client that disconnects while it waits
cancels its evaluation, and so does `DELETE /runs/{run_id}`.

## Scratch storage

An evaluation records in a scratch state of its own, never in the project's:

```
.barca/evaluate/g<unix seconds>/     one generation
  metadata.db                        the steps of the evaluations (their own database)
  artifacts/                         the results computed from given values
  given/<hash>.<ext>                 the given values
  lock, run-owners/, live-logs/      bookkeeping; `full` marks a generation that reached 1 GiB
```

(`.barca/envs/<env>/evaluate/` with `--env`.) Evaluations use the newest generation while it is
under an hour old and under 1 GiB, and start a new one otherwise; a generation no evaluation
holds any more is deleted by the next evaluation that opens the scratch. The bound is checked
when an evaluation starts, and the size is measured at most once in 30 seconds, so a
generation can exceed 1 GiB by what the evaluations under way and those of the next 30
seconds write, and the last generation stays on disk until the next evaluation, however long
that is.

The scratch belongs to the environment, not to a process: `barca evaluate` on this machine
and a `barca serve` of the same project use the same one. A value evaluated here is a cache
hit for the same value sent to the project's server, and the other way round.

- **A repeated value is a cache hit only while its generation lives**: at most an hour.
- **Nothing is written to the project's metadata database or artifacts** by an evaluation on
  this machine: no run, no result, no pin. `barca history` does not list it.
- **Never uploaded, never in the ledger, not in backups**: a submitted value and the results
  computed from it stay on the disk of the machine that evaluated.
- **`barca gc` and the size limit leave it alone**: the scratch is not counted against
  `[cache] max_size`, not reported by `barca gc` or `barca status`, and nothing in it is
  evicted. It bounds itself as above.

On a server, the run is recorded (the scratch still holds its steps and values): `command`
`evaluate`, `triggered_by` `evaluation`, who asked and the `reason`, how it ended, and its
outcome **without `values`**. The given values are never written to the database: they live in
the memory of the server that accepted the request. So:

- `barca history` and `GET /history`, `GET /runs`, the activity and the totals leave
  evaluations out unless asked: `barca history --triggered-by evaluation`.
- **What a server keeps in memory, and who can read it.** The given values are held until
  the run has written them to the scratch, at the latest until it ends; together, the
  evaluations that have not finished may hold 256 MiB of them (429 past that). The values
  returned to a request that waited are in its answer only: `GET /runs/{run_id}` and the
  run's `run_finished` event show the outcome without `values`. With `"wait": false` the
  values stay in the run's outcome and its `run_finished` event while the server keeps the
  finished run in memory (an hour, less once the finished runs hold more than 64 MiB), and
  **every caller that may read the server can read them**: there are no token scopes, and
  `GET /runs?triggered_by=evaluation` lists the ids. The lines an evaluation's steps print
  are in the run's events and logs (`GET /runs/{run_id}/events`, `GET /runs/{run_id}`) like any
  run's, for the same callers: a step that prints its input prints the given value.
- An evaluation is not resumable. A server that shuts down cancels the ones waiting in its
  queue; a running one finishes within the stop grace or ends `cancelled`. None is started
  again by the next server. After a server was killed, the next one records the evaluation
  that was running as `failed` (`evaluation interrupted: the server stopped while it ran`).
  A replay of one (`POST /runs/{run_id}/replay`) is refused (409).
- A failed step's error text is recorded with the run, and a traceback or message may quote
  the data it failed on.

## Limitations

- Unpartitioned assets only: no partitioned node, `collect()`, batched node, sink, task or
  sensor in the slice, and no partitioned input.
- Inputs outside the slice are read from local files only, and stale ones are read without
  a warning.
- Values are JSON or a parquet/csv file; over HTTP and with a server, JSON only (a table as
  rows). There is no binary or multipart body.
- No named evaluations, and no token scope: on a server, anyone who may start a run may
  evaluate, for the nodes `[server] given` lists, and anyone who may read the server may
  read the output lines of an evaluation's steps and the values of one sent with
  `"wait": false`.
- An integer outside 64 bits cannot be given (it is refused, not rounded). One a step
  *returns* comes back in the answer as a float.
- A given value and its results are plain files under `.barca/evaluate/` for up to an hour
  after the last evaluation of their generation, or until the next evaluation after that.
- The web UI has no page for evaluations; its run lists leave them out, as the API's do by
  default.

## Measured

barca 0.64.2 with this feature, `fast` profile, one Linux x86_64 machine, the example above
(one step computed, JSON values), ten calls each:

| Call | Wall time |
|---|---|
| `barca evaluate` on this machine, a new value | 44-57 ms |
| `barca evaluate` on this machine, a repeated value | 7-9 ms |
| `POST /evaluate` to an idle server on the same machine, a new value | 37-49 ms |
| `POST /evaluate`, a repeated value | 4-5 ms |

Not measured: a large project (each call plans the targets' cone), a remote server, concurrent
callers, a step with heavy imports (paid on every call, because each run starts its own
worker).

See also: [barca pin and unpin](/reference/cli/pin/) (a value held for every run until unpinned), `barca docs
server-mode`, [Operating barca serve](/reference/serve-ops/) (the run queue, `--queue first`), [CLI Contract](/reference/cli-contract/).

---

*The same text is in your terminal: `barca docs evaluate`.*
