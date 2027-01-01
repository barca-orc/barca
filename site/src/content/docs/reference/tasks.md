---
title: "Tasks"
description: "@task and barca run: steps that always run, ordering-only dependencies, fan-out from inside a task, and what is recorded."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/tasks.md
---

<!-- Generated from crates/barca-cli/docs/tasks.md (barca docs tasks). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

A task is a workflow step that *does* something (deploy, notify, migrate, warm a cache). Tasks
always re-run and are never cached.

```python
from barca import asset, task


@asset()
def report() -> dict:
    return {"rows": 42}


@task(inputs={"data": report})            # asset -> task: receives the report
def send_email(data: dict) -> None:
    print(f"sending report with {data['rows']} rows")


@task()
def migrate() -> None:
    print("migrating")


@task(inputs={"_migrate": migrate})       # leading "_": ordering only, receives None
def notify(_migrate) -> None:
    print("migration done")
```

## Rules

- A task is a leaf for data. It can read assets and sensors. To order two effects, use an underscore input as in `notify` above. No task result can feed another step.
- A task must **not** be an input to an asset or sensor (its output is never cached, so a
  cacheable node downstream of it would be permanently stale).
- An `inputs` key starting with `_` means "run after, but do not load the data": the
  parameter receives `None` and no artifact is deserialized.
- `@task(freshness=Schedule("<cron>"))` runs on a timer under `barca serve`.
- Only assets accept `deterministic=` and `cutoff=`. See [Assets, Sensors and Inputs: Accepted arguments](/reference/assets/#accepted-arguments), for the full list. `partitions=` runs the task once per key, with the key passed as the parameter
  named in the dict ([Partitions](/reference/partitions/)). `serializer=` forces the format its return value
  is stored in. Any other argument (`when=`, `after=`, a misspelt `input=`) is an error when
  the file is read, exit 2.

## Running tasks

```bash
barca run send_email pipeline.py                      # task runs; upstream assets come from cache
barca run send_email pipeline.py --refresh report     # refresh report and check downstream inputs
barca run send_email pipeline.py --refresh report --no-cascade   # re-materialize only report
barca run send_email pipeline.py --refresh-all        # re-materialize every upstream asset
```

`barca run` is cache-aware for upstream assets, exactly like `barca get`; only the task always
executes. A task must be the target: `barca get` on a task is an error, and `barca run` on an
asset is an error.

`barca get pipeline.py` (no target) never runs tasks: it materializes every asset and sensor,
and prints the skipped tasks and the `barca run` command on stderr. A deploy or notify task fires
only when you name it with `barca run`. (Previously a bare `barca get` ran tasks too.)

A partitioned task returns a dict keyed by partition key in `final_output` and from
`barca.run(...)`, including when `--partition` selects one key. Each value is that key's
result; tables are JSON rows. A task returning `None` produces a null value for each key.
This applies with and without `batch=`. More than 1000 keys use the bounded partition summary
unless `--partition` selects the keys ([Partitions: Many keys](/reference/partitions/#many-keys)).

## Several tasks in one run

Name several tasks as one comma-separated list (no spaces). A validation sweep is the typical
use: each check is its own task, and one invocation runs them all.

```python
from barca import asset, task


@asset()
def registry() -> dict:
    return {"models": ["churn", "ltv"]}


@task(inputs={"reg": registry})
def validate_registry(reg: dict) -> dict:
    assert reg["models"], "registry is empty"
    return {"models": len(reg["models"])}


@task(inputs={"reg": registry})
def validate_names(reg: dict) -> dict:
    return {"lowercase": all(m == m.lower() for m in reg["models"])}
```

```bash
barca run validate_registry,validate_names pipeline.py             # both checks; registry runs once
barca run validate_registry,validate_names pipeline.py --dry-run   # preview the union of both cones
```

- The union of the targets' cones is planned once: `registry` materializes once (3 steps), and a
  second run serves it from cache (2 steps, the tasks).
- Every target runs even if another fails. A failure skips only the steps that depend on it
  (reported with `"status": "skipped"`, reason `upstream_failed`); the exit code is 1 if any
  target failed.
- The JSON output replaces `final_output` with `targets`, keyed by target:

```json
{"run_id": "...", "steps_executed": 3, "steps": [...],
 "targets": {"validate_registry": {"status": "success", "final_output": {"models": 2}},
             "validate_names": {"status": "success", "final_output": {"lowercase": true}}}}
```

  A failed target is `{"status": "failed", "failed_node": "pipeline.py:...", "error": "..."}`,
  where `failed_node` is the target itself or the upstream step that failed. With one target the
  output is unchanged. `--refresh` names may come from any target's cone. `barca get a,b` works
  the same way for assets.

## Fan-out from inside a task

`parallel(partial(f, x), ...)` and `parallel_map(f, items)` run other `@task` functions (the
branches) in parallel worker processes and return their results in argument order.

```python
import datetime
from functools import partial

from barca import ParallelError, parallel, task


@task()
def check(region: str) -> dict:
    if region == "ap":
        raise RuntimeError("region unavailable")
    return {"region": region, "checked": datetime.date(2026, 1, 2), "zones": {"a", "b"}}


@task()
def check_all() -> dict:
    regions = ["us", "eu", "ap"]
    results = parallel(*(partial(check, r) for r in regions))
    ok = [r for r in results if not isinstance(r, ParallelError)]
    return {
        "failed": [reg for reg, r in zip(regions, results) if isinstance(r, ParallelError)],
        "checked": [r["checked"].isoformat() for r in ok],
        "zones": sorted(set().union(*(r["zones"] for r in ok))),
    }
```

```bash
barca run check_all pipeline.py
# final_output: {"checked": ["2026-01-02", "2026-01-02"], "failed": ["ap"], "zones": ["a", "b"]}
```

**What a branch may return.** Anything a step may return. The branch's worker writes the value
as an artifact, in the format barca picks for any step output (json, pickle or parquet by type:
[Output Formats and Types](/reference/types/)), and the caller reads it back:

- A set, a `date` or `datetime`, a `Decimal`, `bytes`, a dataclass or an object of your own
  class, a numpy array, and containers of these (the dict above) come back equal and of the
  same type.
- A pandas or polars DataFrame, a polars LazyFrame, a pyarrow Table and a DuckDB relation come
  back as the type the branch returned.
- A value JSON can represent is passed as JSON, as between steps: a tuple comes back as a list
  and a dict's non-string keys as strings (`{1: "a"}` as `{"1": "a"}`).
- `None` comes back as `None`.

**When a branch fails.** A branch that raises comes back as a `ParallelError` in place of its
result (`.error` has the exception type, the message and the traceback); nothing is raised in
the caller, which decides what a failed branch means. That holds for any exception, including a
`BranchResultError` the branch got from a `parallel()` of its own. A branch that returns a value barca
cannot pass back (an open file, a lambda, a generator: nothing pickle can write) is different:
`parallel()` raises `BranchResultError` in the caller, the calling step fails and the run exits
1, with the branch, the type and the reason in the error:

```
BranchResultError: parallel() branch 1: pipeline.py:handle returned a _io.TextIOWrapper, which
cannot be passed back to the step that called parallel(): TypeError: cannot pickle
'TextIOWrapper' instances.
```

A branch's result is never replaced by `None`. (Through 0.19.0 it was, for every value that is
not JSON: the caller received `None` and the run succeeded.)

**Where it can be called.** In the body of a `@task`, and in the body of a branch (a branch may
fan out again). A call from an `@asset` body runs its branches too, but the asset is cached
like any other: the branches do not run again until the asset does. A fan-out that should
happen on every run belongs in a task.

**Limits.**

- Arguments given to `partial` are sent to the branch as JSON, not as artifacts: pass values
  JSON can represent (a tuple arrives as a list). A set raises `TypeError` in the caller. So
  does a `date` or `datetime`, unless the `fast` extra (orjson) is installed, in which case it
  arrives as its ISO string. Convert such values yourself (`d.isoformat()`) and the branch
  gets the same thing either way.
- Branches are not steps of the plan: they are not cached and not retried, and
  `timeout_seconds=` and `retries=` on a branch's `@task` have no effect (`parallel()` itself
  takes no such options). A branch that runs longer than 300 seconds comes back as a
  `ParallelError` holding a `TimeoutError`. The calling step's own `timeout_seconds` keeps
  counting while it waits for its branches.
- Each branch takes the `weight=` of the step that called `parallel()` (experimental,
  [Assets, Sensors and Inputs: Heavy steps](/reference/assets/#heavy-steps-weight)): with `@task(weight=2)` and a capacity of 4, two branches
  run at a time. The calling step is not counted while it waits for its branches.
- What a branch returns belongs to the run and is not a cached artifact. Every result,
  including small JSON values, is a file,
  `.barca/branches/<run>-<pid>/<group>/<branch>.<ext>`, one directory per `parallel()` call, so
  two runs at the same time never read each other's results. It is never uploaded to an
  artifact store. Barca removes a call's directory when the step that made the call ends, and
  the run's directory when the run ends, however it ends (success, a failed step, Ctrl-C). A
  run that was killed outright leaves its directory behind; the next `barca get` or
  `barca run` in the project removes it. (Through 0.19.0 these files were written into the
  artifact directory under the branch's name and never removed, and two runs of one pipeline
  at the same time could receive each other's branch results.)

## When a task fails

A task (or asset) that raises, or calls `sys.exit()` with any code, fails the run: barca prints
the traceback on stderr and exits 1, and nothing downstream runs. To fail on purpose, for example
on a validation error, raise an exception. A `parallel()` branch that raises fails the run only
if the calling step raises; a branch whose return value cannot be passed back fails the calling
step (see above). Exit codes: [Scripts and AI Agents](/reference/agents/).

Parallel branch results, including small JSON values, are always passed as file references.
Protocol v3 batches result metadata into columnar arrays and uses transient metadata receipts
so a crashed later item does not replay earlier completions. Old worker packages are refused
before execution; reinstall matching barca packages if a protocol mismatch is reported.

## Task results and stdout

A task follows the same output rules as an asset. A returned dict appears in `final_output`
under `barca run --json`, under `-o value`, and from `barca.run(...)`. The CLI still uses
artifact references for binary/tabular formats ([Output Formats and Types](/reference/types/)); the Python API reads
those references. Captured stdout is stored
separately. Human/value modes show each print on stderr as `[pipeline.py:report] text`;
`--agent` progress keeps its `[barca]` prefix. JSON output suppresses captured prints.
Use `barca logs RUN_ID --pretty` for only the recorded lines, or `--json` for
`[{node_id, stream, ts, line}]`. What a task writes to `sys.stderr` (`logging`, warnings) is
recorded too, as `stream: "stderr"`, and so is the traceback of a failed attempt. Complete
lines and trailing partial lines flushed on return/failure are recorded. `--step report` selects a function name; exact node ids disambiguate.
See [barca logs](/reference/cli/logs/) for the full contract.


## Explicit task skips

Raise `barca.Skip(reason)` in a task body when it has no work to perform, for example when
another process holds its advisory lock:

```python
from barca import Skip, task

@task
def copy_data():
    if another_copy_is_running():
        raise Skip("another copy holds the lock")
    copy_rows()
```

The attempt is recorded as `skipped` with `skip_reason`, with no result, artifact, cache
entry, upload or ledger publication. It does not refresh the node. The existing history
table stores the attempt; that row is not a successful materialization. `Skip` is task-only:
raising it from an asset, sensor, import, or parallel branch is an ordinary exception.
Returning a `Skip` instance does not skip. A skip is never retried, even with `retries=`.

Scheduled skips neither increment nor reset the failure streak. Five skipped ticks do not
hold the schedule; the next tick may run normally. There is no `max_skips` setting.
`GET /schedule` reports `last_status: skipped` and `last_task_skip_reason` for the latest
fired task run. The task reason is omitted after a success, failure, or newer scheduler-only
decision. Its existing `skip_reason` describes scheduler decisions such as `in_flight`
and `paused`, separately from the task's reason.

A run is `skipped` only when it contains explicit skips and no successful executed work.
Cached inputs do not change that outcome. Successful work plus skips is `success`; any
failure makes the run `failed`. Explicit skipped steps carry `skip_reason`; downstream
steps blocked by them have reason `upstream_skipped` and do not copy that reason. Skipped
runs exit zero. History counts executed skips separately from `ok` and `not_reached`.

See also: [The Cache](/reference/cache/), `barca docs examples/deploy-task`, [barca logs](/reference/cli/logs/).

---

*The same text is in your terminal: `barca docs tasks`.*
