---
name: barca
description: Drive barca, the embedded Python asset orchestrator, from the command line. Use when a project has Python files with @asset, @task or @sensor decorators (from barca import ...), a barca.toml, or a .barca/ directory, or when asked to run, refresh, debug or inspect a barca pipeline or its cached outputs. Covers discovering nodes (barca list, barca status), running them (barca get for assets, barca run for tasks), previewing with --dry-run, the target-before-files argument order, comma-separated targets and --refresh, exit codes, and the JSON on stdout / error envelope on stderr contract.
---

# barca for agents

barca runs Python functions decorated with `@asset` (cached), `@task` (always runs) and
`@sensor`. It reads the source statically, runs only what is stale, and stores every output
under `.barca/`. Ask the `barca` CLI what exists, what is cached and what ran. Full reference:
`barca docs agents`.

Discover commands with `barca --help`; use `barca <command> --help` for concise usage,
`barca <command> --examples` for the full example collection, and `barca docs` for the
topic index (`--json` for machine-readable discovery). Load only the topic you need.

## The loop

```bash
barca list                              # discover: every node in the project, its kind, inputs, env
barca status                            # cached/stale/never_run and why, last run, rows/columns
barca get total --dry-run               # preview: what would run or come from cache; no steps execute
barca get total                         # execute an asset and its upstream cone; prints its artifact path
barca get total -o value                # ... and print the value instead
barca run report                        # execute a task (always re-runs; upstream assets cached)
barca sql "select * from total"         # look at a cached result with DuckDB; runs nothing
```

- `get` is for assets, `run` for tasks; the wrong one exits 2 and names the right one.
- A second identical `get` reports `steps_executed: 0` (all cached).
- `--dry-run`, status and SQL record no run and download no history. Source parsing
  is static; `partitions(<expression>)` can evaluate Python and import its module while
  resolving keys. SQL can write files when explicitly asked through `COPY ... TO`.
- No file arguments needed: barca reads every `.py` file in the project that imports barca.
  Add files or directories (`barca get total pipelines/`) to narrow it (`barca docs discovery`).
- Any directory inside the project works: barca runs from the nearest `barca.toml` above you
  and shares its `.barca/` cache. File arguments are relative to where you are. Node ids
  (`pipelines/sources.py:ibp_model`) are relative to that root.
- Unsure of a name? `barca list`. An unknown name exits 2 and lists the valid ones.
- A decorator argument barca does not define (`@asset(after=x)`, `input=` for `inputs=`) exits 2
  on every command that reads the file and names the accepted ones (`barca docs assets`).

## Argument order: target, then files

`barca get total pipeline.py other.py`. With no target, `barca get pipeline.py` materializes
every asset and sensor in the file and skips tasks (previously it ran tasks too); stderr
names the skipped tasks. A file with only tasks gets nothing (exit 0, empty `steps`); run a
task with `barca run <task> <files>`. `barca run pipeline.py report` exits 2, prints the
corrected command (`barca run report pipeline.py`) and runs nothing.

## Several targets, refresh, cascade

Configured servers execute `get` and `run` by default. Use `--local` to work independently
or `--ledger` to compute here with a matching graph and shared store.

Targets are separated by commas or spaces, before the files; every other list (`--refresh`,
`--fields`) is comma-separated with no spaces:

```bash
barca get src,total pipeline.py                   # one run; shared upstream runs once
barca get src total pipeline.py                   # the same run
barca run report pipeline.py --refresh src,clean  # refresh these and check downstream inputs
barca run report pipeline.py --refresh clean --no-cascade   # disable forced downstream refresh
barca get total pipeline.py --refresh-all         # recompute an asset's whole cone
```

- `--refresh a b` is an error that tells you to write `--refresh a,b`.
- By default, downstream consumers run when the refreshed output bytes change.
  With `cutoff=False`, a forced refresh propagates across the edge unless you use
  `--no-cascade`, which can leave stale data and trigger a warning.
- `get` and `run` take the same `--refresh`, `--no-cascade` and `--refresh-all`.
  In Python, force a full refresh with `refresh_all=True`.
- Data that changes in place (a blob overwritten at the same path): an asset that reads a
  `@sensor` re-runs when the sensor's returned value changes, so have a sensor return the etag.
  `--dry-run` and `status` assume the sensor returns its last value; before it ever ran, its
  consumers are `unknown` (reason `sensor_output_unknown`). `--dry-run --poll-sensors` runs
  the sensors instead, records nothing, and says `up_to_date`. See `barca docs cache`.
- A global asset that many partition keys read: `@asset(cutoff=True)` is the default and makes what reads it
  depend on the bytes it wrote, so a rerun with unchanged output reruns nothing below it.
  Before it runs, `--dry-run` and `status` report its consumers `unknown` (reason
  `cutoff_pending`). See `barca docs external-data`, "Early cutoff".
- Several targets: the result has `targets` (per name: `status`, then `final_output`, or
  `failed_node` and `error`) instead of `final_output`. Every target runs even if another fails.
- A partitioned target returns every key; past 1000 keys `final_output` is a
  `_barca_partitions` summary listing only the keys the run computed. `--partition region=emea,amer` (a JSON object for
  compound keys) computes only those keys in every partitioned node of the run, returns them, and
  scopes `--refresh`; a `collect()` fan-in over them is skipped (`partition_selection`).

## Output contract

- **stdout** is the result: JSON whenever stdout is not a terminal; pass `--json` in scripts
  anyway. `get`/`run` print one line: `status` (`success`/`failed`), `run_id`,
  `steps_executed`, `steps` (each `ran`/`cached` and why), `final_output` (on `get` the artifact
  pointer `{"_barca_artifact": {"path", "format", "size_bytes"}}` for every format, the value
  with `-o value --json`; for a partitioned target an object keyed by `dim=value`), and
  `warnings`: always an
  array, `[]` or plan-time warnings such as an input a step never uses (also one
  `[barca] warning: ...` line each on stderr; fix them, they cost load time).
- Retrieve a run's recorded step output (stdout, and stderr: `logging`, warnings, tracebacks)
  with `barca logs RUN_ID --json` (`barca logs --json` reads the most recent run and names it on
  stderr; `barca logs -f` follows a running run). JSON runs suppress captured
  prints; other modes show them on stderr with `[node_id]` prefixes.
- **stderr** has progress and errors. In JSON mode find the error-envelope JSON line
  `{"error", "code", "kind", "remediation"}`, plus `node`, `traceback`, `artifact_dir` and `phase` for
  a failed step (a `phase` other than `user_code` means it failed in barca's own code around
  the step). `remediation` is usually the command to run next.

Exit codes (`barca docs contract`, "Exit codes", owns them): 0 success; 1 `step_failed`, your
code raised (stdout still has the result), fix the code and re-run; 2 `usage`, bad arguments or
names, nothing ran, fix the command; 3 `infra`, barca or its environment (DB, workers, I/O),
retry; 130 `cancelled`, interrupted, re-run.

Steps that finished before a failure, a cancel or a kill stay cached: re-running resumes.
Cutting the output short (`barca list | head -1`, `barca run deploy 2>&1 | head -20`) stops
nothing and is not an error: the run finishes and is recorded, and the exit code is unchanged.
While a run is going, `barca status` from another process shows the steps it has finished.

## Agent flags and jq

```bash
barca get total pipeline.py --agent                     # plain progress lines on stderr
barca get total pipeline.py --fields id,status,reason   # trim each entry of `steps`
barca list pipeline.py --fields id,kind,inputs          # trim each node
```

- `--fields` implies JSON; an unknown key is an error listing the valid ones.
- `list` and `status` (100 nodes) and `history` (10 runs) are bounded; their JSON has `total` and
  `truncated`. Pass `--limit N` or `--all` for more.
- Before piping into `jq`, `set -o pipefail`, or the pipeline exits 0 when barca failed:

```bash
set -o pipefail
barca run report pipeline.py | jq '.status'
```

## Debugging: what is wrong, and why

```bash
barca doctor                             # setup, and a configured server: version, store, load errors, schedules, unposted runs
barca status --problems                  # nodes that need attention: not cached, a failed run, a paused or failing schedule
barca history --status failed            # failed runs, newest first, each with its first failed step and error
barca history RUN_ID                     # one run: its steps, errors and tracebacks
barca logs RUN_ID --step NODE --stream stderr   # that step's traceback and logging
barca sql "select run_id, target, failure.error from barca.runs where status = 'failed'"   # history as SQL
```

- A failed node's error is `last_materialization.error` in `status --json`; WHY shows its first
  line. A scheduled node has `schedule` (`failures`, `max_failures`, `failing`, `paused`).
- With a server configured, these answer from it; `--local` reads this machine.
- Each failed doctor check ends with what to do. Full walkthrough: `barca docs agents`,
  "Debugging pipelines".

## Guardrails

- **Never edit or delete anything in `.barca/`** or query its DB; barca owns it. Reading an
  artifact path barca printed (a `final_output` pointer, `cache.artifact` in `status`) is fine.
- **Never import the user's modules** to inspect outputs or predict a run: importing executes
  their code. Use `barca status total pipeline.py --sample 3` (state, artifact path, shape, sample
  rows) and `--dry-run`. In Python, `barca.get("total", "pipeline.py")` loads a value.
- Never bust the cache by hand; use `--refresh` or `--refresh-all`. After a failure, fix the code
  and re-run the same command.

## One way per task

| Task                              | Command                                    |
|-----------------------------------|--------------------------------------------|
| What exists?                      | `barca list <files>`                       |
| What state is it in?              | `barca status [target] <files>`            |
| What would run?                   | add `--dry-run`                            |
| Asset path / value / run a task   | `barca get <asset> <files>` / add `-o value` / `barca run <task> <files>` |
| Re-run upstream assets            | `barca run <task> <files> --refresh a,b`   |
| Pick up data changed in place     | a `@sensor` returning its etag, read by the asset |
| Past runs / the last run's prints | `barca history` / `barca logs`             |
| What needs attention?             | `barca status --problems`, then `barca doctor` |
| Flags / concepts                  | `barca <command> --help` / `barca docs <topic>` |

Use these spellings. Older ones still parse for compatibility (`-o json`, `barca pipeline.py`
for `barca get pipeline.py`); don't use them.

See also: `barca docs agents`, `barca docs contract`.
