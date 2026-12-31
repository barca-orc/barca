---
title: "The Cache"
description: "What the run hash covers, artifacts, --refresh and --refresh-all, early cutoff, dry runs, environments and what a run reports."
editUrl: https://github.com/barca-orc/barca/edit/main/crates/barca-cli/docs/cache.md
---

<!-- Generated from crates/barca-cli/docs/cache.md (barca docs cache). Edit that file, then regenerate: BARCA_UPDATE_SNAPSHOTS=1 cargo test -p barca site_pages_tests:: (or scripts/update-cli-snapshots.sh). -->

Barca skips a step when it has already computed the same thing. Below: what "the
same" means (the run hash), what the hash does and does not see, the states a cached result
can be in, incremental runs and environments. Forcing a recompute and `--dry-run` are in
[Forcing a Recompute](/reference/refresh/); data that changes in place and `cutoff=True` are in [External Data and Early Cutoff](/reference/external-data/).

## At a glance

| What changed | What runs again |
|---|---|
| Nothing | No asset: each is served from cache. Sensors and tasks in the run still run |
| An asset's code, or helper code it calls | That asset, then consumers if the bytes change |
| A value a `@sensor` returns | Direct consumers, then downstream steps as their inputs change |
| A variable listed in the asset's `env=[...]` | That asset, then consumers if the bytes change |
| `inputs=`, `serializer=`, a partition dimension name or `partitions_from` source or another decorator wrapping the function | That asset, then consumers if the bytes change |
| `retries=`, `timeout_seconds=`, `freshness=` or another option that does not change the result, or formatting | Nothing ([The Run Hash: Which decorator arguments count](/reference/hashing/#which-decorator-arguments-count)) |
| A file, table or bucket the asset reads in its own body, or an environment variable it does not list | Nothing: barca cannot see it. Read it through a `@sensor` ([External Data and Early Cutoff](/reference/external-data/)) or list it in `env=` |
| A new partition key | That key's steps, and any `collect()` of the asset |
| An asset reran with the default `cutoff=True` and wrote the same bytes | Nothing below it ([External Data and Early Cutoff: Early cutoff](/reference/external-data/#early-cutoff-assetcutofftrue)) |
| Nothing, but you want a recompute | `--refresh name` reruns it and checks downstream inputs; `--refresh-all` reruns the cone ([Forcing a Recompute](/reference/refresh/)) |

Tasks and sensors are never served from cache: they run every time they are in a run.
`barca status` says which state each node is in and why, and `--dry-run` shows what would run.
Both decide by the rules a run follows: a `Manual` or pinned node is read as it is, so what is
below one is `cached` while it is up to date against that node's current result, and the
`Manual` node itself reads `stale` once its inputs move on ([barca status: Cache state](/reference/cli/status/#cache-state)).

## What is cached

Each asset step has a **run hash**: a hash of the function's definition, its inputs' run hashes,
the output of any sensor or `Manual` asset it reads (and, in place of the run hash, the output
of an `@asset(cutoff=True)` it reads: [External Data and Early Cutoff: Early cutoff](/reference/external-data/#early-cutoff-assetcutofftrue)), for partitioned assets the partition key,
and the values of any environment variables it declares with `env=[...]`. If the hash matches a
previous successful materialization, the artifact is reused and the function does not run.
Change the function's code, any upstream, a sensor's or `Manual` asset's output or a declared
environment variable and the hash changes, so only the affected subgraph re-runs.

- Tasks and sensors are never served from cache. Partitioned assets are cached per key (see
  [Partitions](/reference/partitions/)).
- Each successful materialization also records a short digest of each part of its hash (the
  function, each decorator argument that counts, each helper, each input, each declared env
  var), so `barca status` and `--dry-run` can say which part changed since then
  (`changed: helper pipelines/common.py:bucket_ltv`; [barca status](/reference/cli/status/)). The digests explain
  a miss; they never decide one.
- Environment variables a function reads **without** declaring them are not part of the hash:
  changing one does not invalidate anything. Declare them with `@asset(env=["NAME"])`
  ([Assets, Sensors and Inputs](/reference/assets/)). Nodes that declare no env hash exactly as if `env=` did not exist.
  A declared variable is read from barca's environment, and when it is not set there, from the
  project's `.env`, so a value a pipeline loads from `.env` at import is the one hashed:
  editing it in `.env` re-runs the asset. Barca warns about the undeclared reads it can see
  ("Environment variables" below).
- barca runs exactly the source it hashed. It never runs stale bytecode for your pipeline files
  or the project modules they import: their `__pycache__` .pyc files are checked against a hash
  of the source, not its mtime and size, so an edit that keeps both (a same-size edit within one
  second, or a tool that pins mtimes such as Nix, Bazel, `touch -t` or `rsync -t`) still runs
  the new code. Installed packages import as usual.

How the coordinator assembles a step's hash from its upstreams, and the guarantees that come
with it, are specified in `specs/behavior/cache-decisions.md`.

### Environment variables

A declared variable (`env=["NAME"]`) is part of the run hash. A variable the code reads without
declaring it is not, so switching it, for example pointing a registry at another CSV, leaves
the step `cached` with the result computed from the old value. To make that visible, barca looks
for environment reads in the step's function and in every project definition its hash follows
(the same helpers as "What the definition covers"), without importing anything. A read counts
when the name is a string literal:

- `os.environ["NAME"]`, `os.environ.get("NAME")`, `.setdefault("NAME", ...)`, `.pop("NAME")`
  and `"NAME" in os.environ`, also through `from os import environ`;
- `os.getenv("NAME")`, or `getenv("NAME")` imported from `os`;
- a pydantic settings class (`class Settings(BaseSettings)`): each field reads its name in upper
  case after the class's `env_prefix`, or the name given by `Field(env=...)`,
  `Field(validation_alias=...)` or `Field(alias=...)`.

A name built in an f-string with a literal part (`os.environ.get(f"{name.upper()}_CSV")`) is
reported as a pattern with `*` for the interpolated parts (`*_CSV`); declaring any name that
matches the pattern covers it. Names that are not literal at all (`os.environ[key]`), reads in
installed packages, and reads of variables starting with `BARCA_` are not reported.
A variable set in the project's `.env` is reported like any other until it is declared: only a
declared variable's `.env` value is part of the hash.

The reads not declared in `env=` are reported, and nothing about caching changes:

- `get`, `run`, their `--dry-run` and `plan` print one line on stderr before anything runs,
  for the whole command, when any planned step has an undeclared read (whether it runs or is
  served from cache): `[barca] warning: 3 steps read environment variables not declared in
  env=: *_REGISTRY_CSV, PLANNING_SOURCE_MODE, REGION (+2 more); barca status lists them`. It
  names at most five variables or patterns, sorted. `--agent` prints the same line.
- The JSON `warnings` array has one item per step and variable: `kind: "undeclared_env"`, the
  variable in `param` ([CLI Contract: Plan warnings](/reference/cli-contract/#plan-warnings)).
- Each JSON `steps[]` entry of `get`, `run` and `--dry-run`, and each `nodes[]` entry of
  `barca status --json`, carries `undeclared_env`, the sorted list, when it is not empty.
  Experimental.

Declare a variable the result depends on; leave the rest (a log level, a credential that does
not change the data). To recompute once after switching an undeclared variable, use
`--refresh <step>`.

### What the definition covers

The definition part of the hash covers what determines the step's result:

- the function, from `def` to its last line, as written (comments and formatting included);
- the decorator arguments that affect the result or what is stored, listed in `barca docs
  hashing`, "Which decorator arguments count". Arguments that do not, such as `description=`, `tags=`,
  `retries=` and the keys of a `partitions([...])` list, are not part of it: editing them
  re-runs nothing;
- its **dependency cone**: every module-level function, class, constant and import the function
  uses, followed transitively.

The cone includes **helper modules in your project**. Both import styles are followed, at the
same precision:

```python
# helpers.py
def clean(rows):
    return [r for r in rows if r]


def unused():
    return "editing this re-runs nothing"
```

```python
# pipeline.py
import helpers
from barca import asset


@asset()
def rows() -> list:
    return helpers.clean([1, 0, 2])
```

Editing `clean` (or anything `clean` calls) changes `rows`' hash and it re-runs; editing `unused`
does not. `from helpers import clean` + `clean(...)`, `import pkg.mod as m` + `m.f()`,
`import pkg.mod` + `pkg.mod.f()` and `from pkg import mod` + `mod.f()` hash exactly the same
way: only the definitions the step uses, never the whole module.

The full rules for the definition, which helpers are followed and how precisely, which
decorator arguments count, and what is not followed, are in [The Run Hash](/reference/hashing/).

## Cached, stale, evicted, unsynced

A result is a row in `.barca/metadata.db` (the run hash it was computed under) plus an artifact
file. `barca status` names the state each node is in; the table of states and reasons is owned
by [barca status: Cache state](/reference/cli/status/#cache-state). In short: `cached` is served; `stale` runs again, because
the run hash moved (`changed`, `upstream_stale`), the last attempt failed (`failed`), or the
recorded file is gone and something needs to read it (`artifact_missing`, or `evicted` when the
cache size limit deleted it, [Disk Use](/reference/disk/); a copy the artifact store holds is downloaded instead
and is not stale); `unsynced` is cached but not where it should be, and the next `get` repairs
that without running a step ([Remote Storage](/reference/remote-storage/), [Server Mode: a Shared Ledger and --server](/reference/server-mode/)); `blocked` keys wait
on failed keys of an input ([Partitions](/reference/partitions/)). A missing or evicted artifact that nothing
needs to read leaves the node `cached` ([Run Reports and Missing Artifacts: A cached result whose artifact is missing](/reference/artifacts/#a-cached-result-whose-artifact-is-missing)).

Store availability reported by inspection can reuse a cloud observation for five minutes.
Local file and plain-directory-store identity changes invalidate digest evidence immediately.
Inspection shape/digest evidence is bounded separately from the ledger; required reads and
ledger publication still verify directly ([Remote Storage: Inspection cost and observation window](/reference/remote-storage/#inspection-cost-and-observation-window)).

## What a run reports, and missing artifacts

What `get` and `run` report per step (status, reason, timing, byte checks against an earlier
result), and what happens when a cached result's file is gone, are in [Run Reports and Missing Artifacts](/reference/artifacts/).

## Which result a run read

A step a run takes from the cache writes no row: `barca.materializations` and
`barca history RUN_ID` hold what a run computed. To see what every step and partition key of a
run resolved to, computed or cached, ask the run (experimental, 0.64.0):

```bash
barca history 7f30b3e9 --keys                        # every step and key: status, run hash, artifact
barca history 7f30b3e9 --keys --node scored --json   # one node, one JSON object per line
```

```text
pipeline.py:scored[key=k0]  cached  d3029e1c8ca0  .barca/artifacts/pipeline.py--scored/d3/d3029e1c....json
pipeline.py:upstream  cached  6b1c3fb71c74  .barca/artifacts/pipeline.py--upstream/6b/6b1c3fb7....json
```

With `--json` each line is one object, written as it is read, so the lines of a node of
100,000 keys are never all held:

```json
{"type":"run","run_id":"7f30b3e9","status":"success","recorded":true}
{"type":"key","node_id":"pipeline.py:scored[key=k0]","node":"pipeline.py:scored","partition":"key=k0","status":"cached","run_hash":"d302...","artifact":".barca/artifacts/pipeline.py--scored/d3/d302....json","format":"json","size_bytes":26,"content_hash":"aec5...","computed_by":"5e83f8dc9fe0","computed_at":"2026-12-25T02:34:26.320Z","exact":true}
{"type":"node","node":"pipeline.py:scored","partitioned":true,"keys":"recorded","expected":3,"listed":3,"computed":0,"cached":3,"skipped":0,"failed":0,"unknown":0,"exact":true}
```

The rule: a `run_hash`, `artifact`, `content_hash` or `computed_by` on a line is the one the
run used. Where that cannot be told any more, the line says `unknown` and gives none.

- A `key` line is one step or partition key. `status` is `computed` (this run wrote the
  result), `cached` (it read the result an earlier run wrote: `computed_by` is that run),
  `failed`, `skipped` (a task's `barca.Skip`) or `unknown` (below). `node_id`, `partition`,
  `run_hash`, `artifact`, `format`, `size_bytes` and `content_hash` are those of the same
  row in `barca.materializations`.
- A `node` line follows the node's keys: how many keys the run had (`expected`), how many are
  listed (`listed`) and with which status (`computed`, `cached`, `skipped`, `failed`,
  `unknown`), and `exact`: every key the run had is listed with the result it resolved to,
  and nothing else is.
- Lines are in node order, then key order. `--node NAME` (a function name or a node id)
  narrows them to one node; a node a recorded run did not have is exit 2.

A run on earlier code is the case this is for. After version A, version B and A again, the
last run computes nothing and reads A's results, while the newest result of every key, which
is what `barca sql` and `barca.materializations` show, is B's. `--keys` on the last run lists
A's artifacts, with `computed_by` naming the first run. It still does after a later
`--refresh` computes A's run hashes again: a step whose output differs each time it runs
(a timestamp, a random draw) then has two results at one run hash, and the earlier run is
listed with the one it read.

What is recorded, and when the answer is exact:

- A successful run records the highest result id when it opened and, once for all the runs
  that resolved alike, its nodes, the keys each had, and the keys that resolved to something
  other than their step's newest result then (`specs/interfaces/metadata-schema.md`, "What a
  run resolved to"). No row is written per cache hit: a warm run over many keys adds two
  values to its own row.
- `recorded: false` on the `run` line: the run did not succeed (`reason:
  "run_not_successful"`), or it ran on barca before 0.64.0, against a server's ledger, or the
  metadata trim cleared its record (`"not_recorded"`). Only the steps the run computed are
  listed then, and there are no `node` lines. Such a run did not record which nodes it had
  either: `--node NAME` with a name that matches none of the steps it computed prints the
  `run` line alone and exits 0.
- Which keys a node had: the run recorded them (`keys: "recorded"`), once for every run and
  node with the same keys, so a key that has left the node's partitions is not listed. A run
  that decided a selection (`--partition`, a refresh) recorded the keys it decided
  (`"listed"`).
- `keys: "counted"`: the run could tell how many keys the node had and not which (for
  example, the output of its partition source could not be read when the run was recorded).
  The keys listed are then those with a result up to the run. When their number is not the
  number the run counted, a key that had left the node is among them with its last result:
  every `key` line of the node then has `exact: false` (a `?` after the status in the text
  output), and so has the `node` line.
- `unknown`: the run had the key, and which result it resolved to cannot be told. The
  metadata trim has since deleted a result of that step (one superseded and evicted,
  [Disk Use](/reference/disk/)), which may be the one the run read or the one it computed, so the
  result still recorded is not known to be the run's; or a `--refresh` of the step was
  running while this run started, and the history does not say whether the run read the
  step's result before the refresh set it aside. No run hash or artifact is given, never
  another result's. A database trimmed by barca before 0.64.0 after such a run has no note of
  what was deleted: do not mix the two versions on one database if you rely on this.
- Two runs at once: a result another run wrote while this run was running, and that this run
  took from the cache, is listed as the newest result at its run hash when this run ended. If
  a third run computed the same run hash again in between, that is the later of the two.
- An artifact path is where the result was written. The file may have been evicted since
  ([Disk Use](/reference/disk/)); `--keys` does not check. Results of one step at one run hash are one
  file: after a refresh computed a run hash again, the file holds the refresh's bytes, and
  `content_hash` on the line is still that of the result the run read.
- It reads this machine's metadata database: it takes `--env`, and `--server` is refused.
- Memory: the lines are written as they are read, but the run's record is read whole: its
  nodes, the keys of one node at a time, and the keys that resolved to an older result.
  Measured at 100,000 keys of one node: a peak of about 60 MiB for a warm run, and about
  100 MiB for a run whose every key resolved to an older result.

To compare two runs in one query, read them from `barca.resolutions` in `barca sql`: the
same lines as rows, for the runs the query names ([barca sql: Which result a run read](/reference/cli/sql/#which-result-a-run-read)):

```bash
barca sql "select node_id, b.status, b.artifact, a.status, a.artifact from barca.resolutions b join barca.resolutions a using (node_id) where b.run_id = '5e83c4e99b20' and a.run_id = '5e83f00377f8'"
```

The table reads one metadata database. For runs in two of them (two environments, two
machines), write each run's lines to a file and join the files:

```bash
barca history 5e83c4e99b20 --keys --json | gzip > a.ndjson.gz
barca history 5e83f00377f8 --keys --json --env staging | gzip > b.ndjson.gz
barca sql "select node_id, a.status, a.artifact, b.status, b.artifact from read_json_auto('a.ndjson.gz') a join read_json_auto('b.ndjson.gz') b using (node_id) where a.type = 'key'"
```

## Incremental runs

A normal `get` or `run` reuses previously validated freshness before expanding partition
keys. When one sensor key changes, only that key's affected chain needs new cache decisions;
unchanged keys remain cached. Target selection plans only the target's dependency cone.
This works with the usual DAG workflow and needs no flag or batching setting.
If a key returns to an older input value, its earlier cached result remains selected on
later unchanged reads. Historical selections are bounded; larger sets use normal cache
validation. Upgrading the freshness-proof format also causes one normal validation.

The first run validates the full requested graph. Code, declared environment, partition
membership and upstream changes invalidate the affected evidence; a refresh forces normal
validation. A result another run records (another command, a schedule's run on a server, a
failed run, a ledger client) invalidates the evidence of its node and of everything that reads
it, directly or through other nodes: the next run decides those through the cache. The rest
stays valid, so a run after an unrelated one decides no more than a run after its own. A sensor
poll is a recorded result: another run that polls a sensor invalidates everything below it.
Missing artifacts needed by active work or returned values are recovered through the usual
cache path. Freshness does not promise that unused artifact files still exist.

A sensor returning every key still discovers and compares every key. A changed `collect`
consumer still reads all its inputs, and returning every small partition value requires
loading those values. Compound partition changes and local execution against a remote
server's ledger use normal validation. Batching controls function calls independently.

## Disk use

`.barca/` has an eviction target (`[cache] max_size`, default 10% of its filesystem) and `barca gc`
works toward it after every run; what counts, what is evicted in which order and how the
metadata database keeps to its share are in [Disk Use](/reference/disk/).

## Environments

`--env <name>` (or `BARCA_ENV`, or `default_env` in `barca.toml`, else `default`) fully
separates cache, artifacts, history and its backups. Use it for dev/staging/prod isolation.

`get` and `run` print the environment and artifact store they use once at startup, on
stderr, when the environment comes from `default_env` in `barca.toml` or an artifact store is
configured, so a one-off command on a box set up for another environment says so:

```
[barca] env prod (default_env in barca.toml); artifact store local (.barca/envs/prod/artifacts)
[barca] env dev (--env); artifact store s3://bucket/proj/dev/artifacts
```

The source in brackets is `--env`, `BARCA_ENV`, `default_env in barca.toml` or `built-in
default`. Credentials and signed URI queries are redacted. The line is never on stdout, so
`--json` output is unchanged. With neither setting, nothing is printed. `serve` always prints
the line, with `; metadata <path> (db format <n>)` added ([Scheduling With Cron](/scheduling/), "The metadata
DB at startup").

On a machine with more than one environment (`.barca/metadata.db` for `default`, and each
directory of `.barca/envs/`), a command that names none with `--env` or `BARCA_ENV` prints one
note on stderr naming the environment it uses and the ones there are, in every output mode
(stdout and `--json` are unchanged):

```
[barca] note: no --env given, so this uses env staging (default_env in barca.toml); this project has 2 environments (prod, staging). Pass --env NAME or set BARCA_ENV; require_env = true in barca.toml (or BARCA_REQUIRE_ENV=1) makes it required
```

`require_env = true` at the top level of `barca.toml` (or `BARCA_REQUIRE_ENV=1`, which beats
it; `BARCA_REQUIRE_ENV=0` turns it off) makes the environment required: every command that
reads or writes one (`get`, `run`, `status`, `history`, `logs`, `stats`, `sql`, `gc`, `state`
and `serve`) exits 2 without `--env` or `BARCA_ENV`, naming the environments there are, even
when `default_env` is set, and `barca doctor` reports it as a failed `environment` check.
`plan`, `list` and `docs` read no environment and are not affected.

```bash
BARCA_REQUIRE_ENV=1 barca history --env prod   # what a box that requires --env accepts
```

## Where things live, concurrent runs, killed runs, upgrading

The project root, the `.barca/` directory, several barca processes in one project, what a run
records while it goes and after it is killed, and what an upgrade recomputes are in
[Where Things Live](/reference/layout/).

## Read completed results without running

`barca get total pipeline.py --cached-only` reads the latest successful materialization
recorded in the selected environment, even when stale. It does not import pipeline source,
execute sensors/assets/tasks, enqueue or record a run, publish results, retry pending uploads,
or consult a server's remote ledger. Ordinary `get` is unchanged.

Lookup is disk, then the configured artifact store, then a typed miss. Use
`barca get total pipeline.py --cached-only=local` for disk only: no store calls, including
metadata probes. `--local` still selects this machine; `--server` asks the server to perform
these same tiers on its own records, disk and store. The cache-only tier is independent of
where the command runs. `barca.get("total", "pipeline.py", cached_only=True)` returns the
value; `cached_only="local"` chooses the strict tier.

JSON contains `outcomes` for every selected node/key and `final_output` in the requested
output mode. A hit reports `node`, `partition` (null when unpartitioned), `run_hash`, `format`,
`size_bytes`, `path`, `fresh`, and `source` (`disk` or `store`). Freshness uses static source
and recorded inputs, not live sensor values. Failed/in-progress attempts never replace the
latest success. A miss reports `status: "miss"` and `reason`: `never_run`, `evicted`, or
`not_fetched` when local-only excluded a recorded store copy. Any miss fails the whole call:
exit 1, stderr kind `cache_miss`, and Python `barca.CacheMiss` with `outcomes` and `missing`.
No automatic fallback starts work. Authorization, transport, filesystem, size and hash errors
are infra failures (exit 3), never misses. An absent object in a reachable store is evicted.

`--partition` selects only those keys, including explicit keys with no recorded success.
Literal domains can discover never-run keys; dynamic expressions are not evaluated. Without
complete explicit coordinates, dynamic domains use only recorded keys. An undiscoverable
empty domain requires explicit coordinates. A selection never starts work to discover keys.

Reads retain a completed inode in process-owned staging while validating and reading it;
GC protects that active read for the process lifetime, including reads longer than five minutes.
Across filesystems, a private copy from one open source handle replaces the hard link. Path output names an immutable
local cache reference under `.barca/sql-cache/`, subject to GC after its five-minute read grace;
it is not a permanent lease. `path_scope: "server"` identifies paths on the server, which a
remote caller may not access. Use `-o value` for remote JSON values or `-o url` for a signed
cloud object URL. URL output never uploads missing objects and cannot be combined with
`--cached-only=local`, since signing can contact storage. Both tiers update last-read times;
fetched files and retained references count toward the cache's disk budget.

Cache-only conflicts with refresh, dry-run, batch, queue and allow-paused flags. It does not
honor pins as an alternative version: its answer is always the latest success. Content digests
in the answer, bounded remote binary access and results recorded only by another machine
remain outside this first version.

Cached value access accepts JSON/parquet/CSV and pickle representations made only of plain
Python data. Pickle globals, custom classes, reducers, extension/persistent references and
reconstruction hooks are refused before unpickling, with infra reason
`cached_value_unsupported`. This includes library-class pickles that need reconstruction;
use an artifact path or a data format such as parquet. Path access still returns the verified
artifact. No fallback imports project source or runs a normal get. Ordinary get's pickle
reader is unchanged.
### Refreshes across a server restart

`--refresh-all` and `--refresh` require a matching successful materialization recorded at or
after the request was accepted. The acceptance time survives a drain/restart: completed
assets and partition keys are reused, including results another run computed after acceptance.
A new request gets a new acceptance time. Older results or changed run hashes still compute;
selective cascade and cutoff rules are unchanged. A fully cached step satisfied by that
boundary has reason `refreshed_by_this_run`. Tasks outside ticks can repeat, including side
effects; this is not an exactly-once guarantee. See [Operating barca serve](/reference/serve-ops/).


### Failed refreshes and cache-aware retries

Before a refresh executes, successful results older than its acceptance time in the planned
refresh scope become ineligible for ordinary cache reuse. This includes downstream steps
that a failure prevents from running. A cache-aware retry therefore computes the missing
results from the refreshed inputs instead of reviving pre-refresh successes, even after a
restart or another failed retry. New successes remain reusable.

Partition selection, cutoff boundaries, held nodes and explicit pins still constrain the
scope. `--no-cascade` and consumers outside the requested cone remain unchanged. Historical
rows stay available for inspection and explicit pins. Against a remote ledger, the server
must acknowledge invalidation before computation starts; upgrade an older server that does
not support it. Ordinary cache reads do not need this handshake.

See also: [Disk Use](/reference/disk/), [Where Things Live](/reference/layout/), [Remote Storage](/reference/remote-storage/), [Output Formats and Types](/reference/types/),
[Partitions](/reference/partitions/), [barca status](/reference/cli/status/), [Server Mode: a Shared Ledger and --server](/reference/server-mode/), [CLI Contract](/reference/cli-contract/).

---

*The same text is in your terminal: `barca docs cache`.*
