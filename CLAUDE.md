# CLAUDE.md

This file provides guidance to Claude Code when working with this repository.

## Architecture

Barca is an invisible asset orchestrator — a Rust binary that parses Python source
files, builds a DAG, generates execution plans, and dispatches work to a Python runtime.
Users install a single package (`barca`) that provides both the CLI binary and Python
stubs for decorators.

### Workspace structure

```
Cargo.toml              ← Rust workspace root
crates/
  barca-model/          ← Shared vocabulary: ids, values, the graph (`ir` node types, the `dag` container), hashes, time, `term` (outln!/errln!), barca.toml config
  barca-python/         ← The Python frontend: project files in, a `Dag` out: parser, decorator args, fingerprints, link, load
  barca-compile/        ← Planning: a `Dag` in, an `ExecutionPlan` out: targets, selection, planner, partition expansion (`dispatch`)
  barca-db/             ← The metadata database (`.barca/metadata.db`, libSQL): schema, owners of every write
  barca-proc/           ← Child processes (`helper_proc`), the guard that stops the workers of a killed coordinator (`worker_guard`) and the framed socket protocol they speak (`protocol`)
  barca-engine/         ← The per-step scheduler and its loop: coordinator, I/O loop, the `runtime` contract the loop drives and the Python worker pool behind it, wire tables. No database
  barca-store/          ← Storage: transfer, gc, backup, ledger, pins, pauses, the run queue's rows; the leaf types (`results`, `envelope`, `text`, `http`)
  barca-decide/         ← Decisions: cache and freshness verdicts, plan reasons, the dry-run prediction, sizing, schedules
  barca-run/            ← The run orchestrator (`execution`, `persist`, `commands`, `telemetry`): the one crate that drives barca-engine and records a run
  barca-analysis/       ← Read models over what was recorded: status, health, causes, estimates, rollup, run explanations
  barca-service/        ← One operation per command (`queries`, `loaded`, `served`, `report`, `outcome`, `sql`); the one crate the hosts import
  barca-cli/            ← CLI binary (the `barca` command)
    docs/               ← The manual: markdown topics embedded in the binary (`barca docs`)
  barca-server/         ← `barca serve`: axum HTTP API, cron scheduler, file watcher, embedded UI
ui/                     ← The web UI (React, TypeScript, Vite); its build output is compiled into barca-server
specs/                  ← Behavioral/interface contracts, design models and unapproved proposals (README.md is the index)
docs/engineering/       ← Non-normative architecture plans, rationale and discussion handoff
DIRECTION.md            ← What barca is, standing non-goals, what is being worked on now
python/barca/           ← `ls python/barca` is the truth; one line each:
  __init__.py           ← No-op decorator stubs (identity functions), `__version__`, the public names
  api.py                ← The Python API: `barca.get()`, `barca.sql()`, `barca.signed_url()`, `BarcaError`
  client.py             ← `barca.Client`: a thin HTTP wrapper over a running `barca serve` (deprecated aliases)
  __main__.py           ← Entry point for `python -m barca` (delegates to `_worker.main()`)
  _worker.py            ← Daemon worker (invoked by Rust as `python -m barca._worker --daemon`): runs steps
  _capture.py           ← A step's stdout/stderr capture, line by line, for the coordinator
  _rss.py               ← Peak memory (RSS) of a step, Linux only
  _lru.py               ← The in-process artifact LRU a worker reads inputs through
  _signals.py           ← Signal policy in a worker: what Ctrl-C and SIGTERM interrupt
  _failure.py           ← How a failed step is reported: its phase, traceback and message
  _skip.py              ← `barca.Skip(reason)`: a task's recorded no-work outcome
  _runtime.py           ← Socket communication with the coordinator; `PROTOCOL_VERSION` lives here
  _wire.py              ← Compact wire tables: only metadata and artifact references cross the socket
  _batch.py             ← Batched partitions (RFC-0013): one call computes several keys, each written and reported on its own
  _batch_slices.py      ← Native table views over contiguous partition-key runs
  _branches.py          ← How a `parallel()` branch's return value gets back to its caller
  _artifacts.py         ← Serialization: json, pickle, parquet, CSV format detection + I/O, staging
  _storage.py           ← Storage backends: local filesystem and fsspec object stores
  _packs.py             ← Packed results: read a result `barca gc` moved into a pack file (never writes one)
  _range_cache.py       ← The range-read cache filesystem over a store (bounded, evicted as leftovers)
  _signing.py           ← Signed URLs for S3, GCS and Azure (`barca.signed_url`)
  _transfer.py          ← Artifact transfer helper (local dir ↔ remote store, background)
  _transfer_requests.py ← The transfer helper's open requests: one reply each, the attempt timeout's watchdog
  _transfer_lanes.py    ← The transfer helper's other processes (`--lane`) sharing its small uploads, their framing
  _state.py             ← Metadata backups in the store, store checks for `barca status` (RFC-0009)
  _sinks.py             ← Dataset sinks: `sink("exports/scored/", asset=scored)` writes a Hive-partitioned dataset
  _duckdb.py            ← DuckDB connections for steps that take or return relations
  _sql.py               ← `barca sql`: invoked by Rust as `python -m barca._sql`
  _sql_server.py        ← `POST /sql/query`: the server's one DuckDB helper, `barca.*` tables only, no file access
  _sql_tables.py        ← barca's own tables in DuckDB, shared by `_sql` and `_sql_server` (reads no file)
  _value.py             ← `barca get -o value`: invoked by Rust as `python -m barca._value`
  _cached_value.py      ← Cached-only value reads (`barca.get(cached_only=True)`, `_value`): data pickle opcodes only, no project imports
  _inspect.py           ← Artifact shape for `barca status`: `python -m barca._inspect`
  _inspection_cache.py  ← Disposable, bounded inspection evidence (never used by execution)
  _doctor.py            ← `barca doctor`'s finite prerequisite probe (no pipeline imports)
  _identity.py          ← Credential context and principal identity, never credential values
  _source_import.py     ← Import user code exactly as on disk, never from a stale `.pyc`
  _source_observation.py← Compare producer-owned JSON snapshots without copying source into Rust
  _dedupe.py            ← Collapse repeated library warnings in a worker
  _telemetry.py         ← Python spans for a step inside the step's own Datadog trace
  _lifeline.py          ← A helper process must not outlive the coordinator that started it
  _helper.py            ← The envelope of the `python -m barca._x` helpers: request, stdout guard, lifeline, exit
  _vendor/              ← Pinned upstream code (PyPA `packaging`, unmodified; `_vendor/README.md`), imported lazily by `_doctor` only
  py.typed              ← PEP 561 marker
pyproject.toml          ← Maturin build config (binary + Python stubs in one wheel)
```

Crate dependencies point one way (`crates/barca-service/src/layering_tests.rs` checks the
manifests; `docs/engineering/crate-split-2.md` has the graph): barca-python, barca-compile,
barca-db and barca-proc use barca-model and not each other; barca-engine uses barca-compile and
barca-proc, never barca-db; barca-store is above barca-db and never uses barca-engine;
barca-decide is above barca-store; barca-run (drives the engine, records the run) and
barca-analysis (reads) are above barca-decide and never use each other; barca-service uses all
of them; barca-cli and barca-server use only barca-service, which re-exports what they name
under its own paths (`barca_service::config`). The lower crates do not re-export each other: a
module of barca-run names `barca_decide::cache`. barca-db, barca-store and barca-run link
libsql; barca-decide and barca-service only in tests. barca-store, barca-decide, barca-analysis,
barca-compile and barca-run use the Python frontend in tests only, and barca-engine not at
all: they take a `Dag`, or a function of the frontend from barca-service where a value read
beforehand would change what is read and when (barca-store's gc is handed the reader of
`Manual` nodes, `gc::ManualNodes`; a run its loader, that reader and the `batches_by` label
evaluator, `barca_run::execution::Frontend`, which `barca_service::commands` fills in; the
engine's `batch` the label evaluator, `batch::Labels`). A command that starts from files
loads it in barca-service (`loaded`).

Cargo checks nothing between the modules of one crate, so each crate with an order keeps it in
a test built on `barca_model::source_scan::module_graph`: rows in barca-store, barca-decide,
barca-run, barca-analysis, barca-compile and barca-python (`src/layering_tests.rs`: a module
names only the rows before its own; a new module gets a row), and the size of the largest
module cycle, which is 1 (no cycle) and may not grow, in barca-service.

Inside barca-server the modules are in rows too (leaf, the stateful parts, `state`, views,
`runs`, `scheduler`, route families, `routes`: `docs/engineering/server-layering.md`);
`crates/barca-server/src/layering_tests.rs` checks them, and its `ALLOWED` list is empty. A new
module gets a row there; a handler takes the sub-state it uses (`State<Reads>`), not `AppState`.

### How it works

1. **Rust coordinator** (`barca get <file.py>`):
   - Parses Python using ruff's AST (no import, pure static analysis)
   - Builds a petgraph DAG from `@asset`/`@sensor`/`@task` decorators
   - Generates a tiered execution plan (JSON)
   - Persists plan + results to local SQLite-compatible libSQL database (`.barca/metadata.db`)
   - Maintains a pool of stateless Python workers and a global ready queue
   - Rust assigns one task at a time to idle workers via Unix domain socket (UDS)

2. **Python worker** (`python -m barca._worker`):
   - Stateless: connects to the coordinator's UDS and receives one task at a time
   - Imports user modules via `importlib.util.spec_from_file_location`
   - Executes the task, serializes results to artifact files (json/pickle/parquet)
   - Reports results back to Rust via the Unix domain socket protocol
   - For `parallel()`: coordinator freezes the caller (SIGSTOP), spawns a replacement,
     adds children to the ready queue; on completion resumes the caller (SIGCONT) and stops
     the next worker that has nothing leased
   - No DB access — Rust owns all persistence
   - Artifacts are always local; with a remote store, `python -m barca._transfer` (one per run,
     driven by `transfer/` over its own UDS) uploads them in the background and fetches
     cache hits this machine lacks (evicted locally, or recorded by a server's ledger) before
     they are read. The store is this machine's backup and read-through cache; sharing means a
     server (`barca docs server-mode`)

3. **Python stubs** (`from barca import asset, ...`):
   - Pure no-ops — decorators return the function unchanged
   - Exist for IDE autocomplete, type checking, and so user code runs standalone

### Dependencies

- **Rust**: ruff_python_parser (AST), petgraph (DAG), libsql (local DB), serde/serde_json, sha2, toml (barca.toml config)
- **Python**: no runtime dependencies (stdlib only; pyarrow optional for parquet; fsspec + adlfs/s3fs/gcsfs optional for remote artifact storage via the `azure`/`s3`/`gcs`/`remote` extras)
- **Build**: maturin (packages Rust binary + Python stubs into one wheel)

## Commands

```bash
# Build (development)
cargo build --release
maturin develop --uv --profile fast --extras test  # active .venv; ~40s cold, seconds after an edit (no LTO)
maturin develop --uv --release --extras test       # release profile (fat LTO), what wheels ship

# Run
.venv/bin/barca get <file.py>
.venv/bin/barca plan <file.py>   # emit plan JSON only

# Tests
cargo test

# Before pushing: CI's always-on gates locally (changelog, specs, prek hooks incl. pinned ruff
# and ty, clippy -D warnings, the Rust tests the diff can affect, rebuild the venv's barca if
# Rust changed, Python tests picked from the diff), with a pass/fail summary. Exit 1 if any
# step failed.
scripts/check-fast.sh                # --python-all for the whole Python suite, --no-python,
                                     # --rust-all for every Rust test
BARCA_POOL_SIZE=2 scripts/check-fast.sh   # reproduce CI-only worker-pool failures

# Benchmarks
benchmarks/trivial/bench.sh 10
benchmarks/chain_100/bench.sh 5
```

## Design principles

[DIRECTION.md](DIRECTION.md) states what barca is, the standing non-goals and the current
priorities; the pinned Direction issue on GitHub mirrors it. Check a new feature against it before
filing an issue.

1. **Invisible** — the orchestrator should add zero perceptible overhead
2. **Static analysis** — extract source without imports. The resolver evaluates nonliteral
   partition key expressions and computed batch groups in an importable project subprocess
   (RFC-0013); literal keys and groups are read statically. Evaluate `batches_by` only for
   keys that need to run. Keep planning imports within these documented resolver operations.
3. **Rust for planning, Python for execution** — each does what it's best at
4. **Single install** — `uv add barca` gives users everything
5. **SQLite for persistence** — Rust owns the DB through local-only libSQL; Python has no DB access
6. **Artifact-based data passing** — serialized files (json/pickle/parquet) between worker batches
7. **Run-hash-addressed artifacts** — `{artifacts}/{asset}/{hh}/{run_hash}{ext}`; with a store, the metadata DB is backed up to it (`barca state restore` puts a copy back) (see site/src/content/docs/reference/config.mdx and site/src/content/docs/reference/remote-storage.md, published at https://barca.sh/reference/config/ and https://barca.sh/reference/remote-storage/)

## CLI and manual are part of every feature

The CLI must be usable by humans **and** AI agents without leaving the terminal. Any change to a
command, flag, decorator, output format, or caching behavior ships with all of:

1. **Concise help and complete examples** — keep subcommand `--help` to syntax, concise flag
   descriptions, up to three common examples and manual pointers. Put the full runnable example collection
   behind `--examples` (`after_long_help` in `crates/barca-cli/src/args.rs`); a new flag gets
   an example there. Put detailed semantics and output contracts in the matching manual topic.
2. **The manual** — the matching topic in `crates/barca-cli/docs/*.md`, embedded by
   `crates/barca-cli/src/docs.rs`. New topics go in `TOPICS` and must be linked from
   `overview.md` (or `examples.md`). The files live inside the crate so they ship in the sdist.
3. **Machine-readable output** — results as JSON on stdout (inspection commands take `--json`),
   progress and errors on stderr, exit codes 0 ok / 1 a step failed / 2 usage error / 3 barca infra failure / 130 cancelled
   (see `barca docs contract`).
4. **Site docs** (`site/src/content/docs/`) and the README CLI table.
5. **The CLI contract** — `crates/barca-cli/docs/contract.md` (`barca docs contract`) and its
   snapshots. A change to the surface (a command, flag, environment variable, exit code, JSON
   output key or type, the stderr error envelope, an `--agent` line) updates, in the same PR, the
   snapshots (`scripts/update-cli-snapshots.sh`: `--help` in `crates/barca-cli/snapshots/help/`
   and `--examples` in `crates/barca-cli/snapshots/examples/`,
   JSON schemas in `python/tests/snapshots/cli_contract/`, and the generated tables in
   `contract.md`) and the hand-written parts of `contract.md` (stable vs experimental; a new
   experimental flag or command also goes in `EXPERIMENTAL` in `crates/barca-cli/src/contract.rs`).
   Review the snapshot diff: it is the contract change.
   - **Pre-1.0**: breaking changes are allowed, with a minor bump and a "Breaking" line in the
     release notes naming the change and its replacement.
   - **From 1.0**: changes are additive only (new commands, flags, keys, enum values). A
     deprecated flag keeps working for at least one minor release and prints a warning on stderr
     naming its replacement.

CI guards these: `cargo test -p barca` parses every `barca ...` line in concise help, `--examples` and
manual topics against the real CLI, and requires help text on every flag and examples on every
documented command; `python/tests/test_docs_examples.py` executes the manual's example pipelines
and asserts what the text claims. `cargo test -p barca` (`crates/barca-cli/src/contract.rs`) and
`python/tests/test_cli_contract.py` fail on any surface change that the snapshots and
`contract.md` do not reflect. Document behavior you have run, and state known limitations
plainly (e.g. `--partition` skips a `collect()` fan-in over the selected keys instead of
computing it over some keys) rather than describing intended behavior.

## Output and decorator arguments

`crates/barca-python/src/decorator_args.rs` is the shared list of accepted decorator/helper arguments.
Its tests keep Python stubs and documentation tables in sync. Use `outln!` / `errln!` for
lines, or `term::stdout_str` / `stderr_str` for rendered chunks; direct print macros are denied
by Clippy. Use `term::child_output()` for uncaptured child streams and `term::exit` to drain
child output before exiting.

## Git workflow

Trunk-based: `main` is the integration branch — always green, but not necessarily
released. Merging to main publishes no package (only pushing a `v*` tag does); a merge that
changes `site/` or `CHANGELOG.md` redeploys barca.sh.

- **Always use worktrees** for local development work — see [AGENTS.md](AGENTS.md):
  `scripts/new-worktree.sh <slug> [type]` creates `.worktrees/<slug>` on `<type>/<slug>` off
  origin/main, builds into the tree's own `target-local/` (never the trunk `target/` shared
  between trees) with sccache sharing compiled dependencies when installed, and sets up
  `.venv`; `scripts/remove-worktree.sh <slug>` reaps the tree's processes, deletes
  `target-local/` and removes the tree and its branch when the task is done (orphan trees eat
  disk)
- **Topic branches**: one per issue, branched off main, PRed straight into main
- **Merging**: through the merge queue. The `protect-main` ruleset allows **squash merges
  only** and requires `CI / test` and `CI / backends`, on the PR's head and again on the merge
  group (the queued PRs on top of main, `merge_group` in `.github/workflows/ci.yml`). Queue a
  green PR with `gh pr merge <n> --squash --auto` (or "Merge when ready"); do not rebase or
  update branches by hand to keep them up to date with main, the queue tests each PR against
  the main it will land on. To ship several PRs as one release, combine them on one branch, run
  CI once, and squash-merge it with a body that lists each PR and the issues it closes.
- **What CI runs**: three tiers. A PR runs the fast set (`checks`: the CHANGELOG and
  specification checks and the prek hooks of `prek.toml`, so ruff, ruff format, ty, cargo fmt,
  the version sync and `uv lock --check` gate every PR; `clippy`; `changes`) so it enters the
  queue within about a minute. A merge group runs the merge tier, which gates the merge: the
  fast set plus the Rust tests the diff can affect (and the UI's generated types against Rust
  when a crate that exports them changed), the wheel, the quick Python subset in
  `scripts/fast-tests.txt` and `perf` (the performance budgets, `scripts/perf-gate.py`),
  about two minutes. The merge tier does not run the whole Rust workspace:
  `scripts/ci-rust-tests.py` selects the crates that own a changed file, the crates that
  depend on them (from `cargo metadata`) and the tests that read a changed file from outside
  their crate (its `READERS` table: site pages, specifications, UI fixtures, the guards that
  scan every crate), runs no Rust test for a diff that can affect none, runs everything for
  the root manifest, `Cargo.lock`, `.github/workflows/ci.yml`, `.github/actions/`, `python/barca/` or a path it does not know, and
  prints the reason for each crate in the `changes` job. A Rust test that reads a file outside
  its crate must be listed in `READERS` (`scripts/test-ci-rust-tests.py` fails otherwise).
  `scripts/check-fast.sh` runs the same gates locally, with the same Rust selection
  (`--rust-all` for the whole workspace) and the generated types when a crate that exports
  them changed (about 3 min the first time in a tree, under 30 s after), except `perf`, and fails
  with one line when the tree has no `.venv` to run the Python tests against. A release runs
  the full tier: everything, the whole Rust workspace included, with integration, the UI
  checks, the proxy tests, the Python shards, the object-store
  emulator tests, the duckdb 1.x rerun and the real minute checkpoint test
  (`test_minute_checkpoints.py`, about 2 min), as the `release/v*` PR's own run and again in
  its merge group (head commit `chore(release): ...`); its `durations` job uploads the suite's
  per-file durations, which `scripts/release.sh` merges into `scripts/ci-test-durations.json`.
  A PR labelled `ci-full` runs the full tier too. A site-only diff (`site/**`, optionally
  `CHANGELOG.md`) skips clippy, the wheel, Python and perf: its PR runs `checks` (which builds
  the site) and its merge group adds the Rust tests that read site pages
  (`scripts/ci-tier.py`). CI runs on GitHub's standard hosted runners (4 CPUs). No test
  runs on push to main: main only
  moves to a merge group's commit, which the queue has tested. The exceptions are the
  caches: `.github/workflows/ci-cache.yml` builds what CI's jobs build and saves the caches
  they restore (a run reads only the caches of its own ref and of main, so only a run on
  main can save one the others read), the
  site: `.github/workflows/site.yml` deploys barca.sh when a commit on main changes `site/`
  or `CHANGELOG.md`, and uploads a preview of a PR that does, linked in a PR comment
  (`CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID` secrets), and the release tag:
  `.github/workflows/release-tag.yml` runs on a push to main that changes `pyproject.toml` and
  tags a `chore(release): vX.Y.Z` commit. A failure the full tier finds
  on a release PR is in one of the PRs merged since the previous release. Details:
  `contributing/testing.md` on the site.
- **Release**: `scripts/release.sh X.Y.Z`, from the trunk on an up-to-date main
  (`--dry-run` does everything locally and stops before the push). It opens the PR with `gh`
  and first checks that the account gh acts as can push to the repository; when gh's active
  account cannot, run it as `BARCA_GH_USER=<login> scripts/release.sh X.Y.Z` (a `gh` shell
  function or alias is not seen by a script). It refuses a version not
  greater than the latest tag, an empty `## Pending`, or (pre-1.0) a patch bump when Pending
  has `### Breaking`; cuts `release/vX.Y.Z` off main in `.worktrees/release-vX.Y.Z` with only
  the version bump (crates/*/Cargo.toml, the barca entries in Cargo.lock and uv.lock,
  pyproject.toml, `barca.__version__`) and `## Pending` renamed to `## X.Y.Z (YYYY-MM-DD)`
  under a new empty `## Pending`; commits `chore(release): vX.Y.Z`, pushes, opens the PR and
  enables squash auto-merge. Tidy the Pending notes on main before
  running it. When the PR merges, `.github/workflows/release-tag.yml` tags the merge commit
  `vX.Y.Z` (checking it matches pyproject.toml) and dispatches the release workflow on the
  tag (wheels, GitHub Release, PyPI); a tag pushed with the workflow token does not trigger
  `on: push: tags`, so it starts `release.yml` by `workflow_dispatch` on the tag ref, which
  runs it exactly as a pushed tag would. If that workflow fails, tag by hand:
  `git tag -a vX.Y.Z -m vX.Y.Z <merge sha> && git push origin vX.Y.Z` (the tag-push trigger
  still works; the tagging workflow skips a tag that already exists). The `release/` prefix
  keeps branch and tag names from colliding, so `git push origin v<x.y.z>` and
  `git log v<x.y.z>..` are unambiguous. PyPI's simple index is
  cached by its CDN for up to 10 minutes, so a new version can be uploaded but not yet
  installable; the workflow's post-publish check waits for it.

## Boundary contracts

[specs/README.md](specs/README.md) inventories native boundary specifications and
conformance checks. A public boundary change must update its specification, executable
conformance and explanatory documentation in the same PR. Approved but unimplemented behavior stays explicitly labeled as intent; unapproved
alternatives live only in `specs/proposals/`. Behavioral owners follow the section structure
in the index; plans and rationale live in `docs/engineering/`. Do not describe RFC routes or
schemas as shipped. Existing
CLI contract/snapshot ownership remains in place.

## Commit messages

Use [conventional commits](https://www.conventionalcommits.org/): `type: description` or `type(scope): description`.

Types: `feat`, `fix`, `refactor`, `polish`, `doc`, `test`, `perf`, `remove`, `chore`.

Release notes are not generated from commits: `CHANGELOG.md` is their source. A change adds one
bullet under `## Pending` (`### Breaking`, `### Features`, `### Bug Fixes`, `### Performance`,
`### Removed` or `### Documentation`), and the release workflow publishes the version's
`## <version> (<date>)` section as the GitHub release body. CI (`scripts/check-changelog.py`)
fails a change that edits a released section (one whose `v<version>` tag exists), which catches a
stale branch's bullets merging into it; to fix released notes on purpose, add a
`Changelog-Fix: <reason>` line to a commit message.

## Versioning

Pre-1.0 — everything is unstable prototype work. Stay on `0.x.y` until the API and CLI
surface are genuinely stable and battle-tested.

- **Minor bump** (`0.x.0`): new capability area, new public surface (e.g. adding the HTTP API), or breaking changes
- **Patch bump** (`0.x.y`): iteration within a capability — bug fixes, polish, performance, refactors

Version must be consistent across `Cargo.toml` (workspace root + all crates) and `pyproject.toml`.
Bump all of them together in a single commit at the start of a release branch.
