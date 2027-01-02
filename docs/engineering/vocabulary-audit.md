# Barca vocabulary audit

Review of the 31 December 2026 draft against v0.65.0 (06c3f24f). The table describes
the branch after this change. Proposed rules and unanswered questions are evidence only. This audit is separate from the
[glossary](../../GLOSSARY.md) and the [contracts](../../specs/README.md).

## Decisions and implementation

| Rules | Evidence and disposition |
|---|---|
| P-1, P-2, A-1 | README now introduces a cached Python function and `get` first, including notebook use. `python/barca/__init__.py` leaves the callable intact. Default cache decisions live in `barca-decide/src/cache.rs`. |
| P-3–P-5, A-2, SE-1–SE-2 | Purity is a convention. Corrected the external CSV example to pass the observation itself. `@unsafe` is parsed, with no I/O warning to suppress. Graph validation rejects sensor inputs. A sensor may still be selected directly for observation. |
| P-6, P-9, D-4–D-6 | The graph and runtime interfaces are separate. Local graph documents can now run DuckDB assets directly with the DuckDB CLI and no Python worker. It supports keyed Parquet inputs, collection, ordering, batched calls and local file and Hive dataset sinks. A SQL batch executes the query per key in one process and caches each output independently. Submitted graphs may reference approved deployment SQL files. Remote storage can require Python helpers. The separate `sql` inspection command still uses Python. |
| A-3, S-1, S-3 | Terminal `SinkNode` declarations read producers and have their own publication identity. Python accepts `sink("out.json", asset=report)`. Stacked declarations are rejected. A graph document accepts top-level `sinks`. A local graph accepts a terminal `sink=PATH` target independently of sibling publications. The executor can fuse the write with computation or publish a cached artifact. A sink returns no data. |
| S-2 | `python/barca/_sinks.py` compares staged bytes with the destination across changes of run hash, including datasets. Comparison adds read traffic. Write-only destinations can reuse a local receipt for the last confirmed upload. This cannot detect external changes. Tests cover both settings of `cutoff` and changed bytes. The ledger stores a hash of the run and destination settings. |
| S-4, F-1–F-3 | With scheduling enabled, the server checks automatic assets outside explicit schedule coverage every minute. Pauses, in-flight runs and manual boundaries constrain refresh. Only explicit schedules start tasks. Eligible sinks follow fresh or cached producers. |
| S-5, G-5 | `server_only=True` restricts a destination to server execution. Local `get` defaults to sinks off. Servers publish by default. Python `sinks=`, CLI flags, configuration and the environment control run-wide publication. Q-1 and Q-2 were resolved after the draft. |
| T-1–T-3, R-1 | `check_data_edge` now rejects reading a task from another task as well as an asset or sensor. An underscore edge only sequences effects and passes `None`. A standalone task can run without inputs. No task result is cached for a subsequent invocation. |
| G-1–G-3 | `get` resolves targets, computes stale inputs and respects freshness. Assets, sensors and tasks default to `Always` in both Python and graph documents. Scheduled observations can be reused on the server. Explicit `--cached-only` remains an exception. |
| E-1–E-3, E-5 | `barca-service/src/evaluate.rs` checks every slice input before execution. The CLI, Python and HTTP paths reject missing inputs even with fresh, stale or pinned records. The manual covers validation and fuzzing. The existing scratch cache, pin and serializer checks, and server run history remain. This is not literally zero persistence. |
| K-1–K-4 | Static, Python-evaluated and upstream keys are separate forms in `PartitionSpec`. Per-key caching, batch calls, and subset selection exist. `execution/select.rs` now excludes upstream domains from both ordinary and incremental dataset pruning. Static list removal still prunes on a complete run. Automatic cleanup protects the latest result per upstream key without a store copy. Explicit GC can reclaim it. No new scale benchmark was run. |
| F-4–F-5 | Configuration now selects deployed execution for `get`, `run`, `list` and `evaluate` before discovery. `--local` and Python `server=False` bypass it. Without configuration commands stay local. Use `--server=project` to select the project socket. The server returns values or streams artifacts through the output route. Python can request every listed partition of a recent run by key. Larger domains require a selection. Inspection and administrative commands retain their individual routing rules. |
| F-6–F-8 | The managed workflow imports selected scalar or keyed JSON, Parquet, CSV and explicitly trusted pickle inputs from a server, computes locally and can publish into a local directory or hand selected partition keys and JSON, Parquet, CSV or copy-only pickle artifacts back over SSH with `barca.deploy publish`. The managed host validates the deployment and imported versions and writes the deployed sinks through its private socket without changing code or pins. A trusted operator can pull, inspect and patch a remote managed host over SSH. The host checks source integrity and activates the reviewed result bundle after replay. Managed servers reject legacy ledger writes and dynamic mutation. Ordinary `--ledger` checks graph identity on admission and writes without allocating deployment versions. |
| D-1–D-3, V-1–V-4 | `python -m barca.deploy` snapshots Python bodies, project helpers and the parsed graph. Definitions and inputs identify computations. Consumers always depend on asset bytes. Deployment numbers stay out of computation keys. |
| V-6–V-7, U-1–U-3 | The host serializes activation in SQLite per store. It checks the parent receipt including number and digest, validates graph, values and input versions, and stores the bundle and receipt together. A stale client must pull, reapply and rebuild. Exact retries return the original receipt. The managed server checks Python sources and configuration against the activated snapshot on graph loads. Source drift also blocks pulls and promotions. |
| O-1–O-3, N-2 | A release becomes the baseline. A trusted patch preserves IDs and kinds, can replace Python definitions and expires on the next release. The managed launcher locks the active generation. Activation copies state and relative outputs while offline and refuses removal of pinned assets. |
| N-1, N-3–N-5 | Persistent pins already select prior materializations, partition keys and uploaded values (`--from-file`). A parent can be pinned directly. New `pause sink=PATH` holds one declared destination without holding the asset. It uses the server pause registry, separately from version pins. `resume --all` also releases these holds. |
| Z-1 | `pause '*'` is a persistent graph-wide hold. `get` through that server returns the existing asset even across a restart and code edit. Missing data cannot be refreshed. Node, schedule and queue pauses remain distinct. |
| Tokens, submitted graphs | Project tokens authenticate server requests. `graph SOURCE --submit[=URL]` now submits the original UTF-8 document to `POST /dynamic`. It grants no new authority to supply code. |

## Conflicts and open questions

- **T-2, T-3** — the owner confirmed that underscore inputs may order task
  execution without supplying a result. Task values remain unavailable.
- **V-3, F-4** — the owner chose mandatory content identity. The earlier cache
  contract allowed run-hash dependencies. The execution contract also routed
  commands automatically to a detected socket, conflicting with local execution
  when unconfigured. Socket use now requires an explicit choice.

- **G-3** — the graph document contract previously defaulted sensors to
  `Manual`. Both frontends now default to `Always`. Explicit `Manual` sensors
  still poll on demand. Cache eviction protects the last observation independently
  of the label because an unchanged poll can omit its value.
- **D-5** — the graph document contract described batches and dataset sinks as
  unsupported. The DuckDB runtime and its integration tests already handle both.
  The contract now describes per-key query execution and dataset retention.

- **K-4** — the previous disk layout contract applied the same eviction
  protections to automatic and explicit cleanup. Under cache pressure an
  unrelated get could delete the only copy of a missing key. The revised
  contract protects the latest result for every upstream key during automatic
  cleanup because cleanup cannot run the source to infer membership. This
  may leave the cache above its size target.

- **Scope** — ordinary writable servers now snapshot the graph and loaded sources
  beside the metadata database. `GET /project/version` reports the durable
  graph number and digest. Read-only inspection never issues a number.
  Managed code activation remains opt-in on a single POSIX host. Activation requires a drain. The launcher can restart automatically with `--restart`.
  The [remote deployment design](../../specs/proposals/trusted-deployment.md)
  remains unapproved. The operator can execute arbitrary Python. No HTTP route
  accepts client code. This preserves the network boundary in `DIRECTION.md`.
- **A-3, S-3, E-2** — the previous [evaluation contract](../../specs/behavior/evaluate.md)
  rejected an asset if it had a sink. The revised contract permits computation
  and excludes every publication from the slice. Tests check both new computations
  and scratch cache hits locally and on a server.
- **Contracts** — evaluation now requires caller-supplied boundaries, upstream
  key disappearance retains publications and the graph and destinations can be
  held separately. All three changes have regression tests.
- **P-7, K-5, K-6** — automatic cache limits, static pruning and scratch reclamation
  exist. Keys contribute to cache identity. Status has no orphan label.
- **P-8** — checked manual and example snapshots for direct file, HTTP and table
  reads. Scheduling and partition examples use sensors. The CSV, warehouse and batched partition examples now pass sensor observations
  into assets. Retry examples use tasks to write attempt logs. The site API, configuration,
  scheduler and refresh examples now describe the new defaults. The search does not establish purity of arbitrary helpers.
- **S-6, R-2, Q-1–Q-2** — Barca tracks paths and formats for sinks. Tasks are
  opaque. Only a served `get` publishes by default. Explicit local publication is available. Python sinks require standalone declarations.
- **T-4, E-4** — data-edge errors name both endpoints before work. There was no
  explicit fetch-missing option. The default no longer supplies recorded values.
- **F-9–F-11, U-4–U-6, Q-3, Q-9** — queue and pause operations need a server.
  A remote read runs deployed code without comparing the client checkout. Ledger
  computation can miss on local changes. Managed clients can pull the current source and receipt.
- **D-7–D-9, Q-4–Q-5** — local JSON is hand-authorable. Dynamic submissions wire
  approved server functions. Deployment authority, packaging and isolation are
  separate design questions. A submitted graph is not an ephemeral patch.
- **V-5, V-8, V-9** — package upgrades do not by themselves affect Python source
  fingerprints. Deployment numbers are scoped to the managed store. Installed dependencies do not participate in project version identity.
- **O-4–O-6, N-6–N-8, Q-10** — `current` reports the patch and its baseline. No replacement notification exists. The pin command, upload provenance and a `pinned` step reason exist.
  Value-only output has no universal warning. Override naming is unsettled.
- **Z-2, Q-6** — pause and resume already exist on the CLI. The new graph hold
  reads existing results at planning time, without copying a version pin per node.
- **Q-7, Q-8, Q-11** — no final product slogan, no measurement isolating Python
  startup from transfer cost, and environments currently select state and settings.

## Command inventory (G-4)

| Command | Relationship to the vocabulary |
|---|---|
| get | Return assets and compute stale dependencies. |
| run | Execute tasks with their upstream values. |
| evaluate | Compose pure stages on supplied values. |
| list | Inspect declared nodes. |
| plan | Show how Barca would order the work. |
| graph | Plan, execute or submit declarative wiring. |
| status | Explain freshness and cache decisions. |
| history | Inspect previous requests and results. |
| stats | Summarize execution cost and reuse. |
| logs | Read step output. |
| sql | Query recorded asset values and execution metadata. |
| pin | Hold an asset at a chosen version or supplied value. |
| unpin | Restore ordinary refresh decisions. |
| pause | Hold the graph, a destination, nodes or a schedule. |
| resume | Release a hold. |
| serve | Keep the engine available and execute scheduled work. |
| queue | Inspect or control admission to a server. |
| cancel | Stop a queued or executing request. |
| doctor | Check execution prerequisites. |
| gc | Manage stored results and disk pressure. |
| state | Back up, restore or reset recorded state. |
| tokens | Authenticate server clients. |
| docs | Read the embedded manual. |
| version | Identify the installed software release. |

The source route table has 24 distinct commands. It also has two special history
rows. Administrative commands, documentation and version reporting have independent
operational purposes. `run` and `evaluate` have their own semantics. None was removed
under a proposed reduction to `get`.
