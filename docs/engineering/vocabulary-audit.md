# Barca vocabulary audit

Review of the 31 December 2026 draft against v0.65.0 (06c3f24f). The table describes
the branch after this change. “Gap” means a decided outcome is still missing. Proposed
rules and unanswered questions are evidence only. This audit is separate from the
[glossary](../../GLOSSARY.md) and the [contracts](../../specs/README.md).

## Decisions and implementation

| Rules | Evidence and disposition |
|---|---|
| P-1, P-2, A-1 | README now introduces a cached Python function and `get` first, including notebook use. `python/barca/__init__.py` leaves the callable intact. Default cache decisions live in `barca-decide/src/cache.rs`. |
| P-3–P-5, A-2, SE-1–SE-2 | Purity is a convention. Corrected the external CSV example to pass the observation itself. `@unsafe` is parsed, with no I/O warning to suppress. Graph validation rejects sensor inputs. A sensor may still be selected directly for observation. |
| P-6, P-9, D-4–D-6 | The graph and runtime interfaces are separate. Local graph documents can now run DuckDB assets directly with the DuckDB CLI and no Python worker. This initial runtime handles unpartitioned assets with direct Parquet inputs, Parquet output and local storage. It lacks partitioning, sinks and remote execution. The separate `sql` inspection command still uses Python. |
| A-3, S-1, S-3 | **Gap** — `NodeDecl.sinks` is still a list attached to an asset. `barca-python/src/definition.rs` counts `@sink` in its definition. `graph_document.rs` includes sinks in its fingerprint too. Q-2 leaves syntax, compatibility and hash migration undecided. Removing only the hash input could skip a new or reformatted publication. |
| S-2 | `python/barca/_sinks.py` compares staged bytes with the destination across changes of run hash, including datasets. Comparison adds read traffic. Write-only destinations cannot prove equality. Tests cover both settings of `cutoff` and changed bytes. The cache-hit publication ledger still records run hashes. |
| S-4, F-1–F-3 | Within a run, sinks follow their producers, including recovery of owed writes. The scheduler follows explicit cron jobs and affected `Always` nodes. **Gap** — an otherwise idle project has no default refresh loop for uncovered assets. Choosing a polling cadence and whether that starts imperative tasks affects real writes. |
| S-5, G-5 | Local execution still defaults to declared sinks. CLI, environment and project modes control publication. Python now exposes `sinks=` on `get` and `run`. A server refuses mismatched client modes. **Gap** — no per-sink condition in the declaration. The publication trigger remains Q-1. |
| T-1–T-3, R-1 | `check_data_edge` now rejects reading a task from another task as well as an asset or sensor. An underscore edge only sequences effects and passes `None`. A standalone task can run without inputs. No task result is cached for a subsequent invocation. |
| G-1–G-3 | `get` resolves targets, computes stale inputs and respects freshness. Assets default to `Always`. Scheduled observations can be reused on the server. Explicit `--cached-only` remains an exception. |
| E-1–E-3, E-5 | `barca-service/src/evaluate.rs` checks every slice input before execution. The CLI, Python and HTTP paths reject missing inputs even with fresh, stale or pinned records. The manual covers validation and fuzzing. The existing scratch cache, pin and serializer checks, and server run history remain. This is not literally zero persistence. |
| K-1–K-4 | Static, Python-evaluated and upstream keys are separate forms in `PartitionSpec`. Per-key caching, batch calls, and subset selection exist. `execution/select.rs` now excludes upstream domains from both ordinary and incremental dataset pruning. Static list removal still prunes on a complete run. Ordinary GC remains independent. No new scale benchmark was run. |
| F-4–F-5 | Configuration now selects deployed execution for `get` and `run` before discovery. `--local` and Python `server=False` bypass it. Without a URL the local project socket can still handle a command. The server returns values or streams artifacts through the output route. Inspection and administrative commands retain their individual routing rules. |
| F-6–F-8 | `--ledger` preserves local computation using a shared store. Server execution uses deployed definitions. **Gaps** — no arbitrary placement of individual steps or handoff of a locally computed result for server publication. Ledger clients lack graph-wide stale-write protection. Project tokens grant broad access. |
| D-1–D-3, V-1–V-4 | Definition and input hashes identify computations. Output digests identify bytes. A submitted document has a byte revision, and Python helpers contribute to definition hashes. **Gaps** — no immutable project-wide snapshot containing bodies and helpers. Equal upstream output suppresses downstream recomputation only with `cutoff=True` or special input policies. Ordinary dependencies still use run hashes. |
| V-6–V-7, U-1–U-3 | **Gap** — `submitted::activate` serializes document updates in one server process. It does not allocate a global deployment number or reject a stale graph parent. Ledger posts verify objects, without a common parent snapshot. The [deployment proposal](../../specs/proposals/trusted-deployment.md) specifies the missing transaction, refusal and recovery. |
| O-1–O-3, N-2 | Deployed project files are the baseline. **Gap** — an emergency definition patch that expires at the next repository deployment is designed only. Existing dynamic submissions survive restarts and have different semantics. |
| N-1, N-3–N-5 | Persistent pins already select prior materializations, partition keys and uploaded values (`--from-file`). A parent can be pinned directly. New `pause sink=PATH` holds one declared destination without holding the asset. It uses the server pause registry, separately from version pins. `resume --all` also releases these holds. |
| Z-1 | `pause '*'` is a persistent graph-wide hold. `get` through that server returns the existing asset even across a restart and code edit. Missing data cannot be refreshed. Node, schedule and queue pauses remain distinct. |
| Tokens, submitted graphs | Project tokens authenticate server requests. `graph SOURCE --submit[=URL]` now submits the original UTF-8 document to `POST /dynamic`. It grants no new authority to supply code. |

## Conflicts and open questions

- **GLOSSARY.md** defines a node as one decorated function of three kinds, omitting a
  sink node and graph-document IDs. Its run hash uses upstream run hashes. It has no
  orphan state or deployment-wide identity. These terms were left intact.
- **Existing contracts** previously required recorded boundary reads in
  `specs/behavior/evaluate.md` and complete-domain deletion in
  `specs/interfaces/artifact-formats.md`. Both are amended with tests here. The
  freshness contract describes tick-driven updates and targeted pauses. The branch
  adds graph and destination holds alongside them. Cache and hashing rules still
  differ from S-3 and V-3. The submitted graph contract allows deployed operations
  only. `DIRECTION.md` explicitly excludes client code. The proposal records that
  conflict without changing who can execute code.
- **P-7, K-5, K-6** — automatic cache limits, static pruning and scratch reclamation
  exist. Keys contribute to cache identity. Status has no orphan label.
- **P-8** — checked manual and example snapshots for direct file, HTTP and table
  reads. Scheduling and partition examples use sensors. The CSV example violated
  A-2 and was corrected. The search does not establish purity of arbitrary helpers.
- **S-6, R-2, Q-1–Q-2** — Barca tracks paths and formats for sinks. Tasks are
  opaque. `get` can publish, including in a notebook. No new declaration syntax or
  default trigger is assumed.
- **T-4, E-4** — data-edge errors name both endpoints before work. There was no
  explicit fetch-missing option. The default no longer supplies recorded values.
- **F-9–F-11, U-4–U-6, Q-3, Q-9** — queue and pause operations need a server.
  A remote read runs deployed code without comparing the client checkout. Ledger
  computation can miss on local changes. No graph pull or approved reconciliation
  verb exists. The proposal describes one possible recovery protocol.
- **D-7–D-9, Q-4–Q-5** — local JSON is hand-authorable. Dynamic submissions wire
  approved server functions. Deployment authority, packaging and isolation are
  separate design questions. A submitted graph is not an ephemeral patch.
- **V-5, V-8, V-9** — package upgrades do not by themselves affect Python source
  fingerprints. No global sequence is issued. Dependency identity remains open.
- **O-4–O-6, N-6–N-8, Q-10** — no patch indicator or replacement notification
  exists. The pin command, upload provenance and a `pinned` step reason exist.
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
