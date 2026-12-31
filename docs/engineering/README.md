# Engineering notes

These documents are non-normative. Approved behavior and interface owners live in
[specs](../../specs/README.md); implementation plans, rationale and discussion state cannot
change those contracts.

- [Vocabulary audit](vocabulary-audit.md) compares v0.65.0 with the 31 December draft.
- [Pre-merge specification audit](spec-audit.md): separate unconsidered boundaries, implementation disagreements and spec-quality blockers.
- [Architecture map and cleanup sequence](architecture-cleanup.md): the October 2026 map and refactor sequence, closed out with what shipped where and what remains (scheduled in DIRECTION.md).
- [Crate split](crate-split.md): the November 2026 split of `barca-core` into five crates (#905), its decisions, measurements and follow-ups.
- [Crate split, part two](crate-split-2.md): `barca-core` dissolved into `barca-store`, `barca-decide`, `barca-run`, `barca-analysis` and `barca-service`, with `barca-proc` and `barca-python` beside them (#1056, C6): the graph, the decisions, what still loads the graph from a lower crate, measurements and follow-ups.
- [Layers inside `barca-compile`](compile-layering.md): the module rows the layering test enforces (#1056, track D), the cuts made and what is left.
- [Layers inside `barca-server`](server-layering.md): the module rows the layering test enforces (#1056, E1), the sub-states of `AppState`, which handlers take which, and what is left.
- [The intermediate representation](ir.md): what the graph barca plans is made of, which fields are declaration, fingerprint, invocation and Python by-product, and what a second frontend would supply (#1056, D2 and D3). No external format exists.
- [The CLI's layers](cli-layering.md): one request and one dispatch, the table of where each command can run, the module rows the layering test enforces (#1056, track E) and what is left.
- [Layers inside barca-core](layering.md): the layer of every module of what was `barca-core`, the rule and the cuts that made each layer a crate (#1056 track C). The layers are crates now: [part two](crate-split-2.md).
- [One owner of the metadata connection per process](metadata-owner.md): reads without the lock, turns at the lock and the kept connection (#1056, A7 and A8), the safety properties with their tests, measurements and what is not done.
- [Packing small results](artifact-packs.md): why `barca gc` packs the small results of a partitioned asset into pack files (#1218), the pass and its crash and run safety, every reader converted, the decisions on what the plan left open, measurements, and what is not done (packs in a store).
- [Phase barriers](phase-barriers.md): why a run had phase barriers, what each per-phase pass needs, the planner change that removed the barriers the coordinator can order and the run loop that starts a step when its own inputs are done (#1192), then key for key across loads, preparation and recovery beside running steps, measurements, and what remains.
- [Writer-version performance investigation](writer-version-perf.md): trigger allocation controls, executable-cache effects, retained measurements and the unresolved queue-budget question (#1113).
- [Requirements discussion handoff](requirements-handoff.md): unanswered proposals and remaining decisions.
- [User API rationale](user-api-decisions.md): reasons behind declaration choices.
- [DuckDB lifetime investigation](history/duckdb-step-isolation.md): retained empirical evidence and rejected isolation alternatives.
- [DuckDB reproduction](reproductions/duckdb_step_isolation.py): executable investigation, not conformance.

## Removed completed implementation plans

Current behavior is recorded in specs and checked by its linked tests. The following completed
plans were deleted rather than moved into a new archive; their original changes retain the
historical reasoning and verification logs. Nine other superseded plans were removed earlier,
in the specification cleanup of October 2026 (0.33.1, #660).

- `complete-upstream-cache-boundary`: [original change](https://github.com/barca-orc/barca/pull/365).
- `explicit-project-imports`: [original change](https://github.com/barca-orc/barca/pull/371).
- `helper-import-consistency`: [original change](https://github.com/barca-orc/barca/pull/358).
- `idle-server-telemetry`: [original change](https://github.com/barca-orc/barca/pull/356).
- `inspection-node-names`: [original change](https://github.com/barca-orc/barca/pull/373).
- `lexical-unused-inputs`: [original change](https://github.com/barca-orc/barca/pull/349).
- `serve-load-isolation`: [original change](https://github.com/barca-orc/barca/pull/361).
- `sql-current-partition-membership`: [original change](https://github.com/barca-orc/barca/pull/378).
- `staged-file-finalization`: [original change](https://github.com/barca-orc/barca/pull/380).
- `static-barca-bindings`: [original change](https://github.com/barca-orc/barca/pull/355).

- [Behavioral conformance series](behavior-conformance.md): implementation slices, exact scenarios and unresolved gates.
