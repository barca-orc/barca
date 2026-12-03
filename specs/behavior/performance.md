# Coordinator performance scope

## Scope and status

Specification version: 4. Status: measured regression budgets and approved targets, separated below.
Scope: orchestration resource cost, excluding application computation and Python interpreter cost.
[Results and methodology](../../benchmarks/RESULTS.md) own recorded measurements; this document
states what a measurement can establish. These are controlled workload budgets, not a
universal latency or memory guarantee on arbitrary hardware.

## Entities and state

A measurement identifies workload, source/binary, environment, warm/cold treatment and samples.
Native coordination memory/CPU, Python work, application output and process-tree RSS are
separate quantities. A workload may be within budget, over budget or unmeasured.

## Rules and transitions

The later [project resource requirements](resources.md) set approved whole-project
bounds of <20 MB for simple coordination, <100 MB for demanding coordination, and a <50 ms
ordinary-overhead target. Those are not newly achieved by the workload-specific records below.
CPU/memory budget enforcement and sharing defaults are approved design, not existing quota controls.

### Implemented workload budgets

| Workload | Native memory budget | Native CPU budget | Evidence |
| --- | --- | --- | --- |
| Validated warm, unchanged or one changed key, aligned three-node 50k/200k chain | <20,000,000 bytes | <20 ms | `incremental_dag/bench.py` with explicit limits |
| Same chain, 17 dispersed changed keys batched | <20,000,000 bytes | <40 ms | Same harness with `CHANGED_KEYS=17` |
| Small 1k target returning every reference | <20 MiB | <40 ms | Separate reference-listing measurements |
| Cold explicitly selected chain in 200k domain | <20,000,000 bytes in measured samples | No 20 ms claim | Framework partition cold harness and native peak records |

The first two cover ordinary DAG execution after evidence is validated. They do not cover
full bootstrap, proof-format upgrade, explicit refresh, compound partitions, large source
deltas that fall back to full validation, full cache surveys, or local execution against a
remote server ledger. Sensors that enumerate all source keys still pay discovery/comparison
cost. A changed fan-in reads all applicable inputs. Returning all references is separate work.

Reproducer, from an owned worktree with a matching binary and Python helpers:

```bash
KEYS=50000,200000 REPEATS=3 COORDINATOR_MAX_KIB=19531 \
  COORDINATOR_MAX_CPU_MS=20 python benchmarks/incremental_dag/bench.py
```

Set `BARCA_BIN` and `PATH` as the [harness](../../benchmarks/incremental_dag/bench.py) requires.
19,531 KiB is a conservative executable threshold below 20,000,000 bytes. A budget is
enforced only when the harness receives its limit variables; CI's merge tier passes them on
every merge (Gates, below). CPU measurements include native work, not worker CPU;
whole-process-tree RSS includes Python and must not be presented as native footprint.
Record binary/source identity, Python/dependency versions, machine, worker count, affinity,
warm-up/seed treatment, sample count and concurrent load. Preserve failed samples.

### Gates

`scripts/perf-gate.py` runs in the `perf` job of CI's merge tier, so a merge group over these
limits does not reach `main`. It runs against the wheel CI builds (the `fast` Cargo profile, no
whole-program LTO) on a shared 4-CPU runner and takes a few seconds:

| Check | Limit | Reference measurement (2026-11-04, `fast` wheel, Ryzen AI MAX+ 395, load 3.1-3.2) |
| --- | --- | --- |
| Trivial pipeline (`benchmarks/trivial`, `get --refresh-all`), median wall of 15 runs | <150 ms | 38.8-41.0 ms |
| Same, median coordinator CPU | <50 ms ([resources](resources.md) ordinary-overhead target) | 9.2-9.8 ms |
| Same, coordinator peak in every run | <20,480 KiB (see below; the [resources](resources.md) target for simple coordination is <19,531 KiB) | 16.7 MiB |
| `incremental_dag/bench.py`, 5,000 keys, every warm one-key and unchanged run: coordinator peak | <20,480 KiB | 16.9 MiB |
| Same, coordinator CPU | <40 ms | 13.7-18.0 ms |
| Long-lived database: 300 partition keys, each with 200 times its history (60k rows, a seventh of the copies failed), every key missed: median plan-reasons lookup of 3 runs (`BARCA_TRACE_TIMING`'s `plan reasons so far`) | <25 ms | 1.6-2.3 ms (2026-11-17, load ~30; 76-87 ms before #1009) |

The memory limit was 19,531 KiB, the [resources](resources.md) target itself, until 0.54.0. On
the CI runner the peak of the warm one-key run was 18,872 KiB at 0.53.0, 19,332 KiB after the
dependency update (#1224) and 19,168 to 19,804 KiB over the changes of 0.54.0, with the check
passing only on its second attempt in three of the last five merge groups and failing on the
release PR. The gate is 20,480 KiB (20 MiB) from 0.54.0 so that it fails on a regression and
not at random. This is a known shortfall against the target, not a new target: the target stays
<20 MB, where the growth came from has not been found, and the limit returns to 19,531 KiB when
it is removed. The reference measurements in the table are from 2026-11-04 and have not been
taken again.

The wall-time limit is about 3.7 times the reference median: it fails a fixed cost of about
100 ms more per run (a survey of `.barca/`, a sleep, a second interpreter), not a few
milliseconds, which shared runners cannot resolve. The CI CPU limit is twice the 20 ms budget
above, which this machine still meets with the release binary and the `fast` wheel nearly
reaches (18.0 ms); slower runner cores would fail it without a regression. The 5,000-key
domain keeps the cold seed (excluded from the budget) near two seconds; the 50k and 200k
budgets above are measured, not gated. The long-lived database check stands for a server that
has run for weeks: its history is seeded with sqlite3 after one run, and a lookup that reads a
node's history again (#1009) takes three to six times the limit. A check over its limit is
measured again from scratch, and fails the job only if it fails twice.

### Compact local inspection probe

`benchmarks/partition_audit/compact_inspection.py` seeds real files for an aligned sensor plus
two partitioned assets, then measures cold `/state`, `/nodes?sample=0`, immediate repeats,
five unchanged observations and status during a real delayed sensor poll. Run each of
5,000, 50,000 and 200,000 keys separately in an owned worktree. It asserts counts/work and
health responsiveness alongside Linux native RSS/VmHWM. Default executable acceptance budgets are
<97,656 KiB cold peak, per-request retained RSS and combined server/served-run peak,
<10 seconds per inspection request and <1 second per health request. Environment variables
in the harness can select other investigative limits; doing so does not change acceptance.
Seed memory is excluded and remains a #655 gap.

The approved demanding-coordination 100 MB target remains unmet: a 200k sample reached
102,752 KiB while serving unchanged runs; a later post-run `/nodes` probe reached
135,024 KiB and also recorded an 11.27-second cold request. Both failed records are retained,
including the latter's failure of an investigative 128 MiB limit. A subsequent cold-only
profile took 2.58 seconds with 85,284 KiB peak, demonstrating variability, not erasing the
failed sample. Cached millisecond responses and the one-second background wait are not
completed-validation latencies; expired availability still scans every selected file.
Native history retention for uncounted results is per logical node; counted-key histories,
failure history, source bytes and unsupported-proof fallback retain their existing scaling
limits. The harness is an acceptance probe with known failures, not a passed regression gate,
closure of #656 or an enforced whole-project quota.

## Invariants

- **INV-PERF-01:** A warm one-key update executes only the sensor and the two affected keys;
  an unchanged run executes the sensor alone. Assert work counts alongside timings.

- **INV-PERF-02:** A no-store ordinary run reuses its pool; partition count does not imply
  process count. Nested `parallel()` and transfer helpers require separate process budgets.

## Failures and recovery

Preserve failed samples and report the scope of a budget violation. A warm result cannot
substitute for cold/full-domain or inspection evidence. Resource-limit behavior belongs to
[resources](resources.md); this specification does not claim currently enforced whole-project
quotas.

## Acceptance and evidence

Use the workload harness and identity/measurement requirements above, assert work counts with
timings and report cold, refresh, cached and invalidated inspection separately. The linked
measurements establish only their stated workloads.

## Open questions and gaps

| Gap | Approved direction | Required evidence before claiming implemented |
| --- | --- | --- |
| [#655](https://github.com/barca-orc/barca/issues/655): full bootstrap/validation retains whole-domain state | Bounded admission, completion buffers and persistence; release completed per-key state | Cold and refresh scaling, peak/retained native memory, queue/window sizes, same per-key results and failure recovery |
| [#656](https://github.com/barca-orc/barca/issues/656): expensive cold/post-run inspection | Maintained summaries and explicit checking state | Cold, invalidated and cached requests; unchanged-run invalidation; concurrent responsiveness; long-run retained memory |
| [#654](https://github.com/barca-orc/barca/issues/654): duplicate matching work (server runs share in-flight asset steps; cancellation survival and durable handoff remain) | Shared in-flight asset ownership | Real overlapping requests, identical/different hashes, partial key overlap, cancellation, failure and restart |

The published 0.33.0 [audit on PR #658](https://github.com/barca-orc/barca/pull/658)
reports full 200k bootstrap at 68 s / 2.75 GiB native and post-run inspection around 2.7 s /
1.22 GiB retained native RSS. These are identified gaps, not acceptable substitutes for the
bounded warm budgets. Exact raw data and later fixed-build limits are in that PR; it is not
merged into this specification's baseline. No Dagster/Prefect comparison or TLA+ model
establishes these resource targets for the implementation.

### 0.47 release memory headroom

The CLI and run-orchestration crates use `opt-level = "z"` in release-derived profiles.
The remaining crates retain `"s"`. This reduces resident instruction pages; no budget,
work-count assertion or validation is relaxed. See the
[before/after measurements](../../docs/engineering/release-047-memory.md).
