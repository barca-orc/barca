# Coordinator performance scope

## Scope and status

Specification version: 31. Status: measured regression budgets and approved targets, separated below.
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
limits does not reach `main`. It runs against the wheel CI builds (the `fast` Cargo profile in
the merge tier and the published wheel’s `release` profile in the full tier) on a shared runner and takes a few seconds a check, the unpartitioned one
about half a minute and the cold one about a quarter. The reference measurements of the trivial, worker start and fan-out rows are of
2026-12-04 (Ryzen AI MAX+ 395, the `fast` wheel, Python 3.14, the gate pinned to 8 CPUs, load
15-30); the others are as dated:

| Check | Limit | Reference measurement (2026-12-03, `fast` wheel, Ryzen AI MAX+ 395, load 22-25, three runs of the gate, unless the row or the paragraph above says otherwise) |
| --- | --- | --- |
| Trivial pipeline (`benchmarks/trivial`, `get --refresh-all`), median wall of 15 runs | <100 ms (150 until #1253) | 34.9-42.2 ms over three runs of the gate; 46.0-47.9 ms with the worker imports of 0.55.0; 53-55 ms on the CI runner at 0.55.0 |
| Same, median coordinator CPU | <25 ms (50, the [resources](resources.md) ordinary-overhead target, until #1253) | 8.4-10.8 ms; 9.1 ms on the CI runner; 16.8 ms at worst on the reference machine with its CPUs shared |
| Same, coordinator peak in every run | <30,720 KiB (19,531, the conservative form of the [resources](resources.md) simple-coordination target, until CI moved to GitHub's hosted runners on 2026-12-26; the gate no longer enforces that target) | 16,884-17,352 KiB (16.5-16.9 MiB) over 90 runs (2026-12-03); on GitHub's runner (2026-12-26) 19,940-21,984 KiB with the release wheel over three runs of the gate and 22,100-26,968 KiB with the `fast` wheel over one |
| Worker start: CPU time of the worker's Python importing `barca._worker` over that of the same Python doing nothing (`python -c pass`), medians of 25 taken in turn | ratio <4.7 | 3.75-4.00 over seven runs (3.97-4.06 on Python 3.12); 5.38-5.91 (5.32-5.58) with the imports of 0.39.6 and 0.48.0 put back |
| The modules a worker imports to start (`python/tests/test_worker_startup.py`, in the quick Python subset of every merge, not this script) | none outside its list of 49 standard-library names | 42 to 44 of them on Python 3.12, 3.13 and 3.14; 18 more with the imports of 0.55.0 (Python 3.14) |
| Fan-out: 160 unpartitioned assets that sleep 50 ms, 8 workers, the worst of two runs after one that records their cost: steps run by the busiest worker over the mean | <1.15 | 1.00-1.05 (20 or 21 steps of 160) in every run; 1.35 (27 steps) on 0.46.3 to 0.55.0 |
| Same runs, the backstop: first dispatch to last completion, times the workers, over the steps (what a worker spends per step), over the sleep | <1.25 | 1.03-1.08 (51.3-54.1 ms a step); 1.39-1.41 (69.3-70.4 ms) on 0.55.0 |
| Same runs, coordinator CPU per step, the run's fixed cost included | <800 us | 283-337 us |
| `incremental_dag/bench.py`, 5,000 keys, every warm one-key and unchanged run: coordinator peak | <30,720 KiB (19,531 until 2026-12-26, as above) | 17,424-18,324 KiB (17.0-17.9 MiB) over 24 runs; on GitHub's runner (2026-12-26) 20,192-21,916 KiB with the release wheel over four runs and 25,288-25,348 KiB with the `fast` wheel over two |
| Same, coordinator CPU | <40 ms | 15.4-17.4 ms |
| Long-lived database: 300 partition keys, each with 200 times its history (60k rows, a seventh of the copies failed), every key missed: median plan-reasons lookup of 3 runs (`BARCA_TRACE_TIMING`'s `plan reasons so far`) | <25 ms | 1.8-2.7 ms (76-87 ms before #1009) |
| Unpartitioned DAG from scratch (`benchmarks/scale/generate.py dag`, layers of 50 assets that do no work), 4 workers, 2,000 and 20,000 nodes: what the run loop looked at to follow its nodes, per node read (`BARCA_TRACE_TIMING`'s `run_loop_work`) | <10 in both runs | 4.98 and 5.00 in every run (2026-12-04; the count does not depend on the machine); 155 at 300 nodes and 2,505 at 5,000 with one of the walks of #1237 put back |
| Same runs, the backstop: coordinator CPU per node that ends over the first quarter of the 20,000-node run, against the CPU per node of the 2,000-node run (`run_until_closed_done` marks) | ratio <4 | 1.09-1.79 over eight runs pinned to 4, 8 and 32 CPUs (load 3-9); 0.55.0, the last build with the walks: 5.1 and 6.8 pinned to 4 CPUs |
| Nothing to compute, on the project shape of #1160 (`benchmarks/scale/generate.py issue1160`: 40 sensors, 355 assets, 148 of them per-key partitions; steps that do no work), 4 workers, at 10 and at 100 keys a domain (1,727 and 15,047 steps): what each of 7 unchanged `get`s, and one after the code of a leaf asset changed and not its value, decided (`BARCA_TRACE_TIMING`'s `incremental identities`), with the steps each ran checked exactly (the 40 sensors; one more after the edit) | <80 in every run | 41 and 42 in every run at 10, 20, 100, 200 and 1,250-1,450 keys (1,727 to 199,763 steps; 2026-12-04, release build; the count does not depend on the machine); 15,047 at 100 keys with the `freshness_proofs` rows deleted |
| Same runs: the coordinator's lowest peak over the unchanged runs at 100 keys, over that at 10 | <2,048 KiB more | 208 KiB less to 552 KiB more over four runs of the gate; about 54,500 KiB more with the proofs deleted (one run) |
| Same runs, the backstop: median coordinator CPU of the unchanged runs at 100 keys over that at 10 | ratio <1.75 | 0.92-1.08 over four runs (43.5-49.4 ms at either size); 6.6 with the proofs deleted (361 ms) |
| Same runs: median wall time of the unchanged runs at 100 keys | <1,000 ms | 83-90 ms; 0.15-0.20 s at 199,763 steps |
| Inspection (#656): a sensor and two partitioned assets of 20,000 keys each, run, run again unchanged, then `barca status --json` by a new process, as recorded and again with one artifact of the last asset deleted: the read reports every key (the deleted one as missing) without expanding the domain (no `dry run: phase` in `BARCA_TRACE_TIMING`'s output) | counted: both reads | both reads on the change; 0.56.0 expanded every key once an artifact was missing |
| Same reads, the peak memory of the process and its children | <32,768 KiB | 22,608-24,752 KiB over three runs of the check, `fast` and release wheels (2026-12-04, load 11-40; the same at 200,000 keys: 20,732-22,660 KiB); 0.56.0: 42,384 KiB as recorded and 151,132 KiB with the artifact deleted (1,191,900 KiB at 200,000 keys) |
| Same reads, the backstop: wall time | <3,000 ms | 196-280 ms; 0.56.0: 280 ms and 729 ms |
| Prediction over many keys (#656): the same project after the code of the last asset is edited, `barca status --json` and `barca get --dry-run --json` by a new process each: both report every key of the edited asset as one that would run, and neither holds the keys (`dry run: decided (N keys held, W windows, H run hashes after a window)` in `BARCA_TRACE_TIMING`'s output: the steps registered one by one, and the windows the keys were decided in) | counted: at most 16 held, at least 1 window, both reads | 1 held (the sensor) and 16 windows in both; 0.57.0 held 40,001 |
| Same reads and the key view below: the page cache the connection the keys were read through could keep (`K KiB of page cache` in the same line). Keys decided in windows are read once, so it is a view's 2,048 KiB and not the 32,768 KiB of the connection a process writes through, which a dry run filled | counted: <4,096 KiB | 2,048 KiB in each; a dry run's was 32,768 through 0.64.1, and held 41 MiB of pages at 200,000 keys an asset |
| Same two reads, the fresh command’s measured RSS high-water mark | <65,536 KiB | 24,916-27,036 KiB (`status`) and 39,872-42,396 KiB (dry run) over three runs of the check, `fast` and release builds (2026-12-05, load 24-45); 0.57.0: 86,324 and 109,060 KiB |
| Same two reads, the backstop: wall time | <3,000 ms | 199-454 ms; 0.57.0: 229-384 ms |
| Key view after the same edit (#656): `barca status scored --overview --json` by a new process counts every key as stale, and the prediction does not hold the keys (the same trace line) | counted: at most 16 held, at least 1 window | 1 held and 16 windows; 0.63.1 held 40,001 in no window |
| Same read, the fresh command's measured RSS high-water mark | <81,920 KiB | 60,048-64,272 KiB over two runs of the check, release build on an Apple M4 Max laptop (2026-12-23, load 15-20); 0.63.1: 99,568 KiB. Not measured on the machine of the rows above |
| Cold run over many keys (the `incremental_dag` pipeline: two keyed steps in calls of 1,000 keys and one step that reads them all), 4 workers, from scratch at 5,000 and at 50,000 keys: what the coordinator's peak grows by between the two, per step the larger run has more of | <3.8 KiB a step | 3.03-3.17 KiB (2026-12-04, `release` build, load 7); 4.62-4.76 KiB on 0.56.0 |
| Same cold run at 50,000 keys: the rows of the metadata database that the size check after the run (under its limit) and the pack pass after it hold at once (`most rows held N` on their `BARCA_TRACE_TIMING` lines) | counted: at most 20,000 each | 20,000 and 16,383 (2026-12-23); 0.63.1 read every row in the check (100,001) and every loose row of an asset in the pass (50,000) |

The memory limit is the [resources](resources.md) target itself. It was 20,480 KiB for 0.54.0
alone, when the peak of the warm one-key run on the CI runner had grown from 18,872 KiB at
0.53.0 to 19,168-19,804 KiB and the check failed at random; with the time zone tables gone
(#1231) the same build measures 1.7 MB less, and the worst of the runs above is 1,207 KiB
under the limit, against a spread of 900 KiB between runs of one binary.

The peak is not the coordinator's heap, which is 640 KiB on the trivial pipeline. It is the
binary's own pages (`/proc/<pid>/smaps` at exit, medians, [results](../../benchmarks/RESULTS.md)):
10.5 MB of its 20.4 MB of code, which the kernel maps around each page a run touches and so
moves by hundreds of KiB with the order the linker put the functions in; 1.4 MB of relocation
records the dynamic loader reads at startup and 0.8 MB of relocated tables it writes; 1.3 MB of
constants; and 2.7 MB of libc. A dependency update that changes no size can therefore move the
peak, as #1224 did by about 450 KiB on the CI runner, and code added to any command raises it
for all of them: the 5.7 MB of code added between 0.39.4 and 0.53.0 raised it 2.1 MB. The margin above is what
absorbs both. A static table of pointers costs twice, as records and as written pages, in every
process, whether or not the command reads it: prefer bytes that are parsed when asked for.

The trivial wall-time limit is twice what the CI runner measures: it fails a fixed cost of
about 50 ms more per run (a survey of `.barca/`, a sleep, a second interpreter), not ten
milliseconds, which a shared runner's wall time cannot resolve (the reference machine's own
median moved between 35 and 129 ms with what else it was running). It was 150 ms, three
times the measurement, while the one-asset run went from 47 to 60 ms between 0.39.4 and 0.51.1
without failing it (#1253). The limits that hold the fixed cost of a run now are the two on
what a worker does before its first step, which was 10 of those 13 ms:

- the count, which decides: the standard-library modules a worker imports to start, by
  top-level name, are a list in `python/tests/test_worker_startup.py`, and the test fails on
  one that is not in it (the optional `orjson` is left out, so the list is the same in every
  environment). What it can detect: any import added at module level anywhere a worker's
  start reaches, which is how `dataclasses` (and `inspect`, `ast`, `dis`, `tokenize`) arrived
  in 0.39.6 and `concurrent.futures` (and `logging`, `traceback`) in 0.48.0. What it cannot:
  work a module already imported does at import, a third-party import (none is made at start
  today), or a module that became more expensive in a new Python;
- the ratio, a backstop for those: both terms are CPU time of the same interpreter on the same
  machine in the same seconds, so the runner's speed cancels and most of its load does (the
  ratio stayed within 3.75-4.06 over eleven runs at load 9 to 30). The limit
  is 18% above the highest measurement and 12% below the lowest with the two imports put
  back, so it detects a worker start about a quarter more expensive, and passes one a tenth
  more expensive. It does not cover the coordinator's own start, which only the trivial CPU
  and wall limits see, at two to three times their measurements.

The fan-out check holds what a worker's time per step is when many steps are ready at once.
Every step takes the same 50 ms, so a worker that ran more of them than the others ran on
while they had nothing to do: from 0.46.3, when the steps of a wide phase became ready
together (#1108), to 0.55.0 the last 19 ready steps were sized as a workload of their own,
under a second and so "trivial", and half of them leased to one worker (#1253). The count
has one step of noise (20 or 21 of 160) and the limit is at 23. What it can detect: any
lease that leaves workers idle at the end of a phase of equal steps. What it cannot: an
imbalance among steps of different costs, a phase under a second in all (where packing two
pulls is the rule, see `barca-engine`'s `cost`), or a delay per step that every worker has
alike. The timed limit is the backstop for the last: a quarter of the sleep, 12.5 ms a step,
where the fixed build measures 1.3 to 4.1 ms and the imbalance cost 19 ms. The CPU limit is
2.4 times its measurement, for slower runner cores: it fails a coordinator that spends half a
millisecond more on each step, and a tenth of a millisecond passes it.

The no-op check holds the promise of #1160: a command that has nothing to compute costs the
same whatever the plan's size (0.15 to 0.2 s and 22 to 23 MiB at 199,763 steps on the
reference machine, [results](../../benchmarks/RESULTS.md), "The shape of #1160"). It can be
that cheap because a node whose last run left a proof is not decided key by key, so the count
of what a run decided is what gates it: 41 here, the 40 sensors and the target, against one
per step when the proofs are not used. What it can detect: a change that makes an unchanged
run decide, read or keep something per key or per step, in a project of this shape (per-key
`partitions_from` chains over keyed sensors, `collect()` fan-ins, unpartitioned assets). What
it cannot: a cost per key under about 5 us or 140 bytes that the count does not see (the CPU
ratio and the memory difference are the backstops, sized for those), a cost that only a store
adds, the sensors' own time, and the first run after a proof format changes, which decides
every key once by design. It does not cover `--dry-run` or `status`, which take 1.6 to 2.5 s
and 515 MiB at that size.

The incremental CPU limit is twice the 20 ms budget above, which this machine still meets with
the release binary and the `fast` wheel nearly reaches (17.4 ms); slower runner cores would
fail it without a regression. The 5,000-key
domain keeps the cold seed (excluded from the budget) near two seconds; the 50k and 200k
budgets above are measured, not gated. The long-lived database check stands for a server that
has run for weeks: its history is seeded with sqlite3 after one run, and a lookup that reads a
node's history again (#1009) takes three to six times the limit. A check over its limit is
measured again from scratch, and fails the job only if it fails twice.

The unpartitioned check holds what the run loop does for each node that ends to a cost that
does not depend on how many nodes are loaded and not over. From 0.54.0 a step starts when the
steps it reads are done, so the run reads every node as it ends, with the rest of its phase
still open; 0.54.0 and 0.55.0 walked the open nodes each time (#1237), which made a
from-scratch run of 50,000 unpartitioned assets spend 38 s in its steps where it had spent 6 s.

The limit that decides is a count, not a time. The run loop counts what it looks at to follow
its nodes (`OpenNodes::work` in `barca-run`: the batches in flight each time it goes round and
for each node that ended, and each upstream of such a node) and the coordinator counts the tags
`take_closed` and `open_tags` look at (`Coordinator::tag_work`); the sum is printed with the
number of nodes read. It is about 5 per node for this DAG at any size and on any machine, and
the number of nodes loaded when something walks them, so the limit of 10 has no noise to
allow for. `python/tests/test_run_loop_work.py` holds the same count at 51 and 301 nodes in
the quick Python subset of every merge. What the count can detect: a walk through one of the
counted places, which are the ones that existed, and any new use of `open_tags` or
`take_closed` per node. What it cannot: a walk written somewhere that is not counted (a new
scan of `batch.open`, of the coordinator's items, of the results so far).

The timed limit is the backstop for that. It is a ratio of two runs of one binary on one
machine, so the runner's speed and the build profile cancel, and it is set far from both
sides: the fixed build measures 1.1 to 1.8 and a build with the walks 5 to 7. It detects a
per-node cost that grows with the nodes about as fast as that of 0.54.0 did, or half as fast;
one that grows a quarter as fast passes it and is found only by `benchmarks/scale`, which is
measured, not gated. The first form of this check timed 5,000 nodes against 1,000 with a limit
of 1.5: the fixed build measured 0.90 to 1.48 on the reference machine and 1.77 on the CI
runner, inside the 1.89 to 2.68 of the unfixed one, so it could not be gated on. At that size
the walk is one to two times everything else the coordinator does for a node, and a
1,000-node run is too short to be a base. Neither limit covers the wall time, the planning or
the start of the run (about a millisecond per node on a disk, most of it one database commit
per new definition). The check takes 25 to 40 s on the reference machine's disk, most of it
that start.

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

The probe passes its default budgets at 5,000, 50,000 and 200,000 keys since #656
(2026-12-04, release build, [results](../../benchmarks/RESULTS.md)): server peaks of 27,216,
30,792 and 31,716 KiB over the whole probe, a cold `/state` of 0.05, 0.26 and 1.14 s, and
`/health` answered in 24 ms or less throughout. The peak no longer grows with the keys; the
cold time still does, about 3 microseconds a partition key: one pass over the recorded rows for the
ages and one file lookup for each key of the nodes whose results the read returns. Earlier
failed records are retained: 0.56.0 measured 89 to 145 MiB for the same cold read at 200,000
keys (114,048 KiB in the probe), and before that a 200k sample reached 102,752 KiB while
serving unchanged runs, a later post-run `/nodes` probe 135,024 KiB with an 11.27-second cold
request, and a cold-only profile 2.58 seconds with 85,284 KiB.

What the compact read covers is narrower than inspection: a graph of sensors and
single-dimension partitioned assets on this machine's disk, whose recorded proofs are valid.
Within it a missing artifact is reported per key without expanding the domain (#656: 1.0 to
1.6 s and 29 MiB at 200,000 keys, against 4.9 to 6.6 s and 1.2 to 2.5 GiB). Outside it the
full prediction answers: after a code edit, a failed key, a change of the key set, and for
any graph with an unpartitioned asset, a task, a cutoff, a remote store or a server's
ledger ("Predictions over many keys", below, says what it holds). The server returns the
memory of such a read to the operating system; it does not bound the peak. Cached millisecond responses and the one-second background wait are not
completed-validation latencies; expired availability still looks up every file of the
returned nodes. Native history retention for uncounted results is per logical node;
counted-key histories, failure history, source bytes and unsupported-proof fallback retain
their existing scaling limits. `scripts/perf-gate.py` gates the compact read at 20,000 keys
(Gates, above); the harness at 200,000 keys is measured, not gated, and is not an enforced
whole-project quota.

### Predictions over many keys

The full prediction (`barca status` and the server's reads where the compact read cannot
answer, and every `barca get|run --dry-run`) decides a `partitions_from` node a window of
4,096 keys at a time and keeps counts, the 20 least keys that would run and what changed for
them (#656). It held every key before, about 1.9 to 3.4 KB a key, for as long as it ran.

Run-hash digests now occupy an anonymous scratch file shared by all partitioned nodes.
Its read cache holds at most 4,096 digests (128 KiB) across all nodes; each node reserves
32 bytes on disk per key. The file closes when the prediction releases its last slice.
Scratch I/O errors fail the command rather than restarting with a full-memory prediction.
Source JSON is read through a buffered artifact reader, including a packed result's exact
range. Arrays are consumed one value at a time, so the prediction does not first allocate
the whole JSON text and array. Each source's keys and value digests are inserted into a
disposable local SQLite index, shared by all nodes using that artifact. The index requests a
128 KiB SQLite page cache, disables memory mapping, and retains at most 4,096 entries in
its read window. A uniqueness tree maintained during insertion detects repeated keys without
a whole-domain in-memory sort. Repeated object members are normalized on disk to the
first key position and last value digest, matching the ordinary JSON source reader.
A list's repeated key is normalized the same way, to its first position (it has no value
digest), so a domain holds each key once (#1342); a literal axis reaches the index without
repeats, because the Python frontend declares a repeated literal key once. Whole-input token indexes replace earlier
entries for the same display id, matching the held run-hash map; equal tokens from distinct
ids remain separate contributions. Conformance:
`repeated_object_keys_keep_first_positions_and_last_value_digests`,
`repeated_ids_replace_tokens_while_distinct_ids_keep_equal_tokens`, and
`python/tests/test_predict_duplicate_windows.py`, and
`python/tests/test_repeated_partition_keys.py`. Its directory is removed when the last source owner drops.
Index errors propagate as infrastructure failures. Temporary indexes use the configured
system temporary directory (`TMPDIR` on Unix). Their space grows with the domain, separately
from coordinator RSS; a memory-backed temporary filesystem uses RAM for that backing.
Missing-result and recovery membership sets use anonymous sparse bitmaps in one shared file,
with at most eight 1 KiB pages cached across all sets. Each set retains constant-size range
and count metadata. Completed sets are shared immutably instead of copied for each reader;
recovery enumerates at most one lookup window of positions at a time. A node's predicted
run membership also lives in this arena: recovery excludes those keys even if an old cache
hit remains, so a coordinate refresh is not counted again as a missing-artifact recomputation.
Empty sets open no file, and bitmap I/O failures propagate rather than becoming absent members. The logical
bitmap extent still grows with the highest key position on disk. Conformance:
`huge_sparse_positions_use_a_fixed_cache_and_empty_sets_open_nothing`,
`frozen_sets_share_storage_and_interleaved_cursors_keep_their_order`, and
`read_failure_is_not_a_missing_member_or_a_successful_iteration`, and
`many_sets_share_a_bounded_cache_without_aliasing_their_positions`. A 100-reader graph
sharing one source domain matches the full-held report with a 64-descriptor limit while
actively using prediction windows (`test_a_wide_prediction_does_not_open_one_bitmap_file_per_chunk`).
Before
moving source entries and run-hash digests to disk, measurements were about 60 bytes a
partition key: 45 MiB (`status`) and 77 MiB (dry run) at 400,000 partition keys against 27
and 59 MiB at 100,000, where 0.57.0 peaked at 735 to 796 MiB and at 193 to 231 MiB. A dry
run's peak includes a 32 MiB page cache that does not grow with the keys. In that earlier implementation, time grew
with the keys, about 4 microseconds each (one hash and one lookup of the recorded rows
a key): 1.5 to 1.6 s of a 2.1 to 3.3 s command at 400,000 keys.

After both scratch-storage changes, a source-only seed and two uncomputed keyed nodes
measured 26.2 MiB median native peak at 100,000 source keys and 28.5 MiB at 400,000, with
1.062 s and 4.267 s median wall time (`fast`, pool 4, three samples each). Every prediction
reported the complete domains, zero unknowns and no full-hold retry. These observations do
not establish a bound for other shapes or a regression ratio against a previous build.
[Source index prediction scaling](../../benchmarks/RESULTS.md#source-index-prediction-scaling-2026-12-06)
records all samples and the reproducer.

A node is decided by window when its dimensions are all literal or all use `partitions_from`, it is an asset, sensor or
task, and what it reads and what reads it is either
unpartitioned or another windowed node. Different domains use exact display-id lookups
on disk, falling back to the whole-input token cursor when no aligned identity exists.
Missing-artifact recovery maps positions by those same identities, including recursive
recovery through several domains; a shared domain retains its ordinal shortcut. Coverage
of written digest slots uses the shared bitmap arena, so repeated static planner chunks
cannot hide an unwritten slot or falsely make a complete input look unfinished.
Conformance: `python/tests/test_predict_domain_windows.py`.
Partitioned Manual assets read prior output evidence for only the current decision window.
Output revisions are retained in anonymous scratch storage with ordinal descriptors sharing
the bounded digest cache. Aligned readers restore one window's revisions; whole-input
readers consume exact run-hash-plus-output tokens from the disk index. Both cache-token
and display-ID explanation order match full-domain prediction, including when Manual code
changes or a cached artifact disappears. Conformance:
`test_manual_output_evidence_survives_windows_for_aligned_and_whole_readers`.
Cutoff assets also use these windows. A cached cutoff contributes its exact partition and
content hash; a cutoff predicted to run contributes no assumed old output and marks its
readers unknown unless they are forced to run. Forced refreshes retain key previews and
change explanations. Whole-input indexes preserve partition identity when equal bytes
move between keys. Conformance:
`test_cutoff_output_tokens_and_unknown_readers_match_by_window`.
Repeated display IDs share their output evidence until every occurrence in a window has
saved it, then release that evidence once. Whole-input last-wins tokens therefore preserve
folded outputs even when duplicate positions share a window. Conformance:
`test_duplicate_positions_keep_output_evidence_until_the_window_is_released`.
Partitioned sensors use the same revision storage. Whether a sensor has any recorded output
is a graph-sized summary populated by indexed existence probes, including when its current
source is missing or its selected keys have no prior output. Sensor polling remains after
phase decisions: only run-position masks are retained, and at most one reconstructed window
is handed to the poller. The persistent poller's cost model releases completed exact-key
estimates at that boundary and retains aggregate sibling priors. A failed poll invalidates
all revisions for its base, including earlier windows' scratch entries; later successes do
not restore them during the same prediction. Duplicate positions share their returned
polling result. Polling records no metadata or project artifacts. Conformance:
`released_sensor_presence_is_graph_sized_and_a_poll_failure_invalidates_old_tokens`,
`output_evidence_reads_only_requested_ids_and_latest_successful_revisions`,
`output_evidence_keeps_opaque_ids_and_revisions_in_both_read_shapes`,
`finished_exact_estimates_leave_the_model_but_keep_sibling_priors`, and
`python/tests/test_predict_sensor_windows.py` and
`python/tests/test_predict_sensor_opaque_windows.py`. Indexed explanations use the same
sensor/input labels as ordinary explanations, including parsed identities for opaque keys.
Both full and windowed metadata reads preserve the complete UTF-8 ID and revision, including
embedded NULs, by reading their bytes rather than the local driver's truncated text form.

Multiple source
dimensions form an ordinal Cartesian view: dimension names are sorted and the last varies
fastest, preserving expansion order without retaining product keys. The view holds only
per-dimension descriptors, strides and one current source entry per dimension. Slower axes
sharing a snapshot use point reads without evicting the fast axis's sequential read window.
A decision window contains only its own compound keys and value hashes. Conformance:
`a_million_keys_need_only_dimension_metadata_and_current_entries`,
`empty_sources_and_shared_snapshots_preserve_domain_identity`,
`slow_shared_axes_do_not_replace_the_fast_axis_read_window`,
`test_compound_predictions_match_the_full_domain_in_bounded_windows`,
`test_polled_compound_sources_use_the_current_product_without_recording_it`, and
`test_shared_source_axes_and_batched_readers_preserve_the_product`.
Literal domains use ordinal ranges during prediction planning, preserving the original
phase, chain and chunk order without expanding Cartesian products or retaining a global
key-order map. Literal axes share disposable indexes by their ordered normalized keys.
Unsupported plans retry the original planner before deciding any range-backed step.
Empty-axis behavior is unchanged. Ordinary execution still expands static products.
Conformance: `range_plans_preserve_static_chunks_chains_and_phase_layout`,
`a_million_static_product_keys_remain_ordinal_ranges_during_planning`, and
`python/tests/test_predict_static_windows.py`.
A step that reads such a node whole (`collect()`)
is hashed against every key of it through a disposable token index. Insertion maintains both
display-id and token order on disk. Cache hashing merges sorted cursors (at most 4,096 tokens
per input cursor), preserving duplicates; explanation components hash tokens in display-id
order. No complete input hash map or token vector is held for that phase. Each index requests
a 128 KiB SQLite cache with mapping disabled and is dropped when the phase releases it.
The [whole-input measurements](../../benchmarks/RESULTS.md#whole-input-prediction-tokens-2026-12-06)
record a source-only seed, two uncomputed keyed nodes and a collector at 100,000 and 400,000
source keys (three samples each), plus a complete-document comparison with the test-only
full-held predictor. RSS still grows in those samples; they do not establish a universal
bound or a fixed/per-in-flight cost model.
Aligned readers still hold and release their own window's hashes. Scratch errors propagate
instead of silently retrying with all keys held. `--refresh` (whole assets or coordinate
selectors, with or without cascade) and `--refresh-all` use these windows too. A refresh
naming only whole assets retains its uniform forced roots once per node. Coordinate refresh
and stale-cache evidence remain per key: 32-byte root codes share the run-hash scratch file
and its bounded cache, with root strings interned per node. Only the current window's keys
are loaded into decision state; a whole reader uses the first contributing display id,
with the same precedence between refresh and stale evidence as the full-held predictor.
Fresh siblings remain fresh. Selectors are validated once against the complete indexed
source, one entry at a time, using the same parsed display ids and errors as full-held
validation. A selector naming a key after the first window is not rejected; empty domains
still return before selector validation, as before.
Reports preserve refresh reasons, partial cache hits, accepted-time successes and stale-cache
warnings. Conformance:
`whole_asset_refresh_evidence_is_constant_per_node_and_keeps_alignment_and_fan_in`,
`counted_refresh_reports_preserve_partial_and_accepted_time_successes`,
`stale_roots_survive_window_release_without_marking_fresh_siblings`,
`root_codes_keep_only_interned_names_across_many_windows`,
`test_coordinate_refresh_uses_windows_with_the_same_complete_report`,
`test_coordinate_refresh_errors_match_the_complete_domain`, and
`test_whole_asset_refresh_uses_windows_with_the_same_complete_report` (warm, edited and
missing-artifact projects, including `--no-cascade` and several named assets).
`--poll-sensors` also decides supported asset/task domains by window, expanding from the
new sensor outputs. A command-local replay stores observation references, freshness
revisions, errors and elapsed function times in a private SQLite file (128 KiB page cache,
mapping disabled); it preserves the internal content hash omitted from public artifact JSON.
A retry with all keys held reuses these observations instead of executing sensor functions
again. Overlapping and duplicate requests likewise reuse an observation; absent replies are
replayed as the same failure. Only the current callback batch is loaded into memory. The
replay opens nothing until its first observation and removes its directory on drop. Scratch
errors propagate, and the reported total polling time includes work before a retry. No
observation is recorded in project metadata or artifacts. Conformance:
`observations_are_disk_backed_and_preserve_failures_and_byte_keys`,
`replay_corruption_is_not_a_missing_observation`,
`retries_and_overlapping_keys_reuse_success_failure_and_missing_reply`,
`concurrent_requests_and_duplicate_ids_do_not_evaluate_again_or_overwrite_success`,
`test_polled_sources_are_predicted_in_windows_with_the_same_report`,
`test_failed_polled_source_preserves_the_same_prediction_and_records_nothing`, and
`test_polled_source_is_evaluated_once_for_repeated_and_opaque_keys`.

A key whose display id parses as a different coordinate still uses windows. Change
explanations preserve the ordinary predictor's parsed-key behavior: complete disk-backed
input indexes supply an exact aligned token and refresh/stale evidence when present,
otherwise the whole-input component and first refresh/stale root; dictionary source value digests have lazy on-disk key lookups. These indexes
never add all input hashes or source values to the current decision window. Input indexes
are released at the phase boundary. Conformance:
`indexed_components_choose_the_exact_id_before_the_whole_input`,
`parsed_key_lookups_are_byte_exact_and_do_not_replace_the_read_window`,
`test_keys_a_step_id_does_not_read_back`, and `python/tests/test_predict_opaque_windows.py`.

With a server ledger, supported predictions also use windows. A private prediction ledger
scope loads the hashes of each decision or recovery window before reading its answers.
Only that batch remains in the active answer map. First hits and misses are retained in a
disposable SQLite replay (128 KiB page cache, mmap disabled), including content digests and
opaque byte keys, so repeated lookups do not ask a changing server again. Scratch and
network failures fail the command. No run or refresh is posted by prediction. Normal
execution retains its existing ledger strategy. Conformance:
`windows_bound_active_answers_and_replay_first_hits_and_misses`,
`a_later_unreachable_window_is_an_error_and_not_a_replayed_miss`,
`replay_storage_errors_are_not_cache_misses`, and `python/tests/test_predict_ledger_windows.py`.

The range planner can compute a selection's static rectangular envelope without cloning
literal keys or expanding either Cartesian product. It preserves the ordinary pre-filter's
all-or-nothing handling of absent values, duplicate entries and worker-chunk layout.
Source indexes can project an axis on disk while preserving source order and value digests.
Supported predictions with `--partition` use these indexes too. Sparse tuple correlation
keeps selected ordinal positions in private SQLite storage (128 KiB cache, mmap disabled),
not a product-sized in-memory mask. Chunk boundaries map from the rectangular envelope to
selected ordinal ranges, retaining the ordinary plan's ordering and empty-chunk removal.
The tuple filter still walks that envelope; its time scales with the pre-filtered product.
Selected/skipped counts, fan-in skips, warnings and selection errors match the full-held
predictor. Source projection preserves repeated object-member positions and last value
digests where the ordinary projection does. No project metadata is written by selection.
Conformance also includes `sparse_coordinates_preserve_order_and_original_chunk_boundaries`,
`selected_ordinals_cross_index_pages_without_losing_physical_positions`,
`direct_source_projection_counts_repeated_object_members_and_uses_last_values`,
`python/tests/test_predict_selection_windows.py`, and selected/polled server-ledger cases in
`python/tests/test_predict_ledger_windows.py`.
Conformance: `selected_range_plans_preserve_the_prefiltered_chunk_layout`,
`a_selected_static_product_is_planned_without_materializing_either_domain`,
`projected_axes_keep_source_order_duplicate_positions_and_value_digests`, and
`projection_crosses_read_windows_and_propagates_scratch_failures`.

A request copies pin policy once through the metadata owner into disposable
SQLite storage (128 KiB page cache, mapping disabled). Graph traversal loads base-node pins
only; expanded decisions and pruning read exact display IDs from the shared snapshot.
Pruning memoizes only the current coordinate's graph walk. Supported predictions with user
pins filter ordinal domains on disk, composing pin demand with partition selections while
preserving original chunk boundaries and pre-pruning selection counts. Dynamic packing keeps
the weights from before pin pruning. A chunk clears its inputs only when all its retained
keys are pinned. Status still inspects every node without pruning. Unknown-source diagnostics name the first
missing dimension by name, matching expansion order. Each chosen pin hash and
the first observed artifact reference (including its internal digest) are written to indexed evidence before the output reference leaves the decision window. Recovery replays that reference even if later metadata or ordinary ledger answers
differ. Missing pinned artifacts remain usage errors when needed by subsequent windows; they are never
silently recomputed. Scratch errors propagate. A full-held retry shares the captured policy
and observed references.
This does not bound ordinary execution's expanded membership or decided-pin outputs.
Conformance: `snapshot_retains_chosen_versions_and_removes_its_scratch`,
`demand_keeps_only_the_current_coordinates_and_respects_other_paths`,
`repeated_filtering_preserves_parent_chunks_and_propagates_policy_errors`,
`stale_roots_survive_window_release_without_marking_fresh_siblings`,
`a_released_pin_keeps_its_first_reference_even_when_the_ledger_answers_missing`,
`a_prediction_retry_keeps_its_captured_pin_policy`,
`python/tests/test_predict_pin_windows.py`, and `python/tests/test_partition_pins.py`.

A caller that is handed the keys is decided by window too: a node's key views
(`barca status NODE --grid`, `--keys`, `--overview` and `--key`, and the server's
`GET /assets/{name}/partitions/grid`, `/keys`, `/overview` and `/key`) and the views of
`barca sql` and `POST /sql/query`. Once every window is decided, the prediction lists the
display ids of each windowed node's keys and of the keys that would run, read back from the
source index and the run-membership bitmap. `barca sql` and `GET /sql/views` are also handed
the run hash of each key of the partitioned nodes whose rows the query can read (every node
for the server's catalog) that a run would take from the cache, read back from the same
scratch file (#1388): one more id and a 64-character hash a key. The lists are what these callers are handed:
about 0.1 KB a key, against the 1.9 to 3.4 KB a key the step, run hashes and cached output
were while every key was held. What such a caller builds from the lists still grows with
the keys: a key view keeps a state and the latest attempt of every key of the node's chain.
At 200,000 keys an asset (two chained assets, 400,000 partition keys),
`barca status NODE --overview --json` peaks at 339 to 359 MiB where it peaked at 799 to 904 MiB,
and takes 7.8 to 9.3 s of user CPU where it took 4.5 to 5.7 s: deciding by window and listing
the keys costs time. These callers also write the prediction's scratch file under the temp
directory, as a dry run does, and fail (exit 3) when it has no room; a read that is killed
leaves the file behind
([measurements](../../benchmarks/RESULTS.md#key-views-and-the-servers-routes-at-200000-keys-2026-12-23)).
Conformance: `python/tests/test_predict_listed_windows.py` compares these reads with the
prediction holding every key after code edits, key-set changes, a failed key and deleted
result files, over `partitions_from`, literal, compound, empty, repeated and unusual keys,
a `Manual` node and a pinned key, from the CLI and from a server.

The prediction holds every key, as before:

- where the key strategy cannot represent the plan;
- where the caller is handed the run hashes: `barca get --cached`;
- when a window meets an unsupported decision, the prediction starts again holding every
  key and reports the same.

With a remote store a `partitions_from` node below a sensor or asset source is reported `partitions_unknown`
by a local `status` or dry run (the source's recorded value is named by a store URI), so
nothing is expanded there; that is the behavior before this change too.

The two predictions are compared on one project by `python/tests/test_predict_windows.py`
(`BARCA_TEST_PREDICT_WINDOW`: windows of 1, 2 and 7 keys against every key held, at two pool
sizes, after code edits, key-set changes, a failed key and deleted result files), and
`scripts/perf-gate.py` fails a prediction that holds the keys again (Gates, above). The
server's routes, a project with a `file://` store and one with a server's ledger were
measured on 0.63.1 and on the change that lists the keys
([measurements](../../benchmarks/RESULTS.md#key-views-and-the-servers-routes-at-200000-keys-2026-12-23)):
none of them holds every key for `status`, a dry run, `GET /state` or `GET /nodes`. A new
server's own peak at that size is not the prediction's: its first checkpoint packs small
results ([cache] `pack_small`, on by default), which reads every loose result row of an
asset and took 346 to 415 MiB at 200,000 keys an asset, against 29 to 52 MiB with packing
off. Not measured: an object store other than `file://`, the ledger above 20,000 keys an
asset, and a heap profile (the figures are the process's peak resident memory).

### Cold runs over many keys

A cold run is not inside the warm budgets above, and its coordinator memory still grows with
the number of keys. What bounds part of it (#655):

- **Windows.** A dispatch of more than 10,000 steps is handed to the coordinator a window at
  a time (`barca_run::execution::window`). A window is closed under everything the coordinator
  orders: a key with the same key of the steps it reads or is read by, every key of a batched
  call, and a step with the whole step before it where the plan orders them so. It holds at
  least 10,000 steps and at least twice as many such groups as the workers take steps at once,
  so a window of calls of 1,000 keys on four workers is 16,000 steps. The coordinator holds two
  windows at a time; when every step of one is over, its outputs, failures and skips are read
  as a whole node's are, its items and results are released, and the next is loaded. A
  dispatch that cannot be cut (every key reads one unpartitioned step loaded with it), one that
  computes cached steps again, and one whose batched calls the coordinator cuts as the run
  goes ([execution](execution.md), "calls are cut by count") are loaded whole, as before. Of a
  dispatch prepared while a node it reads in step is still running, every step that waits for
  a step the coordinator holds is in the first window, whatever its size (at most what two
  windows of that node hold, for a step that reads it key for key); the other windows read
  recorded results and are cut and loaded as any are.
- **Preparation.** New/changed ordinary partitioned definitions and full refreshes use
  indexed key preparation too: ordinary/count-cut fragments decide at most 10,000 keys
  before loading work, with pool-dependent limits on open fragments and at most two
  windows of open keys per node (enlarged for twice pool capacity in complete count calls).
  Deferred count calls
  can span fragments; fixed/all/label groups retain complete potential membership. Known
  ordinary freshness proofs preserve early sparse/fresh pruning before domain expansion.
  When all inputs are known whole and grouping is ordinary/count-based, registration keeps
  one owned sequence of key locations and consumes it by cursor. It does not build per-key
  readiness, waiter or suffix-prefix maps. Count cursors retain declared domain order across
  worker chunks. Unsettled inputs and fixed/label groups retain indexed preparation.
  `settled_ordinary_domains_do_not_build_per_key_readiness_indexes` and
  `settled_count_cursor_retains_declared_order_across_worker_chunks` cover that distinction.
  This bounds each decision fragment, not domain registration, retained hashes or outputs.
  `test_load_windows.py` compares rows, artifacts, retries and failures and asserts the
  preparation bound through `BARCA_TRACE_TIMING`'s `key_preparation N keys` points.
- **Finished scheduling estimates.** Once a partition key's coordinator item is read,
  its changed exact cost estimate goes to the recorder with progress, and leaves the
  cost model's exact and observed maps. Active keys keep exact retry priors; sibling/base
  priors stay in the model. Recorder estimates use the progress transaction with best-effort
  upserts, matching terminal persistence. Pending estimates return with the recorder tail
  and join the terminal snapshot before aggregate priors. A failed estimate statement does
  not roll back step results. This is not a bound on a recorder queue under a write outage.
  Conformance: `finished_exact_estimates_leave_the_model_but_keep_sibling_priors`,
  `finished_estimates_share_progress_and_the_unwritten_tail_reaches_the_ledger`, and
  `a_best_effort_estimate_failure_does_not_rollback_progress`.
- **Keys.** A partition key's dimensions are one shared allocation, not a map of its own for
  each of the three or more places a step's key is held.

The [ordinary-preparation diagnostic](../../benchmarks/scale/results/fedora-ordinary-preparation-2026-12-06.json)
records one cold sample over 100,000 keys per pool plus fresh-process no-op and one-key
follow-ups, with source and binary identities. The
[settled-cursor paired measurements](../../benchmarks/scale/results/fedora-settled-cursor-paired-2026-12-06.json)
compare three alternating cold pairs at that size; their total peak-RSS and wall-time ranges
overlap, and every no-op/one-key follow-up retains the expected step count. It does not establish a scaling slope or an
improvement; full-domain registration and retained hashes/output references remain a gap.

The [finished-estimate paired measurements](../../benchmarks/scale/results/fedora-stream-estimates-paired-2026-12-06.json)
record three cold/forced-refresh pairs at 100,000 keys plus warm controls and complete exact
history-row counts. The cold sample peak-RSS ranges improve in that workload; refresh ranges
overlap. They are not a scaling budget or fixed/per-in-flight cost measurement. The artifact
also retains fixed-memory gate failures and an unchanged nine-gate passing recheck after a
controlled reset of only the owned executable's file cache; no gate limit was changed.

Per-key outputs, run hashes, batch grouping, attempts, progress counts and what the metadata
database records are those of a run loaded whole (`python/tests/test_load_windows.py` compares
the two, with a retried key and with a failing one). Indexed aligned readers, including
count-cut readers of settled keys, prepare from the producer's first window as specified in
[execution](execution.md); neither the last window nor whole-node completion is a barrier.
Readers outside that indexed path retain their domain-coverage and whole-result barriers.
Capacity and weight ordering are kept within loaded windows rather than every key of a
dispatch, and windows not yet loaded do not start after an infrastructure or usage error.
Steps of two phases that ran at once are reported in the order they ended, which a windowed
load can change.

Measured (2026-12-04, Ryzen AI MAX+ 395, `release` build, 4 workers, load 4-8;
`benchmarks/incremental_dag/bench.py`, case `seed`; [results](../../benchmarks/RESULTS.md)):

| Keys (steps) | 0.56.0: wall, coordinator peak | With windows: wall, coordinator peak |
| ---: | --- | --- |
| 50,000 (100,001) | 10.5-10.9 s, 486-503 MiB | 9.4-10.3 s, 350-362 MiB |
| 200,000 (400,001) | 51.7-55.7 s, 1,689-1,749 MiB | 43.5-46.5 s, 1,100-1,120 MiB |

Between the two sizes the peak grows by 2.5-2.6 KiB a step (4.1-4.3 on 0.56.0). It is not
bounded: at the end of a run about 1.9 kB of heap is held for each step that ran (0.8 the
results the terminal record is written from, 0.3 coordinator tables that do not shrink, 0.26
run hashes, 0.23 the cost model's per-key estimates, 0.1 the artifacts pinned against
collection), and writing the terminal record takes about 0.5 kB a step more for its
duration. The merge gate holds the slope (Gates, below), not a ceiling.

After the run, the command checks `.barca/` against its size limit and packs small results
(`barca docs disk`). Until 0.63.1 both held every row of the metadata database: the first
check of a day kept each row and each file's path in several maps to plan an eviction it
does not make under the limit, and a pack pass read every loose row of an asset before it
packed what its five seconds allow, at every command until the asset was packed. The check
now decides from the walk's totals whether it is over the limit, and under it counts the
rows 20,000 at a time; a pack pass
reads 16,384 rows of an asset's keys at a time, each artifact path with every row that names it. Over the limit the
check holds every row, as before. Under the limit it keeps no path: its
walk keeps one size for each artifact file and the count keeps one for each recorded
artifact path, both under the first 16 bytes of the path's SHA-256, and a check that finds
`.barca/` over its limit walks it a second time, with paths, to plan the eviction.

Measured (2026-12-23, Apple M4 Max, macOS 26.2, `release` build, 4 workers, load 6-17, one
to three runs; [results](../../benchmarks/RESULTS.md)): the peak of the cold `get` went from
492 to 365-393 MiB at 50,000 keys and from 1,401 to 811-900 MiB at 200,000, and that of the
next commands once the results had settled from 150-167 to 91-97 MiB and from 385-398 to
106-166 MiB. What is left of the cold peak is the run's own memory, which this did not
change: the key domain and its preparation before the first step starts, the loaded
windows, and what the run holds for each finished step. After the run the first check of a
day still holds one size for each file under `.barca/` and one for each recorded artifact
path.

The wall time is lower because of a change beside the windows: the coordinator added up the
weight of every key a worker had leased each time it looked for a step to start, a fifth of
its time in this run of calls of 1,000 keys; the keys of one call weigh the same, and it now
reads one. Warm runs are what they were: one changed key at 200,000 keys takes 14.9-15.2 ms
of coordinator CPU and 14.9-15.1 MiB (13.3-14.9 ms and 14.9-15.3 MiB on 0.56.0).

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
| [#655](https://github.com/barca-orc/barca/issues/655): full bootstrap/validation retains whole-domain state | Bounded admission, completion buffers and persistence; release completed per-key state. Admission is bounded (a dispatch is loaded in windows, "Cold runs over many keys"); the decisions, the finished keys' results and the terminal record are still held for every key | Peak that does not grow with the key count beyond the output references: decisions made a window at a time, finished results written and dropped, a terminal record that reads no whole-run set; refresh scaling |
| [#656](https://github.com/barca-orc/barca/issues/656): expensive cold/post-run inspection | Maintained summaries and explicit checking state | Cold, invalidated and cached requests; unchanged-run invalidation; concurrent responsiveness; long-run retained memory |
| [#654](https://github.com/barca-orc/barca/issues/654): duplicate matching work (server runs share in-flight asset steps, and a cancelled run keeps the ones another run waits for; its limits are in [execution](execution.md#open-questions-and-gaps)) | Shared in-flight asset ownership | Real overlapping requests, identical/different hashes, partial key overlap, cancellation, failure and restart |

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
