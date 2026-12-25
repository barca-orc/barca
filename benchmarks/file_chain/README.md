# File chain

`barca list` over a project in which each pipeline file defines one asset that takes its input
from the asset of the file before it, which it imports (issue #1346). Every file's imports
reach every file before it, so a load that follows them from each file anew does work that
grows with the square of the number of files. Nothing executes.

```bash
benchmarks/file_chain/bench.sh 10        # BARCA=/path/to/barca, SIZES="50 100 200 500" to vary
```

Measured 2026-12-24 on an Apple M4 Max (macOS, release builds), while other builds ran on the
machine (load average above 20): CPU time is user plus system, which that load changes less
than it changes wall time. 0.63.7: 5 runs each; after #1346: 10 runs each.

| Files | 0.63.7, wall | 0.63.7, CPU | After #1346, wall | After #1346, CPU |
|---:|---:|---:|---:|---:|
| 50 | 89 ± 12 ms | 81 ms | 51 ± 20 ms | 30 ms |
| 100 | 311 ± 31 ms | 284 ms | 79 ± 24 ms | 50 ms |
| 200 | 930 ± 57 ms | 939 ms | 99 ± 16 ms | 85 ms |
| 500 | 13.5 ± 1.7 s | 9.8 s | 235 ± 65 ms | 196 ms |
| 1000 | 32 s (one run) | | 406 ± 37 ms | 387 ms |
| 2000 | | | 1.6 ± 0.4 s | 860 ms |

## One file per directory (#1376)

`LAYOUT=packages` and `LAYOUT=dirs` put each pipeline file in its own directory
(`job_NNNN/pipeline.py`), with and without an `__init__.py`. The walk above was shared only by
the files of one directory, so these layouts kept the growth with the square of the file count.

```bash
LAYOUT=packages SIZES="200 400 800" benchmarks/file_chain/bench.sh 5
LAYOUT=dirs SIZES="200 400 800" benchmarks/file_chain/bench.sh 5
```

Measured 2026-12-25 on an Apple M4 Max (macOS, `fast` profile builds, load average about 3):
CPU seconds (user plus system) of `barca list --json --all`, the median of five runs.

| Files | `packages`, 0.64.0 | `packages`, after #1376 | `dirs`, 0.64.0 | `dirs`, after #1376 |
|---:|---:|---:|---:|---:|
| 200 | 0.64 | 0.04 | 1.3 | 0.16 |
| 400 | 2.5 | 0.09 | 5.5 | 0.58 |
| 800 | 9.9 | 0.18 | 23 | 2.2 |
| 1600 | | 0.40 | | 8.6 |

Files inside packages search the project root alone and share one walk, so `packages` grows
with the file count. `dirs` still grows with its square: each directory is searched before the
root, so a load records, for every directory, where it looked for each module the chain before
it imports (about 640,000 paths at 800 files, in the list of files a server watches for the graph).
What #1376 removed there is the work per path: a parse and a `realpath` for each module from each
directory, and five questions to the file system where there is now a record of two paths.
