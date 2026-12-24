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

Not covered by this layout: the walk is shared only by files in one directory, so a chain with
one pipeline file per directory still takes time that grows with the square of the number of
files (400 files, one per package directory: about 6 s of CPU on 0.63.7 and about 4 s after
#1346, measured in review under the same load).
