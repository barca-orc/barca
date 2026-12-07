# Partitioned sensor prediction

Linux fast-profile diagnostic at `056a7748febbefccc8c83ad0a7bda82e723b1b85`, pool of 4. Each cell is the median of three fresh CLI processes. Peak memory is the coordinator’s own VmHWM in MiB. The key source was already materialized.

| Keys | Command | Windowed MiB | Held MiB | Windowed seconds | Held seconds |
|---:|---|---:|---:|---:|---:|
| 16,384 | status | 23.2 | 35.9 | 0.465 | 0.165 |
| 16,384 | dry-run | 23.1 | 36.1 | 0.365 | 0.114 |
| 16,384 | dry-run with sensor polling | 34.8 | 80.6 | 3.169 | 2.869 |
| 65,536 | status | 24.6 | 97.7 | 1.366 | 0.365 |
| 65,536 | dry-run | 23.8 | 97.5 | 1.366 | 0.315 |
| 65,536 | dry-run with sensor polling | 36.2 | 278.9 | 12.136 | 11.632 |

All normalized reports matched across strategies and repetitions. At 65,536 keys, windowing added about one second to the plain dry-run. Worker peaks, cold execution, and release-profile budgets require separate measurements.

Reproduce from the worktree root with a fresh output directory.

```bash
.venv/bin/python benchmarks/partition_audit/sensor_prediction.py --bin .venv/bin/barca --profile fast --root target-local/sensor-recheck --sizes 16384 65536 --runs 3 --held-control
```
