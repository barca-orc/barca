"""Time `barca sql` calls on a populated project (#1220): wall, user and system seconds.

    python benchmarks/sql_startup/generate.py /tmp/sqlproj
    (cd /tmp/sqlproj && barca get pipeline.py)             # fill the cache, once
    python benchmarks/sql_startup/bench.py /tmp/sqlproj --barca .venv/bin/barca [--runs 5]
    python benchmarks/sql_startup/bench.py /tmp/sqlproj --barca old/bin/barca --slow-runs 1

Each query is a fresh process, run `--runs` times after one untimed call; the table gives the
median wall time and the user and system CPU of that call's whole process tree (the Python
helper included). The queries that open every view (`show tables`, an unknown view) run
`--slow-runs` times, and so does every query with `--slow-runs` alone and `--runs 0`: use
that for a barca from before the change, where every call opens every view. `BARCA_TRACE_TIMING=1`
in the environment prints where one call's time goes.
"""

from __future__ import annotations

import argparse
import os
import statistics
import subprocess
import time
from pathlib import Path

# (label, query, opens every view)
QUERIES = [
    ("count(*) over the 150k-row table", "select count(*) from big", False),
    ("count(*) over a partitioned view, 1,400 keys", "select count(*) from c3_p19", False),
    ("one unpartitioned json asset", "select n from u600", False),
    ("join of two views", "select count(*) from big b join c0_p0 p on b.id = p.v", False),
    ("barca.runs", "select count(*) from barca.runs", False),
    ("no view (select 1)", "select 1", False),
    ("show tables", "show tables", True),
    ("an unknown view (exit 2)", "select * from bigg", True),
]


def once(barca: str, project: Path, query: str) -> tuple[float, float, float, int]:
    """One call: (wall, user, system) seconds of the process tree, and its exit code."""
    start = time.perf_counter()
    child = subprocess.Popen(
        [barca, "sql", query, "--json"],
        cwd=project,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        stdin=subprocess.DEVNULL,
    )
    _, status, usage = os.wait4(child.pid, 0)
    child.returncode = os.waitstatus_to_exitcode(status)
    wall = time.perf_counter() - start
    return wall, usage.ru_utime, usage.ru_stime, child.returncode


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("project", type=Path)
    parser.add_argument("--barca", default="barca")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--slow-runs", type=int, default=1)
    args = parser.parse_args()
    barca = str(Path(args.barca).resolve()) if os.sep in args.barca else args.barca
    version = subprocess.run([barca, "--version"], capture_output=True, text=True).stdout.strip()
    print(f"{version} ({barca}), {args.project}")
    print(f"{'query':<46} {'runs':>4} {'wall s':>8} {'user s':>8} {'sys s':>8} exit")
    for label, query, slow in QUERIES:
        runs = args.slow_runs if slow or args.runs == 0 else args.runs
        if runs == 0:
            continue
        if not slow and args.runs:
            once(barca, args.project, query)
        samples = sorted(once(barca, args.project, query) for _ in range(runs))
        wall, user, system, code = samples[len(samples) // 2]
        wall = statistics.median(s[0] for s in samples)
        print(f"{label:<46} {runs:>4} {wall:>8.2f} {user:>8.2f} {system:>8.2f} {code:>4}")


if __name__ == "__main__":
    main()
