"""A no-op run (a) right after its own run and (b) after an unrelated run wrote one row
(`other.py` rewritten and run), on a project from generate.py (#951).

usage: measure.py <barca binary> <project dir> <repeats> <label>

Prints the wall time and the `timings` object of each measured run; keeps each run's stderr
(BARCA_TRACE_TIMING, with its `incremental identities` count) as <project>/<label>-<run>.err.
Build the binary with --release to compare times."""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

binary, root, repeats, label = sys.argv[1], Path(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
env = os.environ.copy()
env["BARCA_TRACE_TIMING"] = "1"
for k in ("BARCA_SERVER", "BARCA_REMOTE_URI", "BARCA_ENV", "BARCA_OUTPUT"):
    env.pop(k, None)
counter = [int(time.time())]


def run(target, tag):
    start = time.monotonic()
    p = subprocess.run(
        [binary, "get", target, "--json"], cwd=root, env=env, capture_output=True, text=True
    )
    wall = time.monotonic() - start
    if p.returncode != 0:
        sys.exit(f"{target} failed {p.returncode}: {p.stderr[-3000:]}")
    (root / f"{label}-{tag}.err").write_text(p.stderr)
    out = json.loads(p.stdout)
    t = out.get("timings") or {}
    steps = out.get("steps") or []
    statuses = {}
    for s in steps:
        statuses[s.get("status")] = statuses.get(s.get("status"), 0) + 1
    return wall, t, statuses


def unrelated():
    counter[0] += 1
    (root / "other.py").write_text(
        f"from barca import asset\n\n@asset\ndef other():\n    return {counter[0]}\n"
    )
    run("other.py", "other")


def show(case, i, wall, t, statuses):
    print(
        f"{label} {case}#{i}: wall {wall:.2f}s plan {t.get('plan_seconds', 0):.2f} "
        f"start {t.get('start_seconds', 0):.2f} steps {t.get('steps_seconds', 0):.2f} "
        f"record {t.get('record_seconds', 0):.2f} statuses {statuses}",
        flush=True,
    )


run("pipeline.py", "warm")
for i in range(repeats):
    run("pipeline.py", "settle")
    show("a", i, *run("pipeline.py", f"a{i}"))
    unrelated()
    show("b", i, *run("pipeline.py", f"b{i}"))
