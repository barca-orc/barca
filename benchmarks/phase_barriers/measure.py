"""Run a scenario of generate.py from scratch and compare its wall time with the longest chain
of steps by declared inputs alone (#1192).

usage: measure.py <barca binary> <project dir> <scenario> [repeats=3] [pool=4] [window]

Each repeat deletes `.barca/` and `spans.txt` first, so every step runs. `window` loads each
dispatch of more steps than that in windows (`BARCA_TEST_LOAD_WINDOW`; 10,000 steps without
it, more than any scenario here has), to measure what a windowed load costs a small project.
Prints, per run:

- `wall`: the `barca get` process;
- `steps`: first step start to last step end, from the spans the steps wrote;
- `by inputs`: the longest chain through `deps.json`, each step taking its measured time (what
  a scheduler that starts a step as soon as its own inputs are done would take with enough
  workers);
- `barrier wait`: `steps - by inputs`;
- `busy`: the average number of steps running at once (summed step time / `steps`);
- `<step> ended at`: for a scenario that names a step to watch (`prep`: the last step of the
  chain that does not read the step being prepared), when it ended after the first step started.
"""

import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

binary, root, scenario = sys.argv[1], Path(sys.argv[2]), sys.argv[3]
repeats = int(sys.argv[4]) if len(sys.argv) > 4 else 3
pool = sys.argv[5] if len(sys.argv) > 5 else "4"
graph = json.loads((root / "deps.json").read_text())
deps = graph.get(scenario, {})
watch = graph.get("_watch", {}).get(scenario)
env = {k: v for k, v in os.environ.items() if not k.startswith(("BARCA_", "DD_"))}
env.update(BARCA_POOL_SIZE=pool, BARCA_REMOTE="off")
if len(sys.argv) > 6:
    env["BARCA_TEST_LOAD_WINDOW"] = sys.argv[6]


def spans():
    out = {}
    for line in (root / "spans.txt").read_text().splitlines():
        name, start, end = line.split()
        out[name] = (float(start), float(end))
    return out


def by_inputs(s):
    """The longest chain of measured step times through the declared inputs."""
    memo: dict[str, float] = {}

    def finish(name):
        if name not in memo:
            start, end = s[name]
            memo[name] = max((finish(up) for up in deps.get(name, [])), default=0.0) + end - start
        return memo[name]

    return max((finish(n) for n in s if n in deps), default=0.0)


for i in range(repeats):
    shutil.rmtree(root / ".barca", ignore_errors=True)
    (root / "spans.txt").unlink(missing_ok=True)
    t0 = time.monotonic()
    p = subprocess.run(
        [binary, "get", f"{scenario}.py", "--json"],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
    )
    wall = time.monotonic() - t0
    if p.returncode != 0:
        sys.exit(f"{scenario} failed {p.returncode}: {p.stderr[-3000:]}")
    phases = json.loads(p.stdout).get("phases")
    s = spans()
    first = min(a for a, _ in s.values())
    last = max(b for _, b in s.values())
    steps = last - first
    work = sum(b - a for a, b in s.values())
    ideal = by_inputs(s)
    watched = f" {watch} ended at {s[watch][1] - first:.2f}s" if watch else ""
    print(
        f"{scenario}#{i} pool={pool}: wall {wall:.2f}s steps {steps:.2f}s by inputs {ideal:.2f}s "
        f"barrier wait {steps - ideal:.2f}s busy {work / steps:.2f} phases {phases} "
        f"spans {len(s)}{watched}",
        flush=True,
    )
