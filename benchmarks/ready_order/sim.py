#!/usr/bin/env python3
"""Ready order and backfill against first in, first out (#1152 item 4): a simulation.

barca starts ready steps first in, first out: the step at the head of the ready queue starts
when its `weight=` fits what is left of the capacity, and nothing behind it starts before it.
This simulates one run under that rule and under the alternatives #1152 proposes, on the same
steps, and prints total time, how long steps waited, and how much capacity sat unused while a
step was waiting. Nothing here changes barca: it is the comparison the issue asks for before
any change.

Columns: `total` is the run; a step's `wait` is from ready to started; `longest heavy wait` is
the longest wait of a step that takes half the capacity or more; `unused while waiting` is the
capacity left free while some step was ready, as a share of capacity times total; `longest
delay of a head` is, for a step that reached the head of the queue and did not fit, how long
after the moment the running steps would have made room for it it started (0 under first in,
first out: nothing starts past the head).

    python3 sim.py                 # the table, for every workload
    python3 sim.py --emit DIR      # write a pipeline of the `real` workload for `barca get`
    python3 sim.py --check SPANS   # compare the simulated first-in-first-out run with a real one,
                                   # in the queue order the real run had

Policies:
    fifo                  what barca does
    fifo+backfill         a later step that fits starts if, by its duration estimate, it ends
                          before the head could start, or uses weight the head will not need
    fifo+backfill~        the same with estimates off by a factor (log-normal, sigma 0.5)
    longest               ready steps ordered by duration estimate, longest first
    critical              ordered by estimated remaining critical path, longest first
    critical+backfill     both
"""

import argparse
import heapq
import math
import random
import sys
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class Step:
    id: int
    weight: int
    seconds: float
    deps: list = field(default_factory=list)


def remaining_path(steps, est):
    """For each step, its estimate plus the longest estimated path below it."""
    below = {s.id: [] for s in steps}
    for s in steps:
        for d in s.deps:
            below[d].append(s.id)
    path = {}
    for s in reversed(steps):  # steps are listed in a topological order
        path[s.id] = est[s.id] + max((path[c] for c in below[s.id]), default=0.0)
    return path


def simulate(steps, capacity, order="fifo", backfill=False, est=None):
    by_id = {s.id: s for s in steps}
    est = est or {s.id: s.seconds for s in steps}
    weight = {s.id: min(s.weight, capacity) for s in steps}
    path = remaining_path(steps, est) if order == "critical" else None
    waiting_on = {s.id: len(s.deps) for s in steps}
    readers = {s.id: [] for s in steps}
    for s in steps:
        for d in s.deps:
            readers[d].append(s.id)
    key = {
        "fifo": lambda i: 0,
        "longest": lambda i: -est[i],
        "critical": lambda i: -path[i],
    }[order]
    ready = [s.id for s in steps if not s.deps]  # in queue order
    ready_at = dict.fromkeys(ready, 0.0)
    started, running, free, now, unused = {}, [], capacity, 0.0, 0.0
    promised = {}  # the estimated end of each running step
    could_start = {}  # for each step that waited at the head: when it could have started

    def start(i):
        nonlocal free
        ready.remove(i)
        free -= weight[i]
        started[i] = now
        promised[i] = now + est[i]
        heapq.heappush(running, (now + by_id[i].seconds, i))

    while ready or running:
        while ready:
            ready.sort(key=key)  # stable: first in, first out among equals
            head = ready[0]
            if weight[head] <= free:
                start(head)
                continue
            if head not in could_start:
                # When it starts if nothing else does first: what first in, first out gives it.
                freed = free
                for end, i in sorted(running):
                    freed += weight[i]
                    if freed >= weight[head]:
                        could_start[head] = end
                        break
            if not backfill:
                break
            # When the head can start, by the estimates of what runs, and what is left then.
            freed, shadow = free, math.inf
            for end, i in sorted((max(promised[i], now), i) for _, i in running):
                freed += weight[i]
                if freed >= weight[head]:
                    shadow = end
                    break
            spare = freed - weight[head]
            fits = next(
                (
                    i
                    for i in ready[1:]
                    if weight[i] <= free and (now + est[i] <= shadow or weight[i] <= spare)
                ),
                None,
            )
            if fits is None:
                break
            start(fits)
        if not running:
            break
        end, done = heapq.heappop(running)
        if ready:
            unused += free * (end - now)
        now = end
        free += weight[done]
        del promised[done]
        for r in readers[done]:
            waiting_on[r] -= 1
            if waiting_on[r] == 0:
                ready.append(r)
                ready_at[r] = now
    waits = sorted(started[i] - ready_at[i] for i in started)
    heavy = [started[s.id] - ready_at[s.id] for s in steps if weight[s.id] * 2 >= capacity]
    return {
        "total": now,
        "mean_wait": sum(waits) / len(waits),
        "p95_wait": waits[int(len(waits) * 0.95) - 1],
        "heavy_wait": max(heavy, default=0.0),
        "unused": unused / (capacity * now) if now else 0.0,
        "overtaken": max((started[i] - at for i, at in could_start.items()), default=0.0),
        "started": started,
    }


def mix(rng, n, first=0, deps=lambda i: []):
    """85% weight 1 and about 2 s, 10% weight 4 and about 10 s, 5% weight 8 and about 20 s."""
    steps = []
    for i in range(first, first + n):
        roll = rng.random()
        weight, median = (1, 2.0) if roll < 0.85 else (4, 10.0) if roll < 0.95 else (8, 20.0)
        steps.append(Step(i, weight, median * math.exp(rng.gauss(0, 0.5)), deps(i)))
    return steps


def workloads():
    rng = random.Random(1152)
    out = {}
    out["independent: 300 steps, capacity 8"] = (mix(rng, 300), 8)
    layered = []
    for layer in range(6):
        prev = [s.id for s in layered[-40:]] if layer else []
        layered += mix(
            rng,
            40,
            first=layer * 40,
            deps=lambda i: rng.sample(prev, rng.randint(1, 3)) if prev else [],
        )
    out["layered: 6 layers of 40, each step reads 1-3 of the layer before, capacity 8"] = (
        layered,
        8,
    )
    chain = [Step(i, 1, 2.0) for i in range(300)]
    chain += [Step(300 + i, 1, 5.0, [300 + i - 1] if i else []) for i in range(30)]
    out["chain: 300 steps of 2 s, then a chain of 30 steps of 5 s, capacity 8"] = (chain, 8)
    out["independent: the first 60 steps, capacity 1"] = (
        [
            Step(s.id, s.weight, s.seconds)
            for s in out["independent: 300 steps, capacity 8"][0][:60]
        ],
        1,
    )
    return out


POLICIES = [
    ("fifo", dict()),
    ("fifo+backfill", dict(backfill=True)),
    ("fifo+backfill~", dict(backfill=True, noisy=True)),
    ("longest", dict(order="longest")),
    ("critical", dict(order="critical")),
    ("critical+backfill", dict(order="critical", backfill=True)),
]


def table():
    for name, (steps, capacity) in workloads().items():
        print(f"\n### {name}\n")
        print(
            "| policy | total s | vs fifo | mean wait s | p95 wait s | longest heavy wait s | "
            "unused while waiting | longest delay of a head s |"
        )
        print("|---|---:|---:|---:|---:|---:|---:|---:|")
        base = None
        for label, options in POLICIES:
            options = dict(options)
            est = None
            if options.pop("noisy", False):
                rng = random.Random(7)
                est = {s.id: s.seconds * math.exp(rng.gauss(0, 0.5)) for s in steps}
            r = simulate(steps, capacity, est=est, **options)
            base = base or r["total"]
            print(
                f"| {label} | {r['total']:.1f} | {100 * (r['total'] / base - 1):+.1f}% | "
                f"{r['mean_wait']:.1f} | {r['p95_wait']:.1f} | {r['heavy_wait']:.1f} | "
                f"{100 * r['unused']:.1f}% | {r['overtaken']:.1f} |"
            )


# A run small enough to make for real: 40 steps of 0.1 to 1.6 s. Every weight is doubled
# (2, 8 and 16 at a capacity of 16), because barca leases several steps of weight 1 to one
# worker when they are short, which this simulation does not model.
REAL_CAPACITY = 16


def real_steps():
    rng = random.Random(40)
    return [Step(s.id, s.weight * 2, round(s.seconds / 12.5, 2)) for s in mix(rng, 40)]


def emit(directory):
    steps = real_steps()
    lines = [
        "import time",
        "from pathlib import Path",
        "from barca import asset",
        "",
        "def span(name, seconds):",
        "    start = time.time()",
        "    time.sleep(seconds)",
        '    with open(Path(__file__).parent / "spans.txt", "a") as f:',
        '        f.write(f"{name} {start} {time.time()}\\n")',
        "",
    ]
    for s in steps:
        lines += [
            f"@asset(weight={s.weight})",
            f"def s{s.id:03}() -> int:",
            f'    span("{s.id}", {s.seconds})',
            f"    return {s.id}",
            "",
        ]
    names = ", ".join(f'"s{s.id:03}": s{s.id:03}' for s in steps)
    lines += [
        f"@asset(inputs={{{names}}})",
        "def total(**steps) -> int:",
        "    return len(steps)",
        "",
    ]
    Path(directory).mkdir(parents=True, exist_ok=True)
    (Path(directory) / "pipeline.py").write_text("\n".join(lines))


def check(spans_path):
    steps = real_steps()
    spans = {}
    for line in Path(spans_path).read_text().splitlines():
        name, start, end = line.split()
        spans[int(name)] = (float(start), float(end))
    zero = min(start for start, _ in spans.values())
    real_total = max(end for _, end in spans.values()) - zero
    # The queue order is the real run's: under first in, first out steps start in queue order,
    # and the planner's order of independent steps is not their order in the file.
    steps.sort(key=lambda s: spans[s.id][0])
    sim = simulate(steps, REAL_CAPACITY)
    errors = sorted(abs((spans[s.id][0] - zero) - sim["started"][s.id]) for s in steps)
    print(f"real run, first step start to last step end: {real_total:.2f} s")
    print(f"simulated first in, first out:               {sim['total']:.2f} s")
    print(
        f"difference in when a step started: median {errors[len(errors) // 2]:.2f} s, "
        f"largest {errors[-1]:.2f} s"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--emit", metavar="DIR")
    parser.add_argument("--check", metavar="SPANS")
    args = parser.parse_args()
    if args.emit:
        emit(args.emit)
    elif args.check:
        check(args.check)
    else:
        table()
    return 0


if __name__ == "__main__":
    sys.exit(main())
