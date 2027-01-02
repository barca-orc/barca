#!/usr/bin/env python3
"""Performance budgets that fail CI's merge tier (specs/behavior/performance.md, "Gates").

    BARCA_BIN=.venv/bin/barca python3 scripts/perf-gate.py     # default: barca on PATH

Nine checks, each a few seconds (`cold` about fifteen):

trivial   benchmarks/trivial/barca/assets.py (one asset, no work), `barca get --refresh-all`,
          TRIVIAL_RUNS runs after three warm-ups. The median wall time must be under
          TRIVIAL_MAX_MS, the median coordinator CPU under TRIVIAL_MAX_CPU_MS and the
          coordinator's peak memory within the memory budget (below).
worker_start
          what a worker does before its first step, which is most of the fixed cost of a run
          (#1253): the CPU time (user and system) of the worker's Python importing
          `barca._worker`, over that of the same Python starting and doing nothing
          (`python -c pass`), medians of WORKER_START_RUNS each taken in turn, must be under
          WORKER_START_MAX_RATIO. Both are CPU time on one machine in the same seconds, so the
          runner's speed cancels and most of its load does. A backstop: the limit that decides
          is a count, the modules a worker imports (python/tests/test_worker_startup.py, in
          the quick Python subset of every merge).
fan_out   FAN_OUT_STEPS unpartitioned assets that each sleep FAN_OUT_SLEEP_MS, on FAN_OUT_POOL
          workers: one run to record what a step costs, then FAN_OUT_RUNS runs with
          `--refresh-all`, read from BARCA_TRACE_TIMING's `dispatch` and `StepCompleted`
          lines. Three limits on the worst of the runs (#1253):
          - counted, the one that decides: the steps the busiest worker ran must be under
            FAN_OUT_MAX_BUSIEST times the mean (steps / workers). Every step takes the same
            time, so a worker that ran more ran on while others had nothing to do;
          - timed, a backstop for a delay per step that is not an imbalance: the time from
            the first dispatch to the last completion, times the workers, over the steps
            (the time a worker spends per step) must be under FAN_OUT_MAX_STEP_RATIO times
            the sleep;
          - the coordinator's CPU per step under FAN_OUT_MAX_CPU_US.
incremental
          benchmarks/incremental_dag/bench.py at INCREMENTAL_KEYS keys: three warm one-key
          updates and an unchanged run, with its own work-count assertions, the coordinator's
          CPU under INCREMENTAL_MAX_CPU_MS in every run and its peak memory within the memory
          budget (below).
history   a long-lived database: HISTORY_KEYS partition keys of one asset, each key's history
          copied to HISTORY_MULT times its rows with sqlite3 (every seventh copy a failure), then
          HISTORY_RUNS runs that each change the asset's code, so every key misses and is
          explained. The median of the runs' plan-reasons lookup time (BARCA_TRACE_TIMING's
          `plan reasons so far`) must be under HISTORY_MAX_MS: it reads each key's newest rows,
          not its history (#1009).
unpartitioned
          a DAG of unpartitioned tasks that do no work (benchmarks/scale/generate.py `dag`,
          layers of 50, each task following two of the layer before), run from scratch at
          UNPARTITIONED_BASE_NODES assets and then at UNPARTITIONED_NODES. Two limits (#1237):
          - counted, the one that decides: what the run loop looked at to follow its nodes
            (BARCA_TRACE_TIMING's `run_loop_work W for N nodes read`) must be under
            UNPARTITIONED_MAX_WORK per node read in both runs. The count is the same on every
            machine: about 5 here, and the number of nodes loaded when it walks them;
          - timed, a backstop for a walk nothing counts: the coordinator's CPU per node over
            the first quarter of the large run (between `run_until_closed_done` marks), when
            most of its nodes are loaded and not over, must be under UNPARTITIONED_MAX_RATIO
            times the CPU per node of the small run. A ratio of two runs of one binary on one
            machine; the limit is far above what a runner's noise gives.
noop      the project shape of #1160 (benchmarks/scale/generate.py `issue1160`: 40 sensors, 355
          assets of which 148 are per-key partitions, steps that do no work), materialized at
          NOOP_BASE_KEYS keys a domain and at NOOP_KEYS, then NOOP_RUNS `get`s of one end output
          with nothing changed, and one after `touch.py` changed the code of a leaf asset and
          not its value. A command that has nothing to compute costs the same whatever the
          plan's size:
          - counted, the one that decides: each unchanged `get` runs the sensors and nothing
            else, the one after the edit one step more, and what each decided, key by key
            (BARCA_TRACE_TIMING's `incremental identities`), must be under NOOP_MAX_IDENTITIES:
            41 and 42 here at every size, where one decision per key would be the plan's steps;
          - memory: the coordinator's lowest peak over the unchanged runs at NOOP_KEYS may be
            at most NOOP_MAX_GROWTH_KIB above the one at NOOP_BASE_KEYS;
          - timed, a backstop for work nothing counts: the median coordinator CPU of the
            unchanged runs at NOOP_KEYS over the one at NOOP_BASE_KEYS must be under
            NOOP_MAX_RATIO (a ratio of runs of one binary on one machine), and the median wall
            time at NOOP_KEYS under NOOP_MAX_MS.
inspection
          the first `barca status --json` of a process over a large partition domain (#656):
          a sensor and two partitioned assets of INSPECTION_KEYS keys each, run once, run
          again unchanged (which records what the compact read uses), then read twice, each
          by a new process: as recorded, and with one artifact of the last asset deleted.
          Three limits on both reads:
          - counted, the one that decides: the read reports every key (cached, and the one
            deleted artifact as missing) and does not expand the domain: no `dry run: phase`
            in BARCA_TRACE_TIMING's output, the full prediction's mark, which holds about
            3.4 KB a key;
          - the process's peak memory under INSPECTION_MAX_KIB, which does not grow with the
            keys: it is below what the expansion holds at this size;
          - timed, a backstop: the wall time under INSPECTION_MAX_MS.
          Then the code of the last asset is edited, which the compact read cannot answer,
          and `barca status --json` and `barca get --dry-run --json` are each read by a new
          process. Both must report every key of the edited asset as one that would run, and:
          - counted, the one that decides: the prediction held at most INSPECTION_MAX_HELD
            steps one by one (the sensor here) and decided the keys in windows
            (`dry run: decided (N keys held, W windows, H run hashes after a window)` in BARCA_TRACE_TIMING's output);
            holding every key, as before #656, is 40,001;
          - counted: the connection the keys were read through could keep under
            INSPECTION_MAX_PAGE_CACHE_KIB of the metadata DB's pages (the same line's
            `K KiB of page cache`, 2,048 in each read): a writer's 32,768 fill with pages
            a windowed prediction reads once, which was most of a dry run's memory;
          - the process's peak memory under INSPECTION_MAX_PREDICTED_KIB;
          - timed, the same backstop.
          A third read by a new process, `barca status scored --overview --json`, is the key
          view of the edited asset: a read that is handed every key. It must count every
          key as stale, and the same limits hold for it, with INSPECTION_MAX_LISTED_KIB for
          its memory: the prediction lists the keys after deciding them in windows, where
          it held every one (40,001 here) before.
cold      a cold run over many partition keys (#655): the pipeline of
          benchmarks/incremental_dag (two keyed steps in batched calls of 1,000 keys and one
          step that reads them all) run from scratch at COLD_BASE_KEYS keys and at COLD_KEYS,
          on COLD_POOL workers, then refreshed in full on the same projects. For each run type,
          what the coordinator's peak memory grows by between the two,
          over the steps the larger run has more of, must be under COLD_MAX_KIB_PER_STEP.
          The difference of two runs of one binary, so what a run costs whatever its size is
          not in it; PERF_GATE_DIR puts the projects somewhere other than the temporary
          directory (the larger one is some 100,000 small files).
          - counted: the check of `.barca/`'s size after the larger cold run, which is under
            its limit, and the pack pass after it, each hold at most COLD_MAX_ROWS_HELD rows
            of the metadata database at once (`most rows held N` on their lines in
            BARCA_TRACE_TIMING's output), where holding every row is 2 * COLD_KEYS + 1.

The memory budget of `trivial` and `incremental`: every run's coordinator peak must be under
COORDINATOR_MAX_KIB. COORDINATOR_SPREAD_KIB (0) is added to the limit every run must meet while
the lowest peak of each case's runs stays under COORDINATOR_MAX_KIB; at 0 the two are the same
limit. Runs of one binary on one machine land up to about 900 KiB above their floor (the pages
of the binary the kernel maps around each one a run touches), and whether the gate should
allow for that spread is not decided (#1360).

A check that fails is measured once more from scratch and fails the gate only if it fails
again: a regression fails both times, a burst of load on a shared runner rarely does.
Exit 0 when every check passes, 1 otherwise. A check that fails says which measure was over
which limit: on stderr, in the job summary ($GITHUB_STEP_SUMMARY) and as an `::error::`
annotation, which `gh api repos/<repo>/check-runs/<id>` and `.../annotations` show.
"""

import importlib.util
import json
import os
import re
import resource
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

# Defaults (specs/behavior/performance.md, "Gates", has the measurements behind them):
# - memory: resources.md's <20 MB for really simple coordination, as performance.md's
#   conservative 19,531 KiB. It was 20,480 KiB for 0.54.0, while the peak was 19,200-19,800
#   KiB on the CI runner; the time zone tables that were 1.8 MB of it are gone (#1231).
#   The default is 30,720 KiB (30 MiB) since CI moved to GitHub's hosted runners
#   (2026-12-26). There the `fast` wheel of a merge group peaks at 22,100-26,968 KiB (one
#   run of the gate) and the release wheel of the full tier at 19,940-21,984 KiB (three),
#   against about 18,800-20,200 KiB for the `fast` wheel on the runners before. The limit
#   is 14% above the highest of those, from few samples, and is what CI enforces, not the
#   20 MB target, which this runner does not meet;
# - trivial CPU: 2.7 times the 9.1 ms the CI runner measures and 1.5 times the 16.8 ms the
#   reference machine measured with its CPUs shared (load 13-21); resources.md's target for
#   Barca's own overhead on ordinary work is <50 ms, which was the limit until #1253;
# - trivial wall: twice the CI runner's 53-55 ms median (0.55.0; 150 ms until #1253). It
#   catches a regression of ~50 ms, not ~10, which a shared runner's wall time cannot
#   resolve: the reference machine's own median went from 40 to 129 ms with its load;
# - worker start: on the reference machine pinned to 8 CPUs the ratio is 3.75-4.00 on Python
#   3.14 (which CI runs) over seven runs and 3.97-4.06 on 3.12 over four, at load 9-30, and
#   5.38-5.91 and 5.32-5.58 with the imports of 0.39.6 and 0.48.0 put back (#1253): the limit
#   is 18% above the first and 12% below the second;
# - incremental CPU: twice performance.md's 20 ms reference-machine budget, which the `fast`
#   wheel already reaches 14-18 ms of there; a CI runner's slower cores would flake at 20.
TRIVIAL_RUNS = int(os.environ.get("TRIVIAL_RUNS", "15"))
TRIVIAL_MAX_MS = float(os.environ.get("TRIVIAL_MAX_MS", "100"))
TRIVIAL_MAX_CPU_MS = float(os.environ.get("TRIVIAL_MAX_CPU_MS", "25"))
WORKER_START_RUNS = int(os.environ.get("WORKER_START_RUNS", "25"))
WORKER_START_MAX_RATIO = float(os.environ.get("WORKER_START_MAX_RATIO", "4.7"))
COORDINATOR_MAX_KIB = int(os.environ.get("COORDINATOR_MAX_KIB", "30720"))
# - memory, every run: the limit above plus this. 0: every run is under the limit itself. The
#   spread between runs of one binary on one machine is about 900 KiB (performance.md).
COORDINATOR_SPREAD_KIB = int(os.environ.get("COORDINATOR_SPREAD_KIB", "0"))
INCREMENTAL_KEYS = os.environ.get("INCREMENTAL_KEYS", "5000")
INCREMENTAL_MAX_CPU_MS = os.environ.get("INCREMENTAL_MAX_CPU_MS", "40")
# - history: the reference machine's `fast` wheel takes 2-3 ms at 300 keys and 200x history,
#   and took 76-147 ms before #1009 read only the newest rows; 25 ms leaves a slow runner room
#   and still fails a lookup that reads the history again.
HISTORY_KEYS = int(os.environ.get("HISTORY_KEYS", "300"))
HISTORY_MULT = int(os.environ.get("HISTORY_MULT", "200"))
HISTORY_RUNS = int(os.environ.get("HISTORY_RUNS", "3"))
HISTORY_MAX_MS = float(os.environ.get("HISTORY_MAX_MS", "25"))
# - unpartitioned, counted: 4.83-5.00 per node at 300 to 20,000 nodes, and 155 at 300 nodes,
#   2,505 at 5,000, with one of the walks of #1237 put back;
# - unpartitioned, timed: on the reference machine the `fast` wheel measures 1.09-1.72 over
#   seven runs pinned to 4, 8 and 32 CPUs, and 0.55.0, the last build with the walks, 5.1 and
#   6.8 pinned to 4. At 5,000 against
#   1,000 nodes, the first form of this check, the same builds measured 0.90-1.48 and
#   1.89-2.68 there and the fixed one 1.77 on the CI runner: too close to gate on, which is
#   why the count decides and the timed size is four times larger.
# - fan-out, counted: the busiest of 8 workers ran 20 or 21 of 160 steps (1.0-1.05 times the
#   mean) in every run, and 27 (1.35) while the last ready steps of a phase were leased as a
#   trivial workload (#1253, 0.46.3 to 0.55.0);
# - fan-out, timed: a worker took 51.4-54.1 ms a step of 50 ms (1.04-1.08) over six runs
#   pinned to 8 CPUs at load 9, and 69.3-70.4 ms (1.39-1.41) with that imbalance;
# - fan-out, CPU: 297-337 us a step with the `fast` wheel there, the run's fixed cost
#   included; the limit is 2.4 times that, for slower runner cores, and fails a coordinator
#   that spends half a millisecond more on each step, not a tenth.
FAN_OUT_STEPS = int(os.environ.get("FAN_OUT_STEPS", "160"))
FAN_OUT_POOL = int(os.environ.get("FAN_OUT_POOL", "8"))
FAN_OUT_SLEEP_MS = int(os.environ.get("FAN_OUT_SLEEP_MS", "50"))
FAN_OUT_RUNS = int(os.environ.get("FAN_OUT_RUNS", "2"))
FAN_OUT_MAX_BUSIEST = float(os.environ.get("FAN_OUT_MAX_BUSIEST", "1.15"))
FAN_OUT_MAX_STEP_RATIO = float(os.environ.get("FAN_OUT_MAX_STEP_RATIO", "1.25"))
FAN_OUT_MAX_CPU_US = float(os.environ.get("FAN_OUT_MAX_CPU_US", "800"))
UNPARTITIONED_NODES = int(os.environ.get("UNPARTITIONED_NODES", "20000"))
UNPARTITIONED_BASE_NODES = int(os.environ.get("UNPARTITIONED_BASE_NODES", "2000"))
UNPARTITIONED_MAX_WORK = float(os.environ.get("UNPARTITIONED_MAX_WORK", "10"))
UNPARTITIONED_MAX_RATIO = float(os.environ.get("UNPARTITIONED_MAX_RATIO", "4"))
UNPARTITIONED_POOL = os.environ.get("UNPARTITIONED_POOL", "4")
# - no-op, counted: 41 identities on an unchanged `get` and 42 after the edit, at 10, 20,
#   100, 200 and 1,250-1,450 keys a domain (1,727 to 199,763 steps), and 15,047 at 100 keys
#   with the `freshness_proofs` rows deleted; 501 at 200 keys when 3 keys of
#   one domain changed, which is what deciding key by key looks like;
# - no-op, memory: the peak of an unchanged `get` is 22,616 KiB at 3,207 steps, 22,876 at
#   29,847 and 23,140-23,696 at 199,763 (release build, reference machine): 1 MiB over
#   200,000 steps, so about 60 KiB between the gate's two sizes. 2 MiB is the spread between
#   runs of one binary on a runner twice over, and fails 140 bytes kept per step;
# - no-op, timed: the coordinator's CPU is 54-66 ms at 3,207 steps, 57-79 at 29,847 and
#   61-90 at 199,763, so the ratio of the gate's sizes is about 1; 1.75 fails 5 us per step,
#   which is one second on the project of #1160. The wall limit is the issue's "a few
#   seconds" at a fifteenth of its size, for a slow runner: 0.14-0.19 s is measured at every
#   size.
NOOP_KEYS = int(os.environ.get("NOOP_KEYS", "100"))
NOOP_BASE_KEYS = int(os.environ.get("NOOP_BASE_KEYS", "10"))
NOOP_RUNS = int(os.environ.get("NOOP_RUNS", "7"))
NOOP_MAX_IDENTITIES = int(os.environ.get("NOOP_MAX_IDENTITIES", "80"))
NOOP_MAX_GROWTH_KIB = int(os.environ.get("NOOP_MAX_GROWTH_KIB", "2048"))
NOOP_MAX_RATIO = float(os.environ.get("NOOP_MAX_RATIO", "1.75"))
NOOP_MAX_MS = float(os.environ.get("NOOP_MAX_MS", "1000"))
NOOP_POOL = os.environ.get("NOOP_POOL", "4")
# - inspection, counted: the compact read, with or without a missing artifact, never prints
#   the full prediction's `dry run: phase`; 0.56.0 printed it once an artifact was missing;
# - inspection, memory: at 20,000 keys an asset (40,000 keys) the reference machine's
#   release build peaks at 21-22 MiB in both reads, and at the same at 200,000 keys an asset;
#   0.56.0 peaked at 42 MiB as recorded and 156 MiB with an artifact missing (1.19 GiB at
#   200,000). The limit is the 32 MiB page cache one read connection had until #656;
# - inspection, timed: 0.2-0.3 s there for either read; the limit is for a slow runner and
#   fails a read that is several times slower, not one that is 20% slower;
# - inspection after a code edit, counted: 1 step held (the sensor) and 16 windows in either
#   read; a prediction that holds every key registers 40,001;
# - inspection after a code edit, memory: 24-27 MiB for `status` and 39-42 MiB for the dry
#   run (release and `fast` builds, 2026-12-05); 0.57.0 peaked at 84 and 107 MiB (735 and
#   766 MiB at 200,000 keys an asset, where the change peaks at 45 and 77).
INSPECTION_KEYS = int(os.environ.get("INSPECTION_KEYS", "20000"))
INSPECTION_POOL = os.environ.get("INSPECTION_POOL", "4")
INSPECTION_MAX_KIB = int(os.environ.get("INSPECTION_MAX_KIB", "32768"))
INSPECTION_MAX_MS = float(os.environ.get("INSPECTION_MAX_MS", "3000"))
INSPECTION_MAX_HELD = int(os.environ.get("INSPECTION_MAX_HELD", "16"))
INSPECTION_MAX_PREDICTED_KIB = int(os.environ.get("INSPECTION_MAX_PREDICTED_KIB", "65536"))
# - inspection after a code edit, counted: the page cache of the connection the windows are
#   read through, 2,048 KiB in all three reads; the dry run's was 32,768 (a writer's) until
#   it bounded it, and filled: 41 MiB of pages at 200,000 keys an asset.
INSPECTION_MAX_PAGE_CACHE_KIB = int(os.environ.get("INSPECTION_MAX_PAGE_CACHE_KIB", "4096"))
# - the key view after a code edit, counted: 1 step held and 16 windows, as the other two;
#   0.63.1 held 40,001;
# - the key view after a code edit, memory: 60,048-64,272 KiB with the change and 99,568 KiB on
#   0.63.1 (release builds on an Apple M-series laptop, 2026-12-23, where the two reads above
#   take 36,528 and 52,048 KiB; not measured on the reference machine). What the view keeps
#   of each key (its state and latest attempt, across the node's chain) grows with the keys.
INSPECTION_MAX_LISTED_KIB = int(os.environ.get("INSPECTION_MAX_LISTED_KIB", "81920"))
# - cold: between 5,000 and 50,000 keys (10,001 and 100,001 steps) the coordinator's peak
#   grows by 3.03-3.17 KiB a step with the `release` build on the reference machine, and by
#   4.62-4.76 with 0.56.0, which handed every key of a step to the coordinator at once and
#   kept each key's dimensions in a map of its own (#655): the limit is 20% above the first
#   and 18% below the second. Peak memory varies by a few percent between runs and hardly
#   with the machine's load. Between 5,000 and 30,000 keys the two were 4.15-4.25 and
#   5.80-5.98, too close: the windows a run holds cost what the small run does in all.
COLD_BASE_KEYS = int(os.environ.get("COLD_BASE_KEYS", "5000"))
COLD_KEYS = int(os.environ.get("COLD_KEYS", "50000"))
COLD_POOL = os.environ.get("COLD_POOL", "4")
COLD_MAX_KIB_PER_STEP = float(os.environ.get("COLD_MAX_KIB_PER_STEP", "3.8"))
# - cold, counted: the check after the cold run reads the rows 20,000 at a time and the pack
#   pass 16,384 rows of an asset's keys at a time, less the last key's (16,383 here); 0.63.1
#   held all 100,001 rows in the check and all 50,000 of an asset in the pass (#655).
COLD_MAX_ROWS_HELD = int(os.environ.get("COLD_MAX_ROWS_HELD", "20000"))


def barca_bin() -> str:
    found = os.environ.get("BARCA_BIN") or shutil.which("barca")
    if not found:
        sys.exit("perf-gate: no barca binary (set BARCA_BIN or put barca on PATH)")
    return str(Path(found).resolve())


def clean_env() -> dict:
    env = os.environ.copy()
    for name in ("BARCA_SERVER", "BARCA_REMOTE_URI", "BARCA_ENV", "BARCA_OUTPUT"):
        env.pop(name, None)
    env["BARCA_TRACE_TIMING"] = "1"
    return env


def resources(stderr: str) -> tuple[int, float]:
    for line in stderr.splitlines():
        if "coordinator resources" in line:
            fields = dict(part.split("=") for part in line.split()[3:])
            return int(fields["peak_kib"]), float(fields["cpu_ms"])
    raise AssertionError(f"no coordinator resources line in:\n{stderr[-2000:]}")


def children_cpu_ms() -> float:
    """CPU time, user and system, of every child this process has waited for, and of theirs."""
    used = resource.getrusage(resource.RUSAGE_CHILDREN)
    return (used.ru_utime + used.ru_stime) * 1000


def over(row: dict) -> list[str]:
    """The measures of `row` that are not under the limit of the same name, one phrase each.

    Only the limits whose name is a measure of the row: a check with other limits decides
    them itself, and its row carries the figures.
    """
    found = []
    for name, limit in row.get("limits", {}).items():
        value = row.get(name)
        if isinstance(value, list):
            value = max((v for v in value if isinstance(v, (int, float))), default=None)
        if isinstance(value, (int, float)) and not isinstance(value, bool) and value >= limit:
            found.append(f"{name} {value:g} is not under {limit:g}")
    return found


def failure(row: dict) -> str:
    """One line for a check that failed twice: what was over, or where to look."""
    reasons = over(row) + [str(line) for line in row.get("error", [])]
    return f"{row['check']}: " + ("; ".join(reasons) or "over budget, see its row")


def trivial(binary: str) -> tuple[bool, dict]:
    with tempfile.TemporaryDirectory(prefix="barca-perf-trivial-") as directory:
        project = Path(directory)
        shutil.copy(ROOT / "benchmarks/trivial/barca/assets.py", project / "assets.py")
        (project / "barca.toml").write_text("")
        env = clean_env()
        walls, cpus, peaks = [], [], []
        for i in range(3 + TRIVIAL_RUNS):
            start = time.perf_counter()
            done = subprocess.run(
                [binary, "get", "assets.py", "--refresh-all", "--json"],
                cwd=project,
                env=env,
                capture_output=True,
                text=True,
            )
            wall = (time.perf_counter() - start) * 1000
            assert done.returncode == 0, done.stdout + done.stderr
            assert json.loads(done.stdout)["steps_executed"] == 1, done.stdout
            if i < 3:
                continue
            peak, cpu = resources(done.stderr)
            walls.append(wall)
            cpus.append(cpu)
            peaks.append(peak)
    row = {
        "check": "trivial",
        "runs": TRIVIAL_RUNS,
        "wall_ms_median": round(statistics.median(walls), 1),
        "wall_ms_range": [round(min(walls), 1), round(max(walls), 1)],
        "coordinator_cpu_ms_median": round(statistics.median(cpus), 1),
        "coordinator_peak_kib_min": min(peaks),
        "coordinator_peak_kib_max": max(peaks),
        "limits": {
            "wall_ms_median": TRIVIAL_MAX_MS,
            "coordinator_cpu_ms_median": TRIVIAL_MAX_CPU_MS,
            "coordinator_peak_kib_min": COORDINATOR_MAX_KIB,
            "coordinator_peak_kib_max": COORDINATOR_MAX_KIB + COORDINATOR_SPREAD_KIB,
        },
    }
    return not over(row), row


def worker_start(binary: str) -> tuple[bool, dict]:
    # The interpreter a worker of `binary` runs: the one installed beside it.
    beside = Path(binary).parent / "python"
    python = str(beside) if beside.exists() else sys.executable
    env = clean_env()
    # orjson is optional (the `fast` extra) and imports `dataclasses` and `json` itself: left
    # out, the measure is the same whether the environment has it or not.
    worker = "import sys; sys.modules['orjson'] = None; import barca._worker"

    def cpu_of(code: str) -> float:
        before = children_cpu_ms()
        subprocess.run([python, "-c", code], env=env, check=True, capture_output=True)
        return children_cpu_ms() - before

    starts, bare = [], []
    # In turn, so that load falls on both alike.
    for i in range(3 + WORKER_START_RUNS):
        started, idle = cpu_of(worker), cpu_of("pass")
        if i >= 3:
            starts.append(started)
            bare.append(idle)
    row = {
        "check": "worker_start",
        "runs": WORKER_START_RUNS,
        "worker_cpu_ms_median": round(statistics.median(starts), 1),
        "python_cpu_ms_median": round(statistics.median(bare), 1),
        "limits": {"cpu_ratio": WORKER_START_MAX_RATIO},
    }
    if row["python_cpu_ms_median"] <= 0:
        row["error"] = "no CPU time accounted to `python -c pass`"
        return False, row
    row["cpu_ratio"] = round(statistics.median(starts) / statistics.median(bare), 2)
    return row["cpu_ratio"] < WORKER_START_MAX_RATIO, row


def fan_out(binary: str) -> tuple[bool, dict]:
    env = clean_env()
    env["BARCA_POOL_SIZE"] = str(FAN_OUT_POOL)
    source = "import time\n\nfrom barca import asset\n" + "".join(
        f"\n\n@asset()\ndef a{i:03d}() -> dict:\n"
        f"    time.sleep({FAN_OUT_SLEEP_MS / 1000})\n    return {{'i': {i}}}\n"
        for i in range(FAN_OUT_STEPS)
    )
    runs = []
    with tempfile.TemporaryDirectory(prefix="barca-perf-fan-out-") as directory:
        project = Path(directory)
        (project / "assets.py").write_text(source)
        (project / "barca.toml").write_text("")
        # The first run records what a step costs, which is what sizes a lease in the others.
        for i in range(1 + FAN_OUT_RUNS):
            done = subprocess.run(
                [binary, "get", "assets.py", "--refresh-all", "--json"],
                cwd=project,
                env=env,
                capture_output=True,
                text=True,
            )
            assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-2000:]
            assert json.loads(done.stdout)["steps_executed"] == FAN_OUT_STEPS, done.stdout[-2000:]
            if i:
                runs.append(done.stderr)
    row = {
        "check": "fan_out",
        "steps": FAN_OUT_STEPS,
        "workers": FAN_OUT_POOL,
        "sleep_ms": FAN_OUT_SLEEP_MS,
        "limits": {
            "busiest_worker": FAN_OUT_MAX_BUSIEST,
            "worker_ms_per_step_ratio": FAN_OUT_MAX_STEP_RATIO,
            "coordinator_cpu_us_per_step": FAN_OUT_MAX_CPU_US,
        },
    }
    busiest, per_step, cpu = [], [], []
    for stderr in runs:
        dispatched = [
            float(at) for at in re.findall(r"\[trace\]\s+([0-9.]+)ms\s+dispatch -> worker", stderr)
        ]
        completed = re.findall(r"\[trace\]\s+([0-9.]+)ms\s+StepCompleted <- worker (\d+):", stderr)
        if not dispatched or len(completed) != FAN_OUT_STEPS:
            row["error"] = (
                f"{len(dispatched)} `dispatch` and {len(completed)} `StepCompleted` lines in "
                "BARCA_TRACE_TIMING's output"
            )
            return False, row
        by_worker: dict[str, int] = {}
        for _, worker in completed:
            by_worker[worker] = by_worker.get(worker, 0) + 1
        busiest.append(max(by_worker.values()))
        window = max(float(at) for at, _ in completed) - min(dispatched)
        per_step.append(window * FAN_OUT_POOL / FAN_OUT_STEPS)
        cpu.append(resources(stderr)[1] * 1000 / FAN_OUT_STEPS)
    row["busiest_worker_steps"] = busiest
    row["busiest_worker"] = round(max(busiest) * FAN_OUT_POOL / FAN_OUT_STEPS, 2)
    row["worker_ms_per_step"] = [round(ms, 1) for ms in per_step]
    row["worker_ms_per_step_ratio"] = round(max(per_step) / FAN_OUT_SLEEP_MS, 2)
    row["coordinator_cpu_us_per_step"] = round(max(cpu), 1)
    ok = (
        row["busiest_worker"] < FAN_OUT_MAX_BUSIEST
        and row["worker_ms_per_step_ratio"] < FAN_OUT_MAX_STEP_RATIO
        and row["coordinator_cpu_us_per_step"] < FAN_OUT_MAX_CPU_US
    )
    return ok, row


def incremental(binary: str) -> tuple[bool, dict]:
    env = clean_env()
    env.update(
        BARCA_BIN=binary,
        KEYS=INCREMENTAL_KEYS,
        REPEATS="3",
        UNCHANGED_REPEATS=os.environ.get("UNCHANGED_REPEATS", "1"),
        # The harness fails on the first run over a limit, so the one it is given is the one
        # every run must meet; the lowest peak of each case is compared below.
        COORDINATOR_MAX_KIB=str(COORDINATOR_MAX_KIB + COORDINATOR_SPREAD_KIB),
        COORDINATOR_MAX_CPU_MS=INCREMENTAL_MAX_CPU_MS,
    )
    env.pop("BASELINE_BIN", None)
    env.pop("PROJECTS_DIR", None)
    # The workers run the Python next to the binary, as installed; the harness only needs
    # the standard library.
    start = time.perf_counter()
    done = subprocess.run(
        [sys.executable, str(ROOT / "benchmarks/incremental_dag/bench.py")],
        env=env,
        capture_output=True,
        text=True,
    )
    rows = [json.loads(line) for line in done.stdout.splitlines() if line.startswith("{")]
    cases = ("one_key", "unchanged")
    warm = [r for r in rows if r["case"] in cases]
    peaks = {case: [r["coordinator_peak_kib"] for r in warm if r["case"] == case] for case in cases}
    row = {
        "check": "incremental",
        "keys": INCREMENTAL_KEYS,
        "seconds": round(time.perf_counter() - start, 1),
        "warm_runs": len(warm),
        "coordinator_cpu_ms_max": max((r["coordinator_cpu_ms"] or 0 for r in warm), default=None),
        "coordinator_peak_kib": peaks,
        # The case that needs the most: the highest of the two cases' lowest peaks.
        "coordinator_peak_kib_min": max((min(of) for of in peaks.values() if of), default=None),
        "coordinator_peak_kib_max": max((r["coordinator_peak_kib"] for r in warm), default=None),
        "wall_s_max": max((r["seconds"] for r in warm), default=None),
        "limits": {
            "coordinator_cpu_ms_max": float(INCREMENTAL_MAX_CPU_MS),
            "coordinator_peak_kib_min": COORDINATOR_MAX_KIB,
            "coordinator_peak_kib_max": COORDINATOR_MAX_KIB + COORDINATOR_SPREAD_KIB,
        },
    }
    if done.returncode != 0:
        row["error"] = done.stderr.strip().splitlines()[-1:] or ["exit " + str(done.returncode)]
    # A run the harness stopped at is the last of its rows, and the cases after it have none.
    return done.returncode == 0 and all(peaks.values()) and not over(row), row


HISTORY_SOURCE = """\
from barca import asset, partitions



@asset(partitions={{"key": partitions({keys})}})
def a(key: str) -> dict:
    return {{"key": key, "version": {version}}}
"""


def seed_history(db: Path, mult: int) -> int:
    """Copy every row of `db`'s materializations `mult - 1` times under new run hashes, newest
    last, every seventh copy a failure: a server that has run for weeks. Returns the rows."""
    conn = sqlite3.connect(db)
    try:
        top = conn.execute("SELECT max(id) FROM materializations").fetchone()[0]
        columns = [r[1] for r in conn.execute("PRAGMA table_info(materializations)")]
        copied = {
            "run_hash": "run_hash || '-' || f.n",
            "status": "CASE WHEN f.n % 7 = 3 THEN 'failed' ELSE status END",
            "artifact_path": "CASE WHEN f.n % 7 = 3 THEN NULL ELSE artifact_path END",
        }
        columns = [c for c in columns if c != "id"]
        conn.execute(
            f"WITH RECURSIVE f(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM f WHERE n < {mult - 1}) "
            f"INSERT INTO materializations ({', '.join(columns)}) "
            f"SELECT {', '.join(copied.get(c, c) for c in columns)} "
            f"FROM f, materializations WHERE id <= {top} ORDER BY f.n, id"
        )
        conn.commit()
        return conn.execute("SELECT count(*) FROM materializations").fetchone()[0]
    finally:
        conn.close()


def history(binary: str) -> tuple[bool, dict]:
    with tempfile.TemporaryDirectory(prefix="barca-perf-history-") as directory:
        project = Path(directory)
        (project / "barca.toml").write_text("")
        env = clean_env()

        def run(version: int) -> float | None:
            # Literal keys: planning reads them without importing the module.
            keys = [f"k{i:04d}" for i in range(HISTORY_KEYS)]
            source = HISTORY_SOURCE.format(keys=keys, version=version)
            (project / "assets.py").write_text(source)
            done = subprocess.run(
                [binary, "get", "assets.py", "--json"],
                cwd=project,
                env=env,
                capture_output=True,
                text=True,
            )
            assert done.returncode == 0, done.stdout + done.stderr[-2000:]
            assert json.loads(done.stdout)["steps_executed"] == HISTORY_KEYS, done.stdout
            found = re.findall(r"plan reasons so far ([0-9.]+)ms", done.stderr)
            return max(map(float, found)) if found else None

        run(0)
        rows = seed_history(project / ".barca/metadata.db", HISTORY_MULT)
        lookups = [run(version) for version in range(1, HISTORY_RUNS + 1)]
    row = {
        "check": "history",
        "keys": HISTORY_KEYS,
        "rows": rows,
        "plan_reasons_ms": lookups,
        "limits": {"plan_reasons_ms_median": HISTORY_MAX_MS},
    }
    if None in lookups:
        row["error"] = "no `plan reasons so far` in BARCA_TRACE_TIMING's output"
        return False, row
    row["plan_reasons_ms_median"] = statistics.median(lookups)
    return row["plan_reasons_ms_median"] < HISTORY_MAX_MS, row


def node_cpu_marks(stderr: str) -> list[float]:
    """The coordinator's CPU time, in ms, each time the run read a node that had ended."""
    return [
        float(cpu)
        for cpu in re.findall(r"run_until_closed_done  \[db opens \d+, cpu ([0-9.]+)ms", stderr)
    ]


def node_work(stderr: str) -> tuple[int, int] | None:
    """What the run loop looked at to follow its nodes, and how many it read as they ended."""
    found = re.search(r"run_loop_work (\d+) for (\d+) nodes read", stderr)
    return (int(found.group(1)), int(found.group(2))) if found else None


def unpartitioned(binary: str) -> tuple[bool, dict]:
    env = clean_env()
    env["BARCA_POOL_SIZE"] = UNPARTITIONED_POOL
    with tempfile.TemporaryDirectory(prefix="barca-perf-unpartitioned-") as directory:

        def run(nodes: int) -> tuple[str, float]:
            project = Path(directory) / f"dag{nodes}"
            subprocess.run(
                [
                    sys.executable,
                    str(ROOT / "benchmarks/scale/generate.py"),
                    "dag",
                    str(project),
                    "--single-phase",
                    "--nodes",
                    str(nodes),
                ],
                check=True,
                capture_output=True,
            )
            scale = json.loads((project / "scale.json").read_text())
            start = time.perf_counter()
            done = subprocess.run(
                [binary, "run", *scale["target"], "--json"],
                cwd=project,
                env=env,
                capture_output=True,
                text=True,
            )
            wall = time.perf_counter() - start
            assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-2000:]
            assert json.loads(done.stdout)["steps_executed"] == scale["nodes"], done.stdout[-2000:]
            # The results go before the next run: tens of thousands of small files.
            shutil.rmtree(project)
            return done.stderr, wall

        start = time.perf_counter()
        small, _ = run(UNPARTITIONED_BASE_NODES)
        large, large_wall = run(UNPARTITIONED_NODES)
        seconds = time.perf_counter() - start
    row = {
        "check": "unpartitioned",
        "nodes": UNPARTITIONED_NODES,
        "base_nodes": UNPARTITIONED_BASE_NODES,
        "seconds": round(seconds, 1),
        "wall_s": round(large_wall, 1),
        "limits": {
            "work_per_node": UNPARTITIONED_MAX_WORK,
            "cpu_per_node_ratio": UNPARTITIONED_MAX_RATIO,
        },
    }
    work = [node_work(stderr) for stderr in (small, large)]
    if None in work:
        row["error"] = "no `run_loop_work` in BARCA_TRACE_TIMING's output"
        return False, row
    # Nearly every node of these projects is read as it ends: with far fewer, the run stopped
    # doing that and the count says nothing.
    if work[0][1] < UNPARTITIONED_BASE_NODES // 2 or work[1][1] < UNPARTITIONED_NODES // 2:
        row["error"] = f"the runs read {work[0][1]} and {work[1][1]} nodes as they ended"
        return False, row
    row["work_per_node"] = [round(looked / read, 2) for looked, read in work]
    small_marks, large_marks = node_cpu_marks(small), node_cpu_marks(large)
    if min(len(small_marks), len(large_marks)) < 8:
        row["error"] = "too few `run_until_closed_done` marks in BARCA_TRACE_TIMING's output"
        return False, row

    def per_node(marks: list[float], upto: int) -> float:
        return (marks[upto] - marks[0]) / upto * 1000

    base = per_node(small_marks, len(small_marks) - 1)
    first = per_node(large_marks, len(large_marks) // 4)
    row["cpu_us_per_node_base"] = round(base, 1)
    row["cpu_us_per_node_first_quarter"] = round(first, 1)
    row["cpu_us_per_node"] = round(per_node(large_marks, len(large_marks) - 1), 1)
    if base <= 0:
        row["error"] = "no coordinator CPU between the marks of the small run"
        return False, row
    row["cpu_per_node_ratio"] = round(first / base, 2)
    ok = (
        max(row["work_per_node"]) < UNPARTITIONED_MAX_WORK
        and row["cpu_per_node_ratio"] < UNPARTITIONED_MAX_RATIO
    )
    return ok, row


def noop(binary: str) -> tuple[bool, dict]:
    env = clean_env()
    env["BARCA_POOL_SIZE"] = NOOP_POOL
    row: dict = {
        "check": "noop",
        "keys": NOOP_KEYS,
        "base_keys": NOOP_BASE_KEYS,
        "runs": NOOP_RUNS,
        "limits": {
            "identities": NOOP_MAX_IDENTITIES,
            "peak_growth_kib": NOOP_MAX_GROWTH_KIB,
            "cpu_ratio": NOOP_MAX_RATIO,
            "wall_ms_median": NOOP_MAX_MS,
        },
    }
    with tempfile.TemporaryDirectory(prefix="barca-perf-noop-") as directory:

        def measure(keys: int) -> dict:
            project = Path(directory) / f"keys{keys}"
            subprocess.run(
                [
                    sys.executable,
                    str(ROOT / "benchmarks/scale/generate.py"),
                    "issue1160",
                    str(project),
                    "--keys",
                    str(keys),
                ],
                check=True,
                capture_output=True,
            )
            scale = json.loads((project / "scale.json").read_text())
            sensors = scale["large"]["sensors"]

            def get(executed: int) -> tuple[float, int, float, int | None]:
                start = time.perf_counter()
                done = subprocess.run(
                    [binary, "get", *scale["target"], "--json"],
                    cwd=project,
                    env=env,
                    capture_output=True,
                    text=True,
                )
                wall = (time.perf_counter() - start) * 1000
                assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-2000:]
                ran = json.loads(done.stdout)["steps_executed"]
                assert ran == executed, f"{ran} steps ran at {keys} keys, not {executed}"
                peak, cpu = resources(done.stderr)
                found = re.search(r"incremental identities (\d+)", done.stderr)
                return wall, peak, cpu, int(found.group(1)) if found else None

            get(scale["steps"])
            unchanged = [get(sensors) for _ in range(NOOP_RUNS)]
            subprocess.run([sys.executable, str(project / "touch.py")], check=True)
            edited = get(sensors + 1)
            # The results go before the next size: thousands of small files.
            shutil.rmtree(project)
            return {
                "steps": scale["steps"],
                "wall_ms": statistics.median(run[0] for run in unchanged),
                "peak_kib": min(run[1] for run in unchanged),
                "cpu_ms": statistics.median(run[2] for run in unchanged),
                "identities": [run[3] for run in [*unchanged, edited]],
            }

        start = time.perf_counter()
        base = measure(NOOP_BASE_KEYS)
        large = measure(NOOP_KEYS)
        row["seconds"] = round(time.perf_counter() - start, 1)
    row["steps"] = [base["steps"], large["steps"]]
    identities = base["identities"] + large["identities"]
    if None in identities:
        row["error"] = "no `incremental identities` in BARCA_TRACE_TIMING's output"
        return False, row
    row["identities_max"] = max(identities)
    row["wall_ms_median"] = round(large["wall_ms"], 1)
    row["coordinator_cpu_ms_median"] = [round(base["cpu_ms"], 1), round(large["cpu_ms"], 1)]
    row["coordinator_peak_kib_min"] = [base["peak_kib"], large["peak_kib"]]
    row["peak_growth_kib"] = large["peak_kib"] - base["peak_kib"]
    row["cpu_ratio"] = round(large["cpu_ms"] / base["cpu_ms"], 2)
    ok = (
        row["identities_max"] < NOOP_MAX_IDENTITIES
        and row["peak_growth_kib"] < NOOP_MAX_GROWTH_KIB
        and row["cpu_ratio"] < NOOP_MAX_RATIO
        and row["wall_ms_median"] < NOOP_MAX_MS
    )
    return ok, row


INSPECTION_SOURCE = """\
import json
from pathlib import Path

from barca import asset, partitions_from, sensor


@sensor()
def versions():
    return True, json.loads(Path("versions.json").read_text())


@asset(partitions={"retailer": partitions_from(versions)})
def cleaned(retailer: str, versions):
    return {"value": versions}


@asset(partitions={"retailer": partitions_from(cleaned)})
def scored(retailer: str, cleaned):
    return {"score": cleaned["value"] * 2}
"""


# Runs its arguments as a command and prints the command's peak memory, in KiB, as the last
# line of stderr. A process started by `subprocess` reports at least the memory of the Python
# that started it (its `ru_maxrss` starts from the address space it was started in), which
# for this script is more than a `barca status` uses: this one imports nothing but `os`.
MEASURED = """\
import os, sys
pid = os.fork()
if pid == 0:
    os.execv(sys.argv[1], sys.argv[1:])
_, status, used = os.wait4(pid, 0)
sys.stderr.write(f"\\n{used.ru_maxrss}\\n")
sys.exit(os.waitstatus_to_exitcode(status))
"""


def inspection(binary: str) -> tuple[bool, dict]:
    env = clean_env()
    env["BARCA_POOL_SIZE"] = INSPECTION_POOL
    keys = INSPECTION_KEYS
    row = {
        "check": "inspection",
        "keys": keys,
        "limits": {
            "peak_kib": INSPECTION_MAX_KIB,
            "wall_ms": INSPECTION_MAX_MS,
            "keys_held": INSPECTION_MAX_HELD,
            "predicted_peak_kib": INSPECTION_MAX_PREDICTED_KIB,
            "page_cache_kib": INSPECTION_MAX_PAGE_CACHE_KIB,
            "listed_peak_kib": INSPECTION_MAX_LISTED_KIB,
        },
    }
    with tempfile.TemporaryDirectory(prefix="barca-perf-inspection-") as directory:
        project = Path(directory)
        (project / "pipeline.py").write_text(INSPECTION_SOURCE)
        (project / "barca.toml").write_text("")
        (project / "versions.json").write_text(json.dumps({f"r{i:06d}": 1 for i in range(keys)}))
        start = time.perf_counter()
        # The second run changes nothing and records what the compact read is answered from.
        for steps in (2 * keys + 1, 1):
            done = subprocess.run(
                [binary, "get", "pipeline.py", "--json"],
                cwd=project,
                env=env,
                capture_output=True,
                text=True,
            )
            assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-2000:]
            assert json.loads(done.stdout)["steps_executed"] == steps, done.stdout[-2000:]
        row["seed_seconds"] = round(time.perf_counter() - start, 1)

        def read(*command: str) -> tuple[dict, str, float, int]:
            """One command (`barca status --json` unless given) by a new process: its
            answer, its trace, its wall time in ms and its peak memory in KiB."""
            command = command or ("status", "pipeline.py", "--json")
            start = time.perf_counter()
            done = subprocess.run(
                [sys.executable, "-S", "-c", MEASURED, binary, *command],
                cwd=project,
                env=env,
                capture_output=True,
                text=True,
            )
            wall = (time.perf_counter() - start) * 1000
            assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-2000:]
            *trace, peak = done.stderr.splitlines()
            # `ru_maxrss` is KiB on Linux and bytes on macOS.
            peak = int(peak) // 1024 if sys.platform == "darwin" else int(peak)
            return json.loads(done.stdout), "\n".join(trace), wall, peak

        def counts(status: dict) -> dict:
            by_name = {node["name"]: node.get("partitions") or {} for node in status["nodes"]}
            return {
                name: [by_name[name].get(field) for field in ("total", "cached", "missing")]
                for name in ("cleaned", "scored")
            }

        recorded = read()
        # One artifact of the last asset, which is what a status of the whole file reads.
        artifacts = sorted((project / ".barca/artifacts/pipeline.py--scored").rglob("*.json"))
        assert len(artifacts) == keys, f"{len(artifacts)} artifacts of `scored`"
        artifacts[keys // 2].unlink()
        missing = read()
        # The code of the last asset edited: the compact read cannot answer, and the
        # prediction decides the keys a window at a time.
        source = project / "pipeline.py"
        source.write_text(source.read_text().replace('["value"] * 2', '["value"] * 3'))
        edited = read()
        dry_run = read("get", "pipeline.py", "--dry-run", "--json")
        # The key view of the edited asset: every key, each with its state.
        listed = read("status", "scored", "pipeline.py", "--overview", "--json")
    expected = (
        {"cleaned": [keys, keys, 0], "scored": [keys, keys, 0]},
        {"cleaned": [keys, keys, 0], "scored": [keys, keys - 1, 1]},
    )
    row["wall_ms"] = [round(recorded[2], 1), round(missing[2], 1)]
    row["peak_kib"] = [recorded[3], missing[3]]
    row["expanded"] = ["dry run: phase" in recorded[1], "dry run: phase" in missing[1]]
    found = (counts(recorded[0]), counts(missing[0]))
    if found != expected:
        row["error"] = f"[total, cached, missing] {found}, expected {expected}"
        return False, row
    # After the edit: every key of `scored` would run, and no key was held to say so.
    predicted = (edited, dry_run, listed)
    row["predicted_wall_ms"] = [round(r[2], 1) for r in predicted]
    row["predicted_peak_kib"] = [r[3] for r in predicted[:2]]
    row["listed_peak_kib"] = listed[3]
    held = [
        re.search(
            r"dry run: decided \((\d+) keys held, (\d+) windows, (\d+) run hashes after "
            r"a window, (\d+) KiB of page cache\)",
            r[1],
        )
        for r in predicted
    ]
    if not all(held):
        row["error"] = "a prediction after a code edit did not say what it held"
        return False, row
    row["keys_held"] = [int(found[1]) for found in held]
    row["windows"] = [int(found[2]) for found in held]
    row["hashes_after_a_window"] = [int(found[3]) for found in held]
    row["page_cache_kib"] = [int(found[4]) for found in held]
    by_name = {node["name"]: node.get("partitions") or {} for node in edited[0]["nodes"]}
    steps = {
        step["id"].rsplit(":", 1)[-1]: step.get("partitions") or {} for step in dry_run[0]["steps"]
    }
    found = (
        [by_name["cleaned"].get("cached"), by_name["scored"].get("cached")],
        [steps["cleaned"].get("cached"), steps["scored"].get("will_run")],
    )
    if found != ([keys, 0], [keys, keys]):
        row["error"] = f"after the edit {found}, expected {([keys, 0], [keys, keys])}"
        return False, row
    stale = listed[0].get("counts", {}).get("stale")
    if stale != keys:
        row["error"] = f"the key view counts {stale} stale keys after the edit, expected {keys}"
        return False, row
    ok = (
        not any(row["expanded"])
        and max(row["peak_kib"]) < INSPECTION_MAX_KIB
        and max(row["wall_ms"]) < INSPECTION_MAX_MS
        and max(row["keys_held"]) <= INSPECTION_MAX_HELD
        and min(row["windows"]) > 0
        and max(row["hashes_after_a_window"]) <= INSPECTION_MAX_HELD
        and max(row["page_cache_kib"]) < INSPECTION_MAX_PAGE_CACHE_KIB
        and max(row["predicted_peak_kib"]) < INSPECTION_MAX_PREDICTED_KIB
        and row["listed_peak_kib"] < INSPECTION_MAX_LISTED_KIB
        and max(row["predicted_wall_ms"]) < INSPECTION_MAX_MS
    )
    return ok, row


def cold_and_refresh(binary: str, root: Path, keys: int) -> dict:
    """Measure both first materialization and full refresh with the same key domain."""
    spec = importlib.util.spec_from_file_location(
        "batched_fixture", ROOT / "benchmarks/batched_partitions/bench.py"
    )
    fixture = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fixture)
    project = root / f"keys-{keys}"
    project.mkdir()
    (project / "barca.toml").write_text("")
    (project / "pipeline.py").write_text(fixture.pipeline("1000"))
    (project / "versions.json").write_text(json.dumps({f"r{i}": 1 for i in range(keys)}))
    env = clean_env()
    env["BARCA_POOL_SIZE"] = COLD_POOL
    samples = {}
    for phase, args in (("cold", []), ("refresh", ["--refresh-all"])):
        start = time.perf_counter()
        done = subprocess.run(
            [binary, "get", "scored", "pipeline.py", "--json", *args],
            cwd=project,
            env=env,
            capture_output=True,
            text=True,
        )
        seconds = time.perf_counter() - start
        assert done.returncode == 0, done.stderr[-2000:]
        steps = json.loads(done.stdout)["steps_executed"]
        expected = 1 + 2 * keys  # The sensor and two keyed stages.
        assert steps == expected, f"{phase} executed {steps} steps, expected {expected}"
        held = [
            int(n)
            for n in re.findall(
                r"\[trace\] (?:cache size check|pack pass) [\d.]+ms \(most rows held (\d+)\)",
                done.stderr,
            )
        ]
        samples[phase] = steps, resources(done.stderr)[0], seconds, held
    shutil.rmtree(project)
    return samples


def cold(binary: str) -> tuple[bool, dict]:
    with tempfile.TemporaryDirectory(
        prefix="barca-cold-", dir=os.environ.get("PERF_GATE_DIR")
    ) as tmp:
        runs = [cold_and_refresh(binary, Path(tmp), keys) for keys in (COLD_BASE_KEYS, COLD_KEYS)]
    measurements = {}
    passed = True
    for phase in ("cold", "refresh"):
        (base_steps, base_kib, _, _), (steps, kib, seconds, held) = (run[phase] for run in runs)
        kib_per_step = (kib - base_kib) / (steps - base_steps)
        row = {
            "check": phase,
            "keys": [COLD_BASE_KEYS, COLD_KEYS],
            "steps": [base_steps, steps],
            "coordinator_peak_kib": [base_kib, kib],
            "kib_per_step": round(kib_per_step, 2),
            "wall_s": round(seconds, 1),
            "limits": {"kib_per_step": COLD_MAX_KIB_PER_STEP},
        }
        if phase == "cold":
            # The pack pass's line, then the check's, which holds rows only in its first walk.
            row["rows_held"] = held
            row["limits"]["rows_held"] = COLD_MAX_ROWS_HELD
            passed &= len(held) == 2 and 0 < max(held) <= COLD_MAX_ROWS_HELD
        measurements[phase] = row
        passed &= kib_per_step < COLD_MAX_KIB_PER_STEP
    return passed, {**measurements["cold"], "refresh": measurements["refresh"]}


def main() -> int:
    binary = barca_bin()
    version = subprocess.run([binary, "--version"], capture_output=True, text=True).stdout
    print(f"perf-gate: {version.strip()} at {binary}", file=sys.stderr)
    failed = False
    lines = []
    failures = []
    for check in (
        trivial,
        worker_start,
        fan_out,
        incremental,
        history,
        unpartitioned,
        noop,
        inspection,
        cold,
    ):
        ok, row = check(binary)
        print(json.dumps(row), flush=True)
        if not ok:
            print(f"perf-gate: {row['check']} over budget, measuring again", file=sys.stderr)
            ok, row = check(binary)
            row["second_attempt"] = True
            print(json.dumps(row), flush=True)
        failed |= not ok
        lines.append(f"{'pass' if ok else 'FAIL'} {json.dumps(row)}")
        if not ok:
            failures.append(failure(row)[:1000])
            print(f"perf-gate: FAIL {failures[-1]}", file=sys.stderr)
            if os.environ.get("GITHUB_ACTIONS"):
                # An annotation on the job's check run: one line, `%` and newlines escaped.
                message = failures[-1].replace("%", "%25").replace("\r", " ").replace("\n", " ")
                print(f"::error title=perf-gate::{message}", flush=True)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a") as out:
            out.write("### Performance budgets\n\n")
            # First, so that it is in the part of the summary a check run's output keeps.
            out.writelines(f"- FAIL {line}\n" for line in failures)
            out.write("\n```\n" + "\n".join(lines) + "\n```\n")
    print("perf-gate: " + ("FAIL" if failed else "all budgets met"), file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
