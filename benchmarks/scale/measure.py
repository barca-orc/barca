"""Measure a project of `generate.py` at scale. Barca only, Linux only (/proc).

    BARCA_BIN=$PWD/.venv/bin/barca python benchmarks/scale/measure.py PROJECT [options]

Runs the phases named by `--phases` (default `cold,noop,plan,status`), in the order given,
and prints one JSON line per measured command (also appended to `--out`):

cold         `barca get TARGET --json` with no `.barca/` (removed first): every step runs.
refresh      `barca get TARGET --refresh-all --json` on the existing project, `--repeats` times.
noop         the same command again, `--repeats` times: everything is cached.
plan         `barca plan FILE`, `--repeats` times.
dry          `barca get TARGET --dry-run --json`, `--repeats` times.
status       `barca status FILE --json`: the first one after the run (`status_cold`), then
             `--repeats` more (`status_warm`).
incremental  `grow.py --add` adds keys (default 10), then `get`; then one more `noop`.
bump         `bump.py --add` changes the version of that many keys, then `get`.
touch        `touch.py` changes the code of one leaf asset and not its value (`issue1160`),
             then `get`: one step runs.
gc           writes a second generation of every key (`bump.py` of all keys, `get`), then
             `barca gc --max-size off` (`--dry-run` first), which evicts the superseded
             generation, then `barca gc --max-size 1`, which evicts the current results too,
             and a `get` after it (`recompute_after_gc`).
disk         files and bytes under `.barca/` (also recorded after `cold` and `gc`).

Each line has: `wall_s`; `coordinator_peak_mib` (the barca process's own `VmHWM`, sampled, and
`BARCA_TRACE_TIMING`'s `coordinator resources` where the command prints it; never the Python
workers); `tree_peak_mib` (the sum of the resident memory of barca and every descendant,
sampled every 0.2 s, so short peaks are missed); for `get`, the run JSON's `timings`,
`steps_executed`, `steps_cached`, `phases` and `outside_steps_s` (wall minus
`timings.steps_seconds`); and the 1-minute load average when the command started.

A command that exits non-zero, is killed by `--timeout` (default 3600 s) or runs the machine
under `--min-free-gib` of available memory (default 4; it is then killed) is recorded with
`"failed"` and the last of its stderr, and the phases that need its result are skipped.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

PAGE = os.sysconf("SC_PAGE_SIZE")


def tree_rss_kib(root: int) -> int:
    """Resident memory of `root` and its descendants, from one pass over /proc."""
    parents: dict[int, int] = {}
    rss: dict[int, int] = {}
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            stat = Path(f"/proc/{entry}/stat").read_text()
        except OSError:
            continue
        fields = stat[stat.rindex(")") + 2 :].split()
        parents[int(entry)] = int(fields[1])
        rss[int(entry)] = int(fields[21]) * PAGE // 1024
    children: dict[int, list[int]] = {}
    for pid, parent in parents.items():
        children.setdefault(parent, []).append(pid)
    total, stack = 0, [root]
    while stack:
        pid = stack.pop()
        total += rss.get(pid, 0)
        stack.extend(children.get(pid, []))
    return total


def available_gib() -> float:
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) / 1048576
    return 0.0


def run(command: list[str], cwd: Path, env: dict, timeout: float, min_free_gib: float) -> dict:
    load = os.getloadavg()[0]
    start = time.perf_counter()
    out_path = cwd / ".scale-stdout"
    err_path = cwd / ".scale-stderr"
    with open(out_path, "w") as out, open(err_path, "w") as err:
        process = subprocess.Popen(
            command, cwd=cwd, env=env, stdout=out, stderr=err, start_new_session=True
        )
        peak = {"self": 0, "tree": 0}
        killed: list[str] = []
        done = threading.Event()

        def hwm() -> None:
            status = Path(f"/proc/{process.pid}/status")
            while not done.is_set():
                try:
                    for line in status.read_text().splitlines():
                        if line.startswith("VmHWM:"):
                            peak["self"] = max(peak["self"], int(line.split()[1]))
                            break
                except OSError:
                    pass
                done.wait(0.005)

        def tree() -> None:
            while not done.is_set():
                peak["tree"] = max(peak["tree"], tree_rss_kib(process.pid))
                reason = None
                if time.perf_counter() - start > timeout:
                    reason = f"timeout after {timeout:.0f}s"
                elif available_gib() < min_free_gib:
                    reason = f"machine under {min_free_gib} GiB of available memory"
                if reason and not killed:
                    killed.append(reason)
                    try:
                        os.killpg(process.pid, signal.SIGCONT)
                        os.killpg(process.pid, signal.SIGTERM)
                        time.sleep(5)
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                done.wait(0.2)

        threads = [threading.Thread(target=hwm), threading.Thread(target=tree)]
        for thread in threads:
            thread.start()
        code = process.wait()
        wall = time.perf_counter() - start
        done.set()
        for thread in threads:
            thread.join()
    stdout = out_path.read_text()
    stderr = err_path.read_text(errors="replace")
    out_path.unlink()
    err_path.unlink()
    traced = re.search(r"coordinator resources peak_kib=(\d+) cpu_ms=([\d.]+)", stderr)
    row: dict = {
        "wall_s": round(wall, 3),
        "coordinator_peak_mib": round(max(peak["self"], int(traced[1]) if traced else 0) / 1024, 1),
        "tree_peak_mib": round(peak["tree"] / 1024, 1),
        "load": round(load, 1),
    }
    if traced:
        row["coordinator_cpu_s"] = round(float(traced[2]) / 1000, 3)
    if code != 0 or killed:
        row["failed"] = killed[0] if killed else f"exit {code}"
        row["stderr_tail"] = [line[:300] for line in stderr.strip().splitlines()[-6:]]
    row["_stdout"] = stdout
    row["_stderr"] = stderr
    return row


def get_fields(row: dict) -> dict:
    """The run JSON's own numbers, beside the measured wall time."""
    try:
        result = json.loads(row["_stdout"])
    except ValueError:
        return {}
    timings = result.get("timings") or {}
    fields = {
        "steps_executed": result.get("steps_executed"),
        "steps_cached": result.get("steps_cached"),
        "phases": result.get("phases"),
        "elapsed_seconds": result.get("elapsed_seconds"),
        "metadata_seconds": result.get("metadata_seconds"),
        "timings": timings,
    }
    if "steps_seconds" in timings:
        fields["outside_steps_s"] = round(row["wall_s"] - timings["steps_seconds"], 3)
    batches = [s["batch_execution"] for s in result.get("steps", []) if s.get("batch_execution")]
    if batches:
        fields["batch_execution"] = {
            name: round(sum(b.get(name) or 0 for b in batches), 3)
            for name in (
                "calls",
                "keys",
                "import_seconds",
                "load_seconds",
                "compute_seconds",
                "split_seconds",
                "write_seconds",
            )
        }
    return fields


def disk(project: Path) -> dict:
    """Files, directories and bytes (apparent, and allocated) under `.barca/`."""
    totals = {"files": 0, "dirs": 0, "bytes": 0, "allocated_bytes": 0}
    parts: dict[str, dict] = {}
    root = project / ".barca"
    stack = [(root, None)]
    while stack:
        directory, top = stack.pop()
        try:
            entries = list(os.scandir(directory))
        except OSError:
            continue
        for entry in entries:
            name = top or entry.name
            part = parts.setdefault(name, {"files": 0, "bytes": 0})
            if entry.is_dir(follow_symlinks=False):
                totals["dirs"] += 1
                stack.append((Path(entry.path), name))
            else:
                info = entry.stat(follow_symlinks=False)
                totals["files"] += 1
                totals["bytes"] += info.st_size
                totals["allocated_bytes"] += info.st_blocks * 512
                part["files"] += 1
                part["bytes"] += info.st_size
    store = project / "store"
    if store.is_dir():
        count = size = 0
        for directory, _, names in os.walk(store):
            count += len(names)
            size += sum(os.lstat(os.path.join(directory, n)).st_size for n in names)
        parts["(store)"] = {"files": count, "bytes": size}
    return {**totals, "parts": {k: v for k, v in sorted(parts.items()) if v["files"]}}


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("project", type=Path)
    parser.add_argument("--phases", default="cold,noop,plan,status")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--pool", type=int, default=8, help="BARCA_POOL_SIZE")
    parser.add_argument("--add", type=int, default=10, help="keys added or changed")
    parser.add_argument("--timeout", type=float, default=3600)
    parser.add_argument("--min-free-gib", type=float, default=4)
    parser.add_argument("--label", default="")
    parser.add_argument(
        "--target", help="one of the project's named targets (scale.json `targets`), e.g. small"
    )
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()

    binary = str(Path(os.environ.get("BARCA_BIN") or shutil.which("barca") or "barca").resolve())
    project = args.project.resolve()
    scale = json.loads((project / "scale.json").read_text())
    target = scale["targets"][args.target] if args.target else scale["target"]
    file = target[-1]
    env = os.environ.copy()
    for name in (
        "BARCA_SERVER",
        "BARCA_REMOTE_URI",
        "BARCA_ENV",
        "BARCA_OUTPUT",
        "BARCA_CACHE_MAX_SIZE",
    ):
        env.pop(name, None)
    env["BARCA_TRACE_TIMING"] = "1"
    env["BARCA_POOL_SIZE"] = str(args.pool)
    version = subprocess.run([binary, "--version"], capture_output=True, text=True).stdout.strip()
    base = {
        "label": args.label,
        "barca": version,
        "pool": args.pool,
        **({"target": args.target} if args.target else {}),
        **{k: v for k, v in scale.items() if k not in ("target", "targets")},
    }
    failed = False

    def emit(phase: str, row: dict, extra: dict | None = None) -> dict:
        nonlocal failed
        public = {k: v for k, v in row.items() if not k.startswith("_")}
        line = {**base, "phase": phase, **public, **(extra or {})}
        failed |= "failed" in row
        text = json.dumps(line)
        print(text, flush=True)
        if args.out:
            with open(args.out, "a") as handle:
                handle.write(text + "\n")
        return row

    def barca(*words: str, extra_env: dict | None = None) -> dict:
        return run(
            [binary, *words], project, {**env, **(extra_env or {})}, args.timeout, args.min_free_gib
        )

    def get(phase: str, *more: str) -> dict:
        row = barca("get", *target, "--json", *more)
        return emit(phase, row, get_fields(row))

    def helper(name: str, count: int) -> None:
        subprocess.run([sys.executable, str(project / name), str(count)], check=True)

    for phase in args.phases.split(","):
        if failed:
            print(
                json.dumps({**base, "phase": phase, "skipped": "an earlier phase failed"}),
                flush=True,
            )
            continue
        if phase == "cold":
            shutil.rmtree(project / ".barca", ignore_errors=True)
            shutil.rmtree(project / "store", ignore_errors=True)
            get("cold")
            emit("disk_after_cold", {}, disk(project))
        elif phase == "refresh":
            for _ in range(args.repeats):
                get("refresh", "--refresh-all")
        elif phase == "noop":
            for _ in range(args.repeats):
                get("noop")
        elif phase == "plan":
            for _ in range(args.repeats):
                row = barca("plan", file)
                emit("plan", row, {"plan_bytes": len(row["_stdout"])})
        elif phase == "dry":
            for _ in range(args.repeats):
                emit("dry_run", barca("get", *target, "--dry-run", "--json"))
        elif phase == "status":
            for i in range(1 + args.repeats):
                row = barca("status", file, "--json")
                emit(
                    "status_cold" if i == 0 else "status_warm",
                    row,
                    {"status_bytes": len(row["_stdout"])},
                )
        elif phase == "incremental":
            helper("grow.py", args.add)
            get("incremental_add")
            get("noop_after_add")
        elif phase == "bump":
            helper("bump.py", args.add)
            get("incremental_change")
        elif phase == "touch":
            helper("touch.py", 1)
            get("touch_one_leaf")
        elif phase == "gc":
            keys = scale["keys"]
            helper("bump.py", keys)
            get("second_generation")
            emit("disk_before_gc", {}, disk(project))
            for name, words in (
                ("gc_superseded_dry_run", ["gc", "--max-size", "off", "--dry-run", "--json"]),
                ("gc_superseded", ["gc", "--max-size", "off", "--json"]),
                ("gc_current", ["gc", "--max-size", "1", "--json"]),
            ):
                row = barca(*words)
                try:
                    result = json.loads(row["_stdout"])
                    kept = {
                        k: result.get(k)
                        for k in (
                            "size_bytes",
                            "after_bytes",
                            "evicted_files",
                            "evicted_bytes",
                            "tiers",
                        )
                    }
                except ValueError:
                    kept = {}
                emit(name, row, {"output_bytes": len(row["_stdout"]), "result": kept})
                if name == "gc_superseded":
                    emit("disk_after_gc_superseded", {}, disk(project))
            emit("disk_after_gc", {}, disk(project))
            get("recompute_after_gc")
        elif phase == "disk":
            emit("disk", {}, disk(project))
        else:
            sys.exit(f"unknown phase {phase!r}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
