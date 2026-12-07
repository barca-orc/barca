"""Linux sensor-prediction scaling, with the executable's own exit-time VmHWM.

Run from a worktree using its test venv and a private, new root:
  .venv/bin/python benchmarks/partition_audit/sensor_prediction.py \
    --bin .venv/bin/barca --profile fast --root target-local/sensor-audit \
    --sizes 4096 16384 --runs 3 --held-control

Only the unpartitioned key source is seeded. Every measurement starts a new command;
sensor polls write disposable artifacts. The LD_PRELOAD observer reports each process's
own memory peak; the root PID distinguishes Rust from its workers. Raw documents and
traces remain under root, and complete normalized documents must match the held control.
This is a diagnostic, not a universal resource budget or a cold-execution measurement.
"""

import argparse
import hashlib
import json
import os
import platform
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

PIPELINE = """import json
from pathlib import Path
from barca import asset, collect, partitions_from, sensor

@asset
def keys() -> list:
    return json.loads(Path("keys.json").read_text())

@sensor(partitions={"key": partitions_from(keys)})
def feed(key: str) -> str:
    return key

@asset(partitions={"key": partitions_from(feed)})
def aligned(key: str, feed: str) -> str:
    return feed

@asset(inputs={"values": collect(feed)})
def total(values: list) -> int:
    return len(values)
"""
ROOT = Path(__file__).resolve().parents[2]
RESOURCES = re.compile(r"\[audit-resources\] pid=(\d+) peak_kib=(-?\d+) cpu_ms=([\d.]+)")
WINDOWS = re.compile(r"dry run: decided \((\d+) keys held, (\d+) windows, (\d+) run hashes")
TIMED = re.compile(r"(?:^|_)(?:seconds|elapsed|age|duration)(?:_|$)|^as_of$")


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def stable(value):
    if isinstance(value, dict):
        return {k: stable(v) for k, v in value.items() if not TIMED.search(k)}
    if isinstance(value, list):
        return [stable(v) for v in value]
    return value


def owned_processes(project):
    found = []
    for entry in Path("/proc").iterdir():
        if entry.name.isdecimal():
            try:
                if (entry / "cwd").resolve(strict=True).is_relative_to(project):
                    found.append(int(entry.name))
            except OSError:
                pass
    return found


def reap(project):
    for signum in (signal.SIGCONT, signal.SIGTERM):
        for pid in owned_processes(project):
            try:
                os.kill(pid, signum)
            except ProcessLookupError:
                pass
    deadline = time.monotonic() + 5
    while owned_processes(project) and time.monotonic() < deadline:
        time.sleep(0.05)
    for pid in owned_processes(project):
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def environment(observer, pool, held):
    env = {k: v for k, v in os.environ.items() if not k.startswith("BARCA_")}
    env["PATH"] = str(Path(sys.executable).parent) + os.pathsep + env["PATH"]
    env.update(BARCA_POOL_SIZE=str(pool), BARCA_TRACE_TIMING="1", TMPDIR="/var/tmp")
    env["LD_PRELOAD"] = str(observer) + (":" + env["LD_PRELOAD"] if env.get("LD_PRELOAD") else "")
    env["BARCA_AUDIT_RESOURCES"] = "1"
    if held:
        env["BARCA_TEST_PREDICT_WINDOW"] = "0"
    return env


def command(binary, project, label, args, env):
    stdout, stderr = project / f"{label}.out", project / f"{label}.err"
    start = time.monotonic()
    with stdout.open("w") as out, stderr.open("w") as err:
        process = subprocess.Popen(
            [str(binary), *args],
            cwd=project,
            env=env,
            stdout=out,
            stderr=err,
            start_new_session=True,
        )
        try:
            code = process.wait(timeout=900)
            elapsed = time.monotonic() - start
        except BaseException:
            reap(project)
            process.wait(timeout=5)
            raise
    if owned_processes(project):
        reap(project)
        raise AssertionError(f"processes outlived {label}")
    assert code == 0, stderr.read_text()[-4000:]
    resources, windows = {}, None
    with stderr.open() as trace:
        for line in trace:
            if match := RESOURCES.search(line):
                resources[int(match[1])] = {"peak_kib": int(match[2]), "cpu_ms": float(match[3])}
            if match := WINDOWS.search(line):
                windows = {"held": int(match[1]), "windows": int(match[2]), "hashes": int(match[3])}
            assert "windows stopped" not in line, line
    assert process.pid in resources, f"exit observer did not report PID {process.pid}"
    own = resources.pop(process.pid)
    assert own["peak_kib"] > 0
    return {
        "seconds": round(elapsed, 4),
        "coordinator": own,
        "observed_child_exit_peak_kib_max": max(
            (v["peak_kib"] for v in resources.values()), default=None
        ),
        "prediction": windows,
        "stdout": stdout.name,
        "stderr": stderr.name,
    }, json.loads(stdout.read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True, type=Path)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--profile", required=True, choices=["fast", "release"])
    parser.add_argument("--sizes", nargs="+", type=int, default=[4096, 16384])
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--pool", type=int, default=4)
    parser.add_argument("--held-control", action="store_true")
    args = parser.parse_args()
    assert sys.platform == "linux", "this observer requires Linux /proc"
    assert args.runs > 0 and args.pool > 0 and all(n > 0 for n in args.sizes)
    root, binary = args.root.resolve(), args.bin.resolve()
    root.mkdir(parents=True, exist_ok=False)
    source = Path(__file__).with_name("native_exit_resources.c")
    observer = root / "native_exit_resources.so"
    subprocess.run(
        [
            "cc",
            "-shared",
            "-fPIC",
            "-O2",
            "-Wall",
            "-Wextra",
            "-Werror",
            str(source),
            "-o",
            str(observer),
        ],
        check=True,
    )
    metadata = {
        "source_commit": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
        ).strip(),
        "binary": str(binary),
        "binary_sha256": digest(binary),
        "profile": args.profile,
        "observer_sha256": digest(source),
        "host": platform.platform(),
        "pool": args.pool,
        "load": os.getloadavg(),
        "runs": args.runs,
        "sizes": args.sizes,
        "scope": "diagnostic: fresh source-only seed, partitioned sensor, aligned asset, collector",
        "worker_memory_scope": "not a worker bound: child exit observers may be bypassed by _exit or signals",
        "rows": [],
    }
    for size in args.sizes:
        project = root / str(size)
        project.mkdir()
        (project / "pipeline.py").write_text(PIPELINE)
        (project / "barca.toml").touch()
        with (project / "keys.json").open("w") as stream:
            stream.write("[")
            for i in range(size):
                stream.write(("," if i else "") + json.dumps(f"k{i:08d}"))
            stream.write("]")
        env = environment(observer, args.pool, False)
        command(binary, project, "seed", ["get", "keys", "pipeline.py", "--json"], env)
        for case, command_args in [
            ("status", ["status", "pipeline.py", "--json"]),
            ("plain", ["get", "pipeline.py", "--dry-run", "--json"]),
            ("polled", ["get", "pipeline.py", "--dry-run", "--json", "--poll-sensors"]),
        ]:
            expected = None
            for held in [False, True] if args.held_control else [False]:
                for run in range(args.runs):
                    label = f"{case}-{'held' if held else 'windows'}-{run}"
                    row, document = command(
                        binary,
                        project,
                        label,
                        command_args,
                        environment(observer, args.pool, held),
                    )
                    assert row["prediction"] is not None, row
                    assert held or row["prediction"]["windows"] > 0, row
                    entries = document["nodes"] if case == "status" else document["steps"]
                    reports = {step["id"].split(":")[-1]: step for step in entries}
                    assert reports["feed"]["partitions"]["total"] == size, document
                    if case == "polled":
                        assert document["sensors"]["evaluated"] == 1, document
                        assert reports["aligned"]["partitions"]["total"] == size, document
                    normalized = stable(document)
                    if expected is not None:
                        assert normalized == expected, f"document differs: {size} {label}"
                    expected = normalized
                    row.update(
                        keys=size,
                        case=case,
                        strategy="held" if held else "windows",
                        run=run,
                        document_sha256=hashlib.sha256(
                            json.dumps(normalized, sort_keys=True).encode()
                        ).hexdigest(),
                    )
                    metadata["rows"].append(row)
                    (root / "results.json").write_text(json.dumps(metadata, indent=2) + "\n")
                    print(json.dumps(row), flush=True)


if __name__ == "__main__":
    main()
