"""The full prediction over a large partition domain (#656): what `barca status --json` and
`barca get --dry-run --json` cost when the compact evidence cannot answer.

    python full_prediction.py seed chain DIR --keys 200000 --bin .venv/bin/barca
    python full_prediction.py seed mixed DIR --keys 100000 --bin .venv/bin/barca [--store]
    python full_prediction.py measure chain DIR --bin .venv/bin/barca [--runs 3]
    python full_prediction.py measure mixed DIR --bin .venv/bin/barca [--runs 3]
    python full_prediction.py command DIR --bin .venv/bin/barca -- get out_small --dry-run --json

`chain` is a keyed sensor and two assets over its keys in calls of 1,000 (the project of
#1269's table). `mixed` is the shape of a real project: an unpartitioned asset the keyed ones
read, the two keyed assets, a `collect()` over the last, a task after it and, with `--store`,
a `file://` artifact store beside the project.

`measure` runs each case as a new process (wall seconds, peak KiB of the process from
`wait4`, whether the trace shows the full prediction, the keys it held and the windows it
decided the others in, the counts it reports),
changes the project for the case and puts it back afterwards. `command` measures one command
as given (a project from `benchmarks/scale/generate.py`, say). DIR must be inside a directory
you own, not under /tmp: 200,000 keys are 400,000 files.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import subprocess
import sys
import time
from pathlib import Path

CHAIN = """import json
from pathlib import Path
from barca import asset, sensor, partitions_from

@sensor()
def versions():
    return True, json.loads(Path("versions.json").read_text())

@asset(partitions={"retailer": partitions_from(versions)}, batch=1000)
def cleaned(retailer: list[str], versions):
    return {r: {"value": versions[r]} for r in retailer}

@asset(partitions={"retailer": partitions_from(cleaned)}, batch=1000)
def scored(retailer: list[str], cleaned):
    fail = Path("fail").read_text() if Path("fail").exists() else None
    if fail in retailer:
        raise ValueError(f"no score for {fail}")
    return {r: {"score": cleaned[r]["value"] * 2} for r in retailer}
"""

MIXED = """import json
from pathlib import Path
from barca import asset, collect, sensor, partitions_from, task

@sensor()
def versions():
    return True, json.loads(Path("versions.json").read_text())

@asset
def config():
    return {"factor": 2}

@asset(
    partitions={"retailer": partitions_from(versions)}, inputs={"config": config}, batch=1000
)
def cleaned(retailer: list[str], versions, config):
    return {r: {"value": versions[r] * config["factor"]} for r in retailer}

@asset(partitions={"retailer": partitions_from(cleaned)}, batch=1000)
def scored(retailer: list[str], cleaned):
    return {r: {"score": cleaned[r]["value"] * 2} for r in retailer}

@asset(inputs={"scores": collect(scored)})
def total(scores):
    return {"keys": len(scores)}

@task(inputs={"total": total})
def publish(total):
    return total["keys"]
"""

MEASURED = """\
import os, sys
pid = os.fork()
if pid == 0:
    os.execv(sys.argv[1], sys.argv[1:])
_, status, used = os.wait4(pid, 0)
sys.stderr.write(f"\\n{used.ru_maxrss}\\n")
sys.exit(os.waitstatus_to_exitcode(status))
"""


def kib(maxrss: int) -> int:
    """`ru_maxrss` in KiB: Linux reports KiB, macOS bytes."""
    return maxrss // 1024 if sys.platform == "darwin" else maxrss


def environment() -> dict:
    env = os.environ.copy()
    for name in ("BARCA_SERVER", "BARCA_REMOTE_URI", "BARCA_ENV", "BARCA_OUTPUT"):
        env.pop(name, None)
    env["BARCA_TRACE_TIMING"] = "1"
    env.setdefault("BARCA_POOL_SIZE", "4")
    return env


def barca(binary: str, project: Path, *args: str, ok=(0,)) -> subprocess.CompletedProcess:
    done = subprocess.run(
        [binary, *args], cwd=project, env=environment(), capture_output=True, text=True
    )
    assert done.returncode in ok, done.stdout[-2000:] + done.stderr[-4000:]
    return done


def read(binary: str, project: Path, args: list[str]) -> dict:
    """One command by a new process: wall seconds, peak KiB, what it traced and printed."""
    start = time.perf_counter()
    done = subprocess.run(
        [sys.executable, "-S", "-c", MEASURED, binary, *args],
        cwd=project,
        env=environment(),
        capture_output=True,
        text=True,
    )
    wall = time.perf_counter() - start
    assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-4000:]
    *trace, peak = done.stderr.splitlines()
    trace = "\n".join(trace)
    return {
        "seconds": round(wall, 3),
        "peak_kib": kib(int(peak)),
        "full_prediction": "dry run: phase" in trace,
        **held(trace),
        "document": json.loads(done.stdout),
    }


def held(trace: str) -> dict:
    """The steps the prediction registered one by one (a key of a partitioned node it holds
    is one) and the windows it decided the other keys in; `None` from a binary that does not
    say (before #656: every key is held)."""
    found = re.search(
        r"dry run: decided \((\d+) keys held, (\d+) windows(?:, (\d+) run hashes)?", trace
    )
    return {
        "keys_held": int(found[1]) if found else None,
        "windows": int(found[2]) if found else None,
        "hashes_after_a_window": int(found[3]) if found and found[3] else None,
    }


def counts(document: dict) -> dict:
    if "nodes" in document:
        return {
            node["name"]: (
                [node["partitions"].get(k) for k in ("total", "cached", "missing", "failed")]
                if node.get("partitions")
                else node["cache"]["state"]
            )
            for node in document["nodes"]
        }
    return {
        step["id"].rsplit(":", 1)[-1]: (
            [step["partitions"].get(k) for k in ("total", "cached", "will_run")]
            if step.get("partitions")
            else step.get("action")
        )
        for step in document["steps"]
    }


def measure(binary: str, project: Path, case: str, args: list[str], runs: int) -> None:
    rows = [read(binary, project, args) for _ in range(runs)]
    print(
        json.dumps(
            {
                "case": case,
                "command": " ".join(args),
                "seconds": [r["seconds"] for r in rows],
                "peak_kib": [r["peak_kib"] for r in rows],
                "full_prediction": rows[0]["full_prediction"],
                "keys_held": rows[0]["keys_held"],
                "windows": rows[0]["windows"],
                "counts": counts(rows[0]["document"]),
                "load": round(os.getloadavg()[0], 1),
            }
        ),
        flush=True,
    )


def header(binary: str, project: Path) -> None:
    version = subprocess.run([binary, "--version"], capture_output=True, text=True).stdout
    print(
        json.dumps(
            {
                "binary": binary,
                "version": version.strip(),
                "project": str(project),
                "machine": platform.platform(),
                "cores": os.cpu_count(),
                "python": platform.python_version(),
                "pool": environment()["BARCA_POOL_SIZE"],
                "load": os.getloadavg(),
            }
        ),
        flush=True,
    )


def seed(args: argparse.Namespace) -> None:
    project = Path(args.dir).resolve()
    project.mkdir(parents=True, exist_ok=False)
    (project / "pipeline.py").write_text(CHAIN if args.shape == "chain" else MIXED)
    config = ""
    if args.store:
        store = project.parent / f"{project.name}-store"
        store.mkdir()
        config = f'[remote]\nuri = "file://{store}"\n'
    (project / "barca.toml").write_text(config)
    (project / "versions.json").write_text(json.dumps({f"r{i:06d}": 1 for i in range(args.keys)}))
    header(args.bin, project)
    # The second run changes nothing and records what a compact read is answered from: it
    # runs the sensor, and in `mixed` whatever always runs.
    for least, most in ((2 * args.keys + 1, 2 * args.keys + 4), (1, 2)):
        start = time.perf_counter()
        done = barca(args.bin, project, "get", "pipeline.py", "--json")
        found = json.loads(done.stdout)["steps_executed"]
        assert least <= found <= most, f"{found} steps executed, expected {least} to {most}"
        print(json.dumps({"seed_steps": found, "seconds": round(time.perf_counter() - start, 1)}))


def measure_chain(args: argparse.Namespace) -> None:
    project, binary, runs = Path(args.dir).resolve(), args.bin, args.runs
    header(binary, project)
    status = ["status", "pipeline.py", "--json"]
    dry = ["get", "pipeline.py", "--dry-run", "--json"]
    source = project / "pipeline.py"
    versions = project / "versions.json"
    original, recorded = source.read_text(), versions.read_text()

    measure(binary, project, "as recorded", status, runs)
    measure(binary, project, "as recorded", dry, runs)

    source.write_text(original.replace('["value"] * 2}', '["value"] * 3}'))
    try:
        measure(binary, project, "code of scored edited", status, runs)
        measure(binary, project, "code of scored edited", dry, runs)
    finally:
        source.write_text(original)

    # One key more in the sensor's recorded value, and nothing computed for it.
    keys = json.loads(recorded)
    keys["r999999"] = 1
    versions.write_text(json.dumps(keys))
    try:
        barca(binary, project, "get", "versions", "pipeline.py", "--json")
        measure(binary, project, "one key added", status, runs)
        measure(binary, project, "one key added", dry, runs)
    finally:
        versions.write_text(recorded)
        barca(binary, project, "get", "pipeline.py", "--json")

    # One key whose value changed and whose `scored` fails.
    name = sorted(keys)[len(keys) // 2]
    keys = json.loads(recorded)
    keys[name] = 2
    versions.write_text(json.dumps(keys))
    (project / "fail").write_text(name)
    try:
        barca(binary, project, "get", "pipeline.py", "--json", ok=(1,))
        measure(binary, project, "one key failed", status, runs)
    finally:
        (project / "fail").unlink()
        versions.write_text(recorded)
        barca(binary, project, "get", "pipeline.py", "--json")


def measure_mixed(args: argparse.Namespace) -> None:
    project, binary, runs = Path(args.dir).resolve(), args.bin, args.runs
    header(binary, project)
    status = ["status", "pipeline.py", "--json"]
    dry = ["get", "pipeline.py", "--dry-run", "--json"]
    source = project / "pipeline.py"
    original = source.read_text()
    measure(binary, project, "as recorded", status, runs)
    measure(binary, project, "as recorded", dry, runs)
    source.write_text(original.replace('["value"] * 2}', '["value"] * 3}'))
    try:
        measure(binary, project, "code of scored edited", status, runs)
        measure(binary, project, "code of scored edited", dry, runs)
    finally:
        source.write_text(original)


def command(args: argparse.Namespace) -> None:
    project = Path(args.dir).resolve()
    header(args.bin, project)
    measure(args.bin, project, "command", args.command, args.runs)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="action", required=True)
    for name in ("seed", "measure"):
        p = sub.add_parser(name)
        p.add_argument("shape", choices=("chain", "mixed"))
        p.add_argument("dir")
        p.add_argument("--bin", required=True)
        p.add_argument("--keys", type=int, default=200000)
        p.add_argument("--store", action="store_true")
        p.add_argument("--runs", type=int, default=3)
    p = sub.add_parser("command")
    p.add_argument("dir")
    p.add_argument("--bin", required=True)
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("command", nargs="+")
    args = parser.parse_args()
    args.bin = str(Path(args.bin).resolve())
    if args.action == "seed":
        seed(args)
    elif args.action == "command":
        command(args)
    elif args.shape == "chain":
        measure_chain(args)
    else:
        measure_mixed(args)


if __name__ == "__main__":
    main()
