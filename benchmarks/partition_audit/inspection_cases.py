"""Inspection over a large partition domain, case by case (#656): `barca status --json`,
`barca get --dry-run --json` and a new server's first `GET /state` and `GET /nodes`.

    python inspection_cases.py seed chain DIR --keys 200000 --bin .venv/bin/barca
    python inspection_cases.py seed mixed DIR --keys 200000 --bin .venv/bin/barca [--store]
    python inspection_cases.py seed static DIR --keys 200000 --bin .venv/bin/barca
    python inspection_cases.py measure DIR --bin .venv/bin/barca [--runs 2]
    python inspection_cases.py ledger DIR --keys 20000 --bin .venv/bin/barca [--runs 2]

`chain` is a keyed sensor and two assets over its keys in calls of 1,000. `mixed` adds an
unpartitioned asset the keyed ones read, a `collect()` over the last and a task after it.
`static` is `mixed` over a literal key list instead of a sensor's keys. `--store` puts a
`file://` artifact store beside the project.

`measure` takes each case in turn: as recorded, after the code of `scored` is edited, with
one key failed, after one key is added, and after a run that changed nothing. Each CLI read
is a new process (wall seconds and the peak of the process and its children, `wait4`); the
server is a new process a case (`serve --no-schedule`), read once at `/state` and then at
`/nodes?sample=0`, then at the key views of `scored` the UI's page of a partitioned node
reads (`/assets/scored/partitions/overview` and `.../keys?limit=100`; `overview` is the same
read by the CLI, `barca status scored --overview --json`), with its lifetime peak after each
(`process_memory.py`). The trace
(`BARCA_TRACE_TIMING`) says what the prediction did: `expanded` is false when the compact
evidence answered, `keys_held` is the steps registered one by one, `windows` the windows the
other keys were decided in, and `stopped` is why a windowed prediction started again holding
every key (empty when it did not).

`ledger` makes a server, a store and two copies of `static` that name the server
(`[server]`), runs the project on the server (`get --server`), and measures each copy's
reads (`status` is answered by the server, the dry run is decided on the copy against the
server's ledger) and then the routes of a new server over the same records. It is `static` because a
`partitions_from` node below a sensor is `partitions_unknown` to a local read when the
project has a store (specs/behavior/performance.md).

DIR must be inside a directory you own, not under /tmp: 200,000 keys are 400,000 files.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import signal
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import full_prediction
import process_memory
from full_prediction import barca, counts, environment, header

FAIL = """    fail = Path("fail").read_text() if Path("fail").exists() else None
    if fail in retailer:
        raise ValueError(f"no score for {fail}")
"""

MIXED = full_prediction.MIXED.replace(
    '    return {r: {"score": cleaned[r]["value"] * 2} for r in retailer}',
    FAIL + '    return {r: {"score": cleaned[r]["value"] * 2} for r in retailer}',
)

STATIC = """import json
from pathlib import Path
from barca import asset, collect, partitions, task

KEYS = json.loads(Path("versions.json").read_text())

@asset
def config():
    return {"factor": 2}

@asset(partitions={"retailer": partitions(list(KEYS))}, inputs={"config": config}, batch=1000)
def cleaned(retailer: list[str], config):
    return {r: {"value": KEYS[r] * config["factor"]} for r in retailer}

@asset(
    partitions={"retailer": partitions(list(KEYS))}, inputs={"cleaned": cleaned}, batch=1000
)
def scored(retailer: list[str], cleaned):
__FAIL__    return {r: {"score": cleaned[r]["value"] * 2} for r in retailer}

@asset(inputs={"scores": collect(scored)})
def total(scores):
    return {"keys": len(scores)}

@task(inputs={"total": total})
def publish(total):
    return total["keys"]
""".replace("__FAIL__", FAIL)

SOURCES = {"chain": full_prediction.CHAIN, "mixed": MIXED, "static": STATIC}
EDIT = ('["value"] * 2}', '["value"] * 3}')


def explained(trace: str) -> dict:
    """What the trace says the prediction did."""
    decided = re.findall(r"dry run: decided \((\d+) keys held, (\d+) windows", trace)
    return {
        "expanded": "dry run: phase" in trace,
        "keys_held": max((int(held) for held, _ in decided), default=None),
        "windows": max((int(windows) for _, windows in decided), default=None),
        "stopped": sorted(set(re.findall(r"windows stopped \(([^)]*)\)", trace))),
    }


def cli(binary: str, project: Path, args: list[str], runs: int) -> dict:
    rows = []
    for _ in range(runs):
        start = time.perf_counter()
        done = subprocess.run(
            [sys.executable, "-S", "-c", full_prediction.MEASURED, binary, *args],
            cwd=project,
            env=environment(),
            capture_output=True,
            text=True,
        )
        wall = time.perf_counter() - start
        assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-4000:]
        *trace, peak = done.stderr.splitlines()
        rows.append((wall, full_prediction.kib(int(peak)), "\n".join(trace), done.stdout))
    return {
        "command": " ".join(args),
        "seconds": [round(r[0], 2) for r in rows],
        "peak_mib": [round(r[1] / 1024, 1) for r in rows],
        **explained(rows[0][2]),
        "counts": summary(json.loads(rows[0][3])),
    }


def summary(document: dict) -> dict:
    """The counts of a status or dry-run document, or of a key overview."""
    if "nodes" in document or "steps" in document:
        return counts(document)
    return document.get("counts", {})


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Served:
    """A new `barca serve --no-schedule` of `project`."""

    def __init__(self, binary: str, project: Path, port: int | None = None) -> None:
        self.port = port or free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.log = project / "inspection-serve.log"
        self.out = self.log.open("w")
        self.process = subprocess.Popen(
            [binary, "serve", "pipeline.py", "--port", str(self.port), "--no-schedule"],
            cwd=project,
            env=environment(),
            stdout=self.out,
            stderr=self.out,
            start_new_session=True,
        )
        deadline = time.monotonic() + 120
        while True:
            try:
                self.get("/health", timeout=2)
                break
            except OSError:
                assert self.process.poll() is None, self.log.read_text()[-4000:]
                assert time.monotonic() < deadline, "the server did not start"
                time.sleep(0.05)

    def get(self, path: str, timeout: float = 600) -> bytes:
        with urllib.request.urlopen(self.url + path, timeout=timeout) as response:
            return response.read()

    def read(self, path: str) -> dict:
        start = time.perf_counter()
        body = self.get(path)
        wall = time.perf_counter() - start
        memory = process_memory.sample(self.process.pid)
        return {
            "path": path,
            "seconds": round(wall, 2),
            "peak_mib": round(memory["peak_kib"] / 1024, 1),
            "kept_mib": round(memory["rss_kib"] / 1024, 1),
            "bytes": len(body),
        }

    def stop(self) -> dict:
        os.killpg(self.process.pid, signal.SIGCONT)
        os.killpg(self.process.pid, signal.SIGTERM)
        try:
            self.process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            os.killpg(self.process.pid, signal.SIGKILL)
            self.process.wait()
        self.out.close()
        return explained(self.log.read_text())


def served(binary: str, project: Path, between=None, keys: bool = True) -> dict:
    """A new server's first `/state` and `/nodes`, then the key views of `scored` (what the
    UI's page of a partitioned node reads); with `between`, `/state` and `/nodes` again
    after it."""
    server = Served(binary, project)
    try:
        reads = [server.read("/state"), server.read("/nodes?sample=0")]
        if keys:
            reads.append(server.read("/assets/scored/partitions/overview"))
            reads.append(server.read("/assets/scored/partitions/keys?limit=100"))
        if between:
            between()
            reads += [server.read("/state"), server.read("/nodes?sample=0")]
    finally:
        trace = server.stop()
    return {"reads": reads, **trace}


def case(binary: str, project: Path, name: str, runs: int, between=None) -> None:
    status = ["status", "pipeline.py", "--json"]
    dry = ["get", "pipeline.py", "--dry-run", "--json"]
    overview = ["status", "scored", "pipeline.py", "--overview", "--json"]
    row = {
        "case": name,
        "status": cli(binary, project, status, runs),
        "dry_run": cli(binary, project, dry, runs),
        "overview": cli(binary, project, overview, runs),
        "server": served(binary, project, between),
        "load": round(os.getloadavg()[0], 1),
    }
    print(json.dumps(row), flush=True)


def seed(args: argparse.Namespace) -> None:
    project = Path(args.dir).resolve()
    project.mkdir(parents=True, exist_ok=False)
    (project / "pipeline.py").write_text(SOURCES[args.shape])
    config = ""
    if args.store:
        store = project.parent / f"{project.name}-store"
        store.mkdir()
        config = f'[remote]\nuri = "file://{store}"\n'
    (project / "barca.toml").write_text(config)
    (project / "versions.json").write_text(json.dumps({f"r{i:06d}": 1 for i in range(args.keys)}))
    header(args.bin, project)
    for _ in range(2):
        start = time.perf_counter()
        done = barca(args.bin, project, "get", "pipeline.py", "--json")
        found = json.loads(done.stdout)["steps_executed"]
        print(json.dumps({"seed_steps": found, "seconds": round(time.perf_counter() - start, 1)}))


def measure(args: argparse.Namespace) -> None:
    project, binary, runs = Path(args.dir).resolve(), args.bin, args.runs
    header(binary, project)
    source = project / "pipeline.py"
    versions = project / "versions.json"
    original, recorded = source.read_text(), versions.read_text()

    def unchanged() -> None:
        barca(binary, project, "get", "pipeline.py", "--json")

    case(binary, project, "as recorded", runs)

    source.write_text(original.replace(*EDIT))
    try:
        case(binary, project, "code of scored edited", runs)
    finally:
        source.write_text(original)

    # One key whose value changed and whose `scored` fails. A literal key list has no value
    # to change: the key is refreshed instead.
    keys = json.loads(recorded)
    name = sorted(keys)[len(keys) // 2]
    sourced = "partitions_from(versions)" in original
    again = [] if sourced else [f"--refresh=scored[retailer={name}]"]
    if sourced:
        keys[name] = 2
        versions.write_text(json.dumps(keys))
    (project / "fail").write_text(name)
    try:
        barca(binary, project, "get", "pipeline.py", "--json", *again, ok=(1,))
        case(binary, project, "one key failed", runs)
    finally:
        (project / "fail").unlink()
        versions.write_text(recorded)
        unchanged()

    # One key more, known to the project and computed by nothing below its source.
    keys = json.loads(recorded)
    keys["r999999"] = 1
    versions.write_text(json.dumps(keys))
    try:
        if sourced:
            barca(binary, project, "get", "versions", "pipeline.py", "--json")
        case(binary, project, "one key added", runs)
    finally:
        versions.write_text(recorded)
        unchanged()

    # A run that changes nothing, before the CLI reads and again under the server.
    unchanged()
    case(binary, project, "after an unchanged run", runs, between=unchanged)


def ledger(args: argparse.Namespace) -> None:
    root, binary, runs = Path(args.dir).resolve(), args.bin, args.runs
    root.mkdir(parents=True, exist_ok=False)
    store = root / "store"
    store.mkdir()
    port = free_port()
    url = f"http://127.0.0.1:{port}"
    projects = {}
    for name, server in (("server", None), ("a", url), ("b", url)):
        project = root / name
        project.mkdir()
        (project / "pipeline.py").write_text(STATIC)
        config = f'[remote]\nuri = "{store}"\n'
        if server:
            config += f'\n[server]\nurl = "{server}"\n'
        (project / "barca.toml").write_text(config)
        (project / "versions.json").write_text(
            json.dumps({f"r{i:06d}": 1 for i in range(args.keys)})
        )
        projects[name] = project
    header(binary, root)
    status = ["status", "pipeline.py", "--json"]
    dry = ["get", "pipeline.py", "--dry-run", "--json"]
    server = Served(binary, projects["server"], port)
    try:
        for _ in range(2):
            start = time.perf_counter()
            # On the server: a run of this size by a copy is not recorded there (`POST
            # /ledger/runs` answers 413 from 4,002 steps on 0.63.1), so nothing would be cached.
            barca(binary, projects["a"], "get", "pipeline.py", "--server", "--json")
            print(json.dumps({"seed_seconds": round(time.perf_counter() - start, 1)}), flush=True)
        seeded = process_memory.sample(server.process.pid)
        print(json.dumps({"server_after_seed_mib": round(seeded["peak_kib"] / 1024, 1)}))

        def both(case_name: str) -> None:
            for copy in ("a", "b"):
                row = {
                    "case": f"{case_name}, copy {copy}",
                    "status": cli(binary, projects[copy], status, runs),
                    "dry_run": cli(binary, projects[copy], dry, runs),
                    "load": round(os.getloadavg()[0], 1),
                }
                print(json.dumps(row), flush=True)

        both("as recorded")
        for copy in ("a", "b"):
            source = projects[copy] / "pipeline.py"
            source.write_text(STATIC.replace(*EDIT))
        try:
            both("code of scored edited")
        finally:
            for copy in ("a", "b"):
                (projects[copy] / "pipeline.py").write_text(STATIC)
    finally:
        trace = server.stop()
    print(json.dumps({"case": "the ledger's server while the copies read", **trace}))
    # The server's own routes, by a new server over the same ledger.
    row = {"case": "the server's routes", "server": served(binary, projects["server"])}
    print(json.dumps(row), flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="action", required=True)
    p = sub.add_parser("seed")
    p.add_argument("shape", choices=sorted(SOURCES))
    p.add_argument("--store", action="store_true")
    sub.add_parser("measure")
    sub.add_parser("ledger")
    for p in sub.choices.values():
        p.add_argument("dir")
        p.add_argument("--bin", required=True)
        p.add_argument("--keys", type=int, default=200000)
        p.add_argument("--runs", type=int, default=2)
    args = parser.parse_args()
    args.bin = str(Path(args.bin).resolve())
    {"seed": seed, "measure": measure, "ledger": ledger}[args.action](args)


if __name__ == "__main__":
    main()
