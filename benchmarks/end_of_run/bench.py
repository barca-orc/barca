"""What a run with a remote store spends after its last step (#1192 item 3, #1160).

    python benchmarks/end_of_run/bench.py --binary .venv/bin/barca \
        --workdir target-local/end-of-run [--keys 20000] [--steps 2] [--latency-ms 20] \
        [--runs 3] [--pool 4] [--payload-bytes 0] \
        [--pad-bytes 0] [--mbps 0] [--call-seconds 0] [--backup-interval 1m]

Generates a project of `--steps` batched steps over `--keys` keys (each key's result is a small
JSON artifact of its own, so a run writes `steps * keys` artifacts in a few seconds), starts the
stand-in S3 server of `s3_stub.py` (each request answered after `--latency-ms`) and runs
`barca get --json` from scratch `--runs` times against it. Per run it prints the `timings` of
the run JSON, which are the phases after the last step:

- `steps_seconds`: the steps;
- `publish_seconds`: waiting for the store to confirm the uploads still unconfirmed;
- `record_seconds`: recording the run in the metadata DB;
- `backup_seconds`: the metadata backup (its copy, its hash, its upload);

with the wall time, the requests the server saw and the most it had in flight at once, the
bytes of the metadata backups it received, and the `[barca]` lines about uploads and backups.

Two shapes:

- many small artifacts (the defaults): the uploads the store has not confirmed when the last
  step ends, and what recording them costs;
- a large metadata database in a run long enough for checkpoints: `--pad-bytes` adds an
  unrelated table of random bytes to the metadata DB before each measured run (through a
  first one-step run), `--mbps` gives the server an uplink so the upload of a backup takes
  its size over the rate, `--call-seconds` makes every call of a step sleep so the run lasts,
  and `--backup-interval` is `BARCA_BACKUP_INTERVAL` (how often a run checkpoints).

`--payload-bytes` pads each artifact. To measure another barca, give its binary and put its
Python package first on `PYTHONPATH` (the venv's own points at this checkout):

    git archive origin/main python/barca | tar -x -C /tmp/base
    PYTHONPATH=/tmp/base/python python benchmarks/end_of_run/bench.py --binary <its barca> ...

(a binary finds its interpreter beside itself, then on `PATH`).

The workdir must not exist. Nothing leaves the machine. Not a real object store: the server
answers after a fixed delay whatever the load, so it shows the client's limit, not a store's.
"""

import argparse
import json
import os
import shutil
import signal
import sqlite3
import statistics
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent


def pipeline(steps: int, batch: int, payload: int, call_seconds: float) -> str:
    out = [
        "import json",
        "import time",
        "from pathlib import Path",
        "from barca import asset, sensor, partitions_from",
        "",
        f"PAD = 'x' * {payload}",
        "",
        "@sensor()",
        "def keys():",
        '    return True, json.loads(Path("keys.json").read_text())',
        "",
        "@asset()",
        "def seed() -> int:",
        "    return 1",
    ]
    for i in range(steps):
        out += [
            "",
            f'@asset(partitions={{"k": partitions_from(keys)}}, batch={batch})',
            f"def s{i}(k: list[str]) -> dict:",
            f"    time.sleep({call_seconds})",
            f'    return {{key: {{"n": n, "s": {i}, "pad": PAD}} for n, key in enumerate(k)}}',
        ]
    return "\n".join(out) + "\n"


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--binary", required=True)
    p.add_argument("--workdir", required=True)
    p.add_argument("--keys", type=int, default=20000)
    p.add_argument("--steps", type=int, default=2)
    p.add_argument("--batch", type=int, default=1000)
    p.add_argument("--latency-ms", type=float, default=20.0)
    p.add_argument("--pad-bytes", type=int, default=0)
    p.add_argument("--payload-bytes", type=int, default=0)
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--pool", default="4")
    p.add_argument("--port", type=int, default=9911)
    p.add_argument("--mbps", type=float, default=0.0)
    p.add_argument("--call-seconds", type=float, default=0.0)
    p.add_argument("--backup-interval", default="")
    p.add_argument("--label", default="")
    a = p.parse_args()

    work = Path(a.workdir)
    work.mkdir(parents=True)
    root = work / "project"
    root.mkdir()
    (root / "pipeline.py").write_text(pipeline(a.steps, a.batch, a.payload_bytes, a.call_seconds))
    (root / "keys.json").write_text(json.dumps([f"k{i:06d}" for i in range(a.keys)]))
    binary = str(Path(a.binary).resolve())
    endpoint = f"http://127.0.0.1:{a.port}"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("BARCA_", "DD_", "AWS_"))}
    for name in ("BARCA_TRACE_TIMING", "BARCA_TRANSFER_PROCESSES", "BARCA_TRANSFER_CONCURRENCY"):
        if name in os.environ:
            env[name] = os.environ[name]
    env.update(
        BARCA_REMOTE_URI="s3://bench/end-of-run",
        BARCA_STORAGE_OPTIONS=json.dumps(
            {"s3": {"key": "stub", "secret": "stub", "client_kwargs": {"endpoint_url": endpoint}}}
        ),
        BARCA_POOL_SIZE=a.pool,
        BARCA_PROGRESS_SECS="5",
    )
    if a.backup_interval:
        env["BARCA_BACKUP_INTERVAL"] = a.backup_interval
    stub = subprocess.Popen(
        [
            sys.executable,
            str(HERE / "s3_stub.py"),
            *("--port", str(a.port)),
            *("--latency-ms", str(a.latency_ms)),
            *("--mbps", str(a.mbps)),
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert stub.stdout is not None
        stub.stdout.readline()

        def server(path: str, method: str = "GET") -> dict:
            req = urllib.request.Request(endpoint + path, method=method)
            with urllib.request.urlopen(req, timeout=10) as r:
                body = r.read()
            return json.loads(body) if body else {}

        def get(target: list[str]) -> tuple[dict, float, str]:
            t = time.perf_counter()
            proc = subprocess.run(
                [binary, "get", *target, "--json"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=3600,
            )
            wall = time.perf_counter() - t
            assert proc.returncode == 0, proc.stderr[-4000:]
            return json.loads(proc.stdout), wall, proc.stderr

        def backups() -> dict:
            """The metadata backups the server holds: name -> bytes."""
            with urllib.request.urlopen(
                endpoint + "/bench?list-type=2&prefix=end-of-run/default/state/backups/",
                timeout=30,
            ) as r:
                listing = r.read().decode()
            import re

            return {
                key.rsplit("/", 1)[1]: int(size)
                for key, size in re.findall(r"<Key>(.*?)</Key>.*?<Size>(\d+)</Size>", listing)
                if not key.endswith(".json")
            }

        samples = []
        for _ in range(a.runs):
            shutil.rmtree(root / ".barca", ignore_errors=True)
            server("/_reset", "POST")
            if a.pad_bytes:
                get(["seed"])
                db = sqlite3.connect(root / ".barca" / "metadata.db")
                db.execute("CREATE TABLE IF NOT EXISTS bench_pad (b BLOB)")
                left = a.pad_bytes
                while left > 0:
                    n = min(left, 1 << 20)
                    db.execute("INSERT INTO bench_pad VALUES (?)", (os.urandom(n),))
                    left -= n
                db.commit()
                db.close()
                server("/_reset", "POST")
            doc, wall, stderr = get([])
            seen = server("/_stats")
            t = doc["timings"]
            sample = {
                "wall_seconds": round(wall, 2),
                "steps_seconds": round(t["steps_seconds"], 2),
                "publish_seconds": round(t["publish_seconds"], 2),
                "record_seconds": round(t["record_seconds"], 2),
                "backup_seconds": round(t["backup_seconds"], 2),
                "after_last_step_seconds": round(
                    t["publish_seconds"] + t["record_seconds"] + t["backup_seconds"], 2
                ),
                "steps_executed": doc["steps_executed"],
                "db_bytes": (root / ".barca" / "metadata.db").stat().st_size,
                "server": seen,
                "backups_received": backups(),
                "lines": [
                    ln
                    for ln in stderr.splitlines()
                    if ("upload" in ln or "back" in ln or "[timing]" in ln)
                    and "[trace]" not in ln
                    and "batch:" not in ln
                ][:40],
            }
            samples.append(sample)
            print(json.dumps(sample), file=sys.stderr, flush=True)
        spans = (
            "wall_seconds",
            "steps_seconds",
            "publish_seconds",
            "record_seconds",
            "backup_seconds",
            "after_last_step_seconds",
        )
        print(
            json.dumps(
                {
                    "label": a.label,
                    "artifacts": a.keys * a.steps,
                    "latency_ms": a.latency_ms,
                    "pad_bytes": a.pad_bytes,
                    "mbps": a.mbps,
                    "call_seconds": a.call_seconds,
                    "backup_interval": a.backup_interval,
                    "pool": a.pool,
                    "median": {k: statistics.median(s[k] for s in samples) for k in spans},
                    "range": {
                        k: [min(s[k] for s in samples), max(s[k] for s in samples)] for k in spans
                    },
                    "runs": samples,
                },
                indent=1,
            )
        )
    finally:
        stub.send_signal(signal.SIGTERM)
        stub.wait(timeout=10)


if __name__ == "__main__":
    main()
