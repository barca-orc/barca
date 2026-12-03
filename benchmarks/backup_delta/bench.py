"""What one end-of-run metadata backup costs after a one-step change (#1160).

    python benchmarks/backup_delta/bench.py --binary .venv/bin/barca \
        --workdir target-local/backup-delta --bytes 150000000 [--runs 3]

Creates a project and a local-directory store under --workdir (which must not exist), runs one
`get`, pads the metadata database with an unrelated table of random bytes, takes the whole
backup that follows, then --runs times: changes one step, runs `get --json` and records
`timings.backup_seconds`, the run's wall time, and the bytes of the new objects in the store.
Prints one JSON object. Works with any barca that has `timings.backup_seconds` (0.48+).
"""

import argparse
import json
import os
import sqlite3
import subprocess
import time
from pathlib import Path

PIPELINE = """
from barca import asset


@asset()
def numbers() -> list:
    return [3, {n}]
"""


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--binary", required=True)
    p.add_argument("--workdir", required=True)
    p.add_argument("--bytes", type=int, default=150_000_000)
    p.add_argument("--runs", type=int, default=3)
    a = p.parse_args()
    work = Path(a.workdir)
    work.mkdir(parents=True)
    root, store = work / "project", work / "store"
    root.mkdir()
    store.mkdir()
    env = {k: v for k, v in os.environ.items() if not k.startswith("BARCA_")}
    if "BARCA_TRACE_TIMING" in os.environ:
        env["BARCA_TRACE_TIMING"] = "1"
    env["BARCA_REMOTE_URI"] = str(store)
    backups = store / "default" / "state" / "backups"
    binary = str(Path(a.binary).resolve())

    def get(n: int) -> dict:
        (root / "pipeline.py").write_text(PIPELINE.format(n=n))
        before = {f.name for f in backups.iterdir()} if backups.is_dir() else set()
        t = time.perf_counter()
        proc = subprocess.run(
            [binary, "get", "numbers", "--json"],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            timeout=600,
        )
        wall = time.perf_counter() - t
        assert proc.returncode == 0, proc.stderr
        new = [f for f in backups.iterdir() if f.name not in before and f.suffix != ".json"]
        doc = json.loads(proc.stdout)
        line = next((ln for ln in proc.stderr.splitlines() if "backed up" in ln), None)
        return {
            "backup_seconds": round(doc["timings"]["backup_seconds"], 3),
            "wall_seconds": round(wall, 3),
            "uploaded": {f.name: f.stat().st_size for f in new},
            "line": line,
            # With BARCA_TRACE_TIMING=1: the copy, hash, page comparison and upload spans.
            "trace": [
                ln
                for ln in proc.stderr.splitlines()
                if ln.startswith("[timing]") and "backup" in ln
            ],
        }

    get(0)
    db = sqlite3.connect(root / ".barca" / "metadata.db")
    db.execute("CREATE TABLE bench_padding (b BLOB)")
    chunk = 1 << 20
    for _ in range(a.bytes // chunk):
        db.execute("INSERT INTO bench_padding VALUES (?)", (os.urandom(chunk),))
    db.commit()
    db.close()
    whole = get(1)
    runs = [get(2 + i) for i in range(a.runs)]
    print(
        json.dumps(
            {
                "binary": binary,
                "version": subprocess.run(
                    [binary, "--version"], capture_output=True, text=True
                ).stdout.strip(),
                "db_bytes": (root / ".barca" / "metadata.db").stat().st_size,
                "after_padding": whole,
                "one_step_changed": runs,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
