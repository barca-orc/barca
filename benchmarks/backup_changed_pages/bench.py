"""What the backup at the end of a command costs on this machine, against the size of the
metadata database, at a fixed amount of change (#1272 item 2c, #1160).

    python benchmarks/backup_changed_pages/bench.py --binary .venv/bin/barca \
        --workdir target-local/backup-changed [--sizes 500,2000,4000] [--keys 2000] [--runs 3]

For each size (MB): a project of one asset over `--keys` partition keys with a `file://` store
is run once, its metadata database is padded to the size with a table of random bytes that
nothing reads (a second connection's write, as any other program's), and it is run from
scratch (`get --refresh-all --json`) `1 + --runs` times. The first of those sends the padding;
each of the others changes the same number of pages (the `--keys` results and their run) in a
database of that size, and is what is reported, per run. Four workers and a 20 ms
sleep per key keep each run alive for multiple one-second checkpoints. Each command starts
with fresh process-local evidence, then reuses it during that command; this does not measure
persistent reuse across commands. The random ballast isolates database-size effects at a
fixed number of recorded rows; it is not a benchmark of millions of history rows.
Metadata trimming is disabled in the fixture: a VACUUM above the default 1 GiB allowance
rewrites the padding and would change the workload being measured.

- `backup_seconds`, `record_seconds`: the run JSON's own timings after the last step;
- `path`: `pages` when the backup was built from the pages the log says changed, `copy` when
  the whole database was copied and compared (`[timing] metadata backup` lines);
- the parts of a `copy` (copying, hashing, comparing) or of `pages` (reading the log, the
  pages, the digest), in milliseconds, and the bytes sent;
- `restore`: the newest backup restored from the store alone into an empty project, with its
  `PRAGMA integrity_check` and its row counts against the live database's.

A `file://` store takes an upload at the speed of the disk, so this is the cost on this
machine, not of a bucket. The workdir must not exist and is left in place: delete it.
"""

import argparse
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

PIPELINE = """
import time

from barca import asset, partitions

KEYS = [f"k{i:06d}" for i in range(__KEY_COUNT__)]


@asset(partitions={"k": partitions(KEYS)})
def part(k: str) -> dict:
    time.sleep(0.02)
    return {"k": k}
"""

TIMING = re.compile(r"\[timing\] metadata backup (\w+): (.*)")


def counts(db: Path) -> dict:
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=60)
    try:
        return {
            "runs": conn.execute("SELECT count(*) FROM runs").fetchone()[0],
            "results": conn.execute("SELECT count(*) FROM materializations").fetchone()[0],
        }
    finally:
        conn.close()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--binary", required=True)
    p.add_argument("--workdir", required=True)
    p.add_argument("--sizes", default="500,2000")
    p.add_argument("--keys", type=int, default=2000)
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--python-path", default="")
    p.add_argument(
        "--require-changed",
        action="store_true",
        help="fail if a measured command never exercises a changed-page copy",
    )
    a = p.parse_args()
    binary = str(Path(a.binary).resolve())
    work = Path(a.workdir).resolve()
    work.mkdir(parents=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("BARCA_", "DD_"))}
    env["BARCA_TRACE_TIMING"] = "1"
    env["BARCA_BACKUP_INTERVAL"] = "1s"
    env["BARCA_POOL_SIZE"] = "4"
    if a.python_path:
        env["PYTHONPATH"] = str(Path(a.python_path).resolve())
        env["PATH"] = f"{Path(sys.executable).parent}{os.pathsep}{env.get('PATH', '')}"

    def barca(args: list, cwd: Path) -> tuple:
        started = time.perf_counter()
        proc = subprocess.run(
            [binary, *args], cwd=cwd, env=env, capture_output=True, text=True, check=False
        )
        assert proc.returncode == 0, proc.stderr[-3000:]
        return proc, time.perf_counter() - started

    out = []
    for size in [int(s) for s in a.sizes.split(",")]:
        root, store = work / f"p{size}", work / f"store{size}"
        root.mkdir()
        store.mkdir()
        (root / "pipeline.py").write_text(PIPELINE.replace("__KEY_COUNT__", str(a.keys)))
        (root / "barca.toml").write_text(
            f'[remote]\nuri = "file://{store}"\n[cache]\nmetadata_max_size = "off"\n'
        )
        barca(["get", "pipeline.py", "--json"], root)
        db = root / ".barca" / "metadata.db"
        conn = sqlite3.connect(db, timeout=60)
        conn.execute("CREATE TABLE bench_pad (b BLOB)")
        left = size * 1_000_000 - db.stat().st_size
        while left > 0:
            n = min(left, 1 << 20)
            conn.execute("INSERT INTO bench_pad VALUES (?)", (os.urandom(n),))
            left -= n
        conn.commit()
        conn.close()
        barca(["get", "pipeline.py", "--refresh-all", "--json"], root)
        runs = []
        for _ in range(a.runs):
            proc, wall = barca(["get", "pipeline.py", "--refresh-all", "--json"], root)
            t = json.loads(proc.stdout)["timings"]
            lines = [m for m in map(TIMING.search, proc.stderr.splitlines()) if m]
            kinds = [m[1] for m in lines]
            if a.require_changed:
                assert "pages" in kinds, "no changed-page copy exercised: " + proc.stderr[-3000:]
            runs.append(
                {
                    "wall_seconds": round(wall, 2),
                    "steps_seconds": round(t["steps_seconds"], 2),
                    "record_seconds": round(t["record_seconds"], 3),
                    "backup_seconds": round(t["backup_seconds"], 3),
                    "path": "pages" if "pages" in kinds else "copy",
                    "changed_copies": kinds.count("pages"),
                    "timing": [f"{m[1]}: {m[2]}" for m in lines],
                }
            )
        verify = work / f"verify{size}"
        verify.mkdir()
        shutil.copy(root / "pipeline.py", verify / "pipeline.py")
        shutil.copy(root / "barca.toml", verify / "barca.toml")
        barca(["state", "restore", "--json"], verify)
        copy = verify / ".barca" / "metadata.db"
        conn = sqlite3.connect(f"file:{copy}?mode=ro", uri=True)
        check = conn.execute("PRAGMA integrity_check").fetchone()[0]
        conn.close()
        restored_counts, live_counts = counts(copy), counts(db)
        assert check == "ok", check
        assert restored_counts == live_counts, (restored_counts, live_counts)
        out.append(
            {
                "size_mb": size,
                "db_bytes": db.stat().st_size,
                "wal_bytes": (
                    Path(f"{db}-wal").stat().st_size if Path(f"{db}-wal").exists() else 0
                ),
                "keys": a.keys,
                "runs": runs,
                "restore": {
                    "integrity_check": check,
                    "matches_live": restored_counts == live_counts,
                },
            }
        )
        print(json.dumps(out[-1]), file=sys.stderr, flush=True)
        shutil.rmtree(verify)
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
