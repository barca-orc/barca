"""#1192: what a batched step spends per key outside its own function.

A batched step over KEYS keys (default 4000) returns a DuckDB relation of COLS columns
(default 16) and ROWS rows per key (default 8); EMPTY of the keys (default 0.2) have no rows.
It runs from scratch with one worker, so the run's wall time is the coordinator's and the
worker's work one after another, and prints per key: the run's wall time, the worker's
`batch_execution` phases (split, its copy, write) and what is left (coordinator, startup,
metadata recording). A second variant (`dict`) returns a dict of tiny JSON values per key, so
the split and the parquet write are nearly free and what remains is the per-key reporting and
recording.

BARCA_BIN=$PWD/.venv/bin/barca .venv/bin/python benchmarks/batched_bookkeeping/bench.py

Environment: KEYS, COLS, ROWS, EMPTY, BATCH (default 1000), REPEAT (default 3; the median is
printed), VARIANTS (default "relation,dict"). BASE_PYTHON=<dir holding a `barca` package>
also runs each sample with that package in the workers (on PYTHONPATH), alternating with
this one, for a before/after on a busy machine:

    git archive origin/main python/barca | tar -x -C /tmp/base
    BASE_PYTHON=/tmp/base/python BARCA_BIN=... .venv/bin/python benchmarks/batched_bookkeeping/bench.py
"""

import json
import os
import subprocess
import tempfile
import time
from pathlib import Path


def pipeline(variant: str, batch: str, cols: int, rows: int, empty: float) -> str:
    if variant == "relation":
        extra = ",\n            ".join(
            f"(r.range * {c + 1}) % 9973 AS c{c}"
            if c % 3 == 0
            else f"'v' || ((r.range * {c + 7}) % 101) AS c{c}"
            if c % 3 == 1
            else f"(r.range * {c + 3}) / 7.0 AS c{c}"
            for c in range(cols)
        )
        body = f"""
    kept = [x for x in k if (int(x[1:]) * 7919) % 100 >= {int(empty * 100)}]
    duckdb.execute("CREATE OR REPLACE TEMP TABLE ks AS SELECT unnest(?::VARCHAR[]) AS k", [kept])
    return duckdb.sql('''
        SELECT ks.k, r.range AS i,
            {extra}
        FROM ks, range({rows}) r
    ''')"""
        annotation = "duckdb.DuckDBPyRelation"
    else:
        body = """
    return {key: {"n": i} for i, key in enumerate(k)}"""
        annotation = "dict"
    return f"""import json
from pathlib import Path
import duckdb
from barca import asset, sensor, partitions_from

@sensor()
def keys():
    return True, json.loads(Path("keys.json").read_text())

@asset(partitions={{"k": partitions_from(keys)}}, batch={batch})
def wide(k: list[str], keys) -> {annotation}:{body}
"""


def run(binary: str, project: Path, python_path: str | None) -> dict:
    env = {**os.environ, "BARCA_POOL_SIZE": "1"}
    if python_path:
        env["PYTHONPATH"] = python_path
    start = time.perf_counter()
    proc = subprocess.run(
        [binary, "get", "wide", "pipeline.py", "--json", "--refresh-all"],
        cwd=project,
        capture_output=True,
        text=True,
        env=env,
    )
    wall = time.perf_counter() - start
    if proc.returncode:
        raise RuntimeError(proc.stderr[-4000:])
    result = json.loads(proc.stdout)
    batch = next(s["batch_execution"] for s in result["steps"] if s.get("batch_execution"))
    return {"wall": wall, "metadata": result.get("metadata_seconds") or 0.0, **batch}


def main() -> None:
    binary = str(Path(os.environ["BARCA_BIN"]).resolve())
    keys = int(os.environ.get("KEYS", "4000"))
    cols = int(os.environ.get("COLS", "16"))
    rows = int(os.environ.get("ROWS", "8"))
    empty = float(os.environ.get("EMPTY", "0.2"))
    batch = os.environ.get("BATCH", "1000")
    repeat = int(os.environ.get("REPEAT", "3"))
    # Each sample runs the baseline package (BASE_PYTHON) and this one back to back, so a
    # shared machine's load falls on both alike.
    packages = {"this": None}
    if os.environ.get("BASE_PYTHON"):
        packages = {"base": os.environ["BASE_PYTHON"], **packages}
    for variant in os.environ.get("VARIANTS", "relation,dict").split(","):
        samples: dict[str, list[dict]] = {name: [] for name in packages}
        with tempfile.TemporaryDirectory(prefix="bookkeeping-") as tmp:
            project = Path(tmp).resolve()
            (project / "pipeline.py").write_text(pipeline(variant, batch, cols, rows, empty))
            (project / "keys.json").write_text(json.dumps({f"k{i:06d}": 1 for i in range(keys)}))
            for _ in range(repeat):
                for name, python_path in packages.items():
                    samples[name].append(run(binary, project, python_path))
        for name, taken in samples.items():
            print(json.dumps({"package": name, **summary(variant, taken)}), flush=True)


def summary(variant: str, samples: list[dict]) -> dict:
    """The median sample by wall time, per key."""
    mid = sorted(samples, key=lambda s: s["wall"])[len(samples) // 2]
    n = mid["keys"]
    ms = lambda seconds: round(1000 * seconds / n, 3)  # noqa: E731
    worker = sum(
        mid[p]
        for p in (
            "import_seconds",
            "load_seconds",
            "compute_seconds",
            "split_seconds",
            "write_seconds",
        )
    )
    return {
        "variant": variant,
        "keys": n,
        "calls": mid["calls"],
        "empty_keys": mid["split_empty_keys"],
        "wall_s": round(mid["wall"], 3),
        "wall_s_all": [round(s["wall"], 3) for s in samples],
        "ms_per_key": {
            "wall": ms(mid["wall"]),
            "compute": ms(mid["compute_seconds"]),
            "split": ms(mid["split_seconds"]),
            "split_copy": ms(mid["split_copy_seconds"]),
            "split_reorder": ms(mid["split_reorder_seconds"]),
            "write": ms(mid["write_seconds"]),
            "outside_worker": ms(mid["wall"] - worker),
            "metadata": ms(mid["metadata"]),
        },
        "median_of": len(samples),
    }


if __name__ == "__main__":
    main()
