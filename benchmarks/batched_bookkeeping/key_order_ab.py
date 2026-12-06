"""Compare a baseline splitter with the current splitter on one wide Arrow table.

Run from a checkout containing the baseline ref, with the test extra installed:
  .venv/bin/python benchmarks/batched_bookkeeping/key_order_ab.py --baseline 8b1abe0d
Split and split-plus-local-artifact-installation timings are reported separately.
"""

import argparse
import hashlib
import importlib.util
import json
import shutil
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa

from barca import _batch, _duckdb
from barca._artifacts import serialize_hashed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", default="8b1abe0d")
    parser.add_argument("--rows", type=int, default=200_000)
    parser.add_argument("--columns", type=int, default=40)
    parser.add_argument("--keys", type=int, default=16)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--grouped", action="store_true")
    args = parser.parse_args()
    source = subprocess.check_output(["git", "show", f"{args.baseline}:python/barca/_batch.py"])
    rng = np.random.default_rng(1192)
    keys = [f"k{i:03}" for i in range(args.keys)]
    table = pa.table(
        {
            "k": [keys[i % args.keys] for i in range(args.rows)],
            **{f"v{i}": rng.integers(0, 100, args.rows) for i in range(args.columns)},
        }
    )
    if args.grouped:
        table = table.sort_by([("k", "ascending")])
    con = _duckdb.connection()
    con.execute("SET threads=4")
    samples = {"baseline": [], "current": []}
    installed = {name: [] for name in samples}
    with tempfile.TemporaryDirectory(prefix="barca-key-order-") as directory:
        root = Path(directory)
        module_path = root / "baseline.py"
        module_path.write_bytes(source)
        spec = importlib.util.spec_from_file_location("baseline_batch", module_path)
        baseline = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(baseline)
        for run in range(args.runs + 1):
            variants = [("baseline", baseline), ("current", _batch)]
            if run % 2:
                variants.reverse()
            for name, module in variants:
                staging = root / name
                start = time.perf_counter()
                result = module.split(table, keys, ["k"], staging)
                seconds = time.perf_counter() - start
                assert len(result) == args.keys
                total_rows = 0
                install_start = time.perf_counter()
                for key, value in result.items():
                    native, prewritten = module.key_result(value, None)
                    path = root / f"{name}-{key}.parquet"
                    if prewritten is not None:
                        shutil.copyfile(prewritten, path)
                    else:
                        serialize_hashed(native, str(path), "parquet")
                install_seconds = time.perf_counter() - install_start
                for key in result:
                    path = root / f"{name}-{key}.parquet"
                    total_rows += con.read_parquet(str(path)).count("*").fetchall()[0][0]
                    path.unlink()
                assert total_rows == args.rows
                if run:  # discard one warm-up per variant
                    samples[name].append(seconds)
                    installed[name].append(seconds + install_seconds)
                shutil.rmtree(staging, ignore_errors=True)
    print(
        json.dumps(
            {
                "source_commit": subprocess.check_output(
                    ["git", "rev-parse", "HEAD"], text=True
                ).strip(),
                "baseline_commit": subprocess.check_output(
                    ["git", "rev-parse", args.baseline], text=True
                ).strip(),
                "baseline_source_sha256": hashlib.sha256(source).hexdigest(),
                "current_source_sha256": hashlib.sha256(
                    Path("python/barca/_batch.py").read_bytes()
                ).hexdigest(),
                "native_slices_source_sha256": hashlib.sha256(
                    Path("python/barca/_batch_slices.py").read_bytes()
                ).hexdigest(),
                "duckdb": duckdb.__version__,
                "threads": 4,
                "rows": args.rows,
                "value_columns": args.columns,
                "keys": args.keys,
                "grouped": args.grouped,
                "split_and_install_seconds": installed,
                "split_and_install_median_seconds": {
                    name: statistics.median(times) for name, times in installed.items()
                },
                "split_seconds": samples,
                "median_seconds": {
                    name: statistics.median(times) for name, times in samples.items()
                },
                "scope": "split and local artifact serialization/copy measured separately; excludes remote upload",
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
