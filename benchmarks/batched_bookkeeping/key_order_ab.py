"""Compare the old all-column split with key-only splitting on one wide Arrow table.

Run from a checkout containing the baseline ref, with the test extra installed:
  .venv/bin/python benchmarks/batched_bookkeeping/key_order_ab.py --baseline 8b1abe0d
The timer covers split only, including DuckDB COPY; artifact installation is excluded.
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", default="8b1abe0d")
    parser.add_argument("--rows", type=int, default=200_000)
    parser.add_argument("--columns", type=int, default=40)
    parser.add_argument("--keys", type=int, default=16)
    parser.add_argument("--runs", type=int, default=5)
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
    con = _duckdb.connection()
    con.execute("SET threads=4")
    samples = {"all_columns": [], "partition_key_only": []}
    with tempfile.TemporaryDirectory(prefix="barca-key-order-") as directory:
        root = Path(directory)
        module_path = root / "baseline.py"
        module_path.write_bytes(source)
        spec = importlib.util.spec_from_file_location("baseline_batch", module_path)
        baseline = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(baseline)
        for run in range(args.runs + 1):
            variants = [("all_columns", baseline), ("partition_key_only", _batch)]
            if run % 2:
                variants.reverse()
            for name, module in variants:
                staging = root / name
                start = time.perf_counter()
                result = module.split(table, keys, ["k"], staging)
                seconds = time.perf_counter() - start
                assert len(result) == args.keys
                assert (
                    sum(
                        con.read_parquet(value[1]).count("*").fetchall()[0][0]
                        for value in result.values()
                    )
                    == args.rows
                )
                if run:  # discard one warm-up per variant
                    samples[name].append(seconds)
                shutil.rmtree(staging)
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
                "duckdb": duckdb.__version__,
                "threads": 4,
                "rows": args.rows,
                "value_columns": args.columns,
                "keys": args.keys,
                "split_seconds": samples,
                "median_seconds": {
                    name: statistics.median(times) for name, times in samples.items()
                },
                "scope": "split only; one shared Fedora host; no artifact installation or remote upload",
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
