"""#1192: one batched call's split and per-key write, in-process, without a coordinator.

A 1,000-key call of a 16-column DuckDB relation, 8 rows a key, 20% of keys empty: prints the
best split and write milliseconds per key over REPS (default 5), the filesystem operations
`write_keys` makes per key (counted, so the same on a busy machine), and a digest of every
key's recorded (path, hash, size, rows), which must be the same before and after a change.

    .venv/bin/python benchmarks/batched_bookkeeping/write_ab.py
    PYTHONPATH=/tmp/base/python .venv/bin/python benchmarks/batched_bookkeeping/write_ab.py

The second line runs a baseline `barca` package (`git archive origin/main python/barca | tar
-x -C /tmp/base`); alternate the two a few times on a shared machine.
"""

import builtins
import hashlib
import json
import os
import shutil
import tempfile
import time
from pathlib import Path
import duckdb
from barca import _batch, _worker, _runtime, _rss

N = 1000
COLS = 16
ROWS = 8
EMPTY = 20
REPS = int(os.environ.get("REPS", "5"))
_runtime.send_message = lambda b: None
keys = [f"k{i:06d}" for i in range(N)]
steps = [
    {"node_id": f"p.py:wide[k={k}]", "direct_kwargs": {"k": k}, "run_hash": f"{i:064x}"}
    for i, k in enumerate(keys)
]
batch = _batch.Keys.of(steps)
extra = ", ".join(
    f"(r.range * {c + 1}) % 9973 AS c{c}"
    if c % 3 == 0
    else f"'v' || ((r.range * {c + 7}) % 101) AS c{c}"
    if c % 3 == 1
    else f"(r.range * {c + 3}) / 7.0 AS c{c}"
    for c in range(COLS)
)
kept = [x for x in keys if (int(x[1:]) * 7919) % 100 >= EMPTY]
duckdb.execute("CREATE OR REPLACE TEMP TABLE ks AS SELECT unnest(?::VARCHAR[]) AS k", [kept])
counts = {}


def counting(mod, name):
    real = getattr(mod, name)

    def f(*a, **k):
        if counting.on:
            counts[name] = counts.get(name, 0) + 1
        return real(*a, **k)

    setattr(mod, name, f)


counting.on = False
for mod, name in [
    (os, "replace"),
    (os, "rename"),
    (os, "link"),
    (os, "unlink"),
    (os, "stat"),
    (os, "mkdir"),
    (os, "open"),
    (builtins, "open"),
    (shutil, "copyfile"),
]:
    counting(mod, name)
best_split = best_write = 1e9
digests = None
for rep in range(REPS):
    tmp = Path(tempfile.mkdtemp())
    art = tmp / "art"
    result = duckdb.sql(f"SELECT ks.k, r.range AS i, {extra} FROM ks, range({ROWS}) r")
    t0 = time.perf_counter()
    values = _batch.split(result, batch.keys, batch.dims, tmp / "staging")
    t1 = time.perf_counter()
    window = _rss.start_window()
    arts = []

    def write(st, value, prewritten, facts=None):
        kw = {"prewritten_facts": facts} if facts is not None else {}
        a = _worker._materialize(
            value,
            st["node_id"],
            str(art),
            st,
            0.001,
            elapsed_in_artifact=True,
            timing=_worker._timing(0.001, window),
            prewritten=prewritten,
            extra={"batch": "b1", "batch_keys": N},
            **kw,
        )
        arts.append((a["path"], a["content_hash"], a["size_bytes"], a.get("rows")))
        return a

    class At:
        phase = None

    counts.clear()
    counting.on = rep == 0
    _batch.write_keys(batch, steps, values, None, write, 0.001, at=At(), reported=set())
    counting.on = False
    t2 = time.perf_counter()
    if rep == 0:
        ops = {k: round(v / N, 2) for k, v in sorted(counts.items())}
    d = sorted(
        (os.path.relpath(p, art), h, s, r, hashlib.sha256(open(p, "rb").read()).hexdigest())
        for p, h, s, r in arts
    )
    assert all(h == fh for _, h, _, _, fh in d), "recorded hash != file"
    digests = digests or d
    assert d == digests
    best_split = min(best_split, t1 - t0)
    best_write = min(best_write, t2 - t1)
    shutil.rmtree(tmp)
print(
    json.dumps(
        {
            "package": str(Path(_batch.__file__).parent),
            "split_ms_per_key": round(1000 * best_split / N, 3),
            "write_ms_per_key": round(1000 * best_write / N, 3),
            "fs_ops_per_key_in_write": ops,
            "artifacts_sha": hashlib.sha256(
                json.dumps([x[:4] for x in digests]).encode()
            ).hexdigest()[:16],
        }
    )
)
