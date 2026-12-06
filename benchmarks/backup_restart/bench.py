"""Metadata checkpoints of a busy run on a database with a long history (#1272).

    python benchmarks/backup_restart/bench.py prepare --binary .venv/bin/barca \
        --workdir target-local/backup-restart [--history-runs 10]
    python benchmarks/backup_restart/bench.py measure --binary .venv/bin/barca \
        --workdir target-local/backup-restart [--writer-ms 500] [--interval 10s] [--label after]

`prepare` generates the project of `benchmarks/scale/generate.py issue1192` (421 planned
steps, 144,761 step executions) with a `file://` store beside it, runs it from scratch
`--history-runs` times (each adds about 190 MB of run history to the metadata database: ten
runs make 1.9 GB), and keeps the project and the store as they are then under
`<workdir>/pristine` (a reflink copy where the filesystem has them).

`measure` puts that state back, then runs the project from scratch once more
(`get --refresh-all --json`) with a checkpoint every `--interval`, while a second connection
commits one row to the metadata database every `--writer-ms` (0: no second writer). The row
goes to a table of its own: it stands for any commit beside the run's recorder, which is what
restarted a checkpoint's copy up to 0.57 (the run's own main thread commits when it prepares a
phase, and so does every other barca command on the project). It prints one JSON object:

- `after_last_step_seconds` and its parts (`publish`, `record`, `backup`), from the run JSON;
- `restarts`: `metadata backup restarted` lines, and how many copies ended in a single step;
- `checkpoints`: every backup the store confirmed during the run, with the bytes sent and
  whether they were changed pages; `final`: the same for the backup at the end;
- `store_bytes_added`: bytes of the backup objects new in the store;
- `restore`: the newest backup restored from the store alone into a copy of the project, its
  `PRAGMA integrity_check`, and its run and result counts against the live database's.

The run's stderr (with `BARCA_TRACE_TIMING`) is kept as `<workdir>/run-<label>.stderr`.

To measure another barca, give its binary and its Python package (`--python-path`), as
`benchmarks/end_of_run/bench.py` describes. The workdir is left in place: delete it when done
(ten runs of history are about 20 GB with the store and the local backups).

Not measured here: an object store. A `file://` store takes a backup at the speed of the disk,
so the upload of a whole copy costs a second where a bucket costs minutes. For a store with an
uplink see `benchmarks/end_of_run/bench.py --pad-bytes --mbps`.
"""

import argparse
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = ["final", "pipeline.py"]


def copy_tree(src: Path, dst: Path) -> None:
    """`src` as `dst`, sharing blocks where the filesystem can (GNU cp), else a plain copy."""
    done = subprocess.run(
        ["cp", "-a", "--reflink=auto", str(src), str(dst)], capture_output=True, check=False
    )
    if done.returncode != 0:
        shutil.rmtree(dst, ignore_errors=True)
        shutil.copytree(src, dst, symlinks=True)


def environment(a: argparse.Namespace) -> dict:
    env = {k: v for k, v in os.environ.items() if not k.startswith(("BARCA_", "DD_"))}
    env["BARCA_TRACE_TIMING"] = "1"
    if a.python_path:
        env["PYTHONPATH"] = str(Path(a.python_path).resolve())
        # A binary with no interpreter beside it takes the first on PATH: this one.
        env["PATH"] = f"{Path(sys.executable).parent}{os.pathsep}{env.get('PATH', '')}"
    return env


def barca(a: argparse.Namespace, args: list, cwd: Path, env: dict) -> tuple:
    started = time.perf_counter()
    proc = subprocess.run(
        [str(Path(a.binary).resolve()), *args],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        errors="replace",
        timeout=3600,
        check=False,
    )
    return proc, time.perf_counter() - started


def prepare(a: argparse.Namespace) -> None:
    work = Path(a.workdir).resolve()
    work.mkdir(parents=True)
    project, store = work / "project", work / "store"
    store.mkdir()
    subprocess.run(
        [
            sys.executable,
            str(HERE.parent / "scale" / "generate.py"),
            "issue1192",
            str(project),
            *("--remote", f"file://{store}"),
        ],
        check=True,
        capture_output=True,
    )
    env = environment(a)
    runs = []
    for i in range(a.history_runs):
        proc, wall = barca(
            a, ["get", *TARGET, "--json", *(["--refresh-all"] if i else [])], project, env
        )
        size = (project / ".barca" / "metadata.db").stat().st_size
        runs.append({"exit": proc.returncode, "wall_seconds": round(wall, 1), "db_bytes": size})
        print(json.dumps(runs[-1]), file=sys.stderr, flush=True)
    pristine = work / "pristine"
    pristine.mkdir()
    copy_tree(project, pristine / "project")
    copy_tree(store, pristine / "store")
    print(json.dumps({"workdir": str(work), "runs": runs}, indent=1))


UPLOAD = re.compile(
    r"\[timing\] metadata backup upload: (\d+)-byte copy, (\d+) bytes sent( as changed pages)? "
    r"in ([\d.]+) ms \(([\d.]+) ms comparing pages; confirmed=(true|false)\)"
)


def counts(db: Path) -> dict:
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=60)
    try:
        return {
            "runs": conn.execute("SELECT count(*) FROM runs").fetchone()[0],
            "results": conn.execute("SELECT count(*) FROM materializations").fetchone()[0],
        }
    finally:
        conn.close()


HELPER_GAVE_UP = ("transfer helper exited before connecting", "transfer helper connection/protocol")


def measure(a: argparse.Namespace) -> None:
    # A from-scratch run begins with one commit that folds the log into the database and
    # syncs it, under the metadata lock; on a machine busy with other I/O that took 13 to 47 s
    # here, and the transfer helper gives up reaching the coordinator after 10 (barca 0.57 and
    # this one alike). Such a run did not start: put the state back and run again.
    for attempt in range(1, 7):
        run = attempt_run(a)
        if run is not None:
            report(a, attempt, *run)
            return
    raise SystemExit("the run did not start in 6 attempts (the transfer helper gave up)")


def attempt_run(a: argparse.Namespace) -> tuple | None:
    work = Path(a.workdir).resolve()
    project, store, pristine = work / "project", work / "store", work / "pristine"
    for tree in (project, store, work / "verify"):
        shutil.rmtree(tree, ignore_errors=True)
    copy_tree(pristine / "project", project)
    copy_tree(pristine / "store", store)
    db = project / ".barca" / "metadata.db"
    # The copy is a new file with nothing of it in memory: read it once, as it would be after
    # the runs that wrote it. (A run that begins on a cold database of this size spends
    # seconds reading it under the metadata lock, long enough here, on a loaded machine, for
    # the transfer helper to give up reaching the coordinator.)
    with db.open("rb") as f:
        while f.read(1 << 24):
            pass
    # And let the filesystem finish with the copy (several hundred thousand files) before
    # the run's first sync waits behind it.
    os.sync()
    backups = store / "default" / "state" / "backups"
    before = {f.name for f in backups.iterdir()}
    db_before = db.stat().st_size
    env = environment(a)
    env["BARCA_BACKUP_INTERVAL"] = a.interval

    stop = threading.Event()
    commits = [0]

    def writer() -> None:
        conn = sqlite3.connect(db, timeout=60)
        conn.execute("CREATE TABLE IF NOT EXISTS bench_writer (n INTEGER)")
        conn.commit()
        while not stop.wait(a.writer_ms / 1000):
            conn.execute("INSERT INTO bench_writer VALUES (?)", (commits[0],))
            conn.commit()
            commits[0] += 1
        conn.close()

    thread = threading.Thread(target=writer, daemon=True)
    if a.writer_ms > 0:
        thread.start()
    try:
        proc, wall = barca(a, ["get", *TARGET, "--refresh-all", "--json"], project, env)
    finally:
        stop.set()
        if a.writer_ms > 0:
            thread.join()
    (work / f"run-{a.label or 'measure'}.stderr").write_text(proc.stderr)
    if proc.returncode != 0 and any(said in proc.stderr for said in HELPER_GAVE_UP):
        print("the run did not start (the transfer helper gave up); again", file=sys.stderr)
        return None
    assert proc.returncode == 0, proc.stderr[-4000:]
    return proc, wall, before, db_before, commits[0]


def report(
    a: argparse.Namespace,
    attempt: int,
    proc,
    wall: float,
    before: set,
    db_before: int,
    commits: int,
) -> None:
    work = Path(a.workdir).resolve()
    project, store = work / "project", work / "store"
    db = project / ".barca" / "metadata.db"
    backups = store / "default" / "state" / "backups"
    doc = json.loads(proc.stdout)
    t = doc["timings"]
    lines = proc.stderr.splitlines()
    uploads = [
        {
            "copy_bytes": int(m[1]),
            "sent_bytes": int(m[2]),
            "changed_pages": bool(m[3]),
            "seconds": round(float(m[4]) / 1000, 2),
            "comparing_seconds": round(float(m[5]) / 1000, 2),
            "confirmed": m[6] == "true",
        }
        for m in (UPLOAD.search(ln) for ln in lines)
        if m
    ]
    final = uploads[-1] if any("backed up the metadata DB" in ln for ln in lines) else None
    checkpoints = [u for u in (uploads[:-1] if final else uploads) if u["confirmed"]]
    added = {f.name: f.stat().st_size for f in backups.iterdir() if f.name not in before}

    # The newest backup, from the store alone, into a copy of the project.
    verify = work / "verify"
    verify.mkdir()
    for name in ("pipeline.py", "keys.json", "barca.toml"):
        shutil.copy(project / name, verify / name)
    restored, _ = barca(a, ["state", "restore", "--json"], verify, environment(a))
    restore: dict = {"exit": restored.returncode}
    if restored.returncode == 0:
        copy = verify / ".barca" / "metadata.db"
        conn = sqlite3.connect(f"file:{copy}?mode=ro", uri=True)
        restore["integrity_check"] = conn.execute("PRAGMA integrity_check").fetchone()[0]
        conn.close()
        restore["restored"] = json.loads(restored.stdout).get("restored")
        restore["counts"] = counts(copy)
        restore["live_counts"] = counts(db)
        restore["matches_live"] = restore["counts"] == restore["live_counts"]
    else:
        restore["error"] = restored.stderr[-2000:]

    print(
        json.dumps(
            {
                "label": a.label,
                "interval": a.interval,
                "writer_ms": a.writer_ms,
                "writer_commits": commits,
                "attempts": attempt,
                "db_bytes_before": db_before,
                "db_bytes_after": db.stat().st_size,
                "steps_executed": doc["steps_executed"],
                "wall_seconds": round(wall, 1),
                "steps_seconds": round(t["steps_seconds"], 1),
                "after_last_step_seconds": round(
                    t["publish_seconds"] + t["record_seconds"] + t["backup_seconds"], 2
                ),
                "publish_seconds": round(t["publish_seconds"], 2),
                "record_seconds": round(t["record_seconds"], 2),
                "backup_seconds": round(t["backup_seconds"], 2),
                "restarts": sum("metadata backup restarted" in ln for ln in lines),
                "single_step_copies": sum("finishing in a single step" in ln for ln in lines),
                "checkpoints_completed": len(checkpoints),
                "checkpoints_as_changed_pages": sum(u["changed_pages"] for u in checkpoints),
                "checkpoint_bytes_sent": sum(u["sent_bytes"] for u in checkpoints),
                "checkpoints": checkpoints,
                "final": final,
                "store_bytes_added": sum(
                    size for name, size in added.items() if not name.endswith(".json")
                ),
                "restore": restore,
                "backup_lines": [
                    ln
                    for ln in lines
                    if ln.startswith("[barca]") and ("backup" in ln or "backed up" in ln)
                ][:20],
            },
            indent=1,
        )
    )


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="verb", required=True)
    for verb in ("prepare", "measure"):
        s = sub.add_parser(verb)
        s.add_argument("--binary", required=True)
        s.add_argument("--workdir", required=True)
        s.add_argument("--python-path", default="")
        if verb == "prepare":
            s.add_argument("--history-runs", type=int, default=10)
        else:
            s.add_argument("--writer-ms", type=int, default=500)
            s.add_argument("--interval", default="10s")
            s.add_argument("--label", default="")
    a = p.parse_args()
    (prepare if a.verb == "prepare" else measure)(a)


if __name__ == "__main__":
    main()
