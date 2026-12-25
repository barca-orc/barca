"""Metadata checkpoints of a run that other connections commit beside, and what a killed
backup leaves (#1272, RFC-0009).

A checkpoint's copy reads one snapshot of the database, so a commit beside it (the run's own
main thread at each phase, any other barca command, here a second connection every few
milliseconds) does not start it again: checkpoints reach the store during the run and the
backup at the end sends the pages that changed since. Up to 0.57 every such commit restarted
the copy at page one.

Whatever is killed and whenever, a backup the store lists either restores to the database as
it was at one moment (every row of one commit or none of it) or is refused with nothing
changed. A whole copy restores with or without its sidecar: the copy is renamed into the store
before the sidecar is, so a kill between the two (#1383) leaves a whole database that has no
digest to compare. Changed pages without their sidecar are refused.
"""

import json
import os
import shutil
import signal
import sqlite3
import subprocess
import threading
import time
from pathlib import Path

import pytest

from barca.api import _find_binary

from .helpers import QUICK, RUN, barca, clean_env, wait_until

KEYS = 1500

PIPELINE = f"""
import time

from barca import asset, partitions

KEYS = [f"k{{i:04d}}" for i in range({KEYS})]


@asset(partitions={{"k": partitions(KEYS)}})
def part(k: str) -> dict:
    time.sleep(0.02)
    return {{"k": k}}
"""

pytestmark = pytest.mark.timeout(300)


def environment(store: Path) -> dict[str, str]:
    return clean_env(BARCA_REMOTE_URI=str(store), BARCA_BACKUP_INTERVAL="1s", BARCA_POOL_SIZE="4")


@pytest.fixture
def machine(tmp_path):
    """A project with a store beside it and one run of history, padded so that a copy of the
    metadata database takes many steps."""
    root, store = tmp_path / "machine", tmp_path / "store"
    root.mkdir()
    (root / "pipeline.py").write_text(PIPELINE.replace(f"range({KEYS})", "range(2)"))
    (root / "barca.toml").write_text("")
    first = barca(root, "get", "pipeline.py", "--json", env=environment(store))
    assert first.returncode == 0, first.stderr
    db = sqlite3.connect(root / ".barca" / "metadata.db")
    db.execute("CREATE TABLE ballast (b BLOB)")
    db.executemany("INSERT INTO ballast VALUES (?)", [(os.urandom(256 * 1024),)] * 96)
    db.execute("CREATE TABLE beside (n INTEGER PRIMARY KEY, pair INTEGER)")
    db.execute("CREATE TABLE beside_pair (n INTEGER PRIMARY KEY)")
    db.commit()
    db.close()
    (root / "pipeline.py").write_text(PIPELINE)
    return root, store


class Beside:
    """A second connection committing to the metadata database every few milliseconds: two
    rows per commit, in two tables, so a copy that is not of one moment shows as a row
    without its pair or a gap in the sequence."""

    def __init__(self, root: Path):
        self.db = root / ".barca" / "metadata.db"
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)

    def run(self) -> None:
        conn = sqlite3.connect(self.db, timeout=60)
        n = conn.execute("SELECT count(*) FROM beside").fetchone()[0]
        while not self.stop.wait(0.003):
            conn.execute("INSERT INTO beside VALUES (?, ?)", (n, n))
            conn.execute("INSERT INTO beside_pair VALUES (?)", (n,))
            conn.commit()
            n += 1
        conn.close()

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.stop.set()
        self.thread.join()


def of_one_moment(db: Path) -> dict:
    """Check that the database at `db` is whole and holds every commit up to some point and
    nothing after it; return what it counts."""
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        # The backup of the fixture's first run is from before the second connection's tables.
        count = 0
        if conn.execute("SELECT count(*) FROM sqlite_master WHERE name = 'beside'").fetchone()[0]:
            count, top = conn.execute("SELECT count(*), max(n) FROM beside").fetchone()
            assert count == (0 if top is None else top + 1), (count, top)
            assert conn.execute("SELECT count(*) FROM beside_pair").fetchone()[0] == count
        orphans = conn.execute(
            "SELECT count(*) FROM materializations WHERE run_id IS NOT NULL "
            "AND run_id NOT IN (SELECT run_id FROM runs)"
        ).fetchone()[0]
        assert orphans == 0
        return {
            "beside": count,
            "runs": conn.execute("SELECT count(*) FROM runs").fetchone()[0],
            "results": conn.execute("SELECT count(*) FROM materializations").fetchone()[0],
        }
    finally:
        conn.close()


def store_backups(store: Path) -> list[Path]:
    """The backup objects in the store: whole copies and changed pages."""
    backups = store / "default" / "state" / "backups"
    return sorted(p for p in backups.glob("*") if p.suffix in (".db", ".pages"))


def backup_helpers(store: Path) -> list[str]:
    """The `barca._state backup` helpers still writing to `store`."""
    listed = subprocess.run(["ps", "-axo", "command="], capture_output=True, text=True, check=True)
    return [
        line for line in listed.stdout.splitlines() if "barca._state" in line and str(store) in line
    ]


def restore_each(root: Path, store: Path, tmp_path: Path) -> list[dict]:
    """Restore every backup the store lists, from the store alone, on another machine (a
    directory with the project's files and none of its `.barca/`). Each must either restore to
    a database of one moment or be refused with the database there untouched. Which, for one
    listed without a sidecar (its upload was killed before the sidecar): a whole copy restores,
    changed pages are refused. Returns the counts of the restored ones, newest first."""
    other = tmp_path / f"other-{time.monotonic_ns()}"
    other.mkdir()
    for name in ("pipeline.py", "barca.toml"):
        shutil.copy(root / name, other / name)
    env = environment(store)
    database = other / ".barca" / "metadata.db"
    listed = barca(other, "state", "backups", "--json", env=env, timeout=QUICK)
    assert listed.returncode == 0, listed.stderr
    restored = []
    for entry in json.loads(listed.stdout)["backups"]:
        assert entry["where"] == "store", entry
        whole = (store / "default" / "state" / "backups" / entry["name"]).is_file()
        before = database.read_bytes() if database.exists() else None
        done = barca(
            other, "state", "restore", "--from", entry["name"], "--json", env=env, timeout=RUN
        )
        if entry["digest"] is None and not whole:
            assert done.returncode == 2, (entry, done.stderr)
            assert "Nothing was changed" in done.stderr, done.stderr
            assert (database.read_bytes() if database.exists() else None) == before, entry
            continue
        assert done.returncode == 0, (entry, done.stderr)
        assert json.loads(done.stdout)["from"] == "store"
        restored.append(of_one_moment(database))
    shutil.rmtree(other)
    return restored


def test_checkpoints_reach_the_store_beside_commits_and_every_backup_restores(machine, tmp_path):
    root, store = machine
    env = environment(store)
    before = len(store_backups(store))
    during = 0
    with Beside(root):
        proc = subprocess.Popen(
            [_find_binary(), "get", "pipeline.py", "--json"],
            cwd=root,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        # Checkpoints confirmed while the steps still run.
        watcher_stop = threading.Event()

        def watch() -> None:
            nonlocal during
            while not watcher_stop.wait(0.05):
                progress = root / ".barca" / "metadata.db"
                if progress.exists() and proc.poll() is None:
                    during = max(during, len(store_backups(store)) - before)

        watcher = threading.Thread(target=watch, daemon=True)
        watcher.start()
        out, err = proc.communicate(timeout=RUN)
        watcher_stop.set()
        watcher.join()
    assert proc.returncode == 0, err
    # Two keys are in the history the fixture made.
    assert json.loads(out)["steps_executed"] == KEYS - 2
    assert "metadata backup restarted" not in err, err
    assert "finishing in a single step" not in err, err
    assert during >= 2, f"{during} checkpoints reached the store during the run\n{err}"
    # The backup at the end is the pages that changed since the last checkpoint.
    assert "of changed pages) to " in err, err
    restored = restore_each(root, store, tmp_path)
    assert len(restored) >= 3
    # Newest first: each is of a later moment than the one after it, and the newest is the
    # run as recorded.
    for newer, older in zip(restored, restored[1:], strict=False):
        assert newer["beside"] >= older["beside"] and newer["results"] >= older["results"]
    live = of_one_moment(root / ".barca" / "metadata.db")
    assert (restored[0]["runs"], restored[0]["results"]) == (live["runs"], live["results"])
    assert restored[0]["beside"] > 0


def staged_copy(root: Path) -> bool:
    # The ownership marker exists before the copy. Wait for its actual SQLite staging
    # file, so killing here exercises a copy rather than directory creation alone.
    return any((root / ".barca" / "backups").glob(".barca-backup-stage-*/.tmp*"))


def unsent_copy(root: Path) -> bool:
    return any((root / ".barca" / "backups").glob("*.unsent"))


@pytest.mark.parametrize(
    "point",
    ["copying", "copied", "first_object", "second_object", "third_object", "late"],
)
def test_a_backup_killed_at_any_point_leaves_only_backups_that_restore(machine, tmp_path, point):
    root, store = machine
    env = environment(store)
    before = len(store_backups(store))
    reached = {
        # The copy is being written.
        "copying": lambda: staged_copy(root),
        # The copy has its name and the store has not confirmed it.
        "copied": lambda: unsent_copy(root),
        # A checkpoint's object is in the store (its sidecar may not be, nor the pruning).
        "first_object": lambda: len(store_backups(store)) > before,
        "second_object": lambda: len(store_backups(store)) > before + 1,
        "third_object": lambda: len(store_backups(store)) > before + 2,
        # Somewhere in a later checkpoint.
        "late": lambda: len(store_backups(store)) > before + 2 and staged_copy(root),
    }[point]
    with Beside(root):
        proc = subprocess.Popen(
            [_find_binary(), "get", "pipeline.py", "--json"],
            cwd=root,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        try:
            wait_until(reached, f"the backup to be {point}", interval=0.0005, proc=proc)
        finally:
            # The run and what shares its process group, all at once: nothing cleans up.
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait(timeout=QUICK)
    assert proc.returncode == -signal.SIGKILL
    # The backup helper has a process group of its own and ends itself when the coordinator
    # is gone (`barca._lifeline`), wherever it was: between the database and its sidecar, say.
    # Nothing writes to the store after that, so what is listed is what is restored.
    wait_until(lambda: not backup_helpers(store), "the backup helper to exit", timeout=QUICK)
    restore_each(root, store, tmp_path)

    # Exercise both possible interruptions before ownership is fully published, even if
    # this kill landed during the payload copy instead.
    for name in ("unmarked-control", "partial-marker-control"):
        stage = root / ".barca" / "backups" / f".barca-backup-stage-{name}"
        stage.mkdir()
        if name == "partial-marker-control":
            # fs::write creates the marker before it writes the ownership bytes.
            (stage / ".barca-backup-owner").touch()

    # The next command records the rest, backs it up, and removes owned staging data.
    again = barca(root, "get", "pipeline.py", "--json", env=env)
    assert again.returncode == 0, again.stderr
    assert "backed up the metadata DB" in again.stderr, again.stderr
    for name in ("unmarked-control", "partial-marker-control"):
        assert (root / ".barca" / "backups" / f".barca-backup-stage-{name}").is_dir()
    leftovers = [
        p.name
        for p in (root / ".barca" / "backups").iterdir()
        if p.name.startswith(".barca-backup-stage-")
    ]
    for name in leftovers:
        stage = root / ".barca" / "backups" / name
        # SIGKILL can land between mkdir and publishing the ownership marker.
        # Cleanup deliberately preserves an unmarked directory; it must contain no copy.
        assert {p.name for p in stage.iterdir()} <= {".barca-backup-owner"}, name
        marker = stage / ".barca-backup-owner"
        assert (
            not marker.exists() or marker.read_bytes() != b"barca metadata backup staging v1\n"
        ), name
    restored = restore_each(root, store, tmp_path)
    live = of_one_moment(root / ".barca" / "metadata.db")
    assert (restored[0]["runs"], restored[0]["results"]) == (live["runs"], live["results"])
    # Without --from, on a machine with nothing: the newest, which is that one.
    other = tmp_path / "wiped"
    other.mkdir()
    for name in ("pipeline.py", "barca.toml"):
        shutil.copy(root / name, other / name)
    newest = barca(other, "state", "restore", "--json", env=env, timeout=RUN)
    assert newest.returncode == 0, newest.stderr
    assert of_one_moment(other / ".barca" / "metadata.db") == restored[0]
