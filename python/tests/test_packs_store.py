"""Packed results in an environment with an artifact store (#1218), on the real binary.

With a store, a result's row records its object in the store, and `barca gc` packs this
machine's copy of it: the store keeps one object per result, the rows keep their store
locations, and the place of a packed copy is in the `mirror_packs` table. These check what a
user depends on with a store that is a plain directory (the object-store emulators are in
`test_packs_backends.py`): every reader reads a packed copy and fetches nothing, uploads and
pending uploads are not disturbed, an evicted or restored result comes back from the store, a
pass killed at any point leaves every result readable here and nothing recorded as published
that the store does not hold, and a server's ledger answers as before.
"""

import hashlib
import json
import os
import signal
import sqlite3
import stat
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path

import pytest
from barca import _packs
from barca.api import _find_binary

from . import helpers
from .helpers import RUN, SERVE, clean_env, free_port
from .served import Serve
from .test_packs import KEYS, write

# small, pickled and doubled: the keyed assets of `test_packs.PIPELINE`; `total` is the one
# result that is not one key of a partitioned asset.
PACKED = 3 * KEYS
RESULTS = PACKED + 1


def env_for(store: Path, **extra: str) -> dict[str, str]:
    return clean_env(
        **{
            "BARCA_PROGRESS_SECS": "0",
            "BARCA_CACHE_PACK_SMALL": "true",
            "BARCA_REMOTE_URI": str(store),
            **extra,
        }
    )


def barca(
    cwd: Path, store: Path, *args: str, code: int | None = 0, **extra: str
) -> subprocess.CompletedProcess:
    proc = helpers.barca(cwd, *args, env=env_for(store, **extra), timeout=SERVE)
    if code is not None:
        assert proc.returncode == code, (
            f"barca {' '.join(args)}: exit {proc.returncode}\nstdout: {proc.stdout}\n"
            f"stderr: {proc.stderr}"
        )
    return proc


def get(cwd: Path, store: Path, *args: str, **extra: str) -> tuple[dict, str]:
    proc = barca(cwd, store, "get", "pipeline.py", "--json", *args, **extra)
    return json.loads(proc.stdout), proc.stderr


def gc(cwd: Path, store: Path, *args: str, **extra: str) -> dict:
    return json.loads(barca(cwd, store, "gc", "--json", *args, **extra).stdout)


def rows(cwd: Path) -> list[tuple[str, str, str, int]]:
    """(node, recorded store location, digest, evicted) of every successful row."""
    with closing(sqlite3.connect(cwd / ".barca/metadata.db")) as conn:
        return conn.execute(
            "SELECT node_id, artifact_path, output_hash, evicted_at IS NOT NULL "
            "FROM materializations WHERE status = 'success' ORDER BY id"
        ).fetchall()


def mirrors(cwd: Path) -> dict[str, tuple[str, str]]:
    """store location -> (place, digest) of every packed local copy. A place is recorded
    relative to the local artifact directory; here it is the path of this machine."""
    with closing(sqlite3.connect(cwd / ".barca/metadata.db")) as conn:
        found = conn.execute(
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'mirror_packs'"
        ).fetchone()
        if not found:
            return {}
        recorded = conn.execute("SELECT store_path, place, sha256 FROM mirror_packs").fetchall()
    for _, place, _ in recorded:
        assert not Path(place).is_absolute() and ".." not in Path(place).parts, place
    return {at: (str(cwd / ".barca/artifacts" / place), sha256) for at, place, sha256 in recorded}


def pending(cwd: Path) -> list[str]:
    with closing(sqlite3.connect(cwd / ".barca/metadata.db")) as conn:
        return [at for (at,) in conn.execute("SELECT store_path FROM pending_uploads")]


def artifacts(store: Path) -> Path:
    return store / "default" / "artifacts"


def objects(store: Path) -> list[Path]:
    return [p for p in artifacts(store).rglob("*") if p.is_file()]


def loose_files(cwd: Path) -> list[Path]:
    return [
        p for p in (cwd / ".barca/artifacts").rglob("*") if p.is_file() and p.parent.name != "packs"
    ]


def pack_files(cwd: Path) -> list[Path]:
    return sorted((cwd / ".barca/artifacts").glob("*/packs/*.pack"))


def local_copy(cwd: Path, store: Path, at: str, packed: dict) -> bytes | None:
    """This machine's bytes of the result recorded at `at`: its packed copy, else its file."""
    if at in packed and _packs.exists(packed[at][0]):
        return _packs.read(packed[at][0])
    mirror = cwd / ".barca/artifacts" / Path(at).relative_to(artifacts(store))
    return mirror.read_bytes() if mirror.is_file() else None


def assert_consistent(cwd: Path, store: Path, *, all_local: bool = True) -> None:
    """Every row records an object the store holds with the row's digest (nothing is recorded
    as published that is not there), and, unless its row is marked evicted, this machine holds
    the same bytes, packed or as a file."""
    recorded = rows(cwd)
    assert recorded
    packed = mirrors(cwd)
    waiting = set(pending(cwd))
    for node, at, digest, evicted in recorded:
        assert Path(at).is_relative_to(artifacts(store)), f"{node}: {at}"
        assert not _packs.is_packed(at), f"{node}: a row names a place in a pack"
        if at not in waiting:
            assert hashlib.sha256(Path(at).read_bytes()).hexdigest() == digest, f"{node}: {at}"
        local = local_copy(cwd, store, at, packed)
        if all_local and not evicted:
            assert local is not None, f"{node}: no local copy of {at}"
        if local is not None and at in packed and packed[at][1] == digest:
            assert hashlib.sha256(local).hexdigest() == digest, f"{node}: {at}"


def project(tmp_path: Path) -> tuple[Path, Path]:
    root = tmp_path / "proj"
    store = tmp_path / "store"
    root.mkdir()
    store.mkdir()
    write(root)
    return root, store


@pytest.fixture
def packed(tmp_path: Path) -> tuple[Path, Path]:
    """A project with a directory store whose keyed local copies `barca gc` has packed."""
    root, store = project(tmp_path)
    out, err = get(root, store)
    assert out["steps_executed"] == RESULTS
    assert f"uploaded {RESULTS} artifacts" in err, err
    assert len(objects(store)) == RESULTS
    assert len(loose_files(root)) == RESULTS
    before = rows(root)
    report = gc(root, store)
    assert report["packs"]["packed_results"] == PACKED, report["packs"]
    assert report["packs"]["packs_written"] == 3
    assert report["packs"]["skipped"] is None
    assert report["evicted_files"] == 0
    # The rows and the store are as they were: one object per result, recorded by location.
    assert rows(root) == before
    assert len(objects(store)) == RESULTS
    assert len(mirrors(root)) == PACKED
    assert [p.suffix for p in loose_files(root)] == [".json"], "only `total` is still a file"
    assert len(pack_files(root)) == 3
    assert_consistent(root, store)
    return root, store


def test_a_packed_copy_is_read_and_nothing_is_fetched_or_uploaded(packed):
    root, store = packed
    out, err = get(root, store)
    assert out["steps_executed"] == 0, out["steps"]
    assert "fetched" not in err and "uploading" not in err and "uploads" not in out, err
    assert len(loose_files(root)) == 1, "a run that only checked its cache wrote nothing out"
    # A second pass has nothing to do, and the packs are not leftovers.
    again = gc(root, store)
    assert again["packs"]["packed_results"] == 0 and again["packs"]["packs_written"] == 0
    assert again["evicted_files"] == 0
    assert len(pack_files(root)) == 3
    # With the store unreachable, a packed key is still read here: `--local`-like evidence
    # that the read did not go to the store.
    value = barca(root, store, "get", "pipeline.py:small", "--partition", "k=7", "-o", "value")
    assert json.loads(value.stdout) == {"k=7": {"k": 7, "v": 14}}
    assert "fetched" not in value.stderr, value.stderr
    out = json.loads(
        barca(root, store, "get", "pipeline.py:small", "--partition", "k=7", "--json").stdout
    )
    artifact = out["final_output"]["k=7"]["_barca_artifact"]
    assert not _packs.is_packed(artifact["path"])
    assert json.loads(Path(root, artifact["path"]).read_text()) == {"k": 7, "v": 14}


def test_a_worker_reads_packed_copies_and_its_results_are_uploaded(packed):
    root, store = packed
    write(root, factor=3)
    out, err = get(root, store)
    assert out["status"] == "success"
    assert out["steps_executed"] == KEYS + 1, out["steps"]
    assert "fetched" not in err, err
    assert f"uploaded {KEYS + 1} artifacts" in err, err
    assert len(objects(store)) == RESULTS + KEYS + 1
    value = barca(root, store, "get", "pipeline.py:total", "-o", "value")
    expected = sum(2 * i for i in range(KEYS)) * 3
    assert json.loads(value.stdout) == {"v": expected, "sets": 3 * KEYS}
    assert_consistent(root, store)
    # The new results are files until a pass packs them; the superseded ones are evicted with
    # their pack, and their objects stay in the store.
    report = gc(root, store)
    assert report["packs"]["packed_results"] == KEYS, report["packs"]
    assert_consistent(root, store)
    out, err = get(root, store)
    assert out["steps_executed"] == 0 and "fetched" not in err, err


def test_status_sql_and_the_python_api_with_packed_copies(packed):
    root, store = packed
    status = json.loads(barca(root, store, "status", "pipeline.py", "--json").stdout)
    nodes = {n["id"]: n for n in status["nodes"]}
    small = nodes["pipeline.py:small"]
    assert small["cache"]["state"] == "cached", small["cache"]
    assert small["partitions"]["cached"] == KEYS and small["partitions"]["missing"] == 0
    # What is shown is the store location, as before packing.
    assert small["last_materialization"]["artifact"].startswith(str(artifacts(store)))
    pytest.importorskip("duckdb")
    sql = barca(root, store, "sql", "SELECT sum(v) AS s, count(*) AS n FROM small", "--json")
    assert json.loads(sql.stdout)["rows"] == [{"s": sum(2 * i for i in range(KEYS)), "n": KEYS}], (
        sql.stdout
    )
    code = (
        "import barca, json\n"
        "v = barca.get('pipeline.py:small', partition={'k': '11'}, cached_only=True)\n"
        "print(json.dumps(v))\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        cwd=root,
        env=env_for(store),
        capture_output=True,
        text=True,
        timeout=RUN,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout.strip().splitlines()[-1]) == {"k=11": {"k": 11, "v": 22}}
    cached = barca(
        root, store, "get", "pipeline.py:small", "--partition", "k=12", "--cached-only", "--json"
    )
    doc = json.loads(cached.stdout)
    (outcome,) = doc["outcomes"]
    assert outcome["status"] == "hit" and outcome["source"] == "disk", doc
    assert json.loads(Path(outcome["path"]).read_text()) == {"k": 12, "v": 24}


def test_an_evicted_packed_copy_is_fetched_again_as_a_file(packed):
    root, store = packed
    report = gc(root, store, "--max-size", "1KB")
    assert report["evicted_files"] >= PACKED, report["tiers"]
    assert report["packs"]["packs_deleted"] == 3, report["packs"]
    assert pack_files(root) == [] and mirrors(root) == {}
    assert len(objects(store)) == RESULTS, "eviction touches nothing in the store"
    # One key, read again: one object fetched, as a file of its own.
    value = barca(root, store, "get", "pipeline.py:small", "--partition", "k=7", "-o", "value")
    assert json.loads(value.stdout) == {"k=7": {"k": 7, "v": 14}}
    assert "[barca] fetched 1 cached artifact" in value.stderr, value.stderr
    fetched = [p for p in loose_files(root) if "small" in p.parent.parent.name]
    assert len(fetched) == 1
    assert json.loads(fetched[0].read_text()) == {"k": 7, "v": 14}
    # Nothing is computed again: everything else comes back when it is read.
    write(root, factor=5)
    out, err = get(root, store)
    assert out["steps_executed"] == KEYS + 1, out["steps"]
    assert "fetched" in err, err
    assert_consistent(root, store, all_local=False)


def test_a_result_whose_upload_is_pending_keeps_its_file_and_is_uploaded(tmp_path: Path):
    root, store = project(tmp_path)
    artifacts(store).mkdir(parents=True)
    # The store can be listed and not written: every upload fails after its step succeeded.
    artifacts(store).chmod(stat.S_IRUSR | stat.S_IXUSR)
    try:
        out, err = get(root, store)
        assert out["steps_executed"] == RESULTS
        assert out["uploads"]["pending"] == RESULTS, out.get("uploads")
        assert len(pending(root)) == RESULTS
        # Nothing is packed: each file is what its upload is made from.
        report = gc(root, store)
        assert report["packs"]["packed_results"] == 0, report["packs"]
        assert mirrors(root) == {} and pack_files(root) == []
        assert len(loose_files(root)) == RESULTS
    finally:
        artifacts(store).chmod(stat.S_IRWXU)
    # The store is fixed: the next command uploads them, and only then are they packed.
    out, err = get(root, store)
    assert out["steps_executed"] == 0
    assert f"[barca] uploaded {RESULTS} pending results" in err, err
    assert pending(root) == []
    assert len(objects(store)) == RESULTS
    report = gc(root, store)
    assert report["packs"]["packed_results"] == PACKED, report["packs"]
    assert_consistent(root, store)
    out, err = get(root, store)
    assert out["steps_executed"] == 0 and "fetched" not in err and "uploads" not in out, err


def test_a_result_computed_again_after_it_was_packed_is_uploaded_from_its_new_file(packed):
    root, store = packed
    before = len(pack_files(root))
    out, err = get(root, store, "--refresh-all")
    assert out["steps_executed"] == RESULTS
    assert f"uploaded {RESULTS} artifacts" in err, err
    assert_consistent(root, store)
    # Each key has its file again (the same location, a new row); the next pass packs them.
    assert len(loose_files(root)) == RESULTS
    report = gc(root, store)
    assert report["packs"]["packed_results"] == PACKED, report["packs"]
    assert len(loose_files(root)) == 1
    assert_consistent(root, store)
    out, err = get(root, store)
    assert out["steps_executed"] == 0 and "fetched" not in err, err
    assert len(pack_files(root)) >= before


def test_the_check_after_a_command_packs_with_a_store(tmp_path: Path):
    root, store = project(tmp_path)
    write(root, keys=4)
    get(root, store)  # the first look counts nothing
    write(root, keys=1100)
    out, err = get(root, store, BARCA_TEST_PACK_SETTLE_SECS="0")
    assert out["status"] == "success"
    if "packed " not in err:
        out, err = get(root, store, BARCA_TEST_PACK_SETTLE_SECS="0")
    assert "[barca] packed " in err, err
    assert len(loose_files(root)) < 3 * 1100
    assert pack_files(root)
    assert pending(root) == []
    assert_consistent(root, store)
    out, err = get(root, store)
    assert out["steps_executed"] == 0 and "fetched" not in err, err


@pytest.mark.parametrize("pack_small", [None, "false", "true"])
def test_store_packing_default_and_explicit_override(tmp_path: Path, pack_small):
    root, store = project(tmp_path)
    env = clean_env(
        BARCA_PROGRESS_SECS="0",
        BARCA_REMOTE_URI=str(store),
        **({"BARCA_CACHE_PACK_SMALL": pack_small} if pack_small is not None else {}),
    )
    proc = helpers.barca(root, "get", "pipeline.py", "--json", env=env, timeout=SERVE)
    assert proc.returncode == 0, proc.stderr
    before = rows(root)
    proc = helpers.barca(root, "gc", "--json", env=env, timeout=SERVE)
    assert proc.returncode == 0, proc.stderr
    enabled = pack_small != "false"
    assert json.loads(proc.stdout)["packs"]["packed_results"] == (PACKED if enabled else 0)
    assert len(loose_files(root)) == (1 if enabled else RESULTS)
    assert bool(pack_files(root)) == enabled
    assert rows(root) == before
    assert len(objects(store)) == RESULTS
    assert_consistent(root, store)


# ─── restore ────────────────────────────────────────────────────────────────


def test_a_restored_database_reads_from_the_store_what_its_packs_no_longer_hold(packed):
    root, store = packed
    # The newest backup in the store was taken by the run, before the pass: it knows no pack.
    restored = json.loads(barca(root, store, "state", "restore", "--json").stdout)
    assert restored["from"] == "local", restored
    assert mirrors(root) == {}
    # The local copies are in packs no entry names: read from the store, not computed again.
    value = barca(root, store, "get", "pipeline.py:small", "--partition", "k=7", "-o", "value")
    assert json.loads(value.stdout) == {"k=7": {"k": 7, "v": 14}}
    assert "[barca] fetched 1 cached artifact" in value.stderr, value.stderr
    write(root, factor=2)
    out, err = get(root, store)
    assert out["steps_executed"] == KEYS + 1, out["steps"]
    assert_consistent(root, store, all_local=False)
    # The packs nothing names are leftovers once they are old.
    old = time.time() - 3600
    for path in pack_files(root):
        os.utime(path, (old, old))
    report = gc(root, store, "--max-size", "off")
    assert report["failed"] == []
    assert [p for p in pack_files(root) if p.stat().st_mtime < time.time() - 1800] == []
    out, err = get(root, store)
    assert out["steps_executed"] == 0


def test_a_database_that_names_packs_this_machine_does_not_have_fetches_from_the_store(packed):
    root, store = packed
    # A run that records something, so the store's newest backup holds the packed places.
    write(root, factor=2)
    out, _ = get(root, store)
    assert out["steps_executed"] == KEYS + 1
    # The machine is lost: its `.barca/` is gone, and with it every pack.
    subprocess.run(["rm", "-rf", str(root / ".barca")], check=True)
    restored = json.loads(barca(root, store, "state", "restore", "--json").stdout)
    assert restored["from"] == "store", restored
    assert len(mirrors(root)) == PACKED, "the backup names the packs of the lost machine"
    assert pack_files(root) == []
    value = barca(root, store, "get", "pipeline.py:small", "--partition", "k=7", "-o", "value")
    assert json.loads(value.stdout) == {"k=7": {"k": 7, "v": 14}}
    assert "[barca] fetched 1 cached artifact" in value.stderr, value.stderr
    # A changed `total` reads every key of `small` and `pickled` from the store.
    write(root, factor=7)
    out, err = get(root, store)
    assert out["status"] == "success" and out["steps_executed"] == KEYS + 1, out["steps"]
    assert "fetched" in err, err
    # `barca gc` forgets nothing that is read and packs what was fetched.
    report = gc(root, store)
    assert report["failed"] == []
    assert_consistent(root, store, all_local=False)
    out, err = get(root, store)
    assert out["steps_executed"] == 0


def test_a_database_restored_into_another_directory_never_touches_this_ones_packs(packed):
    root, store = packed
    write(root, factor=2)
    get(root, store)  # the newest backup names the packed places
    before = {p: p.read_bytes() for p in pack_files(root)}
    other = root.parent / "other"
    other.mkdir()
    write(other, factor=2)
    restored = json.loads(barca(other, store, "state", "restore", "--json").stdout)
    assert restored["from"] == "store", restored
    assert len(mirrors(other)) >= PACKED
    # The places are relative to each directory's own artifacts: this copy has no pack, so it
    # reads the store, and does not read the packs next door.
    value = barca(other, store, "get", "pipeline.py:small", "--partition", "k=7", "-o", "value")
    assert json.loads(value.stdout) == {"k=7": {"k": 7, "v": 14}}
    assert "[barca] fetched 1 cached artifact" in value.stderr, value.stderr
    write(other, factor=8)
    out, err = get(other, store)
    assert out["steps_executed"] == KEYS + 1, out["steps"]
    # Its gc forgets the entries whose packs it does not have, packs what it fetched, and
    # evicts: nothing of the first directory changes.
    assert gc(other, store)["failed"] == []
    assert gc(other, store, "--max-size", "1KB")["failed"] == []
    assert {p: p.read_bytes() for p in pack_files(root)} == before
    assert_consistent(other, store, all_local=False)
    assert_consistent(root, store)
    out, err = get(root, store)
    assert out["steps_executed"] == 0 and "fetched" not in err, err


# ─── a pass that is killed ──────────────────────────────────────────────────


def recovers(cwd: Path, store: Path) -> None:
    """After a killed pass: every result is here and in the store, a run computes nothing and
    fetches nothing, and the next pass completes and leaves the same."""
    assert_consistent(cwd, store)
    out, err = get(cwd, store)
    assert out["steps_executed"] == 0, out["steps"]
    assert "fetched" not in err and "uploads" not in out, err
    report = gc(cwd, store)
    assert report["failed"] == []
    assert_consistent(cwd, store)
    assert len(loose_files(cwd)) == 1, "the next pass finished what the killed one left"
    assert len(mirrors(cwd)) == PACKED
    named = {Path(place.split("#")[0]).resolve() for place, _ in mirrors(cwd).values()}
    assert named <= {p.resolve() for p in pack_files(cwd)}
    old = time.time() - 3600
    for path in (cwd / ".barca/artifacts").glob("*/packs/*"):
        if path.resolve() not in named:
            os.utime(path, (old, old))
    assert gc(cwd, store, "--max-size", "off")["failed"] == []
    assert {p.resolve() for p in pack_files(cwd)} == named
    assert_consistent(cwd, store)
    out, err = get(cwd, store)
    assert out["steps_executed"] == 0 and "fetched" not in err, err
    assert len(objects(store)) == RESULTS


@pytest.mark.parametrize("point", ["after-pack-written", "after-repoint", "after-first-unlink"])
def test_a_pass_killed_while_packing_with_a_store_loses_nothing(tmp_path: Path, point: str):
    root, store = project(tmp_path)
    get(root, store)
    proc = barca(root, store, "gc", "--json", code=None, BARCA_TEST_PACK_CRASH=point)
    assert proc.returncode not in (0, 1, 2), proc.stderr
    if point == "after-pack-written":
        assert mirrors(root) == {}
        assert len(pack_files(root)) == 1, "the pack nothing names is left for the next pass"
    else:
        assert mirrors(root)
    recovers(root, store)


@pytest.mark.parametrize("point", ["after-rewrite-written", "after-rewrite-repoint"])
def test_a_pass_killed_while_rewriting_a_pack_with_a_store_loses_nothing(packed, point: str):
    root, store = packed
    # Most of one pack is evicted behind the pass's back (marked, with its entries): the next
    # pass writes the pack again.
    with closing(sqlite3.connect(root / ".barca/metadata.db")) as conn:
        victims = [
            at
            for k in range(KEYS * 3 // 4)
            for (at,) in conn.execute(
                "SELECT artifact_path FROM materializations WHERE node_id = ?",
                (f"pipeline.py:pickled[k={k}]",),
            )
        ]
        assert len(victims) == KEYS * 3 // 4
        for at in victims:
            conn.execute(
                "UPDATE materializations SET evicted_at = datetime('now') WHERE artifact_path = ?",
                (at,),
            )
            conn.execute("DELETE FROM mirror_packs WHERE store_path = ?", (at,))
        conn.commit()
    proc = barca(root, store, "gc", "--json", code=None, BARCA_TEST_PACK_CRASH=point)
    assert proc.returncode not in (0, 1, 2), proc.stderr
    assert_consistent(root, store)
    report = gc(root, store)
    assert report["failed"] == []
    assert_consistent(root, store)
    # A key that was not evicted reads from the pack written again; an evicted one is fetched.
    last = barca(
        root, store, "get", "pipeline.py:pickled", "--partition", f"k={KEYS - 1}", "-o", "value"
    )
    assert str(KEYS + 9) in last.stdout and "fetched" not in last.stderr, last.stderr
    first = barca(root, store, "get", "pipeline.py:pickled", "--partition", "k=0", "-o", "value")
    assert "10" in first.stdout and "fetched 1 cached artifact" in first.stderr, first.stderr
    out, _ = get(root, store)
    assert out["steps_executed"] == 0


def test_a_pass_killed_at_any_moment_with_a_store_loses_nothing(tmp_path: Path):
    root, store = project(tmp_path)
    write(root, keys=1500)
    out, _ = get(root, store)
    assert out["status"] == "success"
    binary = _find_binary()
    killed = 0
    for delay in (0.0, 0.01, 0.02, 0.04, 0.06, 0.09, 0.13, 0.2, 0.3):
        proc = subprocess.Popen(
            [binary, "gc", "--json"],
            cwd=root,
            env=env_for(store),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        time.sleep(delay)
        if proc.poll() is None:
            os.kill(proc.pid, signal.SIGKILL)
            killed += 1
        proc.wait(timeout=RUN)
        assert_consistent(root, store)
    assert killed >= 3, "the pass ended before it could be killed"
    out, err = get(root, store)
    assert out["steps_executed"] == 0 and "fetched" not in err, err
    assert gc(root, store)["failed"] == []
    assert_consistent(root, store)
    out, err = get(root, store)
    assert out["steps_executed"] == 0 and "fetched" not in err, err


# ─── a server's ledger ──────────────────────────────────────────────────────


class Team:
    """One `barca serve` and two project copies, `a` and `b`, sharing its store."""

    def __init__(self, tmp: Path) -> None:
        self.store = tmp / "store"
        self.store.mkdir()
        self.port = free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.server_root = tmp / "server"
        self.a = tmp / "a"
        self.b = tmp / "b"
        for root, url in ((self.server_root, None), (self.a, self.url), (self.b, self.url)):
            root.mkdir()
            write(root)
            text = f'[remote]\nuri = "{self.store}"\n\n[cache]\npack_small = true\n'
            if url is not None:
                text += f'\n[server]\nurl = "{url}"\n'
            (root / "barca.toml").write_text(text)
        self.env = clean_env(BARCA_PROGRESS_SECS="0", BARCA_POOL_SIZE="2")
        self.server: Serve | None = None
        self.start()

    def start(self) -> None:
        self.server = Serve(self.server_root, "--no-schedule", env=self.env, port=self.port)

    def stop(self) -> None:
        if self.server is not None:
            self.server.stop()
            self.server = None

    def run(self, root: Path, *args: str, code: int | None = 0) -> subprocess.CompletedProcess:
        if args[0] == "get" and "--server" not in args:
            args = (*args, "--ledger")
        proc = helpers.barca(root, *args, env=self.env, timeout=SERVE)
        if code is not None:
            assert proc.returncode == code, f"barca {' '.join(args)}: {proc.stderr}"
        return proc

    def get(self, root: Path, *args: str) -> tuple[dict, str]:
        proc = self.run(root, "get", "pipeline.py", "--json", *args)
        return json.loads(proc.stdout), proc.stderr


@pytest.fixture
def team(tmp_path: Path):
    t = Team(tmp_path)
    yield t
    t.stop()


def test_a_laptop_packs_its_copies_and_the_ledger_and_another_laptop_see_no_difference(team):
    out, err = team.get(team.a)
    assert out["steps_executed"] == RESULTS
    assert "not recorded" not in err, err
    report = json.loads(team.run(team.a, "gc", "--json").stdout)
    assert report["packs"]["packed_results"] == PACKED, report["packs"]
    assert len(mirrors(team.a)) == PACKED
    assert_consistent(team.a, team.store)
    # A, against the ledger: hits, read from its own packs.
    out, err = team.get(team.a)
    assert out["steps_executed"] == 0, out["steps"]
    assert f"[barca] server {team.url}" in err and "fetched" not in err, err
    # B never computed anything: the ledger answers with one object per result, as before, and
    # what B reads arrives from the store as files of its own.
    write(team.b, factor=1)
    out, err = team.get(team.b)
    assert out["steps_executed"] == 0, out["steps"]
    value = team.run(team.b, "get", "pipeline.py:small", "--partition", "k=7", "-o", "value")
    assert json.loads(value.stdout) == {"k=7": {"k": 7, "v": 14}}
    assert "fetched 1 cached artifact" in value.stderr, value.stderr
    assert pack_files(team.b) == []
    # B changes `doubled` and `total`: it reads A's results from the store, and A then gets
    # hits for B's, reading its own inputs from its packs.
    for root in (team.a, team.b, team.server_root):
        write(root, factor=4)
    out, err = team.get(team.b)
    assert out["steps_executed"] == KEYS + 1, out["steps"]
    assert "not recorded" not in err, err
    out, err = team.get(team.a)
    assert out["steps_executed"] == 0, out["steps"]
    value = team.run(team.a, "get", "pipeline.py:total", "-o", "value")
    expected = sum(2 * i for i in range(KEYS)) * 4
    assert json.loads(value.stdout) == {"v": expected, "sets": 3 * KEYS}
    assert_consistent(team.a, team.store, all_local=False)


def test_a_server_that_packed_its_copies_answers_its_ledger_and_runs_from_them(team):
    # The server computes everything itself.
    out, err = team.get(team.a, "--server")
    assert out["status"] == "success", out
    assert len(objects(team.store)) == RESULTS
    # Its own gc packs its copies (with the server stopped: a pass does not move what a run in
    # another process may be reading, and a stopped server is the simple way to have none).
    team.stop()
    report = json.loads(team.run(team.server_root, "gc", "--json").stdout)
    assert report["packs"]["packed_results"] == PACKED, report["packs"]
    assert_consistent(team.server_root, team.store)
    team.start()
    # The ledger answers a laptop with the store's objects: hits, fetched as files.
    out, err = team.get(team.a)
    assert out["steps_executed"] == 0, out["steps"]
    value = team.run(team.a, "get", "pipeline.py:small", "--partition", "k=7", "-o", "value")
    assert json.loads(value.stdout) == {"k=7": {"k": 7, "v": 14}}
    assert "fetched 1 cached artifact" in value.stderr, value.stderr
    # A run on the server reads its packed inputs.
    for root in (team.server_root, team.a):
        write(root, factor=6)
    team.stop()
    team.start()
    out, err = team.get(team.a, "--server")
    assert out["status"] == "success" and out["steps_executed"] == KEYS + 1, out
    value = team.run(team.a, "get", "pipeline.py:total", "--server", "-o", "value")
    expected = sum(2 * i for i in range(KEYS)) * 6
    assert json.loads(value.stdout) == {"v": expected, "sets": 3 * KEYS}
    assert_consistent(team.server_root, team.store, all_local=False)
