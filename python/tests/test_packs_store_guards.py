"""The guards of packed local copies with an artifact store (#1218), on the real binary.

A packed copy is used only when it is the recorded bytes, and a copy is packed only when the
store holds the result. Each test here fails when the guard it names is removed (checked by
removing it): the bytes of a packed copy are hashed before they are used, an entry packed
from other bytes is not used, a result marked evicted is not read from its pack, and a place
is not recorded for a result whose upload became pending while its pack was written.
"""

import hashlib
import json
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path

from barca import _packs
from barca.api import _find_binary

from .helpers import QUICK, wait_until
from .test_packs import KEYS, write
from .test_packs_store import (
    PACKED,
    RESULTS,
    assert_consistent,
    barca,
    env_for,
    gc,
    get,
    loose_files,
    mirrors,
    objects,
    packed,  # noqa: F401  (a fixture)
    pending,
    project,
    rows,
)

SMALL = "pipeline.py:small"


def value(cwd: Path, store: Path, node: str, key: int | None = None):
    args = ["--partition", f"k={key}"] if key is not None else []
    proc = barca(cwd, store, "get", node, *args, "-o", "value")
    out = json.loads(proc.stdout)
    return (out[f"k={key}"] if key is not None else out), proc.stderr


def location(cwd: Path, node: str) -> str:
    (at,) = [at for n, at, _, _ in rows(cwd) if n == node][-1:]
    return at


def damage(cwd: Path, node: str, old: bytes, new: bytes) -> str:
    """Overwrite the packed bytes of `node` in place, keeping their length."""
    place = mirrors(cwd)[location(cwd, node)][0]
    pack, _, rest = place.partition("#")
    offset, length = (int(n) for n in rest.rsplit(".", 1)[0].split("+"))
    with open(pack, "r+b") as f:
        f.seek(offset)
        body = f.read(length)
        assert old in body, body
        f.seek(offset)
        f.write(body.replace(old, new))
    assert _packs.read(place) == body.replace(old, new)
    return place


def test_a_damaged_packed_copy_is_not_used_and_the_result_is_fetched(packed):  # noqa: F811
    root, store = packed
    damage(root, f"{SMALL}[k=7]", b'"v": 14', b'"v": 94')
    # Read as a value: the packed bytes are hashed, found wrong, and the store's are read.
    got, err = value(root, store, SMALL, 7)
    assert got == {"k": 7, "v": 14}, got
    assert "a packed local copy does not hold the bytes" in err, err
    assert "[barca] fetched 1 cached artifact" in err, err
    # Read by steps: what is computed from it, and uploaded, comes from the right bytes.
    write(root, factor=3)
    out, err = get(root, store)
    assert out["status"] == "success" and out["steps_executed"] == KEYS + 1, out["steps"]
    assert value(root, store, "pipeline.py:doubled", 7)[0] == 42
    expected = sum(2 * i for i in range(KEYS)) * 3
    assert value(root, store, "pipeline.py:total")[0] == {"v": expected, "sets": 3 * KEYS}
    # The next pass packs the fetched file; the damaged range is read by nothing after it.
    assert gc(root, store)["failed"] == []
    assert_consistent(root, store)
    got, err = value(root, store, SMALL, 7)
    assert got == {"k": 7, "v": 14} and "fetched" not in err and "warning" not in err, err
    out, err = get(root, store)
    assert out["steps_executed"] == 0 and "fetched" not in err and "warning" not in err, err


def test_a_damaged_packed_copy_read_with_its_packs_neighbours_only_costs_itself(packed):  # noqa: F811
    root, store = packed
    damage(root, "pipeline.py:pickled[k=3]", b"\x0d", b"\x0e")  # 13 -> 14 in the pickle
    write(root, factor=2)
    out, err = get(root, store)
    assert out["status"] == "success", out
    assert err.count("a packed local copy does not hold the bytes") == 1, err
    assert "[barca] fetched 1 cached artifact" in err, err
    assert value(root, store, "pipeline.py:total")[0]["sets"] == 3 * KEYS


CHANGING = """
from pathlib import Path

from barca import asset, partitions

KEYS = [str(i) for i in range(40)]


@asset(partitions={"k": partitions(KEYS)})
def small(k: str) -> dict:
    # Not a pure function of its code: the same run hash, other bytes.
    scale = int(Path(__file__).with_name("scale.txt").read_text())
    return {"k": int(k), "v": int(k) * scale}
"""


def test_a_result_computed_again_with_other_bytes_is_not_read_from_its_old_pack(tmp_path: Path):
    root, store = project(tmp_path)
    (root / "pipeline.py").write_text(CHANGING)
    (root / "scale.txt").write_text("2")
    out, _ = get(root, store)
    assert out["steps_executed"] == KEYS
    assert gc(root, store)["packs"]["packed_results"] == KEYS
    before = dict((n, (at, h)) for n, at, h, _ in rows(root))
    assert value(root, store, SMALL, 7)[0] == {"k": 7, "v": 14}

    (root / "scale.txt").write_text("5")
    out, err = get(root, store, "--refresh-all")
    assert out["steps_executed"] == KEYS
    assert f"uploaded {KEYS} artifacts" in err, err
    after = dict((n, (at, h)) for n, at, h, _ in rows(root))
    node = f"{SMALL}[k=7]"
    assert after[node][0] == before[node][0], "the same run hash, so the same location"
    assert after[node][1] != before[node][1], "other bytes"
    # The pack still holds the old bytes under an entry for this location. Before any pass:
    assert len(mirrors(root)) == KEYS
    got, err = value(root, store, SMALL, 7)
    assert got == {"k": 7, "v": 35}, got
    assert "warning" not in err, err
    proc = barca(root, store, "get", SMALL, "--partition", "k=8", "--cached-only", "-o", "value")
    assert json.loads(proc.stdout) == {"k=8": {"k": 8, "v": 40}}
    # The store holds the new bytes, and so does this machine after the next pass.
    assert json.loads(Path(after[node][0]).read_text()) == {"k": 7, "v": 35}
    assert gc(root, store)["failed"] == []
    assert len(loose_files(root)) == 0
    packed_now = mirrors(root)
    for node, (at, digest) in after.items():
        # The newest row of each key: the store and this machine's pack hold its bytes. (The
        # rows of the first run record the same location with the bytes that were replaced.)
        assert hashlib.sha256(Path(at).read_bytes()).hexdigest() == digest, node
        assert hashlib.sha256(_packs.read(packed_now[at][0])).hexdigest() == digest, node
    got, err = value(root, store, SMALL, 7)
    assert got == {"k": 7, "v": 35} and "fetched" not in err, err


def test_a_packed_copy_whose_result_is_marked_evicted_is_not_read(packed):  # noqa: F811
    root, store = packed
    at = location(root, f"{SMALL}[k=7]")
    # What a barca that does not know the table leaves when it evicts the result: the row is
    # marked, the entry is still there.
    with closing(sqlite3.connect(root / ".barca/metadata.db")) as conn:
        conn.execute(
            "UPDATE materializations SET evicted_at = datetime('now') WHERE artifact_path = ?",
            (at,),
        )
        conn.commit()
    assert at in mirrors(root)
    # Readers agree with gc that the range is dead: the result is fetched as a file.
    got, err = value(root, store, SMALL, 7)
    assert got == {"k": 7, "v": 14}
    assert "[barca] fetched 1 cached artifact" in err, err
    assert [p.name for p in loose_files(root) if "small" in str(p)] == [Path(at).name]
    proc = barca(root, store, "get", SMALL, "--partition", "k=7", "--cached-only", "-o", "value")
    assert json.loads(proc.stdout) == {"k=7": {"k": 7, "v": 14}}
    assert gc(root, store)["failed"] == []
    assert_consistent(root, store, all_local=False)
    out, err = get(root, store)
    assert out["steps_executed"] == 0, out["steps"]


def test_an_upload_that_becomes_pending_while_its_pack_is_written_keeps_its_file(tmp_path: Path):
    root, store = project(tmp_path)
    out, _ = get(root, store)
    assert out["steps_executed"] == RESULTS and pending(root) == []
    at = location(root, f"{SMALL}[k=7]")
    mirror = root / ".barca/artifacts" / Path(at).relative_to(store / "default/artifacts")
    gate = tmp_path / "gate"
    gate.mkdir()
    proc = subprocess.Popen(
        [_find_binary(), "gc", "--json"],
        cwd=root,
        env=env_for(store, BARCA_TEST_PACK_HOLD=f"after-pack-written:{gate}"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        wait_until(
            (gate / "after-pack-written.started").exists, "the pack to be written", proc=proc
        )
        # The pass has read its rows and written a pack. Now the result's upload is owed
        # again (as a repair of a store object that went missing records it).
        with closing(sqlite3.connect(root / ".barca/metadata.db", timeout=30)) as conn:
            host = conn.execute("SELECT host FROM runs ORDER BY rowid DESC LIMIT 1").fetchone()[0]
            conn.execute(
                "INSERT INTO pending_uploads (store_path, node_id, local_path, host, error) "
                "VALUES (?, ?, ?, ?, 'the upload has not been confirmed yet')",
                (at, f"{SMALL}[k=7]", str(mirror), host),
            )
            conn.commit()
        Path(at).unlink()
        (gate / "release").touch()
        stdout, stderr = proc.communicate(timeout=QUICK * 6)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=QUICK)
    assert proc.returncode == 0, stderr
    report = json.loads(stdout)
    assert report["packs"]["packed_results"] == PACKED - 1, report["packs"]
    # No place is recorded for it, and the file its upload is made from is still there.
    assert at not in mirrors(root)
    assert mirror.is_file()
    # The next command uploads it from that file; then it is packed.
    out, err = get(root, store)
    assert out["steps_executed"] == 0
    assert "[barca] uploaded 1 pending result" in err, err
    assert pending(root) == [] and Path(at).is_file()
    assert len(objects(store)) == RESULTS
    assert gc(root, store)["packs"]["packed_results"] == 1
    assert_consistent(root, store)
