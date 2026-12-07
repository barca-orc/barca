"""Packed local copies with a real object store (#1218): MinIO, fake-gcs-server and Azurite.

`test_packs_store.py` checks every path with a store that is a directory. These repeat the ones
that cross the store's SDK: after `barca gc` packs this machine's copies, the store still holds
one object per result with the recorded bytes, a run fetches and uploads nothing, an evicted
key comes back as one object, a pass killed mid-way loses nothing, and another machine restored
from the store's backup reads everything from the store.
"""

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest
from barca import _packs, _storage

from . import emulators, helpers
from .helpers import RUN, SCRUB, SERVE, clean_env
from .test_packs import KEYS, write
from .test_remote_env_config import CASES, _reachable

PACKED = 3 * KEYS
RESULTS = PACKED + 1

# Printed by a fresh interpreter, as the CLI's helper is one: fsspec reads its variables once.
DIGESTS = """
import hashlib, json, sys
from barca import _storage
fs = _storage.get_fs(sys.argv[1])
out = {}
for path in fs.find(sys.argv[1]):
    with fs.open(path, "rb") as f:
        out[path] = hashlib.sha256(f.read()).hexdigest()
print(json.dumps(out))
"""


@pytest.fixture(params=["s3", "gcs", "azure"])
def remote(request, monkeypatch):
    endpoint, make = CASES[request.param]
    emulators.require(request.param, _reachable(endpoint), endpoint)
    for key in os.environ:
        if key.startswith(SCRUB) and not key.startswith("BARCA_TEST_"):
            monkeypatch.delenv(key)
    uri, options = make()
    options = {
        **options,
        "BARCA_REMOTE_URI": uri,
        "BARCA_CACHE_PACK_SMALL": "true",
        "BARCA_PROGRESS_SECS": "0",
    }
    _storage._fs_cache.clear()
    yield options
    _storage._fs_cache.clear()


def barca(cwd: Path, options: dict, *args: str, code: int | None = 0, **extra: str):
    proc = helpers.barca(cwd, *args, env=clean_env(**options, **extra), timeout=SERVE)
    if code is not None:
        assert proc.returncode == code, f"barca {' '.join(args)}: {proc.stderr}"
    return proc


def get(cwd: Path, options: dict, *args: str) -> tuple[dict, str]:
    proc = barca(cwd, options, "get", "pipeline.py", "--json", *args)
    return json.loads(proc.stdout), proc.stderr


def gc(cwd: Path, options: dict, *args: str) -> dict:
    return json.loads(barca(cwd, options, "gc", "--json", *args).stdout)


def rows(cwd: Path) -> list[tuple[str, str, str]]:
    with closing(sqlite3.connect(cwd / ".barca/metadata.db")) as conn:
        return conn.execute(
            "SELECT node_id, artifact_path, output_hash FROM materializations "
            "WHERE status = 'success' ORDER BY id"
        ).fetchall()


def mirrors(cwd: Path) -> dict[str, tuple[str, str]]:
    with closing(sqlite3.connect(cwd / ".barca/metadata.db")) as conn:
        return {
            at: (str(cwd / ".barca/artifacts" / place), sha256)
            for at, place, sha256 in conn.execute(
                "SELECT store_path, place, sha256 FROM mirror_packs"
            )
        }


def stored(options: dict) -> dict[str, str]:
    """Digest of every artifact object in the store, by the name its filesystem gives it."""
    proc = subprocess.run(
        [sys.executable, "-c", DIGESTS, options["BARCA_REMOTE_URI"] + "/default/artifacts"],
        env=clean_env(**options),
        capture_output=True,
        text=True,
        timeout=RUN,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout.strip().splitlines()[-1])


def loose_files(cwd: Path) -> list[Path]:
    return [
        p for p in (cwd / ".barca/artifacts").rglob("*") if p.is_file() and p.parent.name != "packs"
    ]


def assert_published(cwd: Path, options: dict) -> None:
    """Every row records an object the store holds with the row's digest, and none names a
    place in a pack; a packed copy of this machine holds the same bytes."""
    objects = stored(options)
    packed = mirrors(cwd)
    recorded = rows(cwd)
    assert recorded
    for node, at, digest in recorded:
        assert at.startswith(options["BARCA_REMOTE_URI"]), f"{node}: {at}"
        assert not _packs.is_packed(at)
        name = at.split("://", 1)[1]
        assert objects.get(name) == digest, f"{node}: the store does not hold {at}"
        if at in packed and _packs.exists(packed[at][0]):
            assert hashlib.sha256(_packs.read(packed[at][0])).hexdigest() == packed[at][1]


def project(tmp_path: Path, name: str = "proj") -> Path:
    root = tmp_path / name
    root.mkdir()
    write(root)
    return root


def test_packed_copies_with_an_object_store(remote, tmp_path: Path):
    root = project(tmp_path)
    out, err = get(root, remote)
    assert out["steps_executed"] == RESULTS
    assert f"uploaded {RESULTS} artifacts" in err, err
    before = rows(root)
    assert len(stored(remote)) == RESULTS

    report = gc(root, remote)
    assert report["packs"]["packed_results"] == PACKED, report["packs"]
    assert report["packs"]["packs_written"] == 3
    assert rows(root) == before, "the rows keep their store locations"
    assert len(stored(remote)) == RESULTS, "nothing is added to or deleted from the store"
    assert len(loose_files(root)) == 1 and len(mirrors(root)) == PACKED
    assert_published(root, remote)

    # A run reads the packed copies: nothing fetched, nothing uploaded.
    out, err = get(root, remote)
    assert out["steps_executed"] == 0, out["steps"]
    assert "fetched" not in err and "uploads" not in out, err
    value = barca(root, remote, "get", "pipeline.py:small", "--partition", "k=7", "-o", "value")
    assert json.loads(value.stdout) == {"k=7": {"k": 7, "v": 14}}
    assert "fetched" not in value.stderr, value.stderr

    # A changed step reads its packed inputs in a worker, and its results are uploaded.
    write(root, factor=3)
    out, err = get(root, remote)
    assert out["steps_executed"] == KEYS + 1, out["steps"]
    assert "fetched" not in err and f"uploaded {KEYS + 1} artifacts" in err, err
    assert len(stored(remote)) == RESULTS + KEYS + 1
    assert_published(root, remote)

    # Evicted here, a key comes back from the store as one object, a file of its own.
    report = gc(root, remote, "--max-size", "1KB")
    assert report["packs"]["packs_deleted"] >= 3, report["packs"]
    assert mirrors(root) == {}
    assert len(stored(remote)) == RESULTS + KEYS + 1
    value = barca(root, remote, "get", "pipeline.py:small", "--partition", "k=7", "-o", "value")
    assert json.loads(value.stdout) == {"k=7": {"k": 7, "v": 14}}
    assert "[barca] fetched 1 cached artifact" in value.stderr, value.stderr


@pytest.mark.parametrize("point", ["after-pack-written", "after-repoint", "after-first-unlink"])
def test_a_pass_killed_while_packing_with_an_object_store_loses_nothing(
    remote, tmp_path: Path, point: str
):
    root = project(tmp_path)
    get(root, remote)
    proc = barca(root, remote, "gc", "--json", code=None, BARCA_TEST_PACK_CRASH=point)
    assert proc.returncode not in (0, 1, 2), proc.stderr
    assert_published(root, remote)
    out, err = get(root, remote)
    assert out["steps_executed"] == 0, out["steps"]
    assert "fetched" not in err and "uploads" not in out, err
    report = gc(root, remote)
    assert report["failed"] == []
    assert len(mirrors(root)) == PACKED and len(loose_files(root)) == 1
    assert_published(root, remote)
    assert len(stored(remote)) == RESULTS
    out, err = get(root, remote)
    assert out["steps_executed"] == 0 and "fetched" not in err, err


def test_another_machine_restored_from_the_store_reads_what_this_one_packed(remote, tmp_path: Path):
    root = project(tmp_path)
    get(root, remote)
    gc(root, remote)
    # A run that records something, so the newest backup names this machine's packs.
    write(root, factor=2)
    out, _ = get(root, remote)
    assert out["steps_executed"] == KEYS + 1
    other = project(tmp_path, "other")
    write(other, factor=2)
    restored = json.loads(barca(other, remote, "state", "restore", "--json").stdout)
    assert restored["from"] == "store", restored
    assert len(mirrors(other)) == PACKED, "the backup names packs this machine does not have"
    value = barca(other, remote, "get", "pipeline.py:small", "--partition", "k=7", "-o", "value")
    assert json.loads(value.stdout) == {"k=7": {"k": 7, "v": 14}}
    assert "[barca] fetched 1 cached artifact" in value.stderr, value.stderr
    assert not list((other / ".barca/artifacts").glob("*/packs/*.pack"))
    out, err = get(other, remote)
    assert out["steps_executed"] == 0, out["steps"]
    write(other, factor=9)
    out, err = get(other, remote)
    assert out["status"] == "success" and out["steps_executed"] == KEYS + 1, out["steps"]
    assert "fetched" in err, err
    # Its own pass packs what it fetched, under its own entries.
    report = gc(other, remote)
    assert report["failed"] == []
    assert_published(other, remote)
    out, err = get(other, remote)
    assert out["steps_executed"] == 0 and "fetched" not in err, err
