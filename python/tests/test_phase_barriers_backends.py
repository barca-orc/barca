"""Overlapping phases with a remote artifact store (#1192).

The same pipeline as test_phase_barriers.py's `OVERLAP` (every edge that makes a later phase,
beside an unrelated slow step) and its wide stage of batched steps, run with a store: a plain
directory everywhere, and s3fs, gcsfs and adlfs against the local emulators the state-backend
suite uses (MinIO, fake-gcs-server, Azurite). Steps of several phases upload at once, a step is
prepared (its inputs fetched from the store) while others run, and another machine reads every
result back.

On a machine without the emulators each backend skips. On CI, when the `backends` check starts
them and sets `BARCA_TEST_*`, an unreachable emulator fails the test (`emulators.require`).
"""

import json
import shutil
from pathlib import Path

import pytest

from . import emulators
from .helpers import SERVE, barca, clean_env
from .test_phase_barriers import CHAIN_BESIDE_SLOW, overlap, spans, statuses, wide
from .test_remote_env_config import CASES, _reachable


@pytest.fixture(params=["dir", "s3", "gcs", "azure"])
def store(request, tmp_path):
    """The environment of a run with a fresh store."""
    if request.param == "dir":
        root = tmp_path / "store"
        root.mkdir()
        return {"BARCA_REMOTE_URI": str(root)}
    endpoint, make = CASES[request.param]
    emulators.require(request.param, _reachable(endpoint), endpoint)
    uri, options = make()
    return {**options, "BARCA_REMOTE_URI": uri}


def get(root: Path, env: dict, *args: str, code: int = 0) -> dict:
    proc = barca(
        root,
        "get",
        *args,
        "--json",
        env=clean_env(BARCA_POOL_SIZE="4", **env),
        timeout=SERVE,
    )
    assert proc.returncode == code, proc.stderr
    doc = json.loads(proc.stdout)
    # Every result reached the store: nothing is left to upload.
    assert not doc.get("uploads"), doc.get("uploads")
    return doc


def test_later_phases_upload_and_fetch_beside_a_running_step(store, tmp_path):
    root = overlap(tmp_path / "a", slow=6.0)
    doc = get(root, store, "done", "p.py", "-o", "value")
    assert doc["final_output"] == ["aaa", "bbb"]
    s = spans(root)
    # The chain, six phases of it, ran and was uploaded while `slow` (the first phase) ran.
    for name in CHAIN_BESIDE_SLOW:
        assert s[name][1] < s["slow"][1], f"{name} waited for slow: {s}"

    # This machine's copies are gone. `slow` and `count` run again: `count` reads `gathered`
    # from the store, which is fetched while `slow` runs.
    shutil.rmtree(root / ".barca" / "artifacts")
    overlap(root, slow=6.01, count=0.06)
    doc = get(root, store, "done", "p.py", "-o", "value")
    assert doc["final_output"] == ["aaa", "bbb"]
    got = statuses(doc)
    assert got["slow"] == got["count"] == "ran", got
    assert got["gathered"] == got["batched"] == got["per_name"] == "cached", got
    s = spans(root)
    assert s["count"][1] < s["slow"][1], f"count waited for slow: {s}"
    assert not {"gathered", "names", "batched[n0,n1,n2]"} & set(s), s


def test_batched_calls_started_key_for_key_upload_every_key(store, tmp_path):
    root = wide(tmp_path / "a", slow=4.0)
    doc = get(root, store, "total", "p.py", "-o", "value")
    assert doc["final_output"] == 28
    s = spans(root)
    for k in ("k1", "k2", "k3"):
        assert s[f"single[{k}]"][1] < s["base[k0]"][1], f"single[{k}] waited for base[k0]: {s}"
    assert s["labelled[k2,k3]"][1] < s["base[k0]"][1], s

    # With none of this machine's copies, every key is read back from the store.
    shutil.rmtree(root / ".barca" / "artifacts")
    (root / "spans.txt").unlink()
    again = get(root, store, "total", "p.py", "-o", "value")
    assert again["final_output"] == 28
    assert set(statuses(again).values()) == {"cached"}
    assert not (root / "spans.txt").exists()
