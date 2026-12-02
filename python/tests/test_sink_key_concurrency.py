"""The dataset-sink keys of one batched call are published to an object store several at once
(#1158).

A key of a dataset sink on an object store is a few requests that mostly wait: its upload, the
listing of its directory, the deletion of its old objects. One key after another, 11,500 small
keys took 35 minutes at 0.0 s of compute. These tests run a batched call in-process against
fsspec's memory filesystem with a delay on every store request, and check that:

- the keys' requests overlap, and the call takes a fraction of the one-at-a-time time;
- the prefix's marker is read once for the call, not once per key;
- each key is still swapped on its own: a key's old objects are deleted, another key's are not;
- a key whose upload fails is that key's failure (`SinkError`), and the others succeed;
- a key over `SMALL_KEY_BYTES` is published on its own, as before;
- keys are reported in key order, and their sink times add up to the time the call spent.
"""

import textwrap
import threading
import time

import pytest

from barca import _sinks, _storage

from .daemon_steps import run_steps

fsspec = pytest.importorskip("fsspec")
from fsspec.implementations.memory import MemoryFileSystem  # noqa: E402

DELAY = 0.05
PREFIX = "memory://exports/scored"


class SlowStore(MemoryFileSystem):
    """fsspec's memory filesystem with `DELAY` on each request, counting the ones in flight."""

    cachable = False

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.lock = threading.Lock()
        self.in_flight = 0
        self.most_in_flight = 0
        self.calls = []
        self.fail_put_of = None

    def _request(self, name, what):
        with self.lock:
            self.calls.append((name, what))
            self.in_flight += 1
            self.most_in_flight = max(self.most_in_flight, self.in_flight)
        try:
            time.sleep(DELAY)
        finally:
            with self.lock:
                self.in_flight -= 1

    def put(self, lpath, rpath, **kwargs):
        self._request("put", rpath)
        if self.fail_put_of and any(self.fail_put_of in r for r in rpath):
            raise PermissionError("this key may not be written")
        return super().put(lpath, rpath, **kwargs)

    def find(self, path, **kwargs):
        self._request("find", path)
        return super().find(path, **kwargs)

    def rm(self, path, **kwargs):
        self._request("rm", path)
        return super().rm(path, **kwargs)

    def open(self, path, mode="rb", **kwargs):
        if mode == "rb":
            self._request("read", path)
        return super().open(path, mode, **kwargs)


@pytest.fixture
def store(monkeypatch):
    fs = SlowStore()
    fs.store.clear()
    monkeypatch.setitem(_storage._fs_cache, "memory", fs)
    yield fs
    fs.store.clear()


def _steps(tmp_path, keys, body="return {r: {'retailer': r, 'score': 1} for r in retailer}"):
    source = tmp_path / "mod.py"
    source.write_text(textwrap.dedent(f"def scored(retailer):\n    {body}\n"))
    sink = {"path": PREFIX + "/", "serializer": None, "dims": ["retailer"]}
    return [
        {
            "node_id": f"mod.py:scored[retailer={key}]",
            "kind": "asset",
            "function_name": "scored",
            "source_file": str(source),
            "inputs": {},
            "direct_kwargs": {"retailer": key},
            "sinks": [sink],
        }
        for key in keys
    ]


def _run(tmp_path, monkeypatch, keys, **kwargs):
    monkeypatch.chdir(tmp_path)
    steps = _steps(tmp_path, keys, **kwargs)
    started = time.perf_counter()
    reports = run_steps(steps, art_dir=tmp_path / "artifacts", call={"id": "c1"})
    return reports, time.perf_counter() - started


def _files(fs):
    return sorted(p for p in fs.find(PREFIX.replace("memory://", "/")) if "part-" in p)


def test_the_keys_of_a_call_are_published_at_once(tmp_path, monkeypatch, store):
    keys = [f"r{i:02d}" for i in range(40)]
    reports, seconds = _run(tmp_path, monkeypatch, keys)

    assert [r["type"] for r in reports] == ["result"] * 40
    # Reported in key order, each with its own sink outcome.
    assert [r["node_id"] for r in reports] == [f"mod.py:scored[retailer={k}]" for k in keys]
    for key, report in zip(keys, reports, strict=True):
        (outcome,) = report["artifact"]["sinks"]
        assert outcome["status"] == "ok" and outcome["files"] == 1
        assert outcome["path"] == f"{PREFIX}/retailer={key}/"
    store.calls.clear()
    assert _files(store) == [f"/exports/scored/retailer={k}/part-0.jsonl" for k in keys]

    # Each key is an upload and a listing: 80 requests of DELAY, 4 s one after another.
    assert store.most_in_flight >= 8, store.most_in_flight
    assert seconds < 40 * 2 * DELAY / 2, seconds


def test_the_marker_is_read_once_for_the_call(tmp_path, monkeypatch, store):
    _run(tmp_path, monkeypatch, [f"r{i}" for i in range(10)])
    reads = [what for name, what in store.calls if name == "read" and _sinks.MARKER in what]
    assert len(reads) == 1, reads
    assert store.exists(f"{PREFIX}/{_sinks.MARKER}")


def test_sink_times_add_up_to_the_time_the_call_spent(tmp_path, monkeypatch, store):
    reports, seconds = _run(tmp_path, monkeypatch, [f"r{i:02d}" for i in range(40)])
    artifacts = [r["artifact"] for r in reports]
    for artifact in artifacts:
        (outcome,) = artifact["sinks"]
        # A sink's own time: its staging, its upload and its listing.
        assert outcome["seconds"] >= 2 * DELAY
        assert artifact["write_seconds"] >= artifact["sink_seconds"] >= 0
    # The keys' sink and write times are the worker's time, which the keys shared: they add
    # up to no more than the call took, not to 40 keys' requests (4 s).
    assert sum(a["sink_seconds"] for a in artifacts) <= seconds
    assert sum(a["write_seconds"] for a in artifacts) <= seconds
    assert sum(a["sinks"][0]["seconds"] for a in artifacts) >= 40 * 2 * DELAY


def test_each_key_is_still_swapped_on_its_own(tmp_path, monkeypatch, store):
    _run(tmp_path, monkeypatch, ["r1", "r2", "r3"])
    # An old object of r1 that the new write does not have, and a key this call does not write.
    store.pipe(f"{PREFIX}/retailer=r1/part-7.jsonl", b"{}\n")
    store.pipe(f"{PREFIX}/retailer=r9/part-0.jsonl", b"{}\n")

    reports, _ = _run(tmp_path, monkeypatch, ["r1", "r2", "r3"])

    assert [r["type"] for r in reports] == ["result"] * 3
    assert _files(store) == [
        "/exports/scored/retailer=r1/part-0.jsonl",
        "/exports/scored/retailer=r2/part-0.jsonl",
        "/exports/scored/retailer=r3/part-0.jsonl",
        "/exports/scored/retailer=r9/part-0.jsonl",
    ]


def test_a_key_whose_upload_fails_is_that_keys_failure(tmp_path, monkeypatch, store):
    store.fail_put_of = "retailer=r3/"
    reports, _ = _run(tmp_path, monkeypatch, [f"r{i}" for i in range(6)])

    by_key = {r["node_id"].split("=")[1].rstrip("]"): r for r in reports}
    assert [r["node_id"] for r in reports] == [f"mod.py:scored[retailer=r{i}]" for i in range(6)]
    failed = by_key.pop("r3")
    assert failed["type"] == "error"
    assert failed["error_type"] == "SinkError"
    assert failed["phase"] == "sink"
    assert "this key may not be written" in failed["message"]
    assert failed["worker_continues"] is True
    assert all(r["type"] == "result" for r in by_key.values())
    assert _files(store) == [
        f"/exports/scored/retailer=r{i}/part-0.jsonl" for i in range(6) if i != 3
    ]


def test_a_large_key_is_published_on_its_own(tmp_path, monkeypatch, store):
    monkeypatch.setattr(_sinks, "SMALL_KEY_BYTES", 0)
    reports, _ = _run(tmp_path, monkeypatch, [f"r{i}" for i in range(6)])

    assert [r["type"] for r in reports] == ["result"] * 6
    assert store.most_in_flight == 1
    assert len(_files(store)) == 6


def test_a_local_dataset_is_written_as_before(tmp_path, monkeypatch, store):
    monkeypatch.setattr(
        "tests.test_sink_key_concurrency.PREFIX", str(tmp_path / "exports" / "scored")
    )
    reports, _ = _run(tmp_path, monkeypatch, ["r1", "r2"])

    assert [r["type"] for r in reports] == ["result"] * 2
    assert store.calls == []
    assert sorted(p.name for p in (tmp_path / "exports" / "scored").iterdir()) == [
        _sinks.MARKER,
        "retailer=r1",
        "retailer=r2",
    ]
