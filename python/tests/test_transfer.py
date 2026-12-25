"""Tests for barca._transfer — the coordinator's artifact transfer helper.

The helper is driven in-process over a socketpair (the coordinator's end is
`peer`), so the memory:// filesystem is shared with the test. Wire format is
pinned by crates/barca-proc/src/protocol.rs (TransferRequest/TransferReply).
"""

import hashlib
import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import pytest

from barca import _runtime, _storage, _transfer, _transfer_lanes, _transfer_requests

from .helpers import QUICK, RUN, wait_until

# Test-only shim that pauses a helper process at a named point (see its docstring).
HOLD_SHIM = str(Path(__file__).resolve().parent / "hold")


@pytest.fixture(autouse=True)
def _clean_memory_fs():
    yield
    fs = _storage._fs_cache.get("memory")
    if fs is not None:
        fs.store.clear()


def _send(sock: socket.socket, msg: dict) -> None:
    body = json.dumps(msg).encode()
    sock.sendall(struct.pack(">I", len(body)) + body)


def _recv(sock: socket.socket) -> dict:
    def exact(n: int) -> bytes:
        buf = b""
        while len(buf) < n:
            chunk = sock.recv(n - len(buf))
            if not chunk:
                raise EOFError
            buf += chunk
        return buf

    (n,) = struct.unpack(">I", exact(4))
    return json.loads(exact(n))


def _sized(reply: dict) -> dict:
    """A done reply without its hash and fetched flag (TestChecksums covers those)."""
    return {k: v for k, v in reply.items() if k not in ("sha256", "fetched", "mismatch")}


class Helper:
    """A running helper plus the coordinator's end of its socket."""

    def __init__(self, **kwargs):
        ours, theirs = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        ours.settimeout(10)
        self.peer = ours
        self._saved = _runtime._socket
        kwargs.setdefault("backoff", 0.0)
        self.thread = threading.Thread(target=_transfer.serve, args=(theirs,), kwargs=kwargs)
        self.thread.start()

    def request(self, msg: dict) -> None:
        _send(self.peer, msg)

    def reply(self) -> dict:
        return _recv(self.peer)

    def replies(self, n: int) -> dict[int, dict]:
        out = {}
        for _ in range(n):
            r = self.reply()
            out[r["id"]] = r
        return out

    def close(self) -> None:
        try:
            _send(self.peer, {"type": "shutdown"})
        except OSError:
            pass
        self.thread.join(timeout=10)
        self.peer.close()
        _runtime._socket = self._saved


@pytest.fixture
def helper():
    h = Helper()
    yield h
    h.close()


class TestSmallUploads:
    """Uploads of up to 8 MiB go beside the larger transfers (#1158): one request each, mostly
    waiting for the store. Up to 64 are in flight at once, within 128 MiB of them (#1192).
    `concurrency` still bounds the larger ones."""

    @pytest.fixture
    def slow_puts(self, monkeypatch):
        """Each upload takes 0.2 s; yields the most that were in flight at once, by size."""
        lock = threading.Lock()
        seen = {"small": 0, "large": 0}
        flying = {"small": 0, "large": 0}
        real = _storage.put_file

        def put(local, dest):
            lane = "small" if os.path.getsize(local) <= _transfer._SMALL_BYTES else "large"
            with lock:
                flying[lane] += 1
                seen[lane] = max(seen[lane], flying[lane])
            try:
                time.sleep(0.2)
                real(local, dest)
            finally:
                with lock:
                    flying[lane] -= 1

        monkeypatch.setattr(_storage, "put_file", put)
        return seen

    def test_small_uploads_do_not_wait_for_the_transfer_concurrency(self, tmp_path, slow_puts):
        helper = Helper(concurrency=1)
        try:
            for i in range(12):
                local = tmp_path / f"a{i}.json"
                local.write_text("{}")
                remote = str(tmp_path / "store" / f"a{i}.json")
                helper.request({"type": "put", "id": i, "local": str(local), "remote": remote})
            started = time.perf_counter()
            replies = helper.replies(12)
            seconds = time.perf_counter() - started
        finally:
            helper.close()
        assert all(r["type"] == "done" for r in replies.values()), replies
        # One at a time would be 2.4 s.
        assert slow_puts["small"] >= 8, slow_puts
        assert seconds < 1.5, seconds

    def test_large_uploads_keep_the_transfer_concurrency(self, tmp_path, slow_puts, monkeypatch):
        monkeypatch.setattr(_transfer, "_SMALL_BYTES", 4)
        helper = Helper(concurrency=2)
        try:
            for i in range(6):
                local = tmp_path / f"b{i}.json"
                local.write_text('{"larger": true}')
                remote = str(tmp_path / "store" / f"b{i}.json")
                helper.request({"type": "put", "id": i, "local": str(local), "remote": remote})
            replies = helper.replies(6)
        finally:
            helper.close()
        assert all(r["type"] == "done" for r in replies.values()), replies
        assert slow_puts == {"small": 0, "large": 2}, slow_puts

    def test_many_small_uploads_are_in_flight_at_once(self, tmp_path, slow_puts):
        """#1192: 16 at once (10, with the S3 client's connections) made a store that answers
        in 100 ms take 100 uploads a second."""
        helper = Helper(concurrency=1)
        try:
            for i in range(128):
                local = tmp_path / f"a{i}.json"
                local.write_text("{}")
                remote = str(tmp_path / "store" / f"a{i}.json")
                helper.request({"type": "put", "id": i, "local": str(local), "remote": remote})
            replies = helper.replies(128)
        finally:
            helper.close()
        assert all(r["type"] == "done" for r in replies.values()), replies
        assert 48 <= slow_puts["small"] <= _transfer._SMALL_CONCURRENCY, slow_puts

    def test_small_uploads_in_flight_stay_within_the_byte_budget(
        self, tmp_path, slow_puts, monkeypatch
    ):
        """A small upload is read whole for its one request: the bytes in flight are bounded
        whatever the number of files (four files of 100 bytes fit in 400)."""
        monkeypatch.setattr(_transfer, "_SMALL_BUDGET", 400)
        helper = Helper(concurrency=1)
        try:
            for i in range(16):
                local = tmp_path / f"a{i}.bin"
                local.write_bytes(b"x" * 100)
                remote = str(tmp_path / "store" / f"a{i}.bin")
                helper.request({"type": "put", "id": i, "local": str(local), "remote": remote})
            replies = helper.replies(16)
        finally:
            helper.close()
        assert all(r["type"] == "done" for r in replies.values()), replies
        assert slow_puts["small"] == 4, slow_puts

    def test_an_upload_larger_than_the_budget_goes_alone(self):
        budget = _transfer._Budget(10)
        order = []

        def hold(name, size, seconds):
            with budget.hold(size):
                order.append(f"+{name}")
                time.sleep(seconds)
                order.append(f"-{name}")

        big = threading.Thread(target=hold, args=("big", 25, 0.2))
        big.start()
        wait_until(lambda: order == ["+big"], "the large upload to start")
        small = threading.Thread(target=hold, args=("small", 1, 0.0))
        small.start()
        big.join(10)
        small.join(10)
        assert order == ["+big", "-big", "+small", "-small"]


class TestLanes:
    """#1192: one Python process sends about a thousand requests a second however many are in
    flight. When more uploads of up to 256 KiB than `_LANE_BACKLOG` wait in every process, the
    helper starts another process of itself and shares them out."""

    @pytest.fixture
    def slow_here(self, monkeypatch):
        """Uploads made by this process take 0.3 s, so a backlog builds; a lane's do not."""
        real = _storage.put_file

        def put(local, dest):
            time.sleep(0.3)
            real(local, dest)

        monkeypatch.setattr(_storage, "put_file", put)

    @pytest.fixture
    def lanes(self, monkeypatch):
        started = []
        real = _transfer._Lane.__init__

        def init(self, *args, **kwargs):
            real(self, *args, **kwargs)
            started.append(self)

        monkeypatch.setattr(_transfer._Lane, "__init__", init)
        yield started
        for lane in started:
            lane.proc.kill()
            lane.proc.wait(timeout=QUICK)
            lane.proc.stdin.close()

    def _puts(self, helper, tmp_path, count: int, size: int = 2) -> dict[int, Path]:
        stored = {}
        for i in range(count):
            local = tmp_path / f"a{i}.json"
            local.write_bytes(b"7" * size)
            stored[i] = tmp_path / "store" / f"a{i}.json"
            helper.request({"type": "put", "id": i, "local": str(local), "remote": str(stored[i])})
        return stored

    def test_a_backlog_of_tiny_uploads_is_shared_with_other_processes(
        self, tmp_path, slow_here, lanes, monkeypatch
    ):
        monkeypatch.setattr(_transfer_lanes, "_LANE_BACKLOG", 4)
        helper = Helper(concurrency=1, processes=3)
        try:
            stored = self._puts(helper, tmp_path, 60)
            replies = helper.replies(60)
        finally:
            helper.close()
        assert 1 <= len(lanes) <= 2, len(lanes)
        digest = hashlib.sha256(b"77").hexdigest()
        for i, at in stored.items():
            assert replies[i]["type"] == "done", replies[i]
            assert (replies[i]["size_bytes"], replies[i]["sha256"]) == (2, digest)
            assert at.read_bytes() == b"77"
        # Closing the helper ends its lanes: their socket closes and they leave.
        for lane in lanes:
            assert lane.proc.wait(timeout=RUN) == 0

    def test_one_process_and_larger_files_start_no_lane(
        self, tmp_path, slow_here, lanes, monkeypatch
    ):
        monkeypatch.setattr(_transfer_lanes, "_LANE_BACKLOG", 2)
        for processes, size in ((1, 2), (3, _transfer._LANE_BYTES + 1)):
            helper = Helper(concurrency=1, processes=processes)
            try:
                self._puts(helper, tmp_path, 12, size)
                replies = helper.replies(12)
            finally:
                helper.close()
            assert all(r["type"] == "done" for r in replies.values()), replies
            assert lanes == []

    @pytest.mark.parametrize("point", ["put", "uploaded"])
    def test_a_lane_that_dies_fails_only_what_it_had_not_answered(
        self, tmp_path, slow_here, lanes, monkeypatch, point
    ):
        """The coordinator keeps such an upload pending, as when the helper itself exits."""
        hold_dir = tmp_path / "hold"
        hold_dir.mkdir()
        monkeypatch.setenv("PYTHONPATH", HOLD_SHIM + os.pathsep + os.environ.get("PYTHONPATH", ""))
        monkeypatch.setenv("BARCA_TEST_HOLD", f"{point}:{hold_dir}")
        monkeypatch.setenv("BARCA_TEST_STALL", "1")
        monkeypatch.setattr(_transfer_lanes, "_LANE_BACKLOG", 1)
        helper = Helper(concurrency=1, processes=2)
        try:
            stored = self._puts(helper, tmp_path, 2)
            # The lane is at its first upload and stays there.
            started = hold_dir / f"{point}.started"
            wait_until(
                lambda: started.exists() and started.read_text().isdigit(),
                "the lane to reach its upload and publish its pid",
                timeout=30,
            )
            (lane,) = lanes
            assert int(started.read_text()) == lane.proc.pid
            lane.proc.kill()
            replies = helper.replies(2)
            failed = {i for i, r in replies.items() if r["type"] == "error"}
            (lost,) = failed
            assert stored[lost].exists() == (point == "uploaded")
            for i, r in replies.items():
                if i in failed:
                    assert "transfer helper process exited" in r["message"], r
                    assert not r["missing"]
                    # A lost receipt keeps an upload pending even when its bytes landed.
                    if stored[i].exists():
                        assert stored[i].read_bytes() == b"77"
                else:
                    assert stored[i].read_bytes() == b"77"
            # Any replacement lane must be free to serve later requests.
            (hold_dir / "release").touch()
            # What comes next is served here: the lane is gone.
            late = tmp_path / "late.json"
            late.write_text("{}")
            helper.request(
                {
                    "type": "put",
                    "id": 99,
                    "local": str(late),
                    "remote": str(tmp_path / "store" / "l"),
                }
            )
            assert helper.reply()["type"] == "done"
        finally:
            helper.close()


_SHA_V1 = "9ab2253fc38981f5be9c25cf0a34b62cdf334652344bdef16b3d5dbc0b74f2f1"


class TestPutGet:
    def test_put_then_get_round_trips_bytes(self, helper, tmp_path):
        src = tmp_path / "a.json"
        src.write_bytes(b'{"v": 1}')
        helper.request({"type": "put", "id": 1, "local": str(src), "remote": "memory://s/n/h.json"})
        done = {"type": "done", "size_bytes": 8, "sha256": _SHA_V1, "fetched": True}
        done["mismatch"] = False
        assert helper.reply() == {**done, "id": 1}
        assert _storage.exists("memory://s/n/h.json")

        dest = tmp_path / "mirror" / "n" / "h.json"
        helper.request(
            {"type": "get", "id": 2, "remote": "memory://s/n/h.json", "local": str(dest)}
        )
        assert helper.reply() == {**done, "id": 2}
        assert dest.read_bytes() == b'{"v": 1}'

    def test_get_is_atomic_no_temp_left_behind(self, helper, tmp_path):
        src = tmp_path / "a.bin"
        src.write_bytes(b"x" * 4096)
        _storage.put_file(src, "memory://s/a.bin")
        dest = tmp_path / "m" / "a.bin"
        helper.request({"type": "get", "id": 1, "remote": "memory://s/a.bin", "local": str(dest)})
        assert helper.reply()["type"] == "done"
        assert sorted(p.name for p in dest.parent.iterdir()) == ["a.bin"]

    def test_plain_path_store(self, helper, tmp_path):
        src = tmp_path / "a.bin"
        src.write_bytes(b"abc")
        store = tmp_path / "shared" / "default" / "artifacts" / "n" / "h.bin"
        helper.request({"type": "put", "id": 1, "local": str(src), "remote": str(store)})
        assert helper.reply()["type"] == "done"
        assert store.read_bytes() == b"abc"

        back = tmp_path / "back" / "h.bin"
        helper.request({"type": "get", "id": 2, "remote": f"file://{store}", "local": str(back)})
        assert helper.reply()["type"] == "done"
        assert back.read_bytes() == b"abc"


class TestChecksums:
    """A recorded SHA-256 decides whether a local copy is kept, replaced or refused."""

    BODY = b'{"x": 1}'
    SHA = hashlib.sha256(BODY).hexdigest()

    def _store(self, body: bytes = BODY) -> str:
        remote = "memory://store/a/h.json"
        with _storage.get_fs(remote).open(remote, "wb") as f:
            f.write(body)
        return remote

    def _get(self, helper, remote, local, sha256=SHA) -> dict:
        helper.request(
            {"type": "get", "id": 1, "remote": remote, "local": str(local), "sha256": sha256}
        )
        return helper.reply()

    def test_put_reports_the_hash_of_the_uploaded_bytes(self, helper, tmp_path):
        src = tmp_path / "h.json"
        src.write_bytes(self.BODY)
        helper.request({"type": "put", "id": 1, "local": str(src), "remote": "memory://s/h.json"})
        reply = helper.reply()
        assert (reply["sha256"], reply["fetched"]) == (self.SHA, True)

    def test_matching_local_copy_is_kept_and_nothing_is_downloaded(
        self, helper, tmp_path, monkeypatch
    ):
        local = tmp_path / "h.json"
        local.write_bytes(self.BODY)
        monkeypatch.setattr(_storage, "get_file", lambda *a: pytest.fail("downloaded"))
        reply = self._get(helper, self._store(), local)
        assert (reply["type"], reply["sha256"], reply["fetched"]) == ("done", self.SHA, False)
        assert reply["mismatch"] is False

    def test_local_copy_with_other_bytes_is_replaced_from_the_store(self, helper, tmp_path):
        local = tmp_path / "h.json"
        local.write_bytes(b'{"x": 2}')  # same size, different bytes
        reply = self._get(helper, self._store(), local)
        assert (reply["type"], reply["fetched"]) == ("done", True)
        assert local.read_bytes() == self.BODY

    def test_store_copy_with_other_bytes_is_used_and_flagged(self, helper, tmp_path):
        # The path is {asset}/{hh}/{run_hash}: a refresh or another machine overwrites it.
        local = tmp_path / "h.json"
        reply = self._get(helper, self._store(b'{"x": 2}'), local)
        assert (reply["type"], reply["fetched"], reply["mismatch"]) == ("done", True, True)
        assert local.read_bytes() == b'{"x": 2}'
        assert sorted(p.name for p in tmp_path.iterdir()) == ["h.json"]

    def test_local_copy_equal_to_a_mismatched_store_copy_is_left_alone(self, helper, tmp_path):
        local = tmp_path / "h.json"
        local.write_bytes(b'{"x": 2}')
        before = local.stat().st_mtime_ns
        reply = self._get(helper, self._store(b'{"x": 2}'), local)
        assert (reply["type"], reply["fetched"], reply["mismatch"]) == ("done", False, True)
        assert local.stat().st_mtime_ns == before
        assert sorted(p.name for p in tmp_path.iterdir()) == ["h.json"]

    def test_unreadable_local_copy_is_replaced_like_any_other_mismatch(self, helper, tmp_path):
        local = tmp_path / "h.json"
        local.write_bytes(b'{"x": 2}')
        local.chmod(0)
        reply = self._get(helper, self._store(), local)
        assert (reply["type"], reply["fetched"], reply["mismatch"]) == ("done", True, False)
        assert local.read_bytes() == self.BODY

    def test_without_a_recorded_hash_the_download_is_taken_as_it_is(self, helper, tmp_path):
        local = tmp_path / "h.json"
        reply = self._get(helper, self._store(b'{"x": 2}'), local, sha256=None)
        assert (reply["type"], reply["fetched"]) == ("done", True)
        assert reply["sha256"] == hashlib.sha256(b'{"x": 2}').hexdigest()


class TestDirectoryAtTheArtifactPath:
    """An artifact is one file. A directory where it belongs is moved aside, never deleted
    (`_storage.make_way`, `barca docs cache`)."""

    BODY = TestChecksums.BODY
    SHA = TestChecksums.SHA

    def _get(self, helper, local, sha256=SHA) -> dict:
        store = local.parent / "store"
        store.mkdir(exist_ok=True)
        (store / "h.json").write_bytes(self.BODY)
        msg = {"type": "get", "id": 1, "remote": str(store / "h.json"), "local": str(local)}
        if sha256 is not None:
            msg["sha256"] = sha256
        helper.request(msg)
        return helper.reply()

    def _names(self, directory) -> list[str]:
        return sorted(p.name for p in directory.iterdir() if p.name != "store")

    def test_an_empty_directory_is_removed(self, helper, tmp_path, capfd):
        local = tmp_path / "h.json"
        local.mkdir()
        reply = self._get(helper, local)
        assert (reply["type"], reply["fetched"], reply["mismatch"]) == ("done", True, False)
        assert local.is_file() and local.read_bytes() == self.BODY
        assert self._names(tmp_path) == ["h.json"]
        assert "warning" not in capfd.readouterr().err  # nothing was there to lose

    def test_a_directory_with_contents_is_moved_aside_intact(self, helper, tmp_path, capfd):
        local = tmp_path / "h.json"
        (local / "inner").mkdir(parents=True)
        (local / "inner" / "x").write_text("mine")
        (local / "top").write_text("also mine")
        reply = self._get(helper, local)
        assert (reply["type"], reply["fetched"], reply["mismatch"]) == ("done", True, False)
        assert local.is_file() and local.read_bytes() == self.BODY
        aside = tmp_path / "h.json.moved-aside"
        assert self._names(tmp_path) == ["h.json", "h.json.moved-aside"]
        assert (aside / "inner" / "x").read_text() == "mine"
        assert (aside / "top").read_text() == "also mine"
        err = capfd.readouterr().err
        assert f"[barca] warning: {local} is a directory, not an artifact" in err, err
        assert str(aside) in err, err

    def test_an_earlier_moved_aside_directory_is_never_overwritten(self, helper, tmp_path):
        local = tmp_path / "h.json"
        earlier = tmp_path / "h.json.moved-aside"
        earlier.mkdir()
        (earlier / "old").write_text("first")
        local.mkdir()
        (local / "new").write_text("second")
        assert self._get(helper, local)["type"] == "done"
        assert (earlier / "old").read_text() == "first"
        assert (tmp_path / "h.json.moved-aside-2" / "new").read_text() == "second"
        assert local.read_bytes() == self.BODY

    def test_a_directory_is_moved_aside_without_a_recorded_hash_too(self, helper, tmp_path):
        local = tmp_path / "h.json"
        local.mkdir()
        (local / "x").write_text("mine")
        assert self._get(helper, local, sha256=None)["type"] == "done"
        assert local.read_bytes() == self.BODY
        assert (tmp_path / "h.json.moved-aside" / "x").read_text() == "mine"

    def test_a_symlink_to_a_directory_is_replaced_and_its_target_is_untouched(
        self, helper, tmp_path
    ):
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir()
        (elsewhere / "precious").write_text("keep")
        local = tmp_path / "h.json"
        local.symlink_to(elsewhere, target_is_directory=True)
        assert self._get(helper, local)["type"] == "done"
        assert local.is_file() and not local.is_symlink()
        assert local.read_bytes() == self.BODY
        assert self._names(elsewhere) == ["precious"]
        assert (elsewhere / "precious").read_text() == "keep"
        assert self._names(tmp_path) == ["elsewhere", "h.json"]

    def test_a_symlink_to_a_file_is_replaced_and_its_target_is_untouched(self, helper, tmp_path):
        target = tmp_path / "target.json"
        target.write_text("other bytes")
        local = tmp_path / "h.json"
        local.symlink_to(target)
        assert self._get(helper, local)["type"] == "done"
        assert not local.is_symlink() and local.read_bytes() == self.BODY
        assert target.read_text() == "other bytes"

    def test_a_directory_in_the_store_is_an_error_and_is_left_alone(self, helper, tmp_path):
        # The store is shared: barca moves nothing there.
        src = tmp_path / "a.json"
        src.write_bytes(self.BODY)
        dest = tmp_path / "store" / "n" / "h.json"
        (dest / "theirs").mkdir(parents=True)
        helper.request({"type": "put", "id": 1, "local": str(src), "remote": str(dest)})
        reply = helper.reply()
        assert reply["type"] == "error" and "IsADirectoryError" in reply["message"], reply
        assert (dest / "theirs").is_dir()
        assert sorted(p.name for p in dest.parent.iterdir()) == ["h.json"]


class TestMakeWay:
    def test_a_file_or_nothing_at_the_path_is_left_alone(self, tmp_path):
        assert _storage.make_way(tmp_path / "absent.json") is None
        (tmp_path / "f.json").write_text("x")
        assert _storage.make_way(tmp_path / "f.json") is None
        assert (tmp_path / "f.json").read_text() == "x"

    def test_it_returns_where_the_directory_went(self, tmp_path):
        d = tmp_path / "h.parquet"
        (d / "part-0").mkdir(parents=True)
        assert _storage.make_way(d) == tmp_path / "h.parquet.moved-aside"
        assert not d.exists()
        assert (tmp_path / "h.parquet.moved-aside" / "part-0").is_dir()

    def test_a_file_is_never_moved_even_if_it_looked_like_a_directory(self, tmp_path, monkeypatch):
        # Another process installed the artifact after this one looked: the check said
        # "directory", the thing there now is the artifact.
        dest = tmp_path / "h.json"
        dest.write_text("the artifact")
        monkeypatch.setattr(type(dest), "is_dir", lambda self: True)
        assert _storage.make_way(dest) is None
        assert dest.read_text() == "the artifact"
        assert sorted(p.name for p in tmp_path.iterdir()) == ["h.json"]

    def test_an_artifact_installed_between_the_look_and_the_rename_is_left_alone(
        self, tmp_path, monkeypatch, capfd
    ):
        dest = tmp_path / "h.json"
        (dest / "inner").mkdir(parents=True)
        real = os.path.lexists

        def another_process_gets_there_first(path):
            # Runs just before the rename: the directory is moved away and the artifact
            # installed, as a concurrent `make_way` and install would do.
            if dest.is_dir():
                dest.rename(tmp_path / "moved-by-the-other")
                dest.write_text("the artifact")
            return real(path)

        monkeypatch.setattr(os.path, "lexists", another_process_gets_there_first)
        assert _storage.make_way(dest) is None
        assert dest.read_text() == "the artifact"
        assert sorted(p.name for p in tmp_path.iterdir()) == ["h.json", "moved-by-the-other"]
        assert "is a directory" not in capfd.readouterr().err

    @pytest.mark.skipif(os.geteuid() == 0, reason="root may rename in any directory")
    def test_a_directory_that_cannot_be_moved_is_an_error_that_says_what_to_do(self, tmp_path):
        parent = tmp_path / "node"
        dest = parent / "h.json"
        (dest / "inner").mkdir(parents=True)
        parent.chmod(0o555)
        try:
            with pytest.raises(_storage.ArtifactPathError) as raised:
                _storage.make_way(dest)
        finally:
            parent.chmod(0o755)
        message = str(raised.value)
        assert str(dest) in message and "PermissionError" in message
        assert f"write permission on {parent}" in message and "Nothing was deleted" in message
        assert (dest / "inner").is_dir()

    def test_processes_racing_to_install_one_artifact_never_move_a_file(self, tmp_path):
        """Six processes, each making way and installing the artifact 50 times while a
        seventh keeps putting a directory back. Whatever the interleaving: nothing that was
        moved aside is a file, and no directory's contents are lost."""
        dest = tmp_path / "node" / "h.json"
        dest.parent.mkdir()
        code = (
            "import os, sys\n"
            "from pathlib import Path\n"
            "from barca import _storage\n"
            "dest = Path(sys.argv[1])\n"
            "for i in range(50):\n"
            "    _storage.make_way(dest)\n"
            "    with _storage.staged_beside(dest) as tmp:\n"
            "        tmp.write_text('artifact')\n"
            "        try:\n"
            "            os.replace(tmp, dest)\n"
            "        except (IsADirectoryError, PermissionError):\n"
            "            pass  # a directory came back in between: the next round moves it\n"
        )
        spoil = (
            "import sys\n"
            "from pathlib import Path\n"
            "dest = Path(sys.argv[1])\n"
            "for i in range(40):\n"
            "    try:\n"
            "        dest.unlink()\n"
            "        (dest / f'made-{i}').mkdir(parents=True)\n"
            "    except OSError:\n"
            "        pass\n"
        )
        procs = [
            subprocess.Popen([sys.executable, "-c", code, str(dest)], stderr=subprocess.PIPE)
            for _ in range(6)
        ]
        procs.append(subprocess.Popen([sys.executable, "-c", spoil, str(dest)]))
        errors = [p.communicate(timeout=RUN)[1] for p in procs]
        assert [p.returncode for p in procs] == [0] * 7, errors
        aside = [p for p in dest.parent.iterdir() if ".moved-aside" in p.name]
        assert all(p.is_dir() for p in aside), [p.name for p in aside if not p.is_dir()]
        # Every warning names a directory that was really moved.
        warned = b"".join(e for e in errors if e).count(b"is a directory, not an artifact")
        assert warned == len(aside)


class ProcessHelper:
    """`python -m barca._transfer` as its own process, as the coordinator runs it.

    `hold` pauses it at a point of python/tests/hold/sitecustomize.py until `release()`.
    """

    def __init__(self, tmp_path, hold: str | None = None, lifeline: bool = False):
        # A Unix socket path is limited to about 100 bytes; pytest's tmp_path is longer.
        self._sockdir = tempfile.mkdtemp(prefix="bx", dir="/tmp")
        self.hold_dir = tmp_path / f"hold-{os.path.basename(self._sockdir)}"
        self.hold_dir.mkdir()
        path = os.path.join(self._sockdir, "s")
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        server.bind(path)
        server.listen(1)
        server.settimeout(30)
        env = {**os.environ, "BARCA_SOCKET": path}
        if hold:
            env["PYTHONPATH"] = HOLD_SHIM + os.pathsep + env.get("PYTHONPATH", "")
            env["BARCA_TEST_HOLD"] = f"{hold}:{self.hold_dir}"
        self.hold = hold
        if lifeline:
            # As the coordinator starts it: stdin is a pipe only the coordinator holds.
            env["BARCA_LIFELINE"] = "stdin"
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "barca._transfer"],
            env=env,
            stdin=subprocess.PIPE if lifeline else None,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            self.peer, _ = server.accept()
        finally:
            server.close()
        self.peer.settimeout(30)
        assert _recv(self.peer) == {
            "type": "hello",
            "role": "transfer",
            "protocol_version": _runtime.PROTOCOL_VERSION,
        }
        _send(
            self.peer,
            {"type": "hello", "role": "coordinator", "protocol_version": _runtime.PROTOCOL_VERSION},
        )

    def request(self, msg: dict) -> None:
        _send(self.peer, msg)

    def reply(self) -> dict:
        return _recv(self.peer)

    def wait_until_held(self) -> None:
        marker = self.hold_dir / f"{self.hold}.started"
        wait_until(
            marker.exists,
            f"the helper to reach {self.hold}",
            timeout=30,
            interval=0.02,
            proc=self.proc,
        )

    def release(self) -> None:
        (self.hold_dir / "release").write_text("")

    def finish(self) -> tuple[int, str]:
        """Wait for the helper to exit; (exit code, stderr)."""
        # Python 3.12.0 communicate() flushes a referenced stdin even after
        # the lifeline was explicitly closed. EOF already reached the helper.
        if self.proc.stdin is not None and self.proc.stdin.closed:
            self.proc.stdin = None
        try:
            _, err = self.proc.communicate(timeout=QUICK)
        finally:
            self.proc.kill()
            self.proc.wait(timeout=QUICK)
            for stream in (self.proc.stdin, self.proc.stderr):
                if stream is not None:
                    stream.close()
            self.peer.close()
            shutil.rmtree(self._sockdir, ignore_errors=True)
        return self.proc.returncode, err


@pytest.fixture
def process_helper(tmp_path):
    helpers = []

    def start(hold: str | None = None, lifeline: bool = False) -> ProcessHelper:
        helpers.append(ProcessHelper(tmp_path, hold, lifeline))
        return helpers[-1]

    yield start
    for h in helpers:
        if h.proc.poll() is None:
            h.proc.kill()
            h.finish()


def _store_file(tmp_path, body: bytes):
    store = tmp_path / "store"
    store.mkdir(exist_ok=True)
    (store / "h.json").write_bytes(body)
    return store / "h.json"


class TestSignals:
    """Ctrl-C is the coordinator's to act on; it stops the helper with SIGTERM
    (crates/barca-proc/src/helper_proc.rs)."""

    def test_sigint_is_ignored_and_the_helper_keeps_serving(self, process_helper, tmp_path):
        h = process_helper()
        remote = _store_file(tmp_path, b'{"x": 1}')
        # A reply proves the helper is in its serving loop before the signal is sent.
        h.request({"type": "probe", "id": 1, "root": str(remote.parent)})
        assert h.reply()["type"] == "done"

        h.proc.send_signal(signal.SIGINT)
        local = tmp_path / "local" / "h.json"
        h.request({"type": "get", "id": 2, "remote": str(remote), "local": str(local)})
        assert h.reply()["type"] == "done"  # still serving after the interrupt
        assert local.read_bytes() == b'{"x": 1}'

        h.request({"type": "shutdown"})
        code, err = h.finish()
        assert code == 0, err
        assert "Traceback" not in err and "KeyboardInterrupt" not in err, err

    def test_sigterm_mid_download_removes_the_temp_file_and_exits(self, process_helper, tmp_path):
        h = process_helper(hold="get")
        remote = _store_file(tmp_path, b'{"x": 1}')
        local = tmp_path / "local" / "h.json"
        h.request({"type": "get", "id": 1, "remote": str(remote), "local": str(local)})
        h.wait_until_held()
        # The download is under way: its temp file is there, the artifact is not.
        assert [p.name.endswith(".tmp") for p in local.parent.iterdir()] == [True]

        h.proc.send_signal(signal.SIGTERM)
        code, err = h.finish()
        assert code == 128 + signal.SIGTERM, err
        assert list(local.parent.iterdir()) == []
        assert "Traceback" not in err, err

    def test_sigterm_mid_upload_to_a_directory_store_leaves_no_partial_object(
        self, process_helper, tmp_path
    ):
        h = process_helper(hold="copied")
        src = tmp_path / "a.json"
        src.write_bytes(b'{"x": 1}')
        dest = tmp_path / "store" / "n" / "h.json"
        h.request({"type": "put", "id": 1, "local": str(src), "remote": str(dest)})
        h.wait_until_held()
        # Held between writing the temp file and renaming it: the object is not there yet.
        assert [p.name.endswith(".tmp") for p in dest.parent.iterdir()] == [True]

        h.proc.send_signal(signal.SIGTERM)
        code, err = h.finish()
        assert code == 128 + signal.SIGTERM, err
        assert list(dest.parent.iterdir()) == []


class TestStaging:
    """Temp files beside their destination (`_storage.staged_beside`), and a process that
    leaves in the middle (`_storage.discard_staged`)."""

    @pytest.fixture(autouse=True)
    def _fresh(self, monkeypatch):
        monkeypatch.setattr(_storage, "_leaving", False)
        monkeypatch.setattr(_storage, "_staged", set())

    def test_a_staged_file_is_removed_when_its_block_ends_without_installing_it(self, tmp_path):
        with pytest.raises(RuntimeError), _storage.staged_beside(tmp_path / "h.json") as tmp:
            tmp.write_text("half")
            raise RuntimeError("the transfer failed")
        assert list(tmp_path.iterdir()) == []

    @pytest.mark.parametrize("handler", ["transfer", "state", "default", "ignored"])
    def test_sigterm_during_finalizer_removes_partial_stage_only(self, tmp_path, handler):
        destination = tmp_path / "artifact.json"
        sentinel = tmp_path / ".unrelated.tmp"
        destination.write_bytes(b"previous artifact")
        sentinel.write_bytes(b"another owner")
        child = subprocess.run(
            [
                sys.executable,
                "-c",
                """import os, signal, sys
from pathlib import Path
from barca import _storage, _transfer, _state
signal.signal(signal.SIGTERM, {'transfer': _transfer._stop, 'state': _state._stop,
                             'default': signal.SIG_DFL, 'ignored': signal.SIG_IGN}[sys.argv[2]])
real_unlink = Path.unlink
stage = None
def interrupt_unlink(path, *args, **kwargs):
    if path == stage:
        assert path.read_bytes() == b'partial artifact'
        os.kill(os.getpid(), signal.SIGTERM)
    return real_unlink(path, *args, **kwargs)
Path.unlink = interrupt_unlink
with _storage.staged_beside(Path(sys.argv[1])) as temporary:
    stage = temporary
    temporary.write_bytes(b'partial artifact')
""",
                str(destination),
                handler,
            ],
            capture_output=True,
            timeout=QUICK,
        )
        expected = {"transfer": 143, "state": 143, "default": -15, "ignored": 0}
        assert child.returncode == expected[handler], child.stderr.decode()
        assert destination.read_bytes() == b"previous artifact"
        assert sentinel.read_bytes() == b"another owner"
        assert sorted(p.name for p in tmp_path.iterdir()) == [sentinel.name, destination.name]

    def test_failed_finalizer_keeps_stage_registered_for_shutdown(self, tmp_path, monkeypatch):
        real_unlink = Path.unlink

        def denied(path, *args, **kwargs):
            raise PermissionError("temporary removal refused")

        monkeypatch.setattr(Path, "unlink", denied)
        with pytest.raises(PermissionError), _storage.staged_beside(tmp_path / "a.json") as tmp:
            tmp.write_bytes(b"partial")
        assert str(tmp) in _storage._staged
        assert tmp.exists()
        monkeypatch.setattr(Path, "unlink", real_unlink)
        _storage.discard_staged()
        assert not tmp.exists()

    @pytest.mark.parametrize("handler", ["transfer", "state", "default", "ignored"])
    def test_sigterm_after_creation_keeps_owned_cleanup(self, tmp_path, handler):
        destination = tmp_path / "artifact.json"
        sentinel = tmp_path / ".unrelated.tmp"
        destination.write_bytes(b"previous artifact")
        sentinel.write_bytes(b"another owner")
        child = subprocess.run(
            [
                sys.executable,
                "-c",
                """import os, signal, sys
from pathlib import Path
from barca import _storage, _transfer, _state
handlers = {'transfer': _transfer._stop, 'state': _state._stop,
            'default': signal.SIG_DFL, 'ignored': signal.SIG_IGN}
original_handler = handlers[sys.argv[2]]
signal.signal(signal.SIGTERM, original_handler)
real_mkstemp = _storage.tempfile.mkstemp
def interrupt_creation(**kwargs):
    fd, temporary = real_mkstemp(**kwargs)
    os.write(fd, b'partial artifact')
    os.kill(os.getpid(), signal.SIGTERM)
    return fd, temporary
_storage.tempfile.mkstemp = interrupt_creation
with _storage.staged_beside(Path(sys.argv[1])) as temporary:
    assert sys.argv[2] == 'ignored'
    assert temporary.read_bytes() == b'partial artifact'
assert signal.getsignal(signal.SIGTERM) == original_handler
""",
                str(destination),
                handler,
            ],
            capture_output=True,
            timeout=QUICK,
        )
        expected = {"transfer": 143, "state": 143, "default": -15, "ignored": 0}
        assert child.returncode == expected[handler], child.stderr.decode()
        assert destination.read_bytes() == b"previous artifact"
        assert sentinel.read_bytes() == b"another owner"
        assert sorted(p.name for p in tmp_path.iterdir()) == [sentinel.name, destination.name]

    @pytest.mark.parametrize("fails", [False, True])
    def test_creation_restores_handler_and_replays_after_registration(
        self, tmp_path, monkeypatch, fails
    ):
        real_mkstemp = _storage.tempfile.mkstemp
        previous_handler = signal.getsignal(signal.SIGTERM)
        calls, opened = [], []

        def handler(signum, frame):
            calls.append((signum, set(_storage._staged)))
            if opened:
                with pytest.raises(OSError):
                    os.fstat(opened[0])

        def creation(**kwargs):
            if fails:
                os.kill(os.getpid(), signal.SIGTERM)
                raise OSError("creation refused")
            fd, temporary = real_mkstemp(**kwargs)
            opened.append(fd)
            os.kill(os.getpid(), signal.SIGTERM)
            return fd, temporary

        signal.signal(signal.SIGTERM, handler)
        monkeypatch.setattr(_storage.tempfile, "mkstemp", creation)
        try:
            if fails:
                with pytest.raises(OSError, match="creation refused"):
                    with _storage.staged_beside(tmp_path / "artifact.json"):
                        pytest.fail("creation should fail")
                assert calls == [(signal.SIGTERM, set())]
            else:
                with _storage.staged_beside(tmp_path / "artifact.json") as temporary:
                    assert calls == [(signal.SIGTERM, {str(temporary)})]
            assert signal.getsignal(signal.SIGTERM) is handler
            assert list(tmp_path.iterdir()) == []
        finally:
            signal.signal(signal.SIGTERM, previous_handler)

    @pytest.mark.parametrize("handler", ["transfer", "state", "default"])
    def test_sigterm_at_handler_restoration_is_replayed(self, tmp_path, handler):
        destination = tmp_path / "artifact.json"
        destination.write_bytes(b"previous artifact")
        child = subprocess.run(
            [
                sys.executable,
                "-c",
                """import os, signal, sys
from pathlib import Path
from barca import _storage, _transfer, _state
original = {'transfer': _transfer._stop, 'state': _state._stop,
            'default': signal.SIG_DFL}[sys.argv[2]]
signal.signal(signal.SIGTERM, original)
real_signal = signal.signal
interrupted = False
def at_restoration(signum, handler):
    global interrupted
    if signum == signal.SIGTERM and handler == original and not interrupted:
        interrupted = True
        os.kill(os.getpid(), signal.SIGTERM)
    return real_signal(signum, handler)
signal.signal = at_restoration
with _storage.staged_beside(Path(sys.argv[1])):
    pass
""",
                str(destination),
                handler,
            ],
            capture_output=True,
            timeout=QUICK,
        )
        assert child.returncode == (-15 if handler == "default" else 143), child.stderr.decode()
        assert destination.read_bytes() == b"previous artifact"
        assert list(tmp_path.iterdir()) == [destination]

    def test_leaving_removes_what_is_staged_and_stages_nothing_more(self, tmp_path):
        with _storage.staged_beside(tmp_path / "h.json") as tmp:
            assert tmp.exists()
            _storage.discard_staged()
            assert not tmp.exists()
        # A transfer that starts after the process began to leave gets no temp file: nothing
        # can be created that nobody is left to remove.
        with pytest.raises(InterruptedError), _storage.staged_beside(tmp_path / "late.json"):
            pass
        assert list(tmp_path.iterdir()) == []

    def test_a_file_cannot_be_created_between_the_look_and_the_exit(self, tmp_path, monkeypatch):
        """The window the soak hit: one thread leaves while another is creating its temp file.
        The file is created while the staging lock is held, so leaving waits for it."""
        import tempfile as real_tempfile

        entered, proceed, left = threading.Event(), threading.Event(), threading.Event()
        real = real_tempfile.mkstemp

        def slow_mkstemp(**kwargs):
            entered.set()
            assert proceed.wait(30)
            return real(**kwargs)

        monkeypatch.setattr(_storage.tempfile, "mkstemp", slow_mkstemp)
        outcome = []

        def stage():
            try:
                with _storage.staged_beside(tmp_path / "h.json") as tmp:
                    assert left.wait(30)  # the other thread has discarded by now
                    outcome.append(tmp.exists())
            except InterruptedError:
                outcome.append("refused")

        def leave():
            _storage.discard_staged()
            left.set()

        stager = threading.Thread(target=stage)
        stager.start()
        assert entered.wait(30)  # inside mkstemp, lock held
        leaver = threading.Thread(target=leave)
        leaver.start()
        assert not left.wait(0.2), "leaving did not wait for the file being created"
        proceed.set()
        stager.join(30)
        leaver.join(30)
        assert outcome == [False]  # created, registered, then removed by the leaver
        assert list(tmp_path.iterdir()) == []


class TestCoordinatorGone:
    """The helper is deaf to Ctrl-C, so it has to notice by itself that the coordinator is
    gone, and then leave without a word and without a half-written file (#249)."""

    def _run(self, tmp_path, **env) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, "-m", "barca._transfer"],
            env={**os.environ, "BARCA_SOCKET": str(tmp_path / "no-such.sock"), **env},
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=RUN,
        )

    def test_no_socket_and_no_coordinator_is_a_silent_exit(self, tmp_path):
        # What a helper finds when the command that started it has already ended: the socket
        # is gone and so is the other end of its lifeline (here: stdin at end-of-file).
        proc = self._run(tmp_path, BARCA_LIFELINE="stdin")
        assert (proc.returncode, proc.stdout, proc.stderr) == (0, "", "")

    def test_no_socket_with_the_coordinator_alive_is_one_line_not_a_traceback(self, tmp_path):
        proc = self._run(tmp_path)
        assert proc.returncode == 1
        (line,) = proc.stderr.strip().splitlines()
        assert line.startswith("[barca] transfer helper: cannot reach the coordinator at ")
        assert "Error: " in line and "Traceback" not in proc.stderr

    def test_the_helper_leaves_when_its_lifeline_closes_mid_download(
        self, process_helper, tmp_path
    ):
        h = process_helper(hold="get", lifeline=True)
        remote = _store_file(tmp_path, b'{"x": 1}')
        local = tmp_path / "local" / "h.json"
        h.request({"type": "get", "id": 1, "remote": str(remote), "local": str(local)})
        h.wait_until_held()
        assert [p.name.endswith(".tmp") for p in local.parent.iterdir()] == [True]

        h.proc.stdin.close()  # the coordinator was killed
        code, err = h.finish()
        assert (code, err) == (0, "")
        assert h.proc.poll() == 0
        with pytest.raises(ChildProcessError):
            os.waitpid(h.proc.pid, os.WNOHANG)  # already reaped, not a zombie
        assert list(local.parent.iterdir()) == []

    def test_failed_communication_still_reaps_helper_and_closes_owned_resources(
        self, process_helper, monkeypatch
    ):
        h = process_helper(lifeline=True)

        def timed_out(**_kwargs):
            raise subprocess.TimeoutExpired(h.proc.args, 0)

        monkeypatch.setattr(h.proc, "communicate", timed_out)
        with pytest.raises(subprocess.TimeoutExpired):
            h.finish()
        assert h.proc.returncode is not None
        with pytest.raises(ChildProcessError):
            os.waitpid(h.proc.pid, os.WNOHANG)
        assert h.proc.stdin.closed and h.proc.stderr.closed
        assert h.peer.fileno() == -1 and not Path(h._sockdir).exists()

    def test_the_helper_leaves_when_the_socket_closes_mid_download(self, process_helper, tmp_path):
        h = process_helper(hold="get")
        remote = _store_file(tmp_path, b'{"x": 1}')
        local = tmp_path / "local" / "h.json"
        h.request({"type": "get", "id": 1, "remote": str(remote), "local": str(local)})
        h.wait_until_held()

        h.peer.close()
        code, err = h.finish()
        assert (code, err) == (0, "")
        assert list(local.parent.iterdir()) == []

    def test_the_state_helper_leaves_when_its_lifeline_closes(self, tmp_path):
        hold_dir = tmp_path / "hold"
        hold_dir.mkdir()
        db = tmp_path / "2026-10-14T18-02-11Z.db"
        db.write_bytes(b"not looked at")
        sidecar = tmp_path / "2026-10-14T18-02-11Z.json"
        sidecar.write_text("{}")
        env = {
            **os.environ,
            "BARCA_LIFELINE": "stdin",
            "PYTHONPATH": HOLD_SHIM + os.pathsep + os.environ.get("PYTHONPATH", ""),
            "BARCA_TEST_HOLD": f"backup:{hold_dir}",
        }
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "barca._state",
                "backup",
                str(db),
                str(sidecar),
                str(tmp_path / "s" / "backups"),
                "5",
            ],
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            wait_until(
                (hold_dir / "backup.started").exists,
                "the backup to reach its hold",
                timeout=30,
                interval=0.02,
                proc=proc,
            )
            proc.stdin.close()
            out, err = proc.stdout.read(), proc.stderr.read()
            assert proc.wait(timeout=QUICK) == 0
        finally:
            proc.kill()
        assert (out, err) == ("", "")
        assert not (tmp_path / "s" / "backups").exists()


class TestCrossProcess:
    def test_two_processes_fetching_the_same_local_path_both_succeed(
        self, process_helper, tmp_path
    ):
        """Each downloads to its own temp file and renames it into place, so neither sees a
        partial file and neither removes the other's.

        Both helpers are held with their download staged, so the two fetches are certainly
        in flight at once; whichever rename lands second replaces a whole file with a whole
        file.
        """
        body = b"x" * 200_000
        sha = hashlib.sha256(body).hexdigest()
        remote = _store_file(tmp_path, body)
        local = tmp_path / "local" / "h.json"
        helpers = [process_helper(hold="get"), process_helper(hold="get")]
        for h in helpers:
            h.request(
                {"type": "get", "id": 1, "remote": str(remote), "local": str(local), "sha256": sha}
            )
        for h in helpers:
            h.wait_until_held()
        assert len([p for p in local.parent.iterdir() if p.name.endswith(".tmp")]) == 2
        assert not local.exists()

        for h in helpers:
            h.release()
        replies = [h.reply() for h in helpers]
        assert [(r["type"], r["sha256"], r["mismatch"]) for r in replies] == [
            ("done", sha, False)
        ] * 2
        for h in helpers:
            h.request({"type": "shutdown"})
            code, err = h.finish()
            assert code == 0, err
        assert local.read_bytes() == body
        assert sorted(p.name for p in local.parent.iterdir()) == ["h.json"]


class TestConcurrency:
    def test_many_in_flight_all_answered_by_id(self, tmp_path):
        h = Helper(concurrency=4)
        try:
            for i in range(8):
                src = tmp_path / f"{i}.bin"
                src.write_bytes(bytes([i]) * (i + 1))
                h.request(
                    {
                        "type": "put",
                        "id": 100 + i,
                        "local": str(src),
                        "remote": f"memory://c/{i}.bin",
                    }
                )
            got = h.replies(8)
            assert set(got) == {100 + i for i in range(8)}
            for i in range(8):
                assert _sized(got[100 + i]) == {"type": "done", "id": 100 + i, "size_bytes": i + 1}
        finally:
            h.close()

    def test_transfers_run_in_parallel(self, tmp_path, monkeypatch):
        """With concurrency N, N slow transfers overlap instead of queueing."""
        real_put = _storage.put_file

        def slow_put(local, dest):
            time.sleep(0.3)  # a fixed wait: a slow transfer, so four of them overlap
            real_put(local, dest)

        monkeypatch.setattr(_storage, "put_file", slow_put)
        h = Helper(concurrency=4)
        try:
            t0 = time.monotonic()
            for i in range(4):
                src = tmp_path / f"{i}.bin"
                src.write_bytes(b"x")
                h.request({"type": "put", "id": i, "local": str(src), "remote": f"memory://p/{i}"})
            h.replies(4)
            assert time.monotonic() - t0 < 0.9
        finally:
            h.close()


class TestEarlierUploads:
    """Uploads an earlier run left pending (`"earlier": true`, #1323) wait in a queue of their
    own: a backlog of large ones is never in front of a fetch or an upload of the run."""

    def test_a_backlog_of_earlier_uploads_holds_up_no_transfer_of_the_run(
        self, tmp_path, monkeypatch
    ):
        # Every file is a large one here, so nothing goes with the small uploads.
        monkeypatch.setattr(_transfer, "_SMALL_BYTES", 0)
        release = threading.Event()
        lock = threading.Lock()
        flying = {"now": 0, "most": 0}
        real_put = _storage.put_file

        def put(local, dest):
            if "/earlier/" not in dest:
                return real_put(local, dest)
            with lock:
                flying["now"] += 1
                flying["most"] = max(flying["most"], flying["now"])
            try:
                assert release.wait(timeout=30), "the test never let the earlier uploads go"
                real_put(local, dest)
            finally:
                with lock:
                    flying["now"] -= 1

        monkeypatch.setattr(_storage, "put_file", put)
        src = tmp_path / "a.bin"
        src.write_bytes(b"abc")
        # `transfer_concurrency = 2`: two of the run's large transfers at once, and one of
        # the earlier runs'.
        assert _transfer._earlier_concurrency(2) == 1
        assert _transfer._earlier_concurrency(1) == 1
        assert _transfer._earlier_concurrency(4) == 2
        h = Helper(concurrency=2)
        try:
            for i in range(5):
                h.request(
                    {
                        "type": "put",
                        "id": i,
                        "local": str(src),
                        "remote": f"memory://s/earlier/{i}.bin",
                        "earlier": True,
                    }
                )
            # The run's own upload, and its fetch of that object, are answered while every
            # earlier upload is still waiting for the store.
            h.request({"type": "put", "id": 10, "local": str(src), "remote": "memory://s/own.bin"})
            assert _sized(h.reply()) == {"type": "done", "id": 10, "size_bytes": 3}
            dest = tmp_path / "fetched.bin"
            h.request({"type": "get", "id": 11, "remote": "memory://s/own.bin", "local": str(dest)})
            assert _sized(h.reply()) == {"type": "done", "id": 11, "size_bytes": 3}
            assert dest.read_bytes() == b"abc"
            release.set()
            assert set(h.replies(5)) == set(range(5))
            assert flying["most"] == 1
        finally:
            release.set()
            h.close()

    @pytest.mark.parametrize("small", [False, True])
    @pytest.mark.parametrize("earlier", [True, False])
    def test_an_upload_asked_for_first_goes_ahead_of_the_ones_queued_before_it(
        self, tmp_path, monkeypatch, small, earlier
    ):
        """#1364: a command waits for the last upload of a backlog, one an earlier run left
        (`earlier`) or a step the run computed itself. `first` names its store location and
        the helper sends it while the ones in front of it still wait for the store. It is
        uploaded once, however often it is asked for."""
        if not small:
            monkeypatch.setattr(_transfer, "_SMALL_BYTES", 0)
        release = threading.Event()
        lock = threading.Lock()
        puts: list[str] = []
        real_put = _storage.put_file

        def put(local, dest):
            with lock:
                puts.append(dest)
            if "/wanted/" not in dest:
                assert release.wait(timeout=30), "the test never let the backlog go"
            real_put(local, dest)

        monkeypatch.setattr(_storage, "put_file", put)
        src = tmp_path / "a.bin"
        src.write_bytes(b"abc")
        # More than go at once, so the last ones are queued behind the first.
        backlog = _transfer._SMALL_CONCURRENCY + 6 if small else 5
        wanted = backlog
        root = f"memory://first-{small}-{earlier}"
        more = {"earlier": True} if earlier else {}
        h = Helper(concurrency=2)
        try:
            for i in range(backlog):
                h.request(
                    {
                        "type": "put",
                        "id": i,
                        "local": str(src),
                        "remote": f"{root}/backlog/{i}.bin",
                        **more,
                    }
                )
            h.request(
                {
                    "type": "put",
                    "id": wanted,
                    "local": str(src),
                    "remote": f"{root}/wanted/{wanted}.bin",
                    **more,
                }
            )
            wait_until(lambda: puts, "the first upload of the backlog to start", timeout=30)
            # Upload 0 has started and the last location has no upload: both are left as
            # they are. The run names the awaited ones at every look: the second time the
            # wanted one is with the thread that has it, or answered.
            asked = {
                "type": "first",
                "remotes": [
                    f"{root}/wanted/{wanted}.bin",
                    f"{root}/backlog/0.bin",
                    f"{root}/none.bin",
                ],
            }
            h.request(asked)
            h.request(asked)
            assert _sized(h.reply()) == {"type": "done", "id": wanted, "size_bytes": 3}
            h.request(asked)
            assert not release.is_set()
            release.set()
            assert set(h.replies(backlog)) == set(range(backlog))
            # Each object was uploaded once: the thread whose turn came later left it.
            assert len(puts) == backlog + 1, puts
            assert len(set(puts)) == backlog + 1, puts
        finally:
            release.set()
            h.close()


class TestErrors:
    def test_missing_object_get_errors_and_helper_keeps_serving(self, helper, tmp_path):
        helper.request(
            {"type": "get", "id": 1, "remote": "memory://nope/x", "local": str(tmp_path / "x")}
        )
        r = helper.reply()
        assert r["type"] == "error" and r["id"] == 1
        assert "FileNotFoundError" in r["message"]
        # Said to be missing, so the coordinator recomputes the step instead of failing (#252).
        assert r["missing"] is True
        assert not (tmp_path / "x").exists()

        src = tmp_path / "ok.bin"
        src.write_bytes(b"ok")
        helper.request({"type": "put", "id": 2, "local": str(src), "remote": "memory://ok/x"})
        assert _sized(helper.reply()) == {"type": "done", "id": 2, "size_bytes": 2}

    def test_a_probe_succeeds_only_when_the_store_is_there(self, helper, tmp_path):
        """What lets the coordinator tell a missing object from a store that is gone (#252)."""
        store = tmp_path / "store"
        (store / "default" / "artifacts").mkdir(parents=True)
        helper.request({"type": "probe", "id": 1, "root": str(store / "default" / "artifacts")})
        assert helper.reply() == {
            "type": "done",
            "id": 1,
            "size_bytes": 0,
            "fetched": False,
            "mismatch": False,
        }

        gone = tmp_path / "unmounted" / "default" / "artifacts"
        helper.request({"type": "probe", "id": 2, "root": str(gone)})
        r = helper.reply()
        assert r["type"] == "error" and r["id"] == 2
        assert "FileNotFoundError" in r["message"]
        assert not gone.exists() and not gone.parent.exists(), "a probe must create nothing"

    def test_a_probe_of_an_object_store_lists_its_bucket(self, helper, tmp_path):
        import fsspec

        fs = fsspec.filesystem("memory")
        fs.pipe("/probe-bucket/proj/artifacts/n/h.json", b"1")
        # The bucket is there, even though this root prefix holds nothing.
        helper.request({"type": "probe", "id": 1, "root": "memory://probe-bucket/other/artifacts"})
        assert helper.reply()["type"] == "done"
        helper.request({"type": "probe", "id": 2, "root": "memory://no-such-bucket/proj/artifacts"})
        r = helper.reply()
        assert r["type"] == "error" and "FileNotFoundError" in r["message"]
        assert not fs.exists("/no-such-bucket"), "a probe must create nothing"

    def test_missing_local_put_errors(self, helper, tmp_path):
        helper.request(
            {"type": "put", "id": 9, "local": str(tmp_path / "gone"), "remote": "memory://x/y"}
        )
        r = helper.reply()
        assert r["type"] == "error" and r["id"] == 9

    def test_transient_failure_is_retried(self, tmp_path, monkeypatch):
        real_put = _storage.put_file
        attempts = []

        def flaky_put(local, dest):
            attempts.append(dest)
            if len(attempts) < 3:
                raise ConnectionError("reset by peer")
            real_put(local, dest)

        monkeypatch.setattr(_storage, "put_file", flaky_put)
        h = Helper(retries=3)
        try:
            src = tmp_path / "a"
            src.write_bytes(b"1")
            h.request({"type": "put", "id": 1, "local": str(src), "remote": "memory://r/a"})
            assert h.reply()["type"] == "done"
            assert len(attempts) == 3
        finally:
            h.close()

    def test_retries_exhausted_reports_last_error(self, tmp_path, monkeypatch):
        def always_fail(local, dest):
            raise ConnectionError("unreachable")

        monkeypatch.setattr(_storage, "put_file", always_fail)
        h = Helper(retries=2)
        try:
            src = tmp_path / "a"
            src.write_bytes(b"1")
            h.request({"type": "put", "id": 5, "local": str(src), "remote": "memory://r/a"})
            r = h.reply()
            assert r == {
                "type": "error",
                "id": 5,
                "message": "ConnectionError: unreachable",
                "attempts": 3,
                "missing": False,
            }
        finally:
            h.close()

    def test_permanent_failure_is_not_retried(self, tmp_path, monkeypatch):
        calls = []

        def denied(local, dest):
            calls.append(1)
            raise PermissionError("denied")

        monkeypatch.setattr(_storage, "put_file", denied)
        h = Helper(retries=5)
        try:
            src = tmp_path / "a"
            src.write_bytes(b"1")
            h.request({"type": "put", "id": 1, "local": str(src), "remote": "memory://r/a"})
            r = h.reply()
            assert r["type"] == "error" and r["attempts"] == 1
            # Denied is not "missing": the object may well be there.
            assert r["missing"] is False
            assert calls == [1]
        finally:
            h.close()

    def test_unknown_request_type_is_ignored(self, helper, tmp_path):
        helper.request({"type": "bogus", "id": 1})
        src = tmp_path / "a"
        src.write_bytes(b"1")
        helper.request({"type": "put", "id": 2, "local": str(src), "remote": "memory://u/a"})
        assert helper.reply()["id"] == 2


class TestLifecycle:
    def test_shutdown_finishes_in_flight_work(self, tmp_path, monkeypatch):
        real_put = _storage.put_file

        def slow_put(local, dest):
            time.sleep(0.2)  # a fixed wait: a transfer still in flight when shutdown arrives
            real_put(local, dest)

        monkeypatch.setattr(_storage, "put_file", slow_put)
        h = Helper()
        src = tmp_path / "a"
        src.write_bytes(b"1")
        h.request({"type": "put", "id": 1, "local": str(src), "remote": "memory://l/a"})
        h.request({"type": "shutdown"})
        assert _sized(h.reply()) == {"type": "done", "id": 1, "size_bytes": 1}
        h.thread.join(timeout=5)
        assert not h.thread.is_alive()
        assert _storage.exists("memory://l/a")
        h.peer.close()
        _runtime._socket = h._saved

    def test_coordinator_disconnect_exits(self, tmp_path):
        h = Helper()
        h.peer.shutdown(socket.SHUT_RDWR)
        h.thread.join(timeout=5)
        assert not h.thread.is_alive()
        h.peer.close()
        _runtime._socket = h._saved


class _HttpError(Exception):
    """Shapes the cloud SDKs use to carry an HTTP status on their errors."""

    def __init__(self, msg, *, status_code=None, code=None, response_status=None):
        super().__init__(msg)
        if status_code is not None:
            self.status_code = status_code  # azure.core HttpResponseError
        if code is not None:
            self.code = code  # gcsfs HttpError, google.api_core errors
        if response_status is not None:
            self.response = type("R", (), {"status_code": response_status})()


class TestHttpStatusClassification:
    """SDK errors that aren't builtin OSErrors are classified by HTTP status:
    4xx is permanent (except 408/429), everything else is retried."""

    def _attempts(self, tmp_path, monkeypatch, exc) -> int:
        calls = []

        def failing(local, dest):
            calls.append(1)
            raise exc

        monkeypatch.setattr(_storage, "put_file", failing)
        h = Helper(retries=3)
        try:
            src = tmp_path / "a"
            src.write_bytes(b"1")
            h.request({"type": "put", "id": 1, "local": str(src), "remote": "memory://c/a"})
            r = h.reply()
            assert r["type"] == "error"
            assert r["attempts"] == len(calls)
            return len(calls)
        finally:
            h.close()

    @pytest.mark.parametrize(
        "exc",
        [
            _HttpError("AuthenticationFailed", status_code=403),  # Azure auth
            _HttpError("Unauthorized", status_code=401),
            _HttpError("not found", code=404),  # GCS
            _HttpError("precondition", response_status=412),
            _HttpError("bad request", code="400"),  # string codes too
        ],
        ids=["azure-403", "401", "gcs-404", "response-412", "string-400"],
    )
    def test_client_errors_are_permanent(self, tmp_path, monkeypatch, exc):
        assert self._attempts(tmp_path, monkeypatch, exc) == 1

    @pytest.mark.parametrize(
        ("exc", "missing"),
        [
            (FileNotFoundError("no such key"), True),  # what s3fs, adlfs and gcsfs raise
            (_HttpError("not found", code=404), True),
            (_HttpError("AuthenticationFailed", status_code=403), False),
            (PermissionError("denied"), False),
            (ConnectionError("unreachable"), False),
            (_HttpError("busy", status_code=503), False),
        ],
        ids=["file-not-found", "http-404", "http-403", "permission", "connection", "http-503"],
    )
    def test_only_an_object_that_does_not_exist_is_missing(self, exc, missing):
        assert _transfer._is_missing(exc) is missing

    @pytest.mark.parametrize(
        "exc",
        [
            _HttpError("busy", status_code=503),
            _HttpError("throttled", status_code=429),
            _HttpError("request timeout", code=408),
            _HttpError("no status at all"),
        ],
        ids=["503", "429", "408", "no-status"],
    )
    def test_server_throttle_and_unknown_errors_are_retried(self, tmp_path, monkeypatch, exc):
        assert self._attempts(tmp_path, monkeypatch, exc) == 4


class TestTimeout:
    """A stalled attempt is failed by the helper's watchdog instead of hanging the run."""

    def _stall(self, monkeypatch, seconds, record=None):
        release = threading.Event()

        def stalled_put(local, dest):
            if record is not None:
                record.append(dest)
            release.wait(seconds)

        monkeypatch.setattr(_storage, "put_file", stalled_put)
        return release

    def test_stalled_attempt_times_out_with_error_reply(self, tmp_path, monkeypatch):
        release = self._stall(monkeypatch, 5)
        h = Helper(timeout=0.3)
        try:
            src = tmp_path / "a"
            src.write_bytes(b"1")
            t0 = time.monotonic()
            h.request({"type": "put", "id": 1, "local": str(src), "remote": "memory://t/a"})
            r = h.reply()
            assert time.monotonic() - t0 < 2
            assert r["type"] == "error" and r["id"] == 1 and r["attempts"] == 1
            assert r["message"].startswith("TimeoutError:")
            assert "0.3s" in r["message"]
        finally:
            release.set()
            h.close()

    def test_late_completion_after_timeout_sends_no_second_reply(self, tmp_path, monkeypatch):
        real_put = _storage.put_file
        gate = threading.Event()

        def slow_then_ok(local, dest):
            gate.wait(5)
            real_put(local, dest)

        monkeypatch.setattr(_storage, "put_file", slow_then_ok)
        h = Helper(timeout=0.2)
        try:
            a = tmp_path / "a"
            a.write_bytes(b"1")
            h.request({"type": "put", "id": 1, "local": str(a), "remote": "memory://t/a"})
            assert h.reply()["type"] == "error"
            gate.set()  # the abandoned attempt now finishes
            monkeypatch.setattr(_storage, "put_file", real_put)
            b = tmp_path / "b"
            b.write_bytes(b"22")
            h.request({"type": "put", "id": 2, "local": str(b), "remote": "memory://t/b"})
            # The next reply is for request 2, not a stale "done" for 1.
            assert _sized(h.reply()) == {"type": "done", "id": 2, "size_bytes": 2}
        finally:
            gate.set()
            h.close()

    def test_timed_out_attempt_is_not_retried(self, tmp_path, monkeypatch):
        calls = []
        release = self._stall(monkeypatch, 5, record=calls)
        h = Helper(timeout=0.2, retries=3)
        try:
            src = tmp_path / "a"
            src.write_bytes(b"1")
            h.request({"type": "put", "id": 1, "local": str(src), "remote": "memory://t/a"})
            assert h.reply()["type"] == "error"
            release.set()
            time.sleep(0.3)  # a fixed wait: no retry must happen in this window
            assert len(calls) == 1
        finally:
            release.set()
            h.close()

    def test_timeout_clock_starts_when_the_transfer_starts_not_when_queued(
        self, tmp_path, monkeypatch
    ):
        """With one worker, the second request waits behind the first; its
        queue time must not count against it."""
        real_put = _storage.put_file

        def slowish(local, dest):
            time.sleep(0.25)  # a fixed wait: a transfer slower than half the timeout
            real_put(local, dest)

        monkeypatch.setattr(_storage, "put_file", slowish)
        h = Helper(concurrency=1, timeout=0.4)
        try:
            for i in range(3):
                src = tmp_path / f"{i}"
                src.write_bytes(b"1")
                h.request({"type": "put", "id": i, "local": str(src), "remote": f"memory://q/{i}"})
            got = h.replies(3)
            assert all(r["type"] == "done" for r in got.values()), got
        finally:
            h.close()

    def test_shutdown_does_not_wait_for_abandoned_attempts(self, tmp_path, monkeypatch):
        release = self._stall(monkeypatch, 3)
        h = Helper(timeout=0.2)
        src = tmp_path / "a"
        src.write_bytes(b"1")
        h.request({"type": "put", "id": 1, "local": str(src), "remote": "memory://t/a"})
        assert h.reply()["type"] == "error"
        t0 = time.monotonic()
        h.request({"type": "shutdown"})
        h.thread.join(timeout=5)
        assert not h.thread.is_alive()
        assert time.monotonic() - t0 < 1.5, "shutdown waited for the stuck attempt"
        release.set()
        h.peer.close()
        _runtime._socket = h._saved


class TestEntryPoint:
    def test_main_requires_socket(self, monkeypatch, capsys):
        monkeypatch.delenv("BARCA_SOCKET", raising=False)
        assert _transfer.main() == 1
        assert "BARCA_SOCKET" in capsys.readouterr().err


class TestRepliesDoNotBlockRequests:
    """A reply waiting for the coordinator to read must not stop requests being read (#1001).

    The reply is sent outside the lock that `accept` (the request reader) takes, and
    `wait_idle` still waits until the reply is written.
    """

    def test_accept_and_resolve_proceed_while_a_reply_send_is_blocked(self, monkeypatch):
        entered, release = threading.Event(), threading.Event()
        sent = []

        def blocking_send(reply):
            entered.set()
            release.wait(5)
            sent.append(reply["id"])

        monkeypatch.setattr(_transfer_requests, "_send", blocking_send)
        requests = _transfer._Requests(timeout=None)
        requests.accept(1)
        sender = threading.Thread(target=requests.resolve, args=({"type": "done", "id": 1},))
        sender.start()
        assert entered.wait(5)
        idle = threading.Thread(target=requests.wait_idle)
        idle.start()
        # The reader takes the same lock: it must not wait for the blocked send.
        reader = threading.Thread(target=requests.accept, args=(2,))
        reader.start()
        reader.join(1)
        assert not reader.is_alive(), "accept() waited for a reply to be sent"
        # Idle only once the blocked reply (and the new request) are done.
        idle.join(0.2)
        assert idle.is_alive()
        release.set()
        sender.join(5)
        requests.resolve({"type": "done", "id": 2})
        idle.join(5)
        assert not idle.is_alive()
        assert sent == [1, 2]
