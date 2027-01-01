"""A run that writes thousands of small artifacts to an object store (#1192), end to end.

The transfer helper sends up to 64 small uploads at once and, when a backlog of them builds,
starts more processes of itself. These tests run the binary against the stand-in S3 server of
`benchmarks/end_of_run/s3_stub.py` (each request answered after a fixed delay; it can refuse
or hold uploads) and check what "computed and published" (#1006) promises under the new
helper: a result is reported as stored only once the store confirmed it, what was not
confirmed (a refused upload, a cancelled run, a killed run) stays pending on this machine and
is uploaded by the next command without anything being computed again, and no helper process
is left behind.

The stub is not S3; what the S3 client itself does is tested against MinIO
(test_remote_*_backends.py).
"""

import json
import os
import signal
import sqlite3
import subprocess
import sys
import urllib.request
from pathlib import Path

import pytest
from barca.api import _find_binary

from .helpers import SERVE, barca, clean_env, free_port, wait_until

pytest.importorskip("s3fs")

STUB = Path(__file__).resolve().parents[2] / "benchmarks" / "end_of_run" / "s3_stub.py"
KEYS = 1500

PIPELINE = """
import json
from pathlib import Path
from barca import asset, sensor, partitions_from

@sensor()
def keys():
    return True, json.loads(Path("keys.json").read_text())

@asset(partitions={"k": partitions_from(keys)}, batch=500)
def part(k: list[str]) -> dict:
    with open("calls.txt", "a") as f:
        f.write(f"{len(k)}\\n")
    return {key: {"n": n} for n, key in enumerate(k)}
"""


class Stub:
    def __init__(self, latency_ms: float):
        self.port = free_port()
        self.endpoint = f"http://127.0.0.1:{self.port}"
        self.proc = subprocess.Popen(
            [sys.executable, str(STUB), "--port", str(self.port), "--latency-ms", str(latency_ms)],
            stdout=subprocess.PIPE,
            text=True,
        )
        assert self.proc.stdout is not None
        assert "s3 stub" in self.proc.stdout.readline()

    def call(self, path: str, method: str = "POST") -> dict:
        req = urllib.request.Request(self.endpoint + path, method=method)
        with urllib.request.urlopen(req, timeout=30) as r:
            body = r.read()
        return json.loads(body) if body else {}

    def stats(self) -> dict:
        return self.call("/_stats", "GET")

    def close(self) -> None:
        self.proc.terminate()
        self.proc.wait(timeout=30)
        assert self.proc.stdout is not None
        self.proc.stdout.close()


@pytest.fixture
def stub():
    s = Stub(latency_ms=30)
    yield s
    s.close()


class Project:
    def __init__(self, root: Path, stub: Stub):
        self.root = root
        (root / "pipeline.py").write_text(PIPELINE)
        (root / "keys.json").write_text(json.dumps([f"k{i:05d}" for i in range(KEYS)]))
        self.env = clean_env(
            "AWS_",
            BARCA_REMOTE_URI="s3://bench/many",
            BARCA_STORAGE_OPTIONS=json.dumps(
                {
                    "s3": {
                        "key": "stub",
                        "secret": "stub",
                        "client_kwargs": {"endpoint_url": stub.endpoint},
                    }
                }
            ),
            # Three processes whatever the machine: the tests are about what they share.
            BARCA_TRANSFER_PROCESSES="3",
            BARCA_TRANSFER_RETRIES="0",
            BARCA_POOL_SIZE="2",
        )

    def get(self) -> subprocess.CompletedProcess:
        return barca(self.root, "get", "--json", env=self.env, timeout=SERVE)

    def start(self) -> subprocess.Popen:
        return subprocess.Popen(
            [_find_binary(), "get", "--json"],
            cwd=self.root,
            env=self.env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def pending(self) -> int:
        db = self.root / ".barca" / "metadata.db"
        if not db.exists():
            return 0
        conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=30)
        try:
            return conn.execute("SELECT COUNT(*) FROM pending_uploads").fetchone()[0]
        except sqlite3.OperationalError:
            return 0
        finally:
            conn.close()

    def recorded(self) -> int:
        """Successful rows of `part`, each at a store location."""
        conn = sqlite3.connect(
            f"file:{self.root / '.barca' / 'metadata.db'}?mode=ro", uri=True, timeout=30
        )
        try:
            return conn.execute(
                "SELECT COUNT(DISTINCT node_id) FROM materializations WHERE status = 'success' "
                "AND node_id LIKE '%part[%' AND artifact_path LIKE 's3://%'"
            ).fetchone()[0]
        finally:
            conn.close()

    def computed_keys(self) -> int:
        calls = self.root / "calls.txt"
        return sum(int(n) for n in calls.read_text().split()) if calls.exists() else 0

    def helpers(self) -> list[int]:
        """Transfer helper processes (the helper and its lanes) working in this project."""
        found = []
        for entry in Path("/proc").iterdir():
            if not entry.name.isdigit():
                continue
            try:
                cmdline = (entry / "cmdline").read_bytes()
                cwd = os.readlink(entry / "cwd")
            except OSError:
                continue
            if b"barca._transfer" in cmdline and Path(cwd) == self.root.resolve():
                found.append(int(entry.name))
        return found


@pytest.fixture
def project(tmp_path, stub):
    return Project(tmp_path, stub)


def _stored_parts(stub: Stub) -> int:
    """Objects of the partitioned step in the store (the sensor and the backups are others)."""
    listing = urllib.request.urlopen(
        f"{stub.endpoint}/bench?list-type=2&prefix=many/default/artifacts/pipeline.py--part/"
        f"&max-keys={KEYS * 2}",
        timeout=30,
    ).read()
    return listing.count(b"<Key>")


def _result(proc: subprocess.CompletedProcess) -> dict:
    assert proc.returncode == 0, proc.stderr[-3000:]
    return json.loads(proc.stdout)


linux_only = pytest.mark.skipif(
    not sys.platform.startswith("linux"), reason="finds the helper's processes through /proc"
)


def test_a_backlog_of_small_uploads_goes_through_several_processes_and_all_are_confirmed(
    project, stub
):
    # Keep requests pending until another process is serving them too. A fixed
    # response delay alone can drain the queue before the helper sees a backlog.
    stub.call("/_hold?key=/artifacts/pipeline.py--part/")
    run = project.start()
    try:
        try:
            wait_until(
                lambda: stub.stats()["held"] > 64,
                "more uploads than one helper can serve at once",
                timeout=SERVE,
                proc=run,
            )
        finally:
            stub.call("/_release")
        out, err = run.communicate(timeout=SERVE)
    finally:
        if run.poll() is None:
            run.kill()
            run.wait(timeout=30)
    doc = _result(subprocess.CompletedProcess(run.args, run.returncode, out, err))
    assert doc.get("uploads") is None, doc.get("uploads")
    assert _stored_parts(stub) == KEYS
    assert (project.recorded(), project.pending()) == (KEYS, 0)
    # More in flight than one process sends at once (64): the other processes took their share.
    assert stub.stats()["max_in_flight"] > 64, stub.stats()
    # Nothing is computed or uploaded twice.
    puts = stub.stats()["requests"]["PUT"]
    again = _result(project.get())
    assert again["steps_executed"] <= 1 and project.computed_keys() == KEYS
    assert stub.stats()["requests"]["PUT"] - puts <= 2, "only a backup may follow"


def test_uploads_the_store_refuses_stay_pending_and_the_next_get_uploads_them(project, stub):
    """A failed upload: the run succeeds, says which results are on this machine only, and
    records them as pending; nothing else is held back by them."""
    # An object is named by its run hash: this refuses those whose hash starts with 0 to 3,
    # about a quarter of the keys.
    for digit in "0123":
        stub.call(f"/_fail?key=pipeline.py--part/{digit}")
    first = project.get()
    doc = _result(first)
    refused = KEYS - _stored_parts(stub)
    assert KEYS // 8 < refused < KEYS // 2, refused
    assert doc["uploads"]["pending"] == refused, doc["uploads"]
    assert f"{refused} results not uploaded" in first.stderr, first.stderr[-2000:]
    assert (project.recorded(), project.pending()) == (KEYS, refused)
    stub.call("/_release")
    doc = _result(project.get())
    assert doc.get("uploads") is None, doc.get("uploads")
    assert _stored_parts(stub) == KEYS
    assert (project.pending(), project.computed_keys()) == (0, KEYS)


@linux_only
def test_ctrl_c_while_several_processes_upload_keeps_what_was_not_confirmed_pending(project, stub):
    """A cancelled run: exit 130, the finished steps recorded, their unconfirmed uploads
    pending, no helper process left, and a next run that uploads them and computes nothing."""
    stub.call("/_hold?key=/artifacts/pipeline.py--part/")
    run = project.start()
    try:
        # Every process has uploads waiting in the store: the helper and its two lanes.
        wait_until(lambda: stub.stats()["held"] > 64, "uploads held in the store", timeout=SERVE)
        wait_until(lambda: len(project.helpers()) == 3, "the helper's three processes")
        # Every step finished before the Ctrl-C: on a 4-CPU runner it came with 1,269 and
        # 1,444 of the 1,500 done, and the steps it cut short are not this test's.
        wait_until(
            lambda: (project.recorded(), project.pending()) == (KEYS, KEYS),
            "the steps to be recorded behind their pending uploads",
            timeout=SERVE,
        )
        helpers = project.helpers()
        run.send_signal(signal.SIGINT)
        out, err = run.communicate(timeout=SERVE)
    finally:
        run.kill()
    assert run.returncode == 130, err[-3000:]
    assert json.loads(err.strip().splitlines()[-1])["kind"] == "cancelled", err[-2000:]
    wait_until(lambda: not any(_alive(p) for p in helpers), "the helper's processes to exit")
    assert _stored_parts(stub) == 0
    assert (project.recorded(), project.pending()) == (KEYS, KEYS)
    stub.call("/_release")
    doc = _result(project.get())
    assert doc.get("uploads") is None, doc.get("uploads")
    assert _stored_parts(stub) == KEYS
    assert (project.pending(), project.computed_keys()) == (0, KEYS)


@linux_only
def test_a_run_killed_while_several_processes_upload_owes_its_uploads(project, stub):
    """A crash in the middle of the uploads: the recorder had written each computed step
    behind a pending upload, the helper's processes notice that barca is gone and exit, and
    the next run uploads what is owed without computing it again."""
    stub.call("/_hold?key=/artifacts/pipeline.py--part/")
    run = project.start()
    try:
        wait_until(lambda: stub.stats()["held"] > 64, "uploads held in the store", timeout=SERVE)
        wait_until(lambda: len(project.helpers()) == 3, "the helper's three processes")
        wait_until(
            lambda: (project.recorded(), project.pending()) == (KEYS, KEYS),
            "the steps to be recorded behind their pending uploads",
            timeout=SERVE,
        )
        helpers = project.helpers()
        run.kill()
        run.communicate(timeout=SERVE)
    finally:
        run.kill()
    wait_until(lambda: not any(_alive(p) for p in helpers), "the helper's processes to exit")
    assert _stored_parts(stub) == 0
    stub.call("/_release")
    doc = _result(project.get())
    assert doc.get("uploads") is None, doc.get("uploads")
    assert _stored_parts(stub) == KEYS
    assert (project.pending(), project.computed_keys()) == (0, KEYS)


def _alive(pid: int) -> bool:
    try:
        state = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
    except OSError:
        return False
    return state != "Z"
