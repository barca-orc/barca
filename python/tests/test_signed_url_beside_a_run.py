"""`barca get -o url` beside the run that computed its target and is still uploading it (#1364).

A step is recorded when it is computed, behind a pending upload its run holds until the store
confirms the object. `get -o url` of that step signs only an object the store holds, so it
waits for that run's upload and uploads nothing itself (#1350). The run sent its uploads in
the order queued, so the command waited for everything the run had queued before the step.
The command now marks the upload it waits for, and the run's transfer helper sends it next.

On MinIO (`-o url` needs a cloud store), with a run whose uploads each take longer
(`BARCA_TEST_SLOW_PUT`, python/tests/hold) or wait until released (`BARCA_TEST_HOLD`). Every
upload any transfer helper starts is one line of `<dir>/put.pids`, so the tests count them.
"""

import json
import os
import re
import signal
import sqlite3
import time
from pathlib import Path

import pytest

from . import emulators
from .helpers import SERVE, clean_env, free_port, wait_until
from .served import Serve, snapshot
from .test_signed_urls import (
    HOLD_SHIM,
    S3_ENDPOINT,
    _cli,
    _fetch,
    _hostport,
    _reachable,
    _s3_bucket,
    _s3_options,
    _start,
)

BACKLOG = 320
# `total` ends after the keys of `archive`, so its upload is queued behind theirs.
PIPELINE = f"""
import time

from barca import asset, partitions


@asset(partitions={{"k": partitions({[str(n) for n in range(BACKLOG)]})}}, batch=80)
def archive(k: list[str]) -> dict:
    return {{key: {{"n": int(key)}} for key in k}}


@asset()
def total() -> dict:
    time.sleep(3)
    print("computing total")
    return {{"total": 3}}
"""


@pytest.fixture
def store(project):
    emulators.require("s3", _reachable(*_hostport(S3_ENDPOINT)), S3_ENDPOINT)
    pytest.importorskip("s3fs")
    return {
        "BARCA_REMOTE_URI": f"s3://{_s3_bucket()}/proj",
        "BARCA_STORAGE_OPTIONS": json.dumps(_s3_options()),
        "BARCA_POOL_SIZE": "2",
        "BARCA_PROGRESS_SECS": "1",
    }


@pytest.fixture
def served(project, store, tmp_path):
    """`store`, and a `barca serve` of a copy of the project on it that `project`'s commands
    run against (`BARCA_SERVER`): the server's ledger decides their cache hits."""
    root = tmp_path / "server-copy"
    root.mkdir()
    (root / "pipeline.py").write_text(PIPELINE)
    port = free_port()
    server = Serve(root, "--no-schedule", env={**clean_env("DD_"), **store}, port=port)
    yield {**store, "BARCA_SERVER": f"http://127.0.0.1:{port}"}
    server.stop()


def _pending(project: Path) -> dict[str, str]:
    """node -> the run that has its pending upload."""
    with snapshot(project) as db:
        if db is None:
            return {}
        try:
            return dict(db.execute("select node_id, run_id from pending_uploads"))
        except sqlite3.OperationalError:
            return {}  # the run has not created its tables yet


def _counted(env: dict, puts: Path, **more: str) -> dict:
    """`env` with every upload a transfer helper starts listed in `puts/put.pids`. Nothing
    is held: the release file is there."""
    puts.mkdir(exist_ok=True)
    (puts / "release").write_text("")
    return {
        **env,
        "PYTHONPATH": HOLD_SHIM + os.pathsep + os.environ.get("PYTHONPATH", ""),
        "BARCA_TEST_HOLD": f"put:{puts}",
        "BARCA_TEST_STALL": "1",
        **more,
    }


def _uploads_started(puts: Path) -> int:
    return len((puts / "put.pids").read_text().split())


def _stored(store: dict) -> dict[str, bytes]:
    """The artifacts in the store: object path -> its bytes, for the unpartitioned ones."""
    import fsspec

    fs = fsspec.filesystem("s3", skip_instance_cache=True, **_s3_options()["s3"])
    root = store["BARCA_REMOTE_URI"].removeprefix("s3://") + "/default/artifacts"
    return {path: fs.cat_file(path) for path in fs.find(root) if "--total/" in path}


def _url_behind_a_backlog(project: Path, env: dict, tmp_path: Path):
    """A `get archive total` whose every upload takes 2 s has computed `total` behind the
    keys of `archive`; `get total -o url` is run beside it. Returns the link command's
    stdout and stderr, the id of the run, how many of the run's uploads were left when the
    link command stopped waiting for it, and how many uploads were started.

    What was left is the last count the link command printed while it waited ("which has 192
    left to upload"), or what was pending when it ended if that is more. The command backs
    the metadata DB up after the wait, which took 2 s on a 4-CPU runner: by its end the run
    had uploaded everything, though the wait was over with 192 left."""
    puts = tmp_path / "puts"
    err = tmp_path / "run.err"
    url_err = tmp_path / "url.err"
    slow = _counted(env, puts, BARCA_TEST_SLOW_PUT="2")
    run = _start(project, slow, err, "get", "archive", "total", "pipeline.py", "--json")
    proc = None
    try:
        holder = wait_until(
            lambda: _pending(project).get("pipeline.py:total"),
            "the run to compute `total` and queue its upload",
            proc=run,
        )
        proc = _start(
            project, _counted(env, puts), url_err, "get", "total", "pipeline.py", "-o", "url"
        )
        out, _ = proc.communicate(timeout=SERVE)
        left = _pending(project)
        run.communicate(timeout=SERVE)
    finally:
        for started in (run, proc):
            if started is not None and started.poll() is None:
                started.kill()
    said = url_err.read_text()
    assert run.returncode == 0, err.read_text()
    assert proc.returncode == 0, said
    assert f"held by run {holder} on this machine" in said, said
    # It ran no step and uploaded nothing: the object is the run's.
    assert "uploading 1 pending result" not in said, said
    assert said.count("computing total") == 0, said
    reported = [int(n) for n in re.findall(r"which has (\d+) left to upload", said)]
    return out, said, holder, max([len(left), *reported[-1:]]), _uploads_started(puts)


def _assert_one_link_to_the_stored_object(out: str, store: dict) -> None:
    (url,) = out.splitlines()
    status, body, _ = _fetch(url)
    assert (status, json.loads(body)) == (200, {"total": 3})
    # The link is to the one object of `total` in the store, and serves its bytes.
    ((path, stored),) = _stored(store).items()
    assert path.split("/", 1)[1] in url, (path, url)
    assert stored == body


def test_get_o_url_of_a_step_the_holding_run_computed_does_not_wait_for_its_backlog(
    project, store, tmp_path
):
    """The run computed `total` itself, behind 320 uploads of its own that each take 2 s.
    `get total -o url` waited until the last of them (10.1 s, with none left); the run now
    uploads `total` next, and the link is printed while most of the backlog is still to
    upload. Each object is uploaded once, by the run."""
    out, said, _, left, started = _url_behind_a_backlog(project, store, tmp_path)
    _assert_one_link_to_the_stored_object(out, store)
    # 64 small uploads go at once, each 2 s: the backlog alone is 10 s of uploads.
    # Without the fix the wait lasts to the run's last wave of 64 (and `total`); with it the
    # wait ends a wave or two in, with 193 or 129 left. (Any left, should no count be printed.)
    assert left >= (100 if "left to upload" in said else 1), (
        f"the link came with {left} of the run's uploads left\n{said}"
    )
    assert started == BACKLOG + 1
    assert _pending(project) == {}


def test_get_o_url_with_a_server_beside_the_run_that_computes_its_target(project, served, tmp_path):
    """The same with a server configured (#1364, item 5): the link is printed without a
    second upload and without computing `total` again, it serves the object in the store,
    and the run is recorded on the server once, by the run itself."""
    out, said, holder, left, started = _url_behind_a_backlog(project, served, tmp_path)
    _assert_one_link_to_the_stored_object(out, served)
    # Without the fix the wait lasts to the run's last wave of 64 (and `total`); with it the
    # wait ends a wave or two in, with 193 or 129 left. (Any left, should no count be printed.)
    assert left >= (100 if "left to upload" in said else 1), (
        f"the link came with {left} of the run's uploads left\n{said}"
    )
    assert started == BACKLOG + 1
    assert _pending(project) == {}
    assert "no longer waiting for" not in said, said
    with snapshot(project) as db:
        posts = dict(db.execute("select client_run_id, state from ledger_posts"))
    assert set(posts.values()) == {"shared"}, posts
    assert holder in posts, posts


def test_get_o_url_takes_over_the_step_of_a_run_killed_while_it_uploads(project, store, tmp_path):
    """The run that computed `total` is killed (SIGKILL) while its uploads wait for the
    store. The `get total -o url` that waited for it takes the pending upload over, uploads
    the result itself and prints the link, exit 0."""
    hold = tmp_path / "hold"
    hold.mkdir()
    held = {
        **store,
        "PYTHONPATH": HOLD_SHIM + os.pathsep + os.environ.get("PYTHONPATH", ""),
        "BARCA_TEST_HOLD": f"put:{hold}",
        "BARCA_TEST_STALL": "1",
    }
    err = tmp_path / "run.err"
    url_err = tmp_path / "url.err"
    run = _start(project, held, err, "get", "archive", "total", "pipeline.py", "--json")
    proc = None
    try:
        holder = wait_until(
            lambda: _pending(project).get("pipeline.py:total"),
            "the run to compute `total` and queue its upload",
            proc=run,
        )
        proc = _start(project, store, url_err, "get", "total", "pipeline.py", "-o", "url")
        wait_until(
            lambda: f"held by run {holder} on this machine" in url_err.read_text(),
            "-o url to wait for the run",
            proc=proc,
        )
        # The run's helper has `total` with the store now (asked for first), or queued.
        time.sleep(1)
        run.send_signal(signal.SIGKILL)
        run.wait(timeout=SERVE)
        out, _ = proc.communicate(timeout=SERVE)
    finally:
        (hold / "release").write_text("")
        for started in (run, proc):
            if started is not None and started.poll() is None:
                started.kill()
    said = url_err.read_text()
    assert proc.returncode == 0, said
    assert "uploading 1 pending result" in said, said
    assert said.count("computing total") == 0, said
    _assert_one_link_to_the_stored_object(out, store)
    # The killed run's other results are the next command's.
    assert "pipeline.py:total" not in _pending(project)
    rest = _cli(project, store, "get", "archive", "pipeline.py", "--json")
    assert rest.returncode == 0, rest.stderr
    assert _pending(project) == {}


def test_a_cancelled_get_o_url_leaves_the_upload_to_the_run_that_holds_it(project, store, tmp_path):
    """`get total -o url` is interrupted while it waits for the run that computed `total`.
    It exits 130 having uploaded nothing; the run uploads every result once and ends as it
    would have without the command."""
    puts = tmp_path / "puts"
    held = _counted(store, puts)
    (puts / "release").unlink()
    err = tmp_path / "run.err"
    url_err = tmp_path / "url.err"
    run = _start(project, held, err, "get", "archive", "total", "pipeline.py", "--json")
    proc = None
    try:
        holder = wait_until(
            lambda: _pending(project).get("pipeline.py:total"),
            "the run to compute `total` and queue its upload",
            proc=run,
        )
        proc = _start(project, store, url_err, "get", "total", "pipeline.py", "-o", "url")
        wait_until(
            lambda: f"held by run {holder} on this machine" in url_err.read_text(),
            "-o url to wait for the run",
            proc=proc,
        )
        proc.send_signal(signal.SIGINT)
        out, _ = proc.communicate(timeout=SERVE)
        assert _pending(project)["pipeline.py:total"] == holder
        (puts / "release").write_text("")
        run.communicate(timeout=SERVE)
    finally:
        (puts / "release").write_text("")
        for started in (run, proc):
            if started is not None and started.poll() is None:
                started.kill()
    assert proc.returncode == 130, url_err.read_text()
    assert out == ""
    assert run.returncode == 0, err.read_text()
    assert _uploads_started(puts) == BACKLOG + 1
    assert len(_stored(store)) == 1
    assert _pending(project) == {}
