"""After `--refresh`, the server's ledger holds the digest of the object in the store (#1381).

`barca get X --refresh X` against a server sends this machine's waiting posts first, then tells
the server of the refresh (`POST /ledger/refresh`), computes, and posts its run. Up to 0.63.9
the server invalidated only what it had recorded before the time the refresh command started,
so the results of a waiting post, recorded after that, stayed valid: the refresh run's rows for
the same run hashes were left out as held with other bytes, and the ledger answered with
digests the store no longer had. Another machine got hits and a warning for each.

A post of a few keys reached the server within the second the command started in, and its rows
then counted as earlier (row times are whole seconds): the fault showed with a post that took
longer, such as one of 4,500 keys. Here a proxy holds the waiting post for more than a second,
so the order that showed it does not depend on how many keys there are.
"""

import hashlib
import os
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path

import pytest

from barca.api import _find_binary

from .helpers import RUN, wait_until
from .test_server_ledger import Team, _pool_env, computed, get, toml
from .test_server_ledger_parts import Proxy, post_of, run_steps, run_until_the_server_is_gone

pytestmark = pytest.mark.timeout(300)

KEYS = 3

PIPELINE = f"""
import os
import time
from pathlib import Path

from barca import asset, collect, partitions


@asset(cutoff=False, partitions={{"k": partitions([str(i) for i in range({KEYS})])}})
def noisy(k: str) -> str:
    return os.urandom(8).hex()


@asset(cutoff=False)
def slow() -> int:
    return 7


@asset(inputs={{"slow": slow, "values": collect(noisy)}})
def held(slow: int, values: list) -> int:
    # Stop the server only after the last cache lookup.
    Path("slow.started").write_text("")
    deadline = time.time() + 120
    while not Path("release").exists() and time.time() < deadline:
        time.sleep(0.05)
    return slow + len(values)
"""


@pytest.fixture()
def proxied(tmp_path):
    """A team whose machine `a` reaches the server through a `Proxy`."""
    team = Team(tmp_path)
    for root in (team.server_root, team.a, team.b):
        (root / "pipeline.py").write_text(PIPELINE)
    proxy = Proxy(team.url)
    (team.a / "barca.toml").write_text(toml(team.store, proxy.url))
    try:
        yield team, proxy
    finally:
        proxy.stop()
        team.stop()


def ledger_digests(team: Team, steps: list[dict]) -> dict[str, str | None]:
    """node id -> the digest the server's ledger answers with for it."""
    status, body = team.server.request(
        "POST",
        "/ledger/lookup",
        {"hashes": [{"node_id": s["node_id"], "run_hash": s["run_hash"]} for s in steps]},
    )
    assert status == 200, body
    return {r["node_id"]: r.get("digest") for r in body["results"]}


def store_digests(steps: list[dict]) -> dict[str, str]:
    """node id -> the digest of the object at its store location now."""
    return {s["node_id"]: hashlib.sha256(Path(s["path"]).read_bytes()).hexdigest() for s in steps}


def test_a_refresh_after_a_waiting_post_leaves_the_ledger_with_the_stores_digests(proxied):
    team, proxy = proxied
    first = run_until_the_server_is_gone(team, team.a)
    noisy = [s for s in run_steps(team.a, first) if ":noisy[" in s["node_id"]]
    assert len(noisy) == KEYS, noisy
    before = store_digests(noisy)
    team.start()

    # The waiting post reaches the server more than a second after the command started.
    proxy.delay_run_post = 1.2
    del proxy.parts[:]
    result, err = get(team.a, "noisy", "--refresh", "noisy")
    assert f"[barca] recorded run {first} on the server" in err, err
    assert computed(result) == {"pipeline.py:noisy"}, result
    assert result["steps_executed"] == KEYS, result
    assert post_of(team.a, first)["state"] == "shared"
    assert post_of(team.a, result["run_id"])["state"] == "shared"
    # The refresh sent the waiting post before its own, and both were held back.
    assert len(proxy.parts) == 2, proxy.parts

    # The store holds the refreshed copies, and the ledger answers with their digests.
    after = store_digests(noisy)
    assert all(after[node] != before[node] for node in after), (before, after)
    assert ledger_digests(team, noisy) == after

    # Another machine gets the refreshed results as hits, without a warning about the copy.
    result_b, err_b = get(team.b, "noisy")
    assert computed(result_b) == set(), err_b
    assert "is not the one this result was recorded with" not in err_b, err_b
    assert result_b["final_output"] == result["final_output"]


# What an object store's `stat` says of an object: that it is there and how long it is, with
# no digest (`barca._state.stat` reports a SHA-256 only for a store that is a directory). The
# server of the test below runs its Python helpers with this `sitecustomize`, so it checks a
# post by size as it does against S3, GCS or Azure, while the store stays a directory the test
# can read.
SIZE_ONLY_STORE = """
import sys

from barca import _storage

_sha256_file = _storage.sha256_file


def sha256_file(path, *args, **kwargs):
    if sys._getframe(1).f_code.co_name == "stat":
        return None
    return _sha256_file(path, *args, **kwargs)


_storage.sha256_file = sha256_file
"""

COPY_WARNING = "is not the one this result was recorded with"


def valid_digests(team: Team) -> dict[str, set[str]]:
    """node id -> the digests of the rows of `noisy` the server's ledger can answer with."""
    held: dict[str, set[str]] = {}
    with closing(sqlite3.connect(team.server_root / ".barca" / "metadata.db")) as conn:
        for node, digest in conn.execute(
            "SELECT node_id, output_hash FROM materializations WHERE status = 'success' "
            "AND refresh_invalidated_by IS NULL AND node_id LIKE '%:noisy[%'"
        ):
            held.setdefault(node, set()).add(digest)
    return held


@pytest.mark.parametrize("store_reports", ["a size", "a digest"])
def test_a_refresh_post_that_arrives_after_another_machines_never_leaves_a_wrong_digest(
    tmp_path, store_reports
):
    """Machine `a` refreshes and its post is held on the way. Machine `b` finds nothing valid,
    computes, overwrites the store's objects and posts. Then `a`'s post arrives, describing
    bytes the store no longer holds.

    A store that reports digests refuses it. One that reports only sizes (every object store)
    lets it through the check, and the refresh run's post used to replace `b`'s rows: every
    key then carried `a`'s digest over `b`'s bytes, and a third machine read a copy that was
    not the recorded one (0.63.9 kept `b`'s rows there). Now neither row answers for such a
    key, and the third machine computes it.
    """
    env = None
    if store_reports == "a size":
        shim = tmp_path / "shim"
        shim.mkdir()
        (shim / "sitecustomize.py").write_text(SIZE_ONLY_STORE)
        env = _pool_env()
        env["PYTHONPATH"] = str(shim) + os.pathsep + env.get("PYTHONPATH", "")
    team = Team(tmp_path, server_env=env)
    proxy = Proxy(team.url)
    c = tmp_path / "c"
    c.mkdir()
    try:
        for root in (team.server_root, team.a, team.b, c):
            (root / "pipeline.py").write_text(PIPELINE)
        (team.a / "barca.toml").write_text(toml(team.store, proxy.url))
        (c / "barca.toml").write_text(toml(team.store, team.url))

        # `a` refreshes; its post waits at the proxy.
        proxy.gate.clear()
        refresh = subprocess.Popen(
            [
                _find_binary(),
                "get",
                "--ledger",
                "noisy",
                "--refresh",
                "noisy",
                "-o",
                "value",
                "--json",
            ],
            cwd=team.a,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=_pool_env(),
        )
        wait_until(lambda: proxy.parts, "the refresh run's post", proc=refresh, timeout=RUN)

        # `b` finds nothing valid, computes, overwrites the objects and posts.
        result_b, err_b = get(team.b, "noisy")
        assert computed(result_b) == {"pipeline.py:noisy"}, err_b
        assert result_b["steps_executed"] == KEYS, result_b
        assert post_of(team.b, result_b["run_id"])["state"] == "shared"
        noisy = [s for s in run_steps(team.b, result_b["run_id"]) if ":noisy[" in s["node_id"]]
        assert len(noisy) == KEYS, noisy
        in_store = store_digests(noisy)
        assert valid_digests(team) == {node: {digest} for node, digest in in_store.items()}

        # `a`'s post arrives.
        proxy.gate.set()
        _, err_a = refresh.communicate(timeout=RUN)
        assert refresh.returncode == 0, err_a
        assert store_digests(noisy) == in_store

        # No row the ledger answers with carries a digest the store does not hold.
        held = valid_digests(team)
        for node, digests in held.items():
            assert digests == {in_store[node]}, (node, digests, in_store[node])
        answers = ledger_digests(team, noisy)
        if store_reports == "a size":
            # The server could not tell whose bytes the store holds: nothing answers.
            assert held == {}, held
            assert set(answers.values()) == {None}, answers
        else:
            # The store's digest is not the post's: refused, and `b`'s rows stay.
            assert "has digest" in err_a, err_a
            assert answers == in_store

        # A third machine never reads a copy that is not the recorded one.
        result_c, err_c = get(c, "noisy")
        assert COPY_WARNING not in err_c, err_c
        if store_reports == "a size":
            assert computed(result_c) == {"pipeline.py:noisy"}, err_c
            assert result_c["steps_executed"] == KEYS, result_c
        else:
            assert computed(result_c) == set(), err_c
            assert result_c["final_output"] == result_b["final_output"]
        after = store_digests(noisy)
        assert ledger_digests(team, noisy) == after
        assert valid_digests(team) == {node: {digest} for node, digest in after.items()}
    finally:
        proxy.gate.set()
        proxy.stop()
        team.stop()
