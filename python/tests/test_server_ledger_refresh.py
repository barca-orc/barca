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
from pathlib import Path

import pytest

from .test_server_ledger import Team, computed, get, toml
from .test_server_ledger_parts import Proxy, post_of, run_steps, run_until_the_server_is_gone

pytestmark = pytest.mark.timeout(300)

KEYS = 3

PIPELINE = f"""
import os
import time
from pathlib import Path

from barca import asset, collect, partitions


@asset(partitions={{"k": partitions([str(i) for i in range({KEYS})])}})
def noisy(k: str) -> str:
    return os.urandom(8).hex()


@asset()
def slow() -> int:
    Path("slow.started").write_text("")
    deadline = time.time() + 120
    while not Path("release").exists() and time.time() < deadline:
        time.sleep(0.05)
    return 7


@asset(inputs={{"slow": slow, "values": collect(noisy)}})
def held(slow: int, values: list) -> int:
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
