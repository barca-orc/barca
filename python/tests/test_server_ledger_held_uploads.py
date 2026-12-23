"""With a server, a command beside the run that holds this machine's pending uploads (#1323).

A run takes the results earlier runs could not upload and uploads them beside its steps. The
server's ledger reports a result only once its object is in the store and its run is posted,
so a second command that plans the same nodes found no ledger hit, could not take the uploads
(the first run holds them) and computed the results again. It now waits for the first run's
upload of exactly those results, takes them over when that run dies, and posts the run they
held before it decides its own steps.

The fixture is `test_server_ledger`'s: two project copies, one `barca serve`, a directory
store. Pending uploads are made by a read-only store; the first run's uploads are held at the
`put` point of python/tests/hold/ with `BARCA_TEST_STALL=1`.
"""

import json
import os
import signal
import stat
import subprocess
from pathlib import Path

import pytest

from .helpers import SERVE, _find_binary, clean_env, wait_until
from .served import snapshot
from .test_server_ledger import Team, computed, get, posts

pytestmark = pytest.mark.skipif(os.geteuid() == 0, reason="root writes into read-only directories")

HOLD_SHIM = str(Path(__file__).resolve().parent / "hold")


@pytest.fixture()
def team(tmp_path):
    t = Team(tmp_path)
    yield t
    t.stop()


class Started:
    """A `barca` command of project copy A running in the background, its stderr in a file
    the test reads while it runs. With `hold`, its uploads wait there until released."""

    def __init__(self, team: Team, name: str, *args: str, hold: Path | None = None, **more: str):
        env = clean_env(BARCA_POOL_SIZE="2", BARCA_PROGRESS_SECS="1", **more)
        if hold is not None:
            env["PYTHONPATH"] = HOLD_SHIM + os.pathsep + env.get("PYTHONPATH", "")
            env["BARCA_TEST_HOLD"] = f"put:{hold}"
            env["BARCA_TEST_STALL"] = "1"
        self.err_path = team.a.parent / f"{name}.err"
        with self.err_path.open("w") as err:
            self.proc = subprocess.Popen(
                [_find_binary(), *args],
                cwd=team.a,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=err,
                text=True,
            )

    @property
    def stderr(self) -> str:
        return self.err_path.read_text()

    def finish(self) -> tuple[int, str]:
        try:
            out, _ = self.proc.communicate(timeout=SERVE)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            raise
        return self.proc.returncode, out


def left_pending(team: Team, *args: str) -> dict:
    """Run `get *args` on A against a store that refuses uploads: the run's results are
    pending and its post is held. The store accepts uploads again afterwards."""
    artifacts = team.store / "default" / "artifacts"
    artifacts.mkdir(parents=True, exist_ok=True)
    folders = [artifacts, *(p for p in artifacts.rglob("*") if p.is_dir())]
    for folder in folders:
        folder.chmod(stat.S_IRUSR | stat.S_IXUSR)
    try:
        result, _ = get(team.a, *args)
    finally:
        for folder in folders:
            folder.chmod(stat.S_IRWXU)
    assert result["uploads"]["pending"] >= 1, result
    return result


def upload_rows(root: Path) -> dict[str, str]:
    """node -> the run that has its pending upload."""
    with snapshot(root) as db:
        return {
            n.rsplit(":", 1)[1]: run
            for n, run in db.execute("select node_id, run_id from pending_uploads")
        }


def holder(team: Team, hold: Path, target: str, taken: set[str]) -> tuple[Started, str]:
    """Start `get <target>` on A with its uploads held, and wait until it has taken the
    pending results `taken` and waits for the store. Returns it and its run id."""
    x = Started(team, "x", "get", target, "--json", hold=hold)
    wait_until(
        lambda: "waiting for confirmation of" in x.stderr,
        "run X to wait for its uploads",
        proc=x.proc,
    )
    rows = upload_rows(team.a)
    assert taken <= set(rows), rows
    [run] = {rows[node] for node in taken}
    return x, run


def unsynced(root: Path) -> list[str]:
    return [p["client_run_id"] for p in posts(root) if p["state"] != "shared"]


def in_store(team: Team, node: str) -> list:
    artifacts = team.store / "default" / "artifacts"
    return [
        json.loads(p.read_text())
        for p in artifacts.rglob("*.json")
        if p.parent.parent.name.endswith(node)
    ]


def test_a_command_waits_for_the_results_another_run_is_uploading_and_gets_hits(team, tmp_path):
    first = left_pending(team, "report")
    assert first["uploads"]["pending"] == 3, first
    hold = tmp_path / "hold"
    hold.mkdir()
    x, x_run = holder(team, hold, "noisy", {"base", "middle", "report"})
    y = Started(team, "y", "get", "report", "-o", "value", "--json")
    try:
        # Y plans the three nodes X holds: it says which run it waits for, and runs nothing.
        wait_until(
            lambda: "still waiting for pending uploads" in y.stderr,
            "command Y to say what it waits for",
            proc=y.proc,
        )
        waiting = [line for line in y.stderr.splitlines() if "pending" in line]
        assert any(f"run {x_run}" in line and "3 " in line for line in waiting), y.stderr
        assert "step:" not in y.stderr, y.stderr
    finally:
        (hold / "release").write_text("")
        x_code, _ = x.finish()
        y_code, y_out = y.finish()
    assert x_code == 0, x.stderr
    assert y_code == 0, y.stderr
    # X uploaded them, once; nothing was computed again.
    assert "[barca] uploaded 3 pending results" in x.stderr, x.stderr
    assert "computed again by another run" not in x.stderr, x.stderr
    result = json.loads(y_out)
    assert computed(result) == set(), result
    assert result["final_output"] == {"n": 20}
    assert f"[barca] recorded run {first['run_id']} on the server" in x.stderr + y.stderr
    assert upload_rows(team.a) == {}
    assert unsynced(team.a) == []
    # B gets them from the ledger.
    result_b, _ = get(team.b, "report")
    assert computed(result_b) == set(), result_b


def test_a_command_takes_over_the_results_of_a_run_that_died(team, tmp_path):
    first = left_pending(team, "report")
    hold = tmp_path / "hold"
    hold.mkdir()
    x, x_run = holder(team, hold, "noisy", {"base", "middle", "report"})
    y = Started(team, "y", "get", "report", "-o", "value", "--json")
    try:
        wait_until(
            lambda: f"run {x_run}" in y.stderr,
            "command Y to wait for run X",
            proc=y.proc,
        )
        # X is killed with nothing uploaded: Y takes its three results and uploads them.
        x.proc.send_signal(signal.SIGKILL)
        x.proc.wait(timeout=30)
        y_code, y_out = y.finish()
    finally:
        (hold / "release").write_text("")
        if x.proc.poll() is None:
            x.proc.kill()
    assert y_code == 0, y.stderr
    result = json.loads(y_out)
    assert computed(result) == set(), result
    assert f"[barca] recorded run {first['run_id']} on the server" in y.stderr, y.stderr
    assert not ({"base", "middle", "report"} & set(upload_rows(team.a)))
    assert first["run_id"] not in unsynced(team.a)
    result_b, _ = get(team.b, "report")
    assert computed(result_b) == set(), result_b


def test_the_wait_ends_when_the_holding_run_confirms_nothing_for_the_transfer_timeout(
    team, tmp_path
):
    """The store answers nothing for run X. Y waits for `transfer_timeout` (2 s here), the
    limit of one upload attempt, then says so and goes on as it did before the wait existed:
    the ledger has no result, so it computes them."""
    left_pending(team, "report")
    hold = tmp_path / "hold"
    hold.mkdir()
    x, x_run = holder(team, hold, "noisy", {"base", "middle", "report"})
    try:
        y = Started(team, "y", "get", "report", "-o", "value", "--json", BARCA_TRANSFER_TIMEOUT="2")
        y_code, y_out = y.finish()
        assert y_code == 0, y.stderr
        gave_up = [line for line in y.stderr.splitlines() if "no longer waiting for" in line]
        assert len(gave_up) == 1, y.stderr
        assert f"3 pending results this run plans, held by run {x_run}" in gave_up[0], gave_up
        assert "nothing was confirmed for 2s (transfer_timeout)" in gave_up[0], gave_up
        result = json.loads(y_out)
        assert computed(result) == {f"pipeline.py:{n}" for n in ("base", "middle", "report")}
    finally:
        (hold / "release").write_text("")
        x.finish()


def test_a_refresh_waits_for_the_earlier_copy_another_run_is_uploading(team, tmp_path):
    """`noisy` returns other bytes each time. Run X holds the upload of its earlier result
    while Y refreshes it: Y's bytes must be the ones the store and the ledger end with, and
    no post may be left that the server refuses."""
    first = left_pending(team, "noisy")
    old = first["final_output"]
    hold = tmp_path / "hold"
    hold.mkdir()
    x, x_run = holder(team, hold, "base", {"noisy"})
    y = Started(team, "y", "get", "noisy", "--refresh", "noisy", "-o", "value", "--json")
    try:
        wait_until(
            lambda: f"run {x_run}" in y.stderr,
            "command Y to wait for run X",
            proc=y.proc,
        )
        assert in_store(team, "noisy") == []
        assert "step:" not in y.stderr, y.stderr
    finally:
        (hold / "release").write_text("")
        x_code, _ = x.finish()
        y_code, y_out = y.finish()
    assert x_code == 0, x.stderr
    assert y_code == 0, y.stderr
    assert "computed again by another run" not in x.stderr, x.stderr
    new = json.loads(y_out)["final_output"]
    assert new != old
    assert in_store(team, "noisy") == [new]
    assert upload_rows(team.a) == {}
    assert unsynced(team.a) == []
    # B gets Y's value, and it is the one the ledger recorded.
    result_b, err_b = get(team.b, "noisy")
    assert result_b["final_output"] == new
    assert computed(result_b) == set(), result_b
    assert "is not the one this result was recorded with" not in err_b, err_b
    # Nothing is left for A's later commands to send again.
    _, err = get(team.a, "base")
    assert "still not recorded" not in err, err


def test_a_held_post_drops_a_result_that_was_computed_again_with_other_bytes(team):
    """Two runs compute `noisy` while the store refuses uploads: one store location, two
    held posts, two digests. The object uploaded is the second run's, so the first run's
    post names a digest the store will never hold. Its step is taken out of the post
    instead of being refused by the server on every later command."""
    first = left_pending(team, "noisy")
    second = left_pending(team, "noisy")
    assert second["final_output"] != first["final_output"]
    assert unsynced(team.a) == [first["run_id"], second["run_id"]]

    _, err = get(team.a, "base")
    assert "[barca] uploaded 1 pending result" in err, err
    assert f"[barca] recorded run {second['run_id']} on the server" in err, err
    assert "still not recorded" not in err, err
    assert "pipeline.py:noisy" in err and "computed again" in err, err
    assert unsynced(team.a) == []
    assert in_store(team, "noisy") == [second["final_output"]]
    result_b, err_b = get(team.b, "noisy")
    assert result_b["final_output"] == second["final_output"]
    assert "is not the one this result was recorded with" not in err_b, err_b
    _, err = get(team.a, "base")
    assert "still not recorded" not in err, err


def test_a_refresh_takes_the_earlier_result_out_of_its_held_post(team):
    """A result whose upload is pending is refreshed: the earlier copy is not recorded on the
    server after the refresh, where it would stand as the result of that run hash."""
    first = left_pending(team, "noisy")
    result, err = get(team.a, "noisy", "--refresh", "noisy")
    new = result["final_output"]
    assert new != first["final_output"]
    assert f"recorded run {first['run_id']} on the server" not in err, err
    assert unsynced(team.a) == []
    assert in_store(team, "noisy") == [new]
    result_b, err_b = get(team.b, "noisy")
    assert result_b["final_output"] == new
    assert computed(result_b) == set(), result_b
    assert "is not the one this result was recorded with" not in err_b, err_b
