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
import time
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

    def __init__(
        self,
        team: Team,
        name: str,
        *args: str,
        hold: Path | None = None,
        point: str = "put",
        **more: str,
    ):
        env = clean_env(BARCA_POOL_SIZE="2", BARCA_PROGRESS_SECS="1", **more)
        if hold is not None:
            env["PYTHONPATH"] = HOLD_SHIM + os.pathsep + env.get("PYTHONPATH", "")
            env["BARCA_TEST_HOLD"] = f"{point}:{hold}"
            if point == "put":
                env["BARCA_TEST_STALL"] = "1"
            else:
                # `remote-access` reads the store's root from here; it is the configured one.
                env["BARCA_REMOTE_URI"] = str(team.store)
        self.err_path = team.a.parent / f"{name}.err"
        with self.err_path.open("w") as err:
            self.proc = subprocess.Popen(
                [_find_binary(), *args, "--ledger"],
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


def upload_errors(root: Path) -> dict[str, str]:
    """node -> the error its pending upload is kept with."""
    with snapshot(root) as db:
        return {
            n.rsplit(":", 1)[1]: error
            for n, error in db.execute("select node_id, error from pending_uploads")
        }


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
        assert f"3 pending results this run needs, held by run {x_run}" in gave_up[0], gave_up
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


def test_a_command_uploads_the_whole_held_post_of_a_node_it_plans(team):
    """One held post carries `base`, `middle` and `report`. `get base` plans `base` only; the
    post is sent once none of its results is pending, so all three are uploaded before the
    step is decided, and `base` is a hit. Uploading `base` alone left the post held and
    computed `base` again."""
    first = left_pending(team, "report")
    assert first["uploads"]["pending"] == 3, first
    result, err = get(team.a, "base")
    assert computed(result) == set(), err
    assert "[barca] uploading 3 pending results" in err, err
    assert "beside this run's steps" not in err, err
    assert f"[barca] recorded run {first['run_id']} on the server" in err, err
    assert upload_rows(team.a) == {}
    assert unsynced(team.a) == []
    result_b, _ = get(team.b, "report")
    assert computed(result_b) == set(), result_b


def test_a_command_leaves_the_held_posts_of_other_nodes_beside_its_steps(team):
    """Two held posts: one of `report` (with `base` and `middle`), one of `noisy`. `get
    noisy` uploads its own post's result before its step and the other three beside it."""
    left_pending(team, "report")
    first = left_pending(team, "noisy")
    result, err = get(team.a, "noisy")
    assert computed(result) == set(), err
    assert result["final_output"] == first["final_output"]
    assert "[barca] uploading 1 pending result " in err, err
    assert "[barca] uploading 3 pending results" in err and "beside this run's steps" in err, err
    assert upload_rows(team.a) == {}
    assert unsynced(team.a) == []


def test_a_command_waits_for_the_whole_held_post_another_run_is_uploading(team, tmp_path):
    """As the first test of this file, with a command that plans one of the three nodes the
    held post carries: it waits for the three, since the post is sent only when all are in
    the store."""
    first = left_pending(team, "report")
    hold = tmp_path / "hold"
    hold.mkdir()
    x, x_run = holder(team, hold, "noisy", {"base", "middle", "report"})
    y = Started(team, "y", "get", "base", "-o", "value", "--json")
    try:
        wait_until(
            lambda: "still waiting for pending uploads" in y.stderr,
            "command Y to say what it waits for",
            proc=y.proc,
        )
        waiting = [line for line in y.stderr.splitlines() if "waiting for pending" in line]
        assert all(
            f"3 pending results this run needs, held by run {x_run}" in line for line in waiting
        ), y.stderr
        assert "step:" not in y.stderr, y.stderr
    finally:
        (hold / "release").write_text("")
        x_code, _ = x.finish()
        y_code, y_out = y.finish()
    assert (x_code, y_code) == (0, 0), x.stderr + y.stderr
    result = json.loads(y_out)
    assert computed(result) == set(), y.stderr
    assert f"[barca] recorded run {first['run_id']} on the server" in x.stderr + y.stderr
    assert upload_rows(team.a) == {}
    assert unsynced(team.a) == []


def test_two_commands_started_together_compute_nothing(team, tmp_path):
    """Two commands plan the node whose result is pending. Y is stopped at its store check
    (its transfer helper's first access to the store), after it has looked at this
    machine's pending uploads and found none held. X then takes the upload and is held in
    it. Y, let go, finds the result taken: it must wait for X and get the ledger's hit. A
    command that decided what to wait for before the store check claimed nothing here, got
    no hit, and computed `noisy` again with other bytes beside X's upload."""
    first = left_pending(team, "noisy")
    at_check = tmp_path / "at-check"
    at_check.mkdir()
    hold = tmp_path / "hold"
    hold.mkdir()
    y = Started(
        team, "y", "get", "noisy", "-o", "value", "--json", hold=at_check, point="remote-access"
    )
    x = None
    try:
        wait_until(
            lambda: (at_check / "remote-access.started").exists(),
            "command Y to reach its store check",
            proc=y.proc,
        )
        assert upload_rows(team.a) == {"noisy": first["run_id"]}
        x = Started(team, "x", "get", "noisy", "-o", "value", "--json", hold=hold)
        wait_until(lambda: (hold / "put.started").exists(), "run X to upload", proc=x.proc)
        [x_run] = set(upload_rows(team.a).values())
        assert x_run != first["run_id"]
        (at_check / "release").write_text("")
        wait_until(
            lambda: f"held by run {x_run}" in y.stderr,
            "command Y to wait for run X",
            proc=y.proc,
        )
        assert "step:" not in y.stderr, y.stderr
    finally:
        (at_check / "release").write_text("")
        (hold / "release").write_text("")
        y_code, y_out = y.finish()
        x_code, x_out = x.finish() if x is not None else (None, "")
    assert (x_code, y_code) == (0, 0), x.stderr + y.stderr
    for out, err in ((x_out, x.stderr), (y_out, y.stderr)):
        result = json.loads(out)
        assert computed(result) == set(), err
        assert result["final_output"] == first["final_output"], err
    assert in_store(team, "noisy") == [first["final_output"]]
    assert upload_rows(team.a) == {}
    assert unsynced(team.a) == []
    result_b, err_b = get(team.b, "noisy")
    assert computed(result_b) == set(), result_b
    assert result_b["final_output"] == first["final_output"]
    assert "is not the one this result was recorded with" not in err_b, err_b


def test_a_result_another_run_uploaded_after_the_lookup_is_a_hit(team, tmp_path):
    """Y has asked the ledger (`noisy`: not computed, its post is held) and is stopped at its
    store check. X uploads the pending result and posts the run, and ends. Y, let go, finds
    nothing pending and nothing held: it asks the ledger again, since a result was pending
    when it asked first, and gets the hit. It computed `noisy` again."""
    first = left_pending(team, "noisy")
    at_check = tmp_path / "at-check"
    at_check.mkdir()
    y = Started(
        team, "y", "get", "noisy", "-o", "value", "--json", hold=at_check, point="remote-access"
    )
    try:
        wait_until(
            lambda: (at_check / "remote-access.started").exists(),
            "command Y to reach its store check",
            proc=y.proc,
        )
        result_x, err_x = get(team.a, "noisy")
        assert computed(result_x) == set(), err_x
        assert f"[barca] recorded run {first['run_id']} on the server" in err_x, err_x
        assert upload_rows(team.a) == {}
    finally:
        (at_check / "release").write_text("")
        y_code, y_out = y.finish()
    assert y_code == 0, y.stderr
    result = json.loads(y_out)
    assert computed(result) == set(), y.stderr
    assert result["final_output"] == first["final_output"]
    assert in_store(team, "noisy") == [first["final_output"]]
    assert unsynced(team.a) == []


def test_three_commands_started_together_compute_nothing(team):
    """Not ordered by a hold: three commands that plan the three pending nodes, started at
    once. Whichever takes the results, the others wait for it or find them uploaded."""
    first = left_pending(team, "report")
    started = [Started(team, f"r{i}", "get", "report", "-o", "value", "--json") for i in range(3)]
    done = [(r, *r.finish()) for r in started]
    for r, code, out in done:
        assert code == 0, r.stderr
        assert computed(json.loads(out)) == set(), r.stderr
    assert upload_rows(team.a) == {}
    assert unsynced(team.a) == []
    everything = "".join(r.stderr for r, _, _ in done)
    assert f"[barca] recorded run {first['run_id']} on the server" in everything


def test_a_failed_upload_is_given_back_while_the_run_that_took_it_goes_on(team):
    """Run X takes the three pending results while the store still refuses uploads: its
    uploads fail at once, and X runs a long step. The results are given back when they
    fail, with the error, so a second command takes and uploads them while X is still in
    its step. They read as in flight until X ended, and the second command waited for it."""
    first = left_pending(team, "report")
    artifacts = team.store / "default" / "artifacts"
    folders = [artifacts, *(p for p in artifacts.rglob("*") if p.is_dir())]
    for folder in folders:
        folder.chmod(stat.S_IRUSR | stat.S_IXUSR)
    try:
        x = Started(team, "x", "get", "slow", "--json")
        wait_until(lambda: (team.a / "slow.started").exists(), "slow to start", proc=x.proc)
        wait_until(
            lambda: all("failed" in (e or "") for e in upload_errors(team.a).values()),
            "run X to give the failed uploads back",
            proc=x.proc,
            timeout=20,
        )
    except BaseException:
        (team.a / "release").write_text("")
        x.finish()
        raise
    finally:
        for folder in folders:
            folder.chmod(stat.S_IRWXU)
    try:
        assert set(upload_errors(team.a)) == {"base", "middle", "report"}
        result, err = get(team.a, "report")
        assert x.proc.poll() is None, "run X ended before the second command did"
        assert computed(result) == set(), err
        assert "waiting for pending uploads" not in err, err
        assert "[barca] uploaded 3 pending results" in err, err
        assert f"[barca] recorded run {first['run_id']} on the server" in err, err
        assert upload_rows(team.a) == {}
    finally:
        (team.a / "release").write_text("")
        x_code, x_out = x.finish()
    assert x_code == 0, x.stderr
    # The other command uploaded the three X gave back: X does not say they are still not
    # uploaded, and records nothing over the other command's.
    assert "still not uploaded" not in x.stderr, x.stderr
    assert set(upload_rows(team.a)) <= {"slow"}
    assert first["run_id"] not in unsynced(team.a)


def test_a_command_that_waits_holds_no_result_it_uploads_beside_its_steps(team, tmp_path):
    """Two commands each needed a result the other had taken to upload beside its steps, and
    waited for each other for the whole `transfer_timeout`, then both computed (#1323).

    W holds `noisy`. Y (`get noisy`) waits for W; it took `feed` and `from_feed`, which it
    does not need, before it waited. Y is stopped so that it does not see W die; X
    (`get from_feed`) then needs the two results Y held, and took `noisy` beside its steps.
    Y now takes nothing while it waits, so X uploads the three and ends while Y is stopped,
    and Y finds `noisy` in the store when it goes on."""
    first = left_pending(team, "noisy")
    hold = tmp_path / "hold"
    hold.mkdir()
    w, w_run = holder(team, hold, "base", {"noisy"})
    y = None
    try:
        left_pending(team, "from_feed")
        before = upload_rows(team.a)
        assert {"noisy", "feed", "from_feed"} <= set(before), before
        y = Started(team, "y", "get", "noisy", "-o", "value", "--json", BARCA_TRANSFER_TIMEOUT="20")
        wait_until(lambda: f"held by run {w_run}" in y.stderr, "Y to wait for W", proc=y.proc)
        # Y waits and has taken nothing: every result is still whose it was. W may have
        # recorded its own `base` since `before` was read; that row is W's, not one Y took.
        while_waiting = {n: run for n, run in upload_rows(team.a).items() if n in before}
        y.proc.send_signal(signal.SIGSTOP)
        w.proc.send_signal(signal.SIGKILL)
        w.proc.wait(timeout=30)
        x = Started(
            team, "x2", "get", "from_feed", "-o", "value", "--json", BARCA_TRANSFER_TIMEOUT="20"
        )
        x_code, x_out = x.finish()
        y.proc.send_signal(signal.SIGCONT)
        y_code, y_out = y.finish()
    finally:
        (hold / "release").write_text("")
        for started in (w, y):
            if started is not None and started.proc.poll() is None:
                started.proc.send_signal(signal.SIGCONT)
                started.proc.kill()
    assert while_waiting == before, (before, while_waiting)
    assert x_code == 0, x.stderr
    assert y_code == 0, y.stderr
    # Neither waited for the other, and nothing that was pending was computed again (a
    # sensor runs in every command).
    assert "held by run" not in x.stderr, x.stderr
    assert "no longer waiting for" not in x.stderr + y.stderr, x.stderr + y.stderr
    assert computed(json.loads(x_out)) == {"pipeline.py:feed"}, x_out
    result = json.loads(y_out)
    assert computed(result) == set(), result
    assert result["final_output"] == first["final_output"]
    assert not ({"noisy", "feed", "from_feed"} & set(upload_rows(team.a)))
    assert unsynced(team.a) == []


def test_the_wait_names_the_run_that_took_the_results_over(team, tmp_path):
    """W holds `noisy` and Y waits for it. W dies and X takes `noisy` before Y looks again
    (Y is stopped meanwhile): Y's `still waiting` line named W for as long as the number of
    results held on the machine stayed the same."""
    first = left_pending(team, "noisy")
    hold, hold_x = tmp_path / "hold", tmp_path / "hold-x"
    hold.mkdir()
    hold_x.mkdir()
    w, w_run = holder(team, hold, "base", {"noisy"})
    x = y = None
    try:
        y = Started(team, "y", "get", "noisy", "-o", "value", "--json")
        wait_until(lambda: f"held by run {w_run}" in y.stderr, "Y to wait for W", proc=y.proc)
        y.proc.send_signal(signal.SIGSTOP)
        w.proc.send_signal(signal.SIGKILL)
        w.proc.wait(timeout=30)
        # X holds one result, as W did: the number held does not change.
        x = Started(team, "x2", "get", "noisy", "--json", hold=hold_x)
        wait_until((hold_x / "put.started").exists, "X to start the upload", proc=x.proc)
        x_run = upload_rows(team.a)["noisy"]
        assert x_run != w_run
        y.proc.send_signal(signal.SIGCONT)
        wait_until(
            lambda: any(
                "still waiting for pending uploads" in line and f"held by run {x_run}" in line
                for line in y.stderr.splitlines()
            ),
            "Y to name the run that holds the result now",
            proc=y.proc,
        )
        (hold_x / "release").write_text("")
        x_code, _ = x.finish()
        y_code, y_out = y.finish()
    finally:
        (hold / "release").write_text("")
        (hold_x / "release").write_text("")
        for started in (w, x, y):
            if started is not None and started.proc.poll() is None:
                started.proc.send_signal(signal.SIGCONT)
                started.proc.kill()
    assert x_code == 0, x.stderr
    assert y_code == 0, y.stderr
    result = json.loads(y_out)
    assert computed(result) == set(), result
    assert result["final_output"] == first["final_output"]


def test_a_run_that_takes_the_results_over_late_has_the_whole_limit_for_its_upload(team, tmp_path):
    """#1371. W holds `noisy` and uploads nothing; Y1 and Y2 wait for it with a
    `transfer_timeout` of 10 s. 7 s into the wait W is killed and Y1 takes `noisy` over
    before Y2 looks again (Y2 is stopped meanwhile); Y1's upload then takes 6 s. Y2 had 3 s
    of its limit left, gave up at 10 s and computed `noisy`, and Y1, its upload superseded,
    computed it too. The takeover restarts Y2's limit: neither computes anything."""
    first = left_pending(team, "noisy")
    hold, hold_y1 = tmp_path / "hold", tmp_path / "hold-y1"
    hold.mkdir()
    hold_y1.mkdir()
    w, w_run = holder(team, hold, "base", {"noisy"})
    command = ("get", "noisy", "-o", "value", "--json")
    y1 = y2 = None
    try:
        y1 = Started(team, "y1", *command, hold=hold_y1, BARCA_TRANSFER_TIMEOUT="10")
        y2 = Started(team, "y2", *command, BARCA_TRANSFER_TIMEOUT="10")
        for y in (y1, y2):
            wait_until(
                lambda y=y: f"held by run {w_run}" in y.stderr, "Y to wait for W", proc=y.proc
            )
        began = time.monotonic()
        time.sleep(7)
        y1.proc.send_signal(signal.SIGSTOP)
        y2.proc.send_signal(signal.SIGSTOP)
        w.proc.send_signal(signal.SIGKILL)
        w.proc.wait(timeout=30)
        # Y1 takes the result over; Y2 does not see the moment nobody held it.
        y1.proc.send_signal(signal.SIGCONT)
        wait_until((hold_y1 / "put.started").exists, "Y1 to start the upload", proc=y1.proc)
        assert upload_rows(team.a)["noisy"] != w_run
        y2.proc.send_signal(signal.SIGCONT)
        # Past the 10 s the first holder's limit ran to, and inside the 10 s after the takeover.
        time.sleep(max(0.0, began + 13 - time.monotonic()))
        waited = y2.stderr
        (hold_y1 / "release").write_text("")
        results = [y1.finish(), y2.finish()]
    finally:
        (hold / "release").write_text("")
        (hold_y1 / "release").write_text("")
        for started in (w, y1, y2):
            if started is not None and started.proc.poll() is None:
                started.proc.send_signal(signal.SIGCONT)
                started.proc.kill()
    assert "no longer waiting for" not in waited, waited
    for y, (code, out) in zip((y1, y2), results, strict=True):
        assert code == 0, y.stderr
        assert "no longer waiting for" not in y.stderr, y.stderr
        assert "was computed again by another run" not in y.stderr, y.stderr
        result = json.loads(out)
        assert computed(result) == set(), result
        assert result["final_output"] == first["final_output"]
    assert "noisy" not in upload_rows(team.a)
    assert unsynced(team.a) == []


BACKLOG = 320
BACKLOG_PIPELINE = f"""
from barca import partitions


@asset(partitions={{"k": partitions({[str(n) for n in range(BACKLOG)]})}}, batch=80)
def archive(k: list[str]) -> dict:
    return {{key: {{"n": int(key)}} for key in k}}
"""


def pending_count(root: Path) -> int:
    with snapshot(root) as db:
        (count,) = db.execute("select count(*) from pending_uploads").fetchone()
    return count


def test_the_run_that_holds_a_backlog_uploads_first_what_another_command_waits_for(team):
    """Run X holds a backlog of pending results and, behind them in its queue, the three of
    a post command Y needs. The store is slow, so the backlog lasts. Y waited for the whole
    backlog (#1364); X now uploads the results Y waits for next, and Y has its hits while
    most of the backlog is still to upload."""
    for root in (team.server_root, team.a, team.b):
        with (root / "pipeline.py").open("a") as f:
            f.write(BACKLOG_PIPELINE)
    left_pending(team, "archive")
    first = left_pending(team, "report")
    assert pending_count(team.a) == BACKLOG + 3
    slow = {
        "PYTHONPATH": HOLD_SHIM + os.pathsep + os.environ.get("PYTHONPATH", ""),
        "BARCA_TEST_SLOW_PUT": "2",
    }
    x = Started(team, "x", "get", "noisy", "--json", **slow)
    y = None
    try:
        wait_until(
            lambda: "beside this run's steps" in x.stderr,
            "run X to take the pending results",
            proc=x.proc,
        )
        began = time.monotonic()
        y = Started(team, "y", "get", "report", "-o", "value", "--json")
        y_code, y_out = y.finish()
        waited = time.monotonic() - began
        left = pending_count(team.a)
        print(f"Y took {waited:.1f}s; X had {left} of {BACKLOG + 3} left to upload")
        x_code, _ = x.finish()
    finally:
        for started in (x, y):
            if started is not None and started.proc.poll() is None:
                started.proc.kill()
    assert (x_code, y_code) == (0, 0), x.stderr + y.stderr
    assert "waiting for pending uploads" in y.stderr, y.stderr
    result = json.loads(y_out)
    assert computed(result) == set(), y.stderr
    assert result["final_output"] == first["final_output"]
    # 64 small uploads go at once, each 2 s: the backlog alone is 10 s of uploads.
    assert left > BACKLOG // 2, f"Y waited {waited:.1f}s, for all but {left} of X's uploads"
    assert pending_count(team.a) == 0
    assert unsynced(team.a) == []


OWN_BACKLOG_PIPELINE = (
    BACKLOG_PIPELINE
    + """

@asset()
def late() -> dict:
    time.sleep(3)
    return {"n": 7}
"""
)


def test_the_run_uploads_first_a_step_it_computed_that_another_command_waits_for(team):
    """Run X computes a backlog of results and `late`, whose upload is queued behind
    theirs; the store is slow, so the backlog lasts. Command Y refreshes `late`: it must
    not upload beside X's copy, so it waits for X's upload of it. X moved only the uploads
    it took from earlier runs (#1364), and Y waited for the whole backlog; X now sends the
    step Y waits for next, whichever run computed it, and Y goes on while most of the
    backlog is still to upload."""
    for root in (team.server_root, team.a, team.b):
        with (root / "pipeline.py").open("a") as f:
            f.write(OWN_BACKLOG_PIPELINE)
    slow = {
        "PYTHONPATH": HOLD_SHIM + os.pathsep + os.environ.get("PYTHONPATH", ""),
        "BARCA_TEST_SLOW_PUT": "2",
    }
    x = Started(team, "x", "get", "archive", "late", "--json", **slow)
    y = None
    try:
        wait_until(
            lambda: (team.a / ".barca" / "metadata.db").exists() and "late" in upload_rows(team.a),
            "run X to compute `late` and queue its upload",
            proc=x.proc,
        )
        y = Started(team, "y", "get", "late", "--refresh", "late", "-o", "value", "--json")
        wait_until(
            lambda: "waiting for pending uploads" in y.stderr or y.proc.poll() is not None,
            "command Y to wait for run X",
        )
        wait_until(lambda: "late" not in upload_rows(team.a), "X to upload `late`", proc=x.proc)
        left = pending_count(team.a)
        y_code, y_out = y.finish()
        x_code, _ = x.finish()
    finally:
        for started in (x, y):
            if started is not None and started.proc.poll() is None:
                started.proc.kill()
    assert (x_code, y_code) == (0, 0), x.stderr + y.stderr
    assert "waiting for pending uploads" in y.stderr, y.stderr
    assert "no longer waiting for" not in y.stderr, y.stderr
    # 64 small uploads go at once, each 2 s: the backlog alone is 10 s of uploads. Without
    # the fix `late` goes in the last wave, with fewer than 64 left; a quiet machine sends it
    # with more than half the backlog left, a 4-CPU runner beside a shard's other workers
    # with 128 (the v0.65.0 release PR's merge group).
    assert left >= 64, f"X uploaded `late` with {left} of its uploads left"
    assert computed(json.loads(y_out)) == {"pipeline.py:late"}, y.stderr
    assert pending_count(team.a) == 0
    assert unsynced(team.a) == []
