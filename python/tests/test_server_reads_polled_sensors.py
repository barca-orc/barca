"""On a server whose scheduler is running, a run someone asked for reads a sensor as the
scheduler last polled it (#1160).

A sensor that some schedule's ticks poll is observed at each of those ticks. A request between
two ticks reads that observation: the step is `cached`, the sensor's function is not called. It
is polled when no schedule polls it, when no observation was made since a tick was last due,
when the scheduler is off, by a refresh, and by every tick and every run outside a server.
"""

import json

from .helpers import barca, clean_env, wait_until
from .served import Serve

# `feed` has a schedule that is never due during the test (once a year), so the scheduler
# makes no run of its own; `loose` is polled by no schedule.
PIPELINE = """
from barca import asset, sensor, Schedule


def _poll(name):
    with open(name + ".polls", "a") as f:
        f.write("poll\\n")
    return open("feed.txt").read()


@sensor(freshness=Schedule("0 0 0 1 1 *"))
def feed() -> str:
    return _poll("feed")


@sensor()
def loose() -> str:
    return _poll("loose")


@asset(inputs={"v": feed})
def below(v: str) -> str:
    return v


@asset(inputs={"v": loose})
def beside(v: str) -> str:
    return v
"""


def project(root):
    (root / "pipeline.py").write_text(PIPELINE)
    (root / "feed.txt").write_text("a")


def polls(root, name) -> int:
    path = root / f"{name}.polls"
    return len(path.read_text().splitlines()) if path.exists() else 0


def local(root, target):
    done = barca(root, "get", target, "pipeline.py", "--local", "--json", env=clean_env())
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


def request(server, **body):
    run_id = server.post("/runs", {"command": "get", **body})["run_id"]

    def done():
        detail = server.get(f"/runs/{run_id}")
        return detail if detail["run"]["status"] not in ("pending", "running") else None

    detail = wait_until(done, "the run to finish")
    assert detail["run"]["status"] == "success", detail
    return {s["id"].rsplit(":", 1)[1]: s for s in detail["run"]["outcome"]["steps"]}


def test_a_request_reads_the_sensor_the_scheduler_polls(tmp_path):
    project(tmp_path)
    # Every run outside a server polls.
    local(tmp_path, "below")
    local(tmp_path, "below")
    assert polls(tmp_path, "feed") == 2
    with Serve(tmp_path, env=clean_env()) as server:
        steps = request(server, targets=["below"])
        assert polls(tmp_path, "feed") == 2, "the request polled the sensor"
        assert steps["feed"]["status"] == "cached", steps["feed"]
        assert "polled by the scheduler" in steps["feed"]["detail"], steps["feed"]
        assert steps["below"]["status"] == "cached", steps["below"]
        # The value the request reads is the one observed, not the one a poll would return.
        (tmp_path / "feed.txt").write_text("b")
        steps = request(server, targets=["below"])
        assert polls(tmp_path, "feed") == 2
        assert steps["below"]["status"] == "cached", steps["below"]
        # A refresh polls, and what is below follows the new value.
        steps = request(server, targets=["below"], refresh=["below"])
        assert polls(tmp_path, "feed") == 3
        assert steps["feed"]["status"] != "cached", steps["feed"]
        # A sensor no schedule polls is polled by every request.
        request(server, targets=["beside"])
        request(server, targets=["beside"])
        assert polls(tmp_path, "loose") == 2


def test_a_request_polls_when_the_scheduler_is_off(tmp_path):
    project(tmp_path)
    local(tmp_path, "below")
    with Serve(tmp_path, "--no-schedule", env=clean_env()) as server:
        steps = request(server, targets=["below"])
        assert polls(tmp_path, "feed") == 2
        assert steps["feed"]["status"] != "cached", steps["feed"]


def test_a_request_polls_a_sensor_with_no_observation(tmp_path):
    project(tmp_path)
    with Serve(tmp_path, env=clean_env()) as server:
        steps = request(server, targets=["below"])
        assert polls(tmp_path, "feed") == 1
        assert steps["feed"]["status"] != "cached", steps["feed"]
        # Its own poll is an observation made since the tick was last due.
        steps = request(server, targets=["below"])
        assert polls(tmp_path, "feed") == 1
        assert steps["feed"]["status"] == "cached", steps["feed"]
