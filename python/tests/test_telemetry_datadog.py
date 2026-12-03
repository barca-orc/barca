"""`BARCA_TELEMETRY=datadog`: every step that ran or failed reaches the Datadog Agent as a
trace of its own, as it ends, and the run as one more.

A local HTTP server stands in for the Agent's trace intake and records what it is sent.
"""

import json
import os
import signal
import socket
import subprocess
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from barca.api import _find_binary

from . import helpers
from .helpers import QUICK, RUN, clean_env, wait_until
from .served import Serve

try:
    import msgpack
except ImportError:  # only the tests of Python spans need it; they skip without it
    msgpack = None

PIPELINE = """
import time

from barca import asset, task


@asset()
def orders() -> dict:
    time.sleep(0.2)
    return {"rows": 3}


@asset(inputs={"orders": orders})
def report(orders: dict) -> dict:
    return {"total": orders["rows"]}


@task(inputs={"report": report})
def publish(report: dict) -> None:
    print("publish", report["total"])


@task(inputs={"report": report})
def broken(report: dict) -> None:
    raise ValueError("cannot publish")
"""


class FakeAgent:
    """Records every request to the trace intake; answers with `status`.

    Requests are served concurrently, so a worker that the coordinator stops (SIGSTOP) in the
    middle of a delivery cannot hold up another's. ddtrace resends a payload it timed out on, so
    a Python span is recorded once per `(trace_id, span_id)` however often it arrives (#530).
    """

    def __init__(self, status: int = 200, delay: float = 0.0):
        self.requests: list[dict] = []
        self.python_spans: list[dict] = []
        seen: set[tuple[int, int]] = set()
        lock = threading.Lock()
        self.lock = lock
        agent = self

        class Handler(BaseHTTPRequestHandler):
            # barca's coordinator sends JSON; ddtrace in the worker sends msgpack.
            def do_PUT(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                if delay:
                    time.sleep(delay)
                if self.headers.get("Content-Type") == "application/json":
                    with lock:
                        agent.requests.append(
                            {
                                "path": self.path,
                                "headers": dict(self.headers),
                                "body": json.loads(body),
                            }
                        )
                elif self.path.startswith("/v0.4/traces") and msgpack is not None:
                    with lock:
                        for trace in msgpack.unpackb(body, raw=False, strict_map_key=False):
                            for span in trace:
                                key = (span["trace_id"], span["span_id"])
                                if key not in seen:
                                    seen.add(key)
                                    agent.python_spans.append(span)
                self.send_response(status)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

            do_POST = do_PUT

            def log_message(self, *args):
                pass

        class Server(ThreadingHTTPServer):
            # Every worker's ddtrace and the coordinator connect at once, a connection per
            # request. The default of 5 waiting connections overflows on a busy machine, and a
            # connection the kernel then drops costs its sender a second or three: more than
            # the 3 seconds barca gives a request, which loses that request's traces.
            request_queue_size = 1024

        self.server = Server(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def traces(self) -> list[list[dict]]:
        """Every trace the coordinator sent, in arrival order. A request carries every trace
        that was waiting when it was sent, and says how many (`X-Datadog-Trace-Count`)."""
        out = []
        with self.lock:
            requests = list(self.requests)
        for request in requests:
            assert int(request["headers"]["X-Datadog-Trace-Count"]) == len(request["body"])
            out.extend(request["body"])
        return out

    def spans(self) -> list[dict]:
        """Every span the coordinator sent."""
        return [span for trace in self.traces() for span in trace]

    def runs(self) -> list[dict]:
        """The `barca.run` spans, one per run."""
        return [s for s in self.spans() if s["name"] == "barca.run"]

    def run(self) -> dict:
        """The one run's `barca.run` span."""
        (root,) = self.runs()
        return root

    def steps(self) -> list[dict]:
        """The `barca.step` spans: one per step that ran or failed, each the root of a trace."""
        return [s for s in self.spans() if s["name"] == "barca.step"]

    def by_node_id(self) -> dict[str, dict]:
        """`barca.step` spans by node id (with the partition key, for a key)."""
        return {s["meta"]["barca.node_id"]: s for s in self.steps()}


@pytest.fixture
def agent():
    fake = FakeAgent()
    yield fake
    fake.close()


def base_env() -> dict[str, str]:
    """A scrubbed shell without the Datadog settings either."""
    return clean_env("DD_")


def cli(cwd: Path, *args: str, **env: str) -> subprocess.CompletedProcess:
    return helpers.barca(cwd, *args, env={**base_env(), **env}, timeout=RUN)


def serve(root: Path, *args: str, **env: str) -> Serve:
    """`barca serve pipeline.py` with this module's environment plus `env`."""
    return Serve(root, *args, env={**base_env(), **env})


def datadog(agent: FakeAgent, **extra: str) -> dict[str, str]:
    return {
        "BARCA_TELEMETRY": "datadog",
        "DD_TRACE_AGENT_URL": agent.url,
        "DD_TRACE_API_VERSION": "v0.4",
        "DD_INSTRUMENTATION_TELEMETRY_ENABLED": "false",
        **extra,
    }


def by_node(spans: list[dict]) -> dict[str, dict]:
    """`barca.step` spans by resource: the node's short name (one per node without keys)."""
    return {s["resource"]: s for s in spans if s["name"] == "barca.step"}


def own_trace(span: dict, root: dict) -> None:
    """`span` is the root of a trace of its own, kept, apart from the run's trace `root`."""
    assert "parent_id" not in span, span
    assert span["trace_id"] != root["trace_id"]
    assert span["metrics"]["_sampling_priority_v1"] == 2
    assert span["meta"]["_dd.p.dm"] == "-4"
    assert len(span["meta"]["_dd.p.tid"]) == 16


def test_each_step_is_a_trace_of_its_own_and_the_run_one_more(project, agent):
    before = time.time_ns()
    proc = cli(
        project,
        "run",
        "publish",
        "--json",
        **datadog(
            agent, DD_SERVICE="planning", DD_ENV="staging", DD_VERSION="1.2.3", DD_TAGS="team:data"
        ),
    )
    after = time.time_ns()
    assert proc.returncode == 0, proc.stderr
    # Three steps ran: three traces, then the run's, each trace one span. A request carries
    # the traces waiting when it is sent, so steps that end together share one.
    assert len(agent.traces()) == 4
    for request in agent.requests:
        assert request["path"] == "/v0.4/traces"
        assert request["headers"]["Content-Type"] == "application/json"
    assert all(len(trace) == 1 for trace in agent.traces())
    assert agent.traces()[-1][0]["name"] == "barca.run", "the run's trace comes last"

    root = agent.run()
    assert root["resource"] == "run publish"
    assert root["meta"]["barca.job"] == "pipeline.py:publish"
    assert root["meta"]["barca.target"] == "publish"
    assert root["meta"]["barca.targets"] == "publish"
    assert root["meta"]["barca.project"] == project.name
    assert root["service"] == "planning"
    assert root["error"] == 0
    assert root["meta"]["env"] == "staging"
    assert root["meta"]["version"] == "1.2.3"
    assert root["meta"]["team"] == "data"
    assert root["meta"]["barca.status"] == "success"
    assert root["meta"]["barca.run_id"] == json.loads(proc.stdout)["run_id"]
    assert root["metrics"]["barca.steps.executed"] == 3
    assert "parent_id" not in root
    assert before <= root["start"] <= after
    assert root["start"] + root["duration"] <= after

    steps = by_node(agent.spans())
    assert set(steps) == {"orders", "report", "publish"}
    for name, span in steps.items():
        own_trace(span, root)
        assert span["meta"]["barca.run_id"] == root["meta"]["barca.run_id"]
        assert span["meta"]["barca.job"] == "pipeline.py:publish"
        assert span["meta"]["barca.outcome"] == "ran"
        assert span["meta"]["barca.asset"] == name
        assert span["meta"]["barca.node_id"] == f"pipeline.py:{name}"
        assert span["meta"]["barca.file"] == "pipeline.py"
        assert span["service"] == "planning" and span["type"] == "worker"
        assert span["meta"]["env"] == "staging" and span["meta"]["team"] == "data"
        assert root["start"] <= span["start"] <= after
    assert len({s["trace_id"] for s in steps.values()}) == 3, "one trace per step"
    assert steps["orders"]["duration"] >= 200_000_000
    assert steps["orders"]["meta"]["barca.kind"] == "asset"
    assert steps["publish"]["meta"]["barca.kind"] == "task"
    # Steps sit at their real times: each starts after the one it depends on has finished.
    orders_end = steps["orders"]["start"] + steps["orders"]["duration"]
    assert steps["orders"]["start"] >= root["start"]
    assert steps["report"]["start"] >= orders_end - 5_000_000, (orders_end, steps["report"])
    assert (
        steps["publish"]["start"]
        >= steps["report"]["start"] + steps["report"]["duration"] - 5_000_000
    )
    assert steps["publish"]["start"] > steps["orders"]["start"] + 150_000_000
    for span in steps.values():
        assert span["start"] + span["duration"] <= root["start"] + root["duration"] + 50_000_000
        assert span["metrics"]["barca.attempts"] == 1
    assert len({s["span_id"] for s in agent.spans()}) == 4
    # Lineage and what was written: direct upstream ids, and the digest the run recorded.
    assert "barca.upstream" not in steps["orders"]["meta"]
    assert steps["report"]["meta"]["barca.upstream"] == "pipeline.py:orders"
    assert steps["publish"]["meta"]["barca.upstream"] == "pipeline.py:report"
    for name in ("orders", "report"):
        status = cli(project, "status", name, "pipeline.py", "--json")
        (node,) = [
            n for n in json.loads(status.stdout)["nodes"] if n["id"] == f"pipeline.py:{name}"
        ]
        recorded = node["last_materialization"]
        assert steps[name]["meta"]["barca.digest"] == recorded["content_hash"]
        assert steps[name]["metrics"]["barca.bytes"] == recorded["size_bytes"]


def test_a_step_trace_is_sent_when_the_step_ends_not_when_the_run_does(tmp_path, agent):
    (tmp_path / "pipeline.py").write_text(
        "import time\n"
        "from barca import task\n\n\n"
        "@task()\n"
        "def first() -> int:\n"
        "    return 3\n\n\n"
        "@task(inputs={'first': first})\n"
        "def slow(first: int) -> None:\n"
        "    time.sleep(first)\n"
    )
    proc = subprocess.Popen(
        [_find_binary(), "run", "slow", "--json"],
        cwd=tmp_path,
        env={**base_env(), **datadog(agent)},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        # `first`'s trace arrives while `slow` is still running, long before the run ends.
        wait_until(
            lambda: "pipeline.py:first" in agent.by_node_id(),
            "the first step's trace",
            timeout=QUICK,
            proc=proc,
        )
        assert proc.poll() is None, "the run was still going"
        assert agent.runs() == []
        assert agent.by_node_id()["pipeline.py:first"]["meta"]["barca.outcome"] == "ran"
    finally:
        out, err = proc.communicate(timeout=RUN)
    assert proc.returncode == 0, err
    assert set(agent.by_node_id()) == {"pipeline.py:first", "pipeline.py:slow"}
    assert agent.run()["metrics"]["barca.steps.executed"] == 2


SLOW_LAST = (
    "import time\n"
    "from barca import task\n\n\n"
    "@task()\n"
    "def first() -> int:\n"
    "    return 30\n\n\n"
    "@task(inputs={'first': first})\n"
    "def slow(first: int) -> None:\n"
    "    time.sleep(first)\n"
)


def test_a_killed_run_has_sent_the_steps_that_finished(tmp_path, agent):
    (tmp_path / "pipeline.py").write_text(SLOW_LAST)
    proc = subprocess.Popen(
        [_find_binary(), "run", "slow", "--json"],
        cwd=tmp_path,
        env={**base_env(), **datadog(agent)},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        wait_until(
            lambda: "pipeline.py:first" in agent.by_node_id(),
            "the first step's trace",
            timeout=QUICK,
            proc=proc,
        )
    finally:
        # The coordinator and its workers, as an OOM killer or `kill -9` would.
        os.killpg(proc.pid, signal.SIGKILL)
        proc.communicate(timeout=QUICK)
    assert agent.by_node_id()["pipeline.py:first"]["meta"]["barca.outcome"] == "ran"
    assert "pipeline.py:slow" not in agent.by_node_id(), "the step in flight is lost"
    assert agent.runs() == [], "the run's trace goes at its end"


KEYS = 2_100  # more than the old cap of 2,000 key spans a run


def test_every_key_of_a_partitioned_node_has_a_trace(tmp_path, agent):
    (tmp_path / "pipeline.py").write_text(
        "from barca import asset, partitions\n\n\n"
        f"@asset(partitions={{'k': partitions([str(i) for i in range({KEYS})])}})\n"
        "def wide(k: str) -> int:\n"
        "    return int(k)\n"
    )
    proc = cli(tmp_path, "get", "wide", "--json", **datadog(agent))
    assert proc.returncode == 0, proc.stderr
    # Nothing was dropped and no request failed: either would say so here.
    assert "telemetry" not in proc.stderr, proc.stderr
    keys = [s for s in agent.steps() if s["resource"] == "wide"]
    assert len(keys) == KEYS, proc.stderr
    assert {k["meta"]["barca.partition"] for k in keys} == {f"k={i}" for i in range(KEYS)}
    assert len({k["trace_id"] for k in keys}) == KEYS, "one trace per key"
    assert agent.run()["metrics"]["barca.steps.executed"] == KEYS
    assert "barca.traces.dropped" not in agent.run()["metrics"]
    # Steps that end together share a request: far fewer requests than traces.
    assert len(agent.requests) < KEYS / 2, len(agent.requests)


def test_a_slow_agent_loses_step_traces_at_the_end_of_the_run_and_the_run_says_so(tmp_path):
    """Slow, not down: the Agent answers every request, inside the 3 seconds a request has.
    The run does not wait for it, so most step traces are still queued when the run ends, and
    the end waits 2 seconds. What is left then was lost without a word."""
    (tmp_path / "pipeline.py").write_text(
        "from barca import asset, partitions\n\n\n"
        f"@asset(partitions={{'k': partitions([str(i) for i in range({KEYS})])}})\n"
        "def wide(k: str) -> int:\n"
        "    return int(k)\n"
    )
    # Only the coordinator's sending: the workers import a `ddtrace` that is not there.
    hidden = tmp_path / "no_ddtrace"
    (hidden / "ddtrace").mkdir(parents=True)
    (hidden / "ddtrace" / "__init__.py").write_text("raise ImportError('hidden by the test')\n")
    # A request carries at most 256 traces: at 2.5 seconds each, 2,100 need over 20 seconds.
    slow = FakeAgent(delay=2.5)
    try:
        proc = cli(tmp_path, "get", "wide", "--json", PYTHONPATH=str(hidden), **datadog(slow))
        assert proc.returncode == 0, proc.stderr
        assert json.loads(proc.stdout)["status"] == "success"
        said = [line for line in proc.stderr.splitlines() if "dropped" in line]
        assert len(said) == 1, proc.stderr
        run_id = json.loads(proc.stdout)["run_id"]
        head, _, tail = said[0].partition(" step traces of run ")
        assert head.startswith("[barca] warning: telemetry 'datadog' dropped "), said
        assert tail == f"{run_id}: the Agent had not taken them 2s after the run ended", said
        dropped = int(head.rsplit(" ", 1)[1])
        assert 0 < dropped <= KEYS, said

        # The run's trace is sent all the same, and counts them. (The Agent answers it after
        # barca's wait is over, so barca cannot know it arrived.)
        wait_until(lambda: slow.runs(), timeout=QUICK, what="the run's trace")
        assert slow.run()["metrics"]["barca.traces.dropped"] == dropped
        assert slow.run()["metrics"]["barca.steps.executed"] == KEYS
        # Every trace is with the Agent or counted. The request the Agent had not answered
        # when the wait ended is counted too, though the Agent may have it.
        time.sleep(3)
        received = len({s["meta"]["barca.partition"] for s in slow.steps()})
        assert KEYS <= received + dropped <= KEYS + 256, (received, dropped)
    finally:
        slow.close()


def test_a_stalled_agent_neither_fails_nor_holds_up_the_run(tmp_path):
    (tmp_path / "pipeline.py").write_text(
        "from barca import asset, partitions\n\n\n"
        "@asset(partitions={'k': partitions([str(i) for i in range(20)])})\n"
        "def wide(k: str) -> int:\n"
        "    return int(k)\n"
    )
    refresh = ("get", "wide", "--refresh-all", "--json")
    assert cli(tmp_path, *refresh).returncode == 0  # warm, untraced
    started = time.monotonic()
    baseline = cli(tmp_path, *refresh)
    untraced = time.monotonic() - started
    assert baseline.returncode == 0, baseline.stderr

    # The coordinator's sending is what is measured: ddtrace in the workers flushes before each
    # step reports, which a stalled Agent does delay (`barca docs telemetry`), so the workers
    # here import a `ddtrace` that is not there.
    hidden = tmp_path / "no_ddtrace"
    (hidden / "ddtrace").mkdir(parents=True)
    (hidden / "ddtrace" / "__init__.py").write_text("raise ImportError('hidden by the test')\n")
    stalled = FakeAgent(delay=60)
    try:
        started = time.monotonic()
        proc = cli(tmp_path, *refresh, PYTHONPATH=str(hidden), **datadog(stalled))
        traced = time.monotonic() - started
    finally:
        stalled.close()
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout)["status"] == "success"
    # The steps never wait for the Agent; the end of the run waits at most 3 seconds.
    assert traced < untraced + 4.5, (traced, untraced)
    assert proc.stderr.count("telemetry 'datadog' did not receive") == 1, proc.stderr


def test_dd_trace_sample_rate_samples_step_traces_and_never_the_run(project, agent):
    proc = cli(project, "run", "publish", "--json", **datadog(agent, DD_TRACE_SAMPLE_RATE="0"))
    assert proc.returncode == 0, proc.stderr
    # Every trace is still sent: the Agent counts a dropped one in the trace metrics.
    steps = agent.steps()
    assert len(steps) == 3
    for step in steps:
        assert step["metrics"]["_sampling_priority_v1"] == -1
        assert step["meta"]["_dd.p.dm"] == "-3"
        assert step["metrics"]["_dd.rule_psr"] == 0
    assert agent.run()["metrics"]["_sampling_priority_v1"] == 2

    proc = cli(project, "run", "publish", "--json", **datadog(agent, DD_TRACE_SAMPLE_RATE="lots"))
    assert proc.returncode == 0, proc.stderr
    assert "DD_TRACE_SAMPLE_RATE=lots is not a number from 0 to 1" in proc.stderr


def test_python_spans_follow_the_steps_sampling_decision(project, agent):
    pytest.importorskip("ddtrace")
    pytest.importorskip("msgpack")
    with (project / "pipeline.py").open("a") as f:
        f.write(TRACED)
    proc = cli(project, "run", "traced", "--json", **datadog(agent, DD_TRACE_SAMPLE_RATE="0"))
    assert proc.returncode == 0, proc.stderr
    (step,) = by_node(agent.spans()).values()
    (execution,) = [s for s in agent.python_spans if s["name"] == "barca.execute"]
    assert execution["trace_id"] == step["trace_id"]
    assert execution["metrics"]["_sampling_priority_v1"] == -1
    assert execution["meta"]["_dd.p.dm"] == "-3"


def test_a_cached_step_sends_no_trace_and_the_run_counts_it(project, agent):
    assert cli(project, "get", "report", "--json").returncode == 0
    assert agent.requests == [], "telemetry is off unless BARCA_TELEMETRY names it"

    assert cli(project, "run", "publish", "--json", **datadog(agent)).returncode == 0
    # `orders` and `report` were cached: only `publish` ran, so only it and the run are traces.
    assert len(agent.traces()) == 2
    steps = by_node(agent.spans())
    assert set(steps) == {"publish"}
    assert steps["publish"]["meta"]["barca.outcome"] == "ran"
    assert steps["publish"]["meta"]["barca.upstream"] == "pipeline.py:report"
    root = agent.run()
    assert root["metrics"]["barca.steps.cached"] == 2
    assert root["metrics"]["barca.steps.executed"] == 1
    assert root["service"] == "barca"


def test_a_failed_step_is_an_error_trace_and_the_run_names_it(project, agent):
    proc = cli(project, "run", "broken", "--json", **datadog(agent))
    assert proc.returncode == 1
    root = agent.run()
    assert root["error"] == 1 and root["meta"]["barca.status"] == "failed"
    assert root["meta"]["barca.failed_asset"] == "broken"
    assert root["meta"]["error.message"] == "broken: cannot publish"
    steps = by_node(agent.spans())
    broken = steps["broken"]
    own_trace(broken, root)
    assert broken["error"] == 1
    assert broken["meta"]["barca.outcome"] == "failed"
    assert broken["meta"]["error.type"] == "ValueError"
    assert broken["meta"]["error.message"] == "cannot publish"
    assert 'raise ValueError("cannot publish")' in broken["meta"]["error.stack"]
    assert broken["metrics"]["barca.attempts"] == 1
    assert steps["report"]["error"] == 0


def test_a_failed_step_span_lasts_from_its_first_attempt_to_its_failure(tmp_path, agent):
    (tmp_path / "pipeline.py").write_text(
        "import time\n"
        "from barca import task\n\n\n"
        "@task(timeout_seconds=1)\n"
        "def slow() -> None:\n"
        "    time.sleep(10)\n\n\n"
        "@task(retries=2)\n"
        "def flaky() -> None:\n"
        "    time.sleep(0.3)\n"
        "    raise ValueError('no')\n"
    )
    for name, low, high in (("slow", 1.0, 3.0), ("flaky", 0.6, 3.0)):
        proc = cli(tmp_path, "run", name, "--json", **datadog(agent))
        assert proc.returncode == 1, proc.stderr
        (row,) = json.loads(proc.stdout)["steps"]
        root = agent.runs()[-1]
        step = by_node(agent.spans())[name]
        assert step["meta"]["barca.outcome"] == "failed"
        # A timeout reports about its timeout; retries are inside the span.
        assert low * 1e9 <= step["duration"] <= high * 1e9, step["duration"]
        # The span covers at least the time the attempts ran (the run JSON's elapsed_seconds).
        assert step["duration"] >= row["elapsed_seconds"] * 1e9 - 5_000_000
        assert root["start"] <= step["start"]
        assert step["start"] + step["duration"] <= root["start"] + root["duration"] + 50_000_000


def test_an_unreachable_agent_warns_and_does_not_fail_the_run(project):
    proc = cli(
        project,
        "run",
        "publish",
        "--json",
        BARCA_TELEMETRY="datadog",
        DD_TRACE_AGENT_URL="http://127.0.0.1:1",
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout)["status"] == "success"
    # The first delivery that fails is reported, the step's or the run's; the rest are silent.
    assert proc.stderr.count("telemetry 'datadog' did not receive") == 1, proc.stderr
    assert "cannot reach the Datadog Agent" in proc.stderr


def test_an_agent_that_refuses_the_trace_warns(project):
    refusing = FakeAgent(status=415)
    try:
        proc = cli(project, "run", "publish", "--json", **datadog(refusing))
    finally:
        refusing.close()
    assert proc.returncode == 0, proc.stderr
    assert "the Agent answered 'HTTP/1.0 415" in proc.stderr or (
        "the Agent answered 'HTTP/1.1 415" in proc.stderr
    ), proc.stderr


def test_an_unknown_integration_name_warns(project, agent):
    proc = cli(
        project, "run", "publish", "--json", **{**datadog(agent), "BARCA_TELEMETRY": "datadog,nope"}
    )
    assert proc.returncode == 0, proc.stderr
    assert "unknown telemetry integration 'nope'" in proc.stderr
    assert len(agent.runs()) == 1


def test_scheduled_runs_under_serve_are_reported(tmp_path, agent):
    (tmp_path / "pipeline.py").write_text(
        "from barca import task, Schedule\n\n\n"
        '@task(freshness=Schedule("* * * * * *"))\n'
        "def heartbeat() -> None:\n"
        '    print("tick")\n'
    )

    def runs() -> int:
        return len(agent.runs())

    server = serve(tmp_path, **datadog(agent, DD_SERVICE="scheduler"))
    try:
        wait_until(lambda: runs() >= 2, "two ticks' traces", interval=0.25, proc=server.proc)
    finally:
        server.stop()

    roots = agent.runs()
    assert len(roots) >= 2, "each tick's run should send its own trace"
    assert len({r["trace_id"] for r in roots}) == len(roots)
    assert all(r["service"] == "scheduler" and r["resource"] == "run heartbeat" for r in roots)


def test_a_tick_run_names_every_target_and_is_triggered_by_the_schedule(tmp_path, agent):
    """A tick is one run with the scheduled node and the `Always` nodes below it (RFC-0008)."""
    (tmp_path / "pipeline.py").write_text(
        "from barca import asset, sensor, task, Schedule\n\n\n"
        '@sensor(freshness=Schedule("* * * * * *"))\n'
        "def inbox() -> tuple[bool, str]:\n"
        '    return True, "a"\n\n\n'
        '@asset(inputs={"v": inbox})\n'
        "def orders(v: str) -> dict:\n"
        '    return {"v": v}\n\n\n'
        '@task(inputs={"orders": orders})\n'
        "def send(orders: dict) -> None:\n"
        "    pass\n"
    )

    def roots():
        # A tick that comes while the first run is still going is skipped and sends a span of
        # its own (`barca.status: skipped`), which can arrive first: the run is the other one.
        return [r for r in agent.runs() if r["meta"]["barca.status"] != "skipped"]

    server = serve(tmp_path, **datadog(agent))
    try:
        wait_until(roots, "a tick's trace", interval=0.25, proc=server.proc)
    finally:
        server.stop()

    root = roots()[0]
    assert root["resource"] == "get inbox,orders,send", root
    assert root["meta"]["barca.trigger"] == "schedule", root
    assert root["meta"]["barca.job"] == "pipeline.py:inbox", root
    assert root["meta"]["barca.schedule_id"] == "pipeline.py:inbox", root


@pytest.mark.parametrize(
    "stop, exit_code, reason",
    [
        # The drain timeout puts the run back in the queue: its stopped attempt says so.
        ("timeout", 0, "server restart (requeued)"),
        # A second signal cancels it.
        ("second signal", 1, "server shutdown"),
    ],
)
def test_a_run_cancelled_by_a_stopping_server_says_why(tmp_path, agent, stop, exit_code, reason):
    """#190, #434 item 3: a run the drain did not finish is `cancelled` with a reason."""
    (tmp_path / "pipeline.py").write_text(
        "import time\nfrom pathlib import Path\nfrom barca import task\n\n\n"
        "@task()\n"
        "def slow() -> None:\n"
        '    Path("started").write_text("")\n'
        "    time.sleep(60)\n"
    )
    drain = ["--drain-timeout", "0"] if stop == "timeout" else []
    server = serve(tmp_path, "--no-schedule", *drain, **datadog(agent))
    try:
        assert server.request("POST", "/run/slow")[0] == 200
        wait_until(lambda: (tmp_path / "started").exists(), "the step to start", proc=server.proc)
        server.send(signal.SIGTERM)
        if stop == "second signal":
            server.wait(
                "the drain to start",
                lambda: server.request("GET", "/health")[1]["status"] == "draining",
            )
            server.send(signal.SIGINT)
        code = server.exited(QUICK)
    finally:
        server.kill()
    err = server.stderr
    assert code == exit_code, err

    roots = agent.runs()
    assert len(roots) == 1, roots
    assert roots[0]["meta"]["barca.status"] == "cancelled", roots[0]
    assert roots[0]["meta"]["barca.reason"] == reason, roots[0]


def serve_for(tmp_path: Path, seconds: float, env: dict[str, str], until=None):
    """Run `barca serve` on a scheduled pipeline; stop it after `seconds` or once `until()`."""
    server = serve(tmp_path, **env)
    try:
        if until is None:
            time.sleep(seconds)  # a fixed wait: the ticks of these seconds are the scenario
        else:
            wait_until(until, "the server's traces", timeout=seconds, interval=0.25)
    finally:
        server.stop()
    return server.proc.returncode, server.stdout, server.stderr


SCHEDULED = (
    "from barca import asset, task, Schedule\n\n\n"
    "@asset()\n"
    "def orders() -> dict:\n"
    '    return {"rows": 3}\n\n\n'
    '@task(inputs={"orders": orders}, freshness=Schedule("* * * * * *"))\n'
    "def heartbeat(orders: dict) -> None:\n"
    '    print("tick", orders["rows"])\n'
)


def test_barca_log_json_under_serve_writes_json_lines_joined_to_the_trace(tmp_path, agent):
    (tmp_path / "pipeline.py").write_text(SCHEDULED)

    def two_runs():
        return len(agent.runs()) >= 2

    code, out, err = serve_for(
        tmp_path, 60, {"BARCA_LOG": "json", **datadog(agent)}, until=two_runs
    )
    assert code == 0, err
    # Every line on stdout is one JSON object; barca writes none of its lines to stderr.
    lines = [json.loads(line) for line in out.splitlines()]
    assert "[barca]" not in err, err
    for line in lines:
        assert set(line) <= {"ts", "level", "msg", "run_id", "node", "dd.trace_id", "dd.span_id"}
        assert line["level"] in ("info", "warning", "error"), line
        assert line["ts"].endswith("Z"), line
        assert not line["msg"].startswith("[barca]"), line
    assert any(line["msg"].startswith("serving on http://") for line in lines)
    # The worker's own notice is a line too, without a run.
    assert any(line["msg"].startswith("importing ") for line in lines), lines

    roots = {s["meta"]["barca.run_id"]: s for s in agent.runs()}
    steps = {(s["meta"]["barca.run_id"], s["meta"]["barca.node_id"]): s for s in agent.steps()}
    # The task's print() is an info line with its run and node, joined to the step's span.
    ticks = [line for line in lines if line["msg"] == "tick 3"]
    assert ticks, lines
    joined = [t for t in ticks if t["run_id"] in roots]
    assert joined, (ticks, list(roots))
    for tick in joined:
        assert tick["level"] == "info"
        assert tick["node"] == "pipeline.py:heartbeat"
        # The step's own trace, at its root span.
        span = steps[(tick["run_id"], "pipeline.py:heartbeat")]
        assert "parent_id" not in span
        assert tick["dd.trace_id"] == str(span["trace_id"])
        assert tick["dd.span_id"] == str(span["span_id"])
        assert tick["dd.trace_id"] != str(roots[tick["run_id"]]["trace_id"])
    # A step line names its node; the end-of-run line is joined to the run's trace.
    run_id = joined[0]["run_id"]
    of_run = [line for line in lines if line.get("run_id") == run_id]
    done = [line for line in of_run if "steps | done in" in line["msg"]]
    assert len(done) == 1 and "node" not in done[0], of_run
    assert done[0]["dd.trace_id"] == str(roots[run_id]["trace_id"])
    assert done[0]["dd.span_id"] == str(roots[run_id]["span_id"])
    completed = [line for line in of_run if line["msg"].startswith("step:pipeline.py:heartbeat ")]
    assert completed and completed[0]["node"] == "pipeline.py:heartbeat", of_run
    scheduled = [line for line in lines if line["msg"].startswith("scheduled run ")]
    assert scheduled and scheduled[0]["node"] == "pipeline.py:heartbeat"


def test_barca_log_json_without_telemetry_has_no_trace_ids(tmp_path):
    (tmp_path / "pipeline.py").write_text(SCHEDULED)
    code, out, err = serve_for(tmp_path, 4, {"BARCA_LOG": "json"})
    assert code == 0, err
    lines = [json.loads(line) for line in out.splitlines()]
    ticks = [line for line in lines if line["msg"] == "tick 3"]
    assert ticks, lines
    assert all("dd.trace_id" not in line and "dd.span_id" not in line for line in lines)
    assert all(t["run_id"] and t["node"] == "pipeline.py:heartbeat" for t in ticks)


def test_without_barca_log_serve_writes_text_lines_to_stderr(tmp_path):
    (tmp_path / "pipeline.py").write_text(SCHEDULED)
    code, out, err = serve_for(tmp_path, 3, {})
    assert code == 0, err
    assert out == ""
    assert "[barca] serving on http://" in err
    # Captured task output is kept with the run (`barca logs`), not written by serve.
    assert "tick 3" not in err


def test_barca_log_on_another_command_is_a_warning_and_changes_nothing(project):
    plain = cli(project, "get", "orders", "pipeline.py", "--json")
    proc = cli(project, "get", "orders", "pipeline.py", "--json", BARCA_LOG="json")
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout).keys() == json.loads(plain.stdout).keys()
    assert (
        "[barca] warning: BARCA_LOG applies to barca serve only; this command writes its usual "
        "lines" in proc.stderr
    )
    assert '"ts"' not in proc.stderr + proc.stdout


def test_barca_log_with_an_unknown_value_is_a_usage_error_for_serve(project):
    proc = cli(project, "serve", "pipeline.py", BARCA_LOG="yaml")
    assert proc.returncode == 2
    assert "BARCA_LOG=yaml is not a log format" in proc.stderr
    assert proc.stdout == ""


@pytest.mark.parametrize("value", ["false", "False", "0", "", "no", "off"])
def test_dd_trace_enabled_false_switches_datadog_off_silently(project, agent, value):
    proc = cli(project, "run", "publish", "--json", **datadog(agent, DD_TRACE_ENABLED=value))
    assert proc.returncode == 0, proc.stderr
    assert agent.requests == []
    assert "telemetry" not in proc.stderr, proc.stderr


def test_dd_trace_enabled_true_sends(project, agent):
    proc = cli(project, "run", "publish", "--json", **datadog(agent, DD_TRACE_ENABLED="true"))
    assert proc.returncode == 0, proc.stderr
    assert len(agent.runs()) == 1


def test_under_serve_a_delivery_failure_is_reported_once_until_it_recovers(tmp_path):
    (tmp_path / "pipeline.py").write_text(
        "from barca import task, Schedule\n\n\n"
        '@task(freshness=Schedule("* * * * * *"))\n'
        "def heartbeat() -> None:\n"
        "    pass\n"
    )
    agent_port = helpers.free_port()
    server = serve(
        tmp_path, BARCA_TELEMETRY="datadog", DD_TRACE_AGENT_URL=f"http://127.0.0.1:{agent_port}"
    )
    try:
        wait_until(
            lambda: server.stderr.count("scheduled run") >= 3, "three ticks", proc=server.proc
        )
    finally:
        server.stop()
    err = server.stderr

    assert err.count("scheduled run") >= 3, err
    # Once for the streak, whether the first delivery to fail was a step's or the run's.
    assert err.count("telemetry 'datadog' did not receive") == 1, err


def test_cli_aliases_group_under_the_same_job(project, agent):
    for target in ("publish", "pipeline.py:publish"):
        proc = cli(project, "run", target, "--json", **datadog(agent))
        assert proc.returncode == 0, proc.stderr
        root = agent.runs()[-1]
        assert root["resource"] == "run publish"
        assert root["meta"]["barca.target"] == target
        assert all(s["meta"]["barca.job"] == "pipeline.py:publish" for s in agent.spans())
    assert len(agent.runs()) == 2
    assert len({s["trace_id"] for s in agent.spans()}) == len(agent.spans()), (
        "every step of every run is a trace of its own"
    )


TRACED = """

@task()
def traced():
    import sqlite3
    from ddtrace import tracer
    with tracer.trace("user.work"):
        sqlite3.connect(":memory:").execute("select 1").fetchall()
"""


def test_python_calls_are_children_of_the_step_in_one_service(project, agent):
    pytest.importorskip("ddtrace")
    pytest.importorskip("msgpack")
    # A user-created span, and an instrumented library call that is opted in.
    with (project / "pipeline.py").open("a") as f:
        f.write(TRACED)
    proc = cli(
        project,
        "run",
        "traced",
        "--json",
        **datadog(agent, DD_SERVICE="jobs", DD_TRACE_SQLITE3_ENABLED="true", DD_ENV="prod"),
    )
    assert proc.returncode == 0, proc.stderr
    root = agent.run()
    (step,) = by_node(agent.spans()).values()
    (execution,) = [s for s in agent.python_spans if s["name"] == "barca.execute"]
    (user,) = [s for s in agent.python_spans if s["name"] == "user.work"]
    sql = [s for s in agent.python_spans if s["name"] == "sqlite.query"]
    assert sql, agent.python_spans
    assert execution["resource"] == "traced"
    assert execution["type"] == "worker"
    # The Python call is a child of the step's root span, in the step's own trace.
    assert execution["parent_id"] == step["span_id"]
    assert execution["trace_id"] == step["trace_id"] != root["trace_id"]
    assert execution["meta"]["component"] == "python"
    assert execution["meta"]["span.kind"] == "internal"
    assert execution["meta"]["barca.asset"] == "traced"
    assert execution["meta"]["barca.node_id"] == "pipeline.py:traced"
    assert execution["meta"]["barca.job"] == "pipeline.py:traced"
    assert execution["meta"]["barca.version"] == root["meta"]["barca.version"]
    assert execution["meta"]["env"] == "prod"
    # One 128-bit trace: the upper half travels as _dd.p.tid, as on the step's root.
    assert execution["meta"]["_dd.p.tid"] == step["meta"]["_dd.p.tid"]
    assert user["parent_id"] == execution["span_id"]
    assert all(s["parent_id"] == user["span_id"] for s in sql)
    assert all(s["trace_id"] == step["trace_id"] for s in agent.python_spans)
    # One service: barca's spans, the user's and the library's.
    assert {s["service"] for s in agent.python_spans} == {"jobs"}
    assert root["service"] == "jobs"


def test_library_spans_are_off_unless_opted_in(project, agent):
    pytest.importorskip("ddtrace")
    pytest.importorskip("msgpack")
    with (project / "pipeline.py").open("a") as f:
        f.write(TRACED)
    proc = cli(project, "run", "traced", "--json", **datadog(agent))
    assert proc.returncode == 0, proc.stderr
    names = {s["name"] for s in agent.python_spans}
    assert {"barca.execute", "user.work"} <= names
    assert "sqlite.query" not in names

    for opt_in in ({"BARCA_TRACE_LIBRARIES": "1"}, {"DD_PATCH_MODULES": "sqlite3:true"}):
        agent.python_spans.clear()
        proc = cli(project, "run", "traced", "--json", **datadog(agent, **opt_in))
        assert proc.returncode == 0, proc.stderr
        sql = [s for s in agent.python_spans if s["name"] == "sqlite.query"]
        assert sql, (opt_in, agent.python_spans)
        assert {s["service"] for s in sql} == {"barca"}, opt_in


def test_python_failure_is_delivered_before_worker_is_replaced(project, agent):
    pytest.importorskip("ddtrace")
    pytest.importorskip("msgpack")
    proc = cli(project, "run", "broken", "--json", **datadog(agent))
    assert proc.returncode == 1, proc.stderr
    spans = [s for s in agent.python_spans if s["name"] == "barca.execute"]
    (failed,) = [s for s in spans if s["meta"]["barca.node_id"] == "pipeline.py:broken"]
    assert failed["error"] == 1
    assert failed["meta"]["error.type"].endswith("ValueError")
    assert failed["meta"]["error.message"] == "cannot publish"
    root = agent.run()
    steps = agent.by_node_id()
    # Each Python call is in its own step's trace, and every trace is this run's.
    assert all(s["trace_id"] == steps[s["meta"]["barca.node_id"]]["trace_id"] for s in spans)
    assert all(s["meta"]["barca.run_id"] == root["meta"]["barca.run_id"] for s in spans)


def test_retry_attempts_keep_the_same_job_trace(project, agent):
    pytest.importorskip("ddtrace")
    pytest.importorskip("msgpack")
    with (project / "pipeline.py").open("a") as f:
        f.write("""

@task(retries=2)
def retrying():
    from pathlib import Path
    marker = Path("attempted")
    if not marker.exists():
        marker.touch()
        raise ValueError("try again")
    return "done"
""")
    proc = cli(project, "run", "retrying", "--json", **datadog(agent))
    assert proc.returncode == 0, proc.stderr
    executions = [s for s in agent.python_spans if s["name"] == "barca.execute"]
    assert len(executions) == 2
    assert sorted(s["metrics"]["barca.attempt"] for s in executions) == [1, 2]
    assert sorted(s.get("error", 0) for s in executions) == [0, 1]
    (step,) = by_node(agent.spans()).values()
    # Both attempts are in the step's one trace, under its root span.
    assert all(s["trace_id"] == step["trace_id"] for s in executions)
    assert all(s["parent_id"] == step["span_id"] for s in executions)
    assert len({s["span_id"] for s in executions}) == 2
    assert step["metrics"]["barca.attempts"] == 2


def test_parallel_python_calls_have_a_reported_parent(project, agent):
    pytest.importorskip("ddtrace")
    pytest.importorskip("msgpack")
    with (project / "pipeline.py").open("a") as f:
        f.write("""

@task()
def child():
    from ddtrace import tracer
    with tracer.trace("child.work"):
        return 1

@task()
def fanout():
    from functools import partial
    from barca import parallel
    return parallel(partial(child), partial(child))
""")
    proc = cli(project, "run", "fanout", "--json", **datadog(agent))
    assert proc.returncode == 0, proc.stderr
    root = agent.run()
    (step,) = by_node(agent.spans()).values()
    # parallel() children have no trace of their own: they join the calling step's.
    assert all(s["trace_id"] == step["trace_id"] for s in agent.python_spans)
    # This run's spans only, each once (see FakeAgent): the caller and its two children.
    run_id = root["meta"]["barca.run_id"]
    spans = [s for s in agent.python_spans if s["meta"].get("barca.run_id") == run_id]
    executions = [s for s in spans if s["name"] == "barca.execute"]
    assert len(executions) == 3, agent.python_spans
    assert all(s["parent_id"] == step["span_id"] for s in executions)
    assert all(s["resource"] == "fanout" for s in executions)
    children = [s for s in agent.python_spans if s["name"] == "child.work"]
    assert len(children) == 2
    assert all(s["parent_id"] in {e["span_id"] for e in executions} for s in children)


def test_disabled_tracing_sends_no_python_executions(project, agent):
    proc = cli(project, "run", "publish", "--json", **datadog(agent, DD_TRACE_ENABLED="false"))
    assert proc.returncode == 0, proc.stderr
    assert agent.requests == []
    assert agent.python_spans == []


class DogStatsD:
    """A UDP listener standing in for the Agent's DogStatsD port."""

    def __init__(self):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.settimeout(0.1)
        self.url = f"udp://127.0.0.1:{self.sock.getsockname()[1]}"
        self.packets: list[str] = []

    def drain(self) -> list[str]:
        while True:
            try:
                self.packets.append(self.sock.recv(65535).decode())
            except OSError:
                return self.packets

    def gauges(self) -> list[tuple[str, float, dict[str, str]]]:
        """`(name, value, tags)` of every gauge received, in order."""
        out = []
        for packet in self.drain():
            if packet.startswith("_e{"):
                continue
            head, _, rest = packet.partition("|g")
            name, _, value = head.partition(":")
            tags = dict(t.split(":", 1) for t in rest.removeprefix("|#").split(",") if t)
            out.append((name, float(value), tags))
        return out


@pytest.fixture
def dogstatsd():
    listener = DogStatsD()
    yield listener
    listener.sock.close()


@pytest.mark.parametrize("mode", ["enabled", "unconfigured", "disabled"])
def test_idle_serve_lifecycle_is_metrics_not_traces(tmp_path, agent, dogstatsd, mode):
    (tmp_path / "pipeline.py").write_text(
        'raise RuntimeError("idle telemetry must not import this module")\n'
    )
    enabled = mode == "enabled"
    statsd = {"DD_DOGSTATSD_URL": dogstatsd.url, "DD_ENV": "prod", "DD_SERVICE": "jobs"}
    options = (
        datadog(agent, **statsd, **({"DD_TRACE_ENABLED": "false"} if mode == "disabled" else {}))
        if mode != "unconfigured"
        else {"DD_TRACE_AGENT_URL": agent.url, **statsd}
    )
    server = serve(tmp_path, "--no-schedule", **options)
    try:
        if enabled:
            wait_until(dogstatsd.drain, "idle start should be visible without a run", timeout=20)
        else:
            time.sleep(0.2)  # a fixed wait: nothing may arrive from an idle server
    finally:
        code = server.stop(timeout=QUICK)
    stderr = server.stderr
    assert code == 0, stderr
    assert not (tmp_path / ".barca" / "metadata.db").exists()
    # No lifecycle traces, whatever the mode.
    assert agent.requests == []
    gauges = dogstatsd.gauges()
    if not enabled:
        assert gauges == [] and dogstatsd.packets == []
        return
    up = [(value, tags) for name, value, tags in gauges if name == "barca.serve.up"]
    assert [value for value, _ in up] == [1.0, 0.0], gauges
    tags = up[0][1]
    assert tags["service"] == "jobs" and tags["env"] == "prod"
    assert tags["barca.version"] and tags["barca.project"] == tmp_path.name
    assert tags["barca.scheduling"] == "false"
    files = [value for name, value, _ in gauges if name == "barca.serve.files"]
    assert files == [1.0, 1.0]
    assert [v for n, v, _ in gauges if n == "barca.serve.schedules"] == [0.0, 0.0]
    events = [p for p in dogstatsd.packets if p.startswith("_e{")]
    assert len(events) == 2
    assert ":barca serve started|" in events[0] and ":barca serve stopped|" in events[1]
    # Nothing that names a run, a source file or an address.
    assert not any("pipeline.py" in p or "run_id" in p for p in dogstatsd.packets)


def test_failed_listener_bind_does_not_export_start(tmp_path, agent, dogstatsd):
    (tmp_path / "pipeline.py").write_text("raise RuntimeError('not imported')\n")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        sock.listen()
        result = cli(
            tmp_path,
            "serve",
            "pipeline.py",
            "--no-schedule",
            "--port",
            str(sock.getsockname()[1]),
            **datadog(agent, DD_DOGSTATSD_URL=dogstatsd.url),
        )
    assert result.returncode != 0
    assert agent.requests == []
    assert dogstatsd.drain() == []


def test_stalled_idle_export_does_not_delay_readiness_or_shutdown(tmp_path):
    (tmp_path / "pipeline.py").write_text("raise RuntimeError('not imported')\n")
    # The intake accepts TCP connections but never answers HTTP. A second
    # connection for stop can enter the backlog without a serving thread.
    with socket.socket() as intake:
        intake.bind(("127.0.0.1", 0))
        intake.listen(8)
        # Readiness within two seconds, or the Agent delivery delayed it.
        server = Serve(
            tmp_path,
            "--no-schedule",
            env={
                **base_env(),
                "BARCA_TELEMETRY": "datadog",
                "DD_TRACE_AGENT_URL": f"http://127.0.0.1:{intake.getsockname()[1]}",
            },
            timeout=2,
        )
        started = time.monotonic()
        server.send(signal.SIGTERM)
        try:
            code = server.exited(5)
        except subprocess.TimeoutExpired:
            server.kill()
            pytest.fail("stalled Agent prevented bounded shutdown")
        assert time.monotonic() - started < 5
        assert code == 0, server.stderr
        assert not (tmp_path / ".barca" / "metadata.db").exists()


SHOP = """
import sqlite3

from barca import asset, collect, group, partitions, task


@asset()
def orders() -> dict:
    return {"rows": 3}


@asset(inputs={"orders": orders}, partitions={"region": partitions(["emea", "amer", "apac"])})
def regional(region: str, orders: dict) -> dict:
    if region == "apac":
        raise ValueError(f"no data for {region}")
    sqlite3.connect(":memory:").execute("select 1").fetchall()
    return {"region": region, "rows": orders["rows"]}


@asset(inputs={"orders": orders})
def daily_revenue(orders: dict) -> int:
    return orders["rows"] * 10


@task(inputs={"revenue": daily_revenue})
def publish(revenue: int) -> None:
    print("revenue", revenue)


@task(inputs={"regional": collect(regional)})
def report(regional: list) -> None:
    print(regional)


sales = group("Sales", members=[orders, daily_revenue, publish], output=daily_revenue)
company = group("Company", members=[sales], output=sales)
"""


def tree(spans: list[dict]) -> list[str]:
    """The traces as indented `name resource {key tags}` lines, roots and siblings sorted."""
    children: dict[int, list[dict]] = {}
    ids = {s["span_id"] for s in spans}
    roots = []
    for s in spans:
        parent = s.get("parent_id") or 0
        if parent in ids:
            children.setdefault(parent, []).append(s)
        else:
            roots.append(s)
    keys = (
        "barca.partition",
        "barca.group",
        "barca.outcome",
        "barca.status",
        "barca.failed_asset",
        "error.type",
        "error.message",
        "component",
    )
    roots.sort(key=lambda r: (r["name"], r["resource"], r["meta"].get("barca.partition", "")))
    lines: list[str] = []

    def walk(span: dict, depth: int) -> None:
        tags = {k: span["meta"][k] for k in keys if k in span["meta"]}
        tags.update({k: int(v) for k, v in span["metrics"].items() if k.startswith("barca.steps.")})
        lines.append(
            f"{'  ' * depth}{span['name']} [{span['resource']}] service={span['service']} "
            f"type={span.get('type')} error={span.get('error', 0)} {json.dumps(tags, sort_keys=True)}"
        )
        for child in sorted(
            children.get(span["span_id"], []),
            key=lambda c: (c["name"], c["resource"], c["meta"].get("barca.partition", "")),
        ):
            walk(child, depth + 1)

    for root in roots:
        walk(root, 0)
    return lines


def test_a_pipeline_is_a_trace_per_step_with_groups_partitions_and_the_failure(tmp_path, agent):
    (tmp_path / "pipeline.py").write_text(SHOP)
    proc = cli(tmp_path, "run", "report,publish", "--json", **datadog(agent))
    assert proc.returncode == 1, proc.stderr
    root = agent.run()
    assert root["resource"] == "run publish,report"
    assert root["meta"]["barca.failed_asset"] == "regional"
    assert root["meta"]["error.message"] == "regional[region=apac]: no data for apac"
    assert root["metrics"]["barca.steps.failed"] == 1
    assert root["metrics"]["barca.steps.skipped"] == 1
    # Three plain steps, three keys of `regional`, and the run: seven traces. The skipped
    # `report` has none.
    assert len(agent.traces()) == 7
    steps = agent.by_node_id()
    assert steps["pipeline.py:orders"]["meta"]["barca.group"] == "Company/Sales"
    assert steps["pipeline.py:publish"]["meta"]["barca.group"] == "Company/Sales"
    assert "pipeline.py:report" not in steps
    keys = [s for s in agent.steps() if s["resource"] == "regional"]
    assert {k["meta"]["barca.partition"] for k in keys} == {
        "region=emea",
        "region=amer",
        "region=apac",
    }
    assert {k["meta"]["barca.node_id"] for k in keys} == {
        f"pipeline.py:regional[region={r}]" for r in ("emea", "amer", "apac")
    }
    for key in keys:
        own_trace(key, root)
        assert "barca.group" not in key["meta"]
        assert key["metrics"]["barca.attempts"] == 1
    assert len({k["trace_id"] for k in keys}) == 3, "one trace per key"
    apac = steps["pipeline.py:regional[region=apac]"]
    assert apac["error"] == 1 and apac["meta"]["barca.outcome"] == "failed"
    assert apac["meta"]["error.message"] == "no data for apac"
    assert all(k["error"] == 0 for k in keys if k is not apac)


def find_test_agent() -> str | None:
    """`ddapm-test-agent` (the `test` extra installs it): named, beside this Python, or on PATH."""
    import shutil
    import sys

    beside = Path(sys.executable).parent / "ddapm-test-agent"
    if os.environ.get("BARCA_DD_TEST_AGENT"):
        return os.environ["BARCA_DD_TEST_AGENT"]
    return str(beside) if beside.exists() else shutil.which("ddapm-test-agent")


SNAPSHOT = Path(__file__).parent / "snapshots" / "datadog" / "shop_trace.txt"


def test_a_pipeline_trace_passes_the_datadog_test_agent(tmp_path):
    """Datadog's APM test agent checks the payloads' format; the trace tree is a snapshot.

    Set BARCA_UPDATE_SNAPSHOTS=1 to rewrite the snapshot after a deliberate change.
    """
    pytest.importorskip("ddtrace")
    executable = find_test_agent()
    if executable is None:
        pytest.skip("ddapm-test-agent is not installed (pip install ddapm-test-agent)")
    port, otlp_http, otlp_grpc = (helpers.free_port() for _ in range(3))
    test_agent = subprocess.Popen(
        [
            executable,
            "--port",
            str(port),
            "--otlp-http-port",
            str(otlp_http),
            "--otlp-grpc-port",
            str(otlp_grpc),
            # Keep check results for /test/trace_check/* instead of only refusing a payload.
            "--pool-trace-check-failures",
            "true",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    url = f"http://127.0.0.1:{port}"

    def get(path: str):
        with urllib.request.urlopen(url + path, timeout=5) as response:
            return response.status, response.read().decode()

    def up() -> bool:
        try:
            get("/info")
        except OSError:
            return False
        return True

    try:
        wait_until(up, "the test agent to start", timeout=30, interval=0.1, proc=test_agent)
        (tmp_path / "pipeline.py").write_text(SHOP)
        proc = cli(
            tmp_path,
            "run",
            "report,publish",
            "--json",
            BARCA_TELEMETRY="datadog",
            DD_TRACE_AGENT_URL=url,
            DD_ENV="test",
            DD_TRACE_SQLITE3_ENABLED="true",
            DD_INSTRUMENTATION_TELEMETRY_ENABLED="false",
            DD_REMOTE_CONFIGURATION_ENABLED="false",
        )
        assert proc.returncode == 1, proc.stderr

        # Python spans are flushed before each step reports; give the agent a moment. Seven
        # coordinator spans, six Python executions and two sqlite queries.
        def flushed():
            _, body = get("/test/traces")
            spans = json.loads(body)
            return spans if sum(len(t) for t in spans) >= 15 else None

        traces = wait_until(flushed, "the spans to reach the agent", timeout=30, interval=0.2)
        # The agent answers a payload that fails a check with 400, which barca would report.
        assert "telemetry" not in proc.stderr, proc.stderr
        # Pooled check failures make this answer 400, which urlopen raises.
        status, failures = get("/test/trace_check/failures?return_all=true")
        assert status == 200, failures
    finally:
        test_agent.terminate()
        test_agent.communicate(timeout=QUICK)

    # Six steps and the run, the Python spans inside their steps' traces.
    assert len(traces) == 7, [sorted(s["name"] for s in t) for t in traces]
    lines = tree([span for trace in traces for span in trace])
    if os.environ.get("BARCA_UPDATE_SNAPSHOTS"):
        SNAPSHOT.parent.mkdir(parents=True, exist_ok=True)
        SNAPSHOT.write_text("\n".join(lines) + "\n")
    assert lines == SNAPSHOT.read_text().splitlines()


def trace_hex(span: dict) -> str:
    """A step span's 128-bit trace id as the run detail serves it: `_dd.p.tid` then the low half."""
    return f"{span['meta']['_dd.p.tid']}{span['trace_id']:016x}"


def test_trace_ids_are_recorded_with_the_steps_and_served_to_the_ui(project, agent):
    proc = cli(project, "run", "broken", "--json", **datadog(agent))
    assert proc.returncode == 1, proc.stderr
    run_id = json.loads(proc.stdout)["run_id"]
    sent = agent.by_node_id()
    assert set(sent) == {"pipeline.py:orders", "pipeline.py:report", "pipeline.py:broken"}

    # The CLI's history lists each step's trace, without Datadog switched on in this shell.
    history = cli(project, "history", run_id, "--json")
    assert history.returncode == 0, history.stderr
    steps = {s["node_id"]: s for s in json.loads(history.stdout)["steps"]}
    for node_id, span in sent.items():
        assert steps[node_id]["trace_id"] == trace_hex(span), node_id
        assert steps[node_id]["span_id"] == str(span["span_id"])
    assert steps["pipeline.py:broken"]["status"] == "failed"

    # A server with only the site configured serves the ids and where they open.
    (project / "barca.toml").write_text('[telemetry]\ndatadog_site = "datadoghq.eu"\n')
    with serve(project) as server:
        project_info = server.get("/project")
        assert project_info["telemetry"] == {"datadog_url": "https://app.datadoghq.eu"}
        detail = server.get(f"/runs/{run_id}")
        served = {s["node_id"]: s for s in detail["steps"]}
        assert served["pipeline.py:broken"]["trace_id"] == trace_hex(sent["pipeline.py:broken"])
    with serve(project, DD_SITE="us3.datadoghq.com") as server:
        assert server.get("/project")["telemetry"]["datadog_url"] == "https://us3.datadoghq.com"


def test_an_untraced_run_has_no_trace_ids_and_no_datadog_url(project):
    proc = cli(project, "run", "publish", "--json")
    assert proc.returncode == 0, proc.stderr
    run_id = json.loads(proc.stdout)["run_id"]
    history = json.loads(cli(project, "history", run_id, "--json").stdout)
    assert all("trace_id" not in s and "span_id" not in s for s in history["steps"])
    with serve(project) as server:
        assert server.get("/project")["telemetry"] == {"datadog_url": None}
        detail = server.get(f"/runs/{run_id}")
        assert all("trace_id" not in s for s in detail["steps"])


def test_a_datadog_site_that_is_not_a_host_stops_serve(project):
    (project / "barca.toml").write_text('[telemetry]\ndatadog_site = "https://x/y"\n')
    proc = subprocess.run(
        [_find_binary(), "serve", "pipeline.py", "--port", "0"],
        cwd=project,
        env=base_env(),
        capture_output=True,
        text=True,
        timeout=RUN,
    )
    assert proc.returncode == 2, proc.stderr
    assert "[telemetry] datadog_site" in proc.stderr
