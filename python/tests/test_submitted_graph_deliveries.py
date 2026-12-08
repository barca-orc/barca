"""#1304's conformance scenario: the same deliveries pipeline written as decorated Python and
submitted as a graph, taken through the same requests on two servers. The two must call the
same functions with the same keys and return the same values.

`BARCA_SCENARIO_KEYS` sets how many deliveries the scenario starts with (default 200).
"""

import json
import os

import pytest

import barca

from .served import Serve
from .test_submitted_graphs import document, make_project, node, request, submit

KEYS = int(os.environ.get("BARCA_SCENARIO_KEYS", "200"))
BATCH = 64

# The bodies both projects share. `calls.log` records what ran, one line a call.
BODIES = {
    "manifest": """
def manifest():
    return json.loads(Path("deliveries.json").read_text())
""",
    "decode": """
def decode(delivery: str, revision: str):
    log("decode", delivery)
    return {"delivery": delivery, "revision": revision}
""",
    "score": """
def score(delivery: list[str], decode: dict):
    log("score", *delivery)
    return {key: f"{key}:{decode[key]['revision']}" for key in delivery}
""",
    "summary": """
def summary(scores: list):
    log("summary")
    return sorted(scores)
""",
    "publish": """
def publish(summary: list):
    log("publish", str(len(summary)))
    return len(summary)
""",
}

PRELUDE = """
import json
from pathlib import Path


def log(*words):
    with open("calls.log", "a") as out:
        out.write(" ".join(words) + "\\n")
"""


def decorated(batch):
    decorators = {
        "manifest": "@sensor()",
        "decode": '@asset(inputs={"revision": manifest},'
        ' partitions={"delivery": partitions_from(manifest)})',
        "score": f'@asset(partitions={{"delivery": partitions_from(decode)}}, batch={batch})',
        "summary": '@asset(inputs={"scores": collect(score)})',
        "publish": '@task(inputs={"summary": summary})',
    }
    imports = "from barca import asset, collect, partitions_from, sensor, task\n"
    return (
        imports
        + PRELUDE
        + "".join(f"\n\n{decorators[name]}{body}" for name, body in BODIES.items())
    )


def graph(batch, schedule=None):
    delivery = {"delivery": {"type": "source", "node": "manifest"}}
    sensor = node("manifest", kind="sensor")
    if schedule:
        sensor["freshness"] = {"type": "Schedule", "value": schedule}
    return document(
        "deliveries",
        sensor,
        node(
            "decode",
            inputs={"revision": {"node": "manifest", "mode": "keyed"}},
            partitions=delivery,
        ),
        node(
            "score",
            inputs={"decode": {"node": "decode"}},
            partitions={"delivery": {"type": "inherited", "node": "decode"}},
            batch={"type": "size", "size": batch},
        ),
        node("summary", inputs={"scores": {"node": "score", "mode": "collect"}}),
        node("publish", kind="task", inputs={"summary": {"node": "summary"}}),
    )


class Deliveries:
    """One of the two projects and its server."""

    def __init__(self, root, submitted: bool):
        self.root = root
        self.submitted = submitted
        if submitted:
            make_project(root, ops=PRELUDE + "".join(BODIES.values()))
            self.files = ("ops.py",)
        else:
            make_project(root, toml="", pipeline=decorated(BATCH))
            self.files = ("pipeline.py",)
        self.server = None

    def start(self):
        self.server = Serve(self.root, files=self.files, env=None)
        if self.submitted:
            submit(self.server, graph(BATCH))

    def restart(self):
        self.server.stop()
        self.server = Serve(self.root, files=self.files)

    def batch(self, size):
        if self.submitted:
            submit(self.server, graph(size))
        else:
            (self.root / "pipeline.py").write_text(decorated(size))

    def deliveries(self, content: dict):
        (self.root / "deliveries.json").write_text(json.dumps(content))

    def calls(self):
        """What ran since the last time, sorted (calls run in parallel)."""
        log = self.root / "calls.log"
        lines = log.read_text().splitlines() if log.exists() else []
        log.write_text("")
        return sorted(lines)

    def get(self, target, **options):
        return barca.get(target, server=self.server.url, **options)

    def publish(self):
        return barca.run("publish", server=self.server.url)


def expected(content):
    return sorted(f"{key}:{revision}" for key, revision in content.items())


def scenario(project: Deliveries):
    """The six steps. Returns what each one called, for comparison across projects."""
    called = {}
    content = {f"d{i:06}": "r1" for i in range(KEYS)} | {"A": "r1", "B": "r1"}
    keys = sorted(content)

    # 1. The first request computes every current delivery.
    project.deliveries(content)
    assert project.get("summary") == expected(content)
    called["first"] = first = project.calls()
    assert [c for c in first if c.startswith("decode ")] == [f"decode {k}" for k in keys]
    assert sorted(k for c in first if c.startswith("score ") for k in c.split()[1:]) == keys
    assert first.count("summary") == 1

    # 2. The sensor is read again, finds the same content and everything is reused.
    assert project.get("summary") == expected(content)
    called["unchanged"] = project.calls()
    assert called["unchanged"] == []

    # 3. Change A, remove B, add C.
    content["A"] = "r2"
    del content["B"]
    content["C"] = "r1"
    project.deliveries(content)
    assert project.get("summary") == expected(content)
    called["changed"] = project.calls()
    assert [c for c in called["changed"] if c.startswith("decode ")] == ["decode A", "decode C"]
    scored = sorted(k for c in called["changed"] if c.startswith("score ") for k in c.split()[1:])
    assert scored == ["A", "C"]
    assert "summary" in called["changed"]
    runs = project.server.get("/runs?limit=100")["runs"]
    history = [
        step["node_id"]
        for run in runs
        for step in project.server.get(f"/runs/{run['run_id']}?all=true")["steps"]
    ]
    assert any("delivery=B" in step for step in history), "B stays in history"

    project.restart()

    # 4. Revert A: its earlier result is read again, not recomputed.
    content["A"] = "r1"
    project.deliveries(content)
    assert project.get("summary") == expected(content)
    called["reverted"] = project.calls()
    assert not [c for c in called["reverted"] if c.startswith(("decode", "score"))]

    # 5. A new batch size keeps every result, and groups the keys that do run.
    project.batch(1)
    assert project.get("score", partition="delivery=C") == {"delivery=C": "C:r1"}
    called["one_key"] = project.calls()
    assert called["one_key"] == []
    content["A"] = "r3"
    content["C"] = "r3"
    project.deliveries(content)
    assert project.get("summary") == expected(content)
    called["rebatched"] = project.calls()
    assert [c for c in called["rebatched"] if c.startswith("score ")] == ["score A", "score C"]

    # 6. A task runs each time it is asked; the summary it reads is reused.
    assert project.publish() == len(content)
    assert project.publish() == len(content)
    called["published"] = project.calls()
    assert called["published"] == [f"publish {len(content)}"] * 2
    return called


@pytest.mark.timeout(max(120, KEYS // 50))
def test_a_submitted_graph_behaves_as_the_same_decorated_python(tmp_path):
    results = {}
    for submitted in (False, True):
        project = Deliveries(tmp_path / ("graph" if submitted else "python"), submitted)
        project.start()
        try:
            results[submitted] = scenario(project)
        finally:
            project.server.stop()
    python, submitted = results[False], results[True]
    for step in python:
        assert submitted[step] == python[step], step


@pytest.mark.skipif(not os.environ.get("BARCA_REAL_TICKS"), reason="waits for cron minutes")
def test_a_scheduled_submitted_sensor_ticks_once_a_minute_across_restarts(tmp_path):
    project = Deliveries(tmp_path / "graph", submitted=True)
    project.deliveries({"A": "r1"})
    project.start()
    scheduled = graph(BATCH, schedule="* * * * *")

    def ticks():
        runs = project.server.get("/runs?limit=100")["runs"]
        return [r for r in runs if r["triggered_by"] == "schedule"]

    try:
        submit(project.server, scheduled)
        project.server.wait("a first tick", lambda: len(ticks()) >= 1, timeout=90)
        first = len(ticks())
        # Submitting the same document and restarting add no tick.
        assert request(project.server, "POST", "/dynamic", scheduled)[0] == 200
        project.restart()
        assert len(ticks()) == first
        project.server.wait("the next tick", lambda: len(ticks()) >= first + 1, timeout=90)
        assert len(ticks()) == first + 1
        slots = [r["scheduled_at"] for r in ticks()]
        assert len(slots) == len(set(slots)), slots
    finally:
        project.server.stop()
