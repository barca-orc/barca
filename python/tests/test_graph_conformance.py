"""Python-side evidence for the proposed submitted graph conformance contract."""

import json
import os
import sqlite3
from collections import defaultdict
from contextlib import closing
from pathlib import Path

from .helpers import barca, clean_env
from .served import Serve

FIXTURE = Path(__file__).parent / "fixtures" / "graph_conformance"


class PythonProject:
    def __init__(self, root):
        self.root = root
        self.pipeline = root / "pipeline.py"
        self.pipeline.write_text((FIXTURE / "pipeline.py").read_text())
        (root / "barca.toml").write_text('[cache]\nmax_size = "off"\n')

    def observe(self, versions):
        (self.root / "manifest.json").write_text(json.dumps(versions))

    def set_batch_size(self, size):
        self.pipeline.write_text(
            (FIXTURE / "pipeline.py").read_text().replace("batch=2", f"batch={size}")
        )

    def request(self, target, delivery=None):
        command = "run" if target == "publish" else "get"
        selection = [] if delivery is None else ["--partition", f"delivery={delivery}"]
        proc = barca(
            self.root,
            command,
            target,
            "pipeline.py",
            "--json",
            *selection,
            env=clean_env(BARCA_POOL_SIZE="1"),
            timeout=120 if "BARCA_GRAPH_DELIVERIES" not in os.environ else 1800,
        )
        assert proc.returncode == 0, proc.stdout + proc.stderr
        return json.loads(proc.stdout)

    def tick(self):
        with Serve(self.root, env=clean_env(BARCA_POOL_SIZE="1")) as server:

            def completed_tick():
                manifest = server.schedule().get("manifest", {})
                if manifest.get("last_status") == "success":
                    return manifest["last_run"]
                return None

            run_id = server.wait("the unchanged manifest tick", completed_tick)
            return server.finished(run_id)["run"]

    def calls(self):
        path = self.root / "calls.jsonl"
        calls = defaultdict(list)
        for line in path.read_text().splitlines():
            node, keys = json.loads(line)
            calls[node].append(sorted(keys))
        path.unlink()
        return dict(calls)

    def summary(self, result):
        path = self.root / artifact_path(result["final_output"])
        return json.loads(path.read_text())

    def history(self, node, delivery):
        with closing(sqlite3.connect(self.root / ".barca/metadata.db")) as db:
            return [
                path
                for (path,) in db.execute(
                    """SELECT artifact_path FROM materializations
                       WHERE node_id = ? AND status = 'success' ORDER BY id""",
                    (f"pipeline.py:{node}[delivery={delivery}]",),
                )
            ]

    def published(self):
        path = self.root / "published.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def artifact_path(pointer):
    return pointer["_barca_artifact"]["path"]


def expected_summary(versions):
    return {key: revision * 10 for key, revision in versions.items()}


def test_five_node_conformance(tmp_path):
    count = int(os.environ.get("BARCA_GRAPH_DELIVERIES", "6"))
    assert count >= 3
    versions = {"A": 1, "B": 1, **{f"d{i:06}": 1 for i in range(count - 2)}}
    project = PythonProject(tmp_path)
    project.observe(versions)

    initial = project.request("summary")
    assert project.summary(initial) == expected_summary(versions)
    calls = project.calls()
    assert set(calls) == {"manifest", "decode", "score", "summary"}
    assert calls["manifest"] == calls["summary"] == [[]]
    assert sorted(calls["decode"]) == [[key] for key in sorted(versions)]
    assert sorted(key for batch in calls["score"] for key in batch) == sorted(versions)
    assert sorted(map(len, calls["score"])) == [1] * (count % 2) + [2] * (count // 2)
    assert project.published() == []
    before = {node: project.history(node, "B") for node in ("decode", "score")}
    assert all(before.values())

    tick = project.tick()
    assert tick["triggered_by"] == "schedule"
    steps = {step["id"]: step for step in tick["outcome"]["steps"]}
    assert steps["pipeline.py:manifest"]["status"] == "ran"
    assert steps["pipeline.py:summary"]["status"] == "cached"
    assert steps["pipeline.py:summary"]["artifact"] == artifact_path(initial["final_output"])
    calls = project.calls()
    assert set(calls) == {"manifest"}
    assert project.published() == []

    versions.update(A=2, C=3)
    del versions["B"]
    project.observe(versions)
    changed = project.request("summary")
    assert project.summary(changed) == expected_summary(versions)
    calls = project.calls()
    assert sorted(calls.pop("decode")) == [["A"], ["C"]]
    assert calls == {"manifest": [[]], "score": [["A", "C"]], "summary": [[]]}
    for node, paths in before.items():
        assert project.history(node, "B") == paths
        assert all((tmp_path / path).is_file() for path in paths)

    versions["A"] = 1
    project.observe(versions)
    reverted = project.request("summary")
    assert project.summary(reverted) == expected_summary(versions)
    # When neither key executes, the summary still has to bind the old A result.
    assert project.calls() == {"manifest": [[]], "summary": [[]]}

    project.set_batch_size(1)
    selected = project.request("score", "A")
    assert set(selected["final_output"]) == {"delivery=A"}
    assert artifact_path(selected["final_output"]["delivery=A"]) == project.history("score", "A")[0]
    assert project.calls() == {"manifest": [[]]}

    versions.update(A=4, C=5, d000000=6)
    project.observe(versions)
    selected = project.request("score", "A")
    assert set(selected["final_output"]) == {"delivery=A"}
    assert project.calls() == {"manifest": [[]], "decode": [["A"]], "score": [["A"]]}
    complete = project.request("summary")
    assert project.summary(complete) == expected_summary(versions)
    calls = project.calls()
    assert sorted(calls.pop("decode")) == [["C"], ["d000000"]]
    assert sorted(calls.pop("score")) == [["C"], ["d000000"]]
    assert calls == {"manifest": [[]], "summary": [[]]}

    for _ in range(2):
        result = project.request("publish")
        assert project.calls() == {"manifest": [[]], "publish": [[]]}
        steps = {step["id"]: step for step in result["steps"]}
        assert steps["pipeline.py:publish"]["status"] == "ran"
        summary = steps["pipeline.py:summary"]
        assert summary["status"] == "cached"
        assert summary["artifact"] == artifact_path(complete["final_output"])
    assert project.published() == [expected_summary(versions)] * 2
