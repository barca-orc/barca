"""A server remains the cache authority while prediction keeps only one answer window."""

import pytest

from .helpers import barca, clean_env
from .test_predict_windows import scrub
from .test_server_ledger import Team

PIPELINE = """
from barca import asset, collect, partitions, task
@asset(cutoff=False, partitions={"k": partitions([str(i) for i in range(300)])})
def first(k: str) -> str:
    return k * 2
@asset(cutoff=False, partitions={"k": partitions([str(i) for i in range(300)])}, inputs={"value": first})
def second(k: str, value: str) -> str:
    return value + "!"
@asset(cutoff=False, inputs={"values": collect(second)})
def total(values: list) -> int:
    return len(values)
@task(inputs={"value": total})
def publish(value: int) -> int:
    return value
"""


@pytest.mark.parametrize("selected", [None, "k=7,299"])
@pytest.mark.parametrize("change", ["cold", "warm", "edited", "missing", "refresh", "no_cascade"])
def test_ledger_predictions_match_the_full_predictor_in_windows(tmp_path, change, selected):
    import json
    import re

    team = Team(tmp_path)
    try:
        for root in (team.a, team.b, team.server_root):
            (root / "pipeline.py").write_text(PIPELINE)
        if change != "cold":
            result = barca(team.a, "get", "total", "pipeline.py", "--json")
            assert result.returncode == 0, result.stderr
        if change == "missing":
            artifacts = [
                p
                for p in team.store.rglob("*.json")
                if any(part.endswith("--first") for part in p.parts)
            ]
            assert artifacts
            for path in artifacts[::100]:
                path.unlink()
        if change in ("edited", "missing"):
            for root in (team.b, team.server_root):
                (root / "pipeline.py").write_text(PIPELINE.replace('value + "!"', 'value + "?"'))
        options = ("--refresh=first[k=7]",) if change in ("refresh", "no_cascade") else ()
        if change == "no_cascade":
            options += ("--no-cascade",)
        if selected:
            options += ("--partition", selected)
        commands = (
            (("get", "pipeline.py"),)
            if selected
            else (("get", "pipeline.py"), ("run", "publish", "pipeline.py"))
        )
        for command in commands:
            documents = []
            for window in ("0", "1", "7", "4096"):
                result = barca(
                    team.b,
                    *command,
                    "--ledger",
                    "--dry-run",
                    "--json",
                    *options,
                    env=clean_env(
                        BARCA_POOL_SIZE="1",
                        BARCA_TEST_PREDICT_WINDOW=window,
                        BARCA_TRACE_TIMING="1",
                    ),
                )
                assert result.returncode == 0, result.stderr
                assert "windows stopped" not in result.stderr
                if window != "0":
                    assert re.search(r"[1-9]\d* windows,", result.stderr), result.stderr
                documents.append(scrub(json.loads(result.stdout)))
            assert all(document == documents[0] for document in documents)
            if change == "warm":
                assert documents[0]["summary"]["cached"] >= (4 if selected else 600)
    finally:
        team.stop()


@pytest.mark.parametrize("selected", [None, "k=7"])
def test_polled_source_keys_use_ledger_windows(tmp_path, selected):
    import json
    import re

    pipeline = """
from barca import asset, collect, partitions_from, sensor
@sensor()
def source() -> dict:
    return {str(i): i for i in range(40)}
@asset(cutoff=False, partitions={"k": partitions_from(source)})
def first(k: str, source: int) -> str:
    return k * source
@asset(cutoff=False, partitions={"k": partitions_from(first)})
def second(k: str, first: str) -> str:
    return first + "!"
@asset(cutoff=False, inputs={"values": collect(second)})
def total(values: list) -> int:
    return len(values)
"""
    team = Team(tmp_path)
    try:
        for root in (team.a, team.b, team.server_root):
            (root / "pipeline.py").write_text(pipeline)
        result = barca(team.a, "get", "total", "pipeline.py", "--json")
        assert result.returncode == 0, result.stderr
        documents = []
        for window in ("0", "1", "7", "4096"):
            result = barca(
                team.b,
                "get",
                "pipeline.py",
                "--ledger",
                "--dry-run",
                "--poll-sensors",
                "--json",
                *(("--partition", selected) if selected else ()),
                env=clean_env(BARCA_TEST_PREDICT_WINDOW=window, BARCA_TRACE_TIMING="1"),
            )
            assert result.returncode == 0, result.stderr
            assert "windows stopped" not in result.stderr
            if window != "0":
                assert re.search(r"[1-9]\d* windows,", result.stderr), result.stderr
            documents.append(scrub(json.loads(result.stdout)))
        assert all(document == documents[0] for document in documents)
    finally:
        team.stop()
