"""Partitioned sensor revisions and phase polling match full-domain prediction."""

import pytest

from .test_dry_run_poll_sensors import files_under, rows
from .test_predict_windows import WINDOWS, get, lose, read, same


@pytest.mark.parametrize("fail", [False, True])
@pytest.mark.parametrize("domain", ["literal", "dict"])
def test_partitioned_sensors_predict_and_poll_by_window(tmp_path, fail, domain):
    (tmp_path / "pipeline.py").write_text("""
from pathlib import Path
from barca import asset, collect, partitions, sensor

@sensor(partitions={"key": partitions(["a", "b", "c", "d", "e"])})
def feed(key: str) -> str:
    if key == "d" and Path("fail").exists():
        raise ValueError("sensor unavailable")
    return key + Path("revision").read_text()

@asset(partitions={"key": partitions(["a", "b", "c", "d", "e"])}, inputs={"value": feed})
def aligned(key: str, value: str) -> str:
    return str(value) + key

@asset(inputs={"values": collect(feed)})
def total(values: list) -> str:
    return str(values)
""")
    if domain == "dict":
        path = tmp_path / "pipeline.py"
        text = (
            path.read_text()
            .replace(
                "from barca import asset, collect, partitions, sensor",
                "from barca import asset, collect, partitions, partitions_from, sensor",
            )
            .replace(
                '@sensor(partitions={"key": partitions(["a", "b", "c", "d", "e"])})',
                '@asset\ndef names() -> dict:\n    return {"a": 1, "b": 2, "c": 3, "d": 4, "e": 5}\n\n'
                '@sensor(partitions={"key": partitions_from(names)})',
            )
            .replace("def feed(key: str)", "def feed(key: str, names: int)")
            # `aligned` takes its keys from the same dict: keys known only once it ran
            # cannot be compared with a declared list before the run (#1403).
            .replace(
                '@asset(partitions={"key": partitions(["a", "b", "c", "d", "e"])}, inputs',
                '@asset(partitions={"key": partitions_from(names)}, inputs',
            )
            .replace(
                'return key + Path("revision").read_text()',
                'return key + str(names) + Path("revision").read_text()',
            )
        )
        path.write_text(text)
    (tmp_path / "revision").write_text("-first")
    commands = (
        ("status", "pipeline.py", "--json"),
        ("get", "pipeline.py", "--dry-run", "--json"),
        (
            "get",
            "aligned",
            "pipeline.py",
            "--dry-run",
            "--poll-sensors",
            "--partition=key=a",
            "--json",
        ),
        ("get", "pipeline.py", "--dry-run", "--poll-sensors", "--json"),
    )
    same(tmp_path, commands, windowed=domain == "literal")
    get(tmp_path, "pipeline.py")
    same(tmp_path, commands)
    (tmp_path / "revision").write_text("-changed")
    if fail:
        (tmp_path / "fail").touch()
    same(tmp_path, commands[:-1])
    before_files = files_under(tmp_path / ".barca")
    before_rows = rows(tmp_path / ".barca" / "metadata.db")
    if fail:
        args = commands[-1]
        for pool, windows in WINDOWS.items():
            held, _ = read(tmp_path, args, pool, "0", code=1)
            for window in windows:
                found, count = read(tmp_path, args, pool, window, code=1)
                assert count > 0
                assert found == held, (pool, window)
    else:
        same(tmp_path, commands[-1:])
    assert files_under(tmp_path / ".barca") == before_files
    assert rows(tmp_path / ".barca" / "metadata.db") == before_rows
    if domain == "dict":
        assert lose(tmp_path, "names", 1) > 0
        same(tmp_path, commands, windowed=False)


def test_duplicate_sensor_positions_share_a_successful_poll_result(tmp_path):
    (tmp_path / "pipeline.py").write_text("""
from barca import asset, collect, partitions, sensor

@sensor(partitions={"key": partitions(["a", "b", "a", "c"])})
def feed(key: str) -> str:
    return key

@asset(inputs={"values": collect(feed)})
def total(values: list) -> str:
    return str(values)
""")
    same(tmp_path, (("get", "pipeline.py", "--dry-run", "--poll-sensors", "--json"),))


def test_empty_source_domain_does_not_poll_a_base_as_an_unpartitioned_sensor(tmp_path):
    (tmp_path / "pipeline.py").write_text("""
from barca import asset, collect, partitions_from, sensor

@asset
def names() -> list:
    return []

@sensor(partitions={"key": partitions_from(names)})
def feed(key: str) -> str:
    raise AssertionError("an empty domain has no sensor call")

@asset(inputs={"values": collect(feed)})
def total(values: list) -> str:
    return str(values)
""")
    get(tmp_path, "pipeline.py")
    same(
        tmp_path,
        (
            ("status", "pipeline.py", "--json"),
            ("get", "pipeline.py", "--dry-run", "--poll-sensors", "--json"),
        ),
        windowed=False,
    )
