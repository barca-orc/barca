"""Repeated source identities keep the full predictor's order, hashes and reports."""

import pytest

from .test_predict_windows import edit, get, lose, same

PIPELINE = """
from barca import asset, collect, partitions_from, task
@asset
def source() -> list:
    return ["z", "a", "z", "b", "a", "q", "z"]
@asset(partitions={"k": partitions_from(source)})
def first(k: str) -> str:
    return k * 2
@asset(partitions={"k": partitions_from(first)}, inputs={"first": first})
def second(k: str, first: str) -> str:
    return first + "!"
@asset(inputs={"values": collect(second)})
def total(values: list) -> int:
    return len(values)
@task(inputs={"value": total})
def publish(value: int) -> int:
    return value
"""


@pytest.mark.parametrize("kind", ["source", "literal"])
@pytest.mark.parametrize("change", ["cold", "warm", "edited", "missing", "refresh", "failed"])
def test_repeated_list_keys_preserve_full_prediction_reports(tmp_path, change, kind):
    (tmp_path / "barca.toml").touch()
    source = PIPELINE
    if kind == "literal":
        source = source.replace(
            "asset, collect, partitions_from", "asset, collect, partitions, partitions_from"
        )
        for name in ("source", "first"):
            source = source.replace(
                f"partitions_from({name})", 'partitions(["z", "a", "z", "b", "a", "q", "z"])'
            )
    (tmp_path / "pipeline.py").write_text(source)
    get(tmp_path, "source" if change == "cold" else "total", "pipeline.py")
    if change == "edited":
        edit(tmp_path, 'return first + "!"', 'return first + "?"')
    elif change == "missing":
        assert lose(tmp_path, "first", 2)
    elif change == "failed":
        edit(
            tmp_path,
            "return k * 2",
            'if k == "z": raise ValueError("expected failure")\n    return k * 2',
        )
        get(tmp_path, "total", "pipeline.py", "--refresh=first", ok=(1,))
    options = ("--refresh=first[k=z]",) if change == "refresh" else ()
    same(
        tmp_path,
        (
            ("get", "pipeline.py", "--dry-run", "--json", *options),
            ("run", "publish", "pipeline.py", "--dry-run", "--json", *options),
        ),
    )


@pytest.mark.parametrize("change", ["warm", "edited", "missing", "refresh"])
def test_repeated_object_members_keep_first_position_and_last_value(tmp_path, change):
    import json

    (tmp_path / "barca.toml").touch()
    source = (
        PIPELINE.replace("def source() -> list:", "def source() -> dict:")
        .replace(
            'return ["z", "a", "z", "b", "a", "q", "z"]',
            'return {"z": 9, "a": 8, "b": 7}',
        )
        .replace("def first(k: str) -> str:", "def first(k: str, source: int) -> str:")
        .replace("return k * 2", "return k * source")
    )
    (tmp_path / "pipeline.py").write_text(source)
    get(tmp_path, "total", "pipeline.py")
    artifacts = [
        p
        for p in (tmp_path / ".barca" / "artifacts").rglob("*.json")
        if any("source" in part for part in p.parts)
    ]
    assert len(artifacts) == 1
    artifact = artifacts[0]
    assert json.loads(artifact.read_text()) == {"z": 9, "a": 8, "b": 7}
    artifact.write_text('{"z":0,"a":1,"z":9,"b":7,"a":8}')
    if change == "edited":
        edit(tmp_path, "return k * source", 'return k * source + "!"')
    elif change == "missing":
        assert lose(tmp_path, "first", 2)
    options = ("--refresh=first[k=z]",) if change == "refresh" else ()
    same(
        tmp_path,
        (
            ("get", "pipeline.py", "--dry-run", "--json", *options),
            ("run", "publish", "pipeline.py", "--dry-run", "--json", *options),
        ),
    )


def test_duplicates_across_source_read_windows_keep_fan_in_hashes(tmp_path):
    from .test_predict_windows import read

    keys = [f"k{i}" for i in range(4100)] + ["k0", "k4099", "k0"]
    source = PIPELINE.replace('["z", "a", "z", "b", "a", "q", "z"]', repr(keys))
    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text(source)
    get(tmp_path, "source", "pipeline.py")
    args = ("get", "pipeline.py", "--dry-run", "--json")
    held, _ = read(tmp_path, args, "3", "0")
    for size in ("4096", "97"):
        found, windows = read(tmp_path, args, "3", size)
        assert windows > 0
        assert found == held
