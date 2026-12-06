"""Labels validate the selected cache misses before any reader call (#1192)."""

import json
import textwrap

import pytest

from .helpers import barca, clean_env


@pytest.mark.parametrize("maximum", [None, 2])
@pytest.mark.parametrize("derived", [False, True])
def test_labels_prepare_selected_keys_and_validate_before_calls(tmp_path, maximum, derived):
    (tmp_path / "barca.toml").touch()
    (tmp_path / "gate").touch()
    (tmp_path / "versions.json").write_text(json.dumps(dict.fromkeys("abcdef", 1)))
    source = textwrap.dedent("""
        import json
        import time
        from pathlib import Path
        from barca import asset, sensor, partitions, partitions_from, batches_by
        KEYS = list("abcdef")

        @sensor(partitions={"k": partitions(KEYS)})
        def source(k: str) -> str:
            if k == "c" and Path("gate").exists():
                until = time.monotonic() + 3
                while not Path("reader-ran").exists() and time.monotonic() < until:
                    time.sleep(0.01)
                Path("overlap.json").write_text(json.dumps(Path("reader-ran").exists()))
            return str(json.loads(Path("versions.json").read_text())[k])

        @asset
        def names() -> list[str]:
            return ["a", "b"]

        def label(key: str) -> str:
            with Path("labels.jsonl").open("a") as out:
                out.write(json.dumps(key) + "\\n")
            if key == "b" and Path("bad-label").exists():
                raise ValueError("broken label")
            return "one"

        @asset(partitions={"k": partitions(["a", "b"])}, inputs={"value": source}, batch=batches_by(label))
        def reader(k: list[str], value: dict[str, str]) -> dict:
            with Path("calls.jsonl").open("a") as out:
                out.write(json.dumps(k) + "\\n")
            Path("reader-ran").touch()
            return value
    """)
    grouping = "batches_by(label)" if maximum is None else f"batches_by(label, max_size={maximum})"
    (tmp_path / "pipeline.py").write_text(
        source.replace(
            'partitions(["a", "b"])',
            "partitions_from(names)" if derived else 'partitions(["a", "b"])',
        ).replace("batch=batches_by(label)", f"batch={grouping}")
    )
    env = clean_env(BARCA_POOL_SIZE="4", BARCA_TEST_LOAD_WINDOW="2")

    def lines(name):
        path = tmp_path / name
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def run():
        for name in ["calls.jsonl", "labels.jsonl"]:
            (tmp_path / name).write_text("")
        return barca(tmp_path, "get", "reader", "--json", env=env)

    cold = run()
    assert cold.returncode == 0, cold.stderr
    assert json.loads((tmp_path / "overlap.json").read_text()), (
        "selected label inputs waited for unrelated producer keys"
    )
    assert lines("labels.jsonl") == ["a", "b"]
    assert lines("calls.jsonl") == [["a", "b"]]
    (tmp_path / "gate").unlink()
    warm = run()
    assert warm.returncode == 0, warm.stderr
    assert lines("labels.jsonl") == lines("calls.jsonl") == []
    versions = dict.fromkeys("abcdef", 1) | {"a": 2}
    (tmp_path / "versions.json").write_text(json.dumps(versions))
    changed = run()
    assert changed.returncode == 0, changed.stderr
    assert lines("labels.jsonl") == ["a"]
    assert lines("calls.jsonl") == [["a"]]
    (tmp_path / "bad-label").touch()
    versions |= {"a": 3, "b": 2}
    (tmp_path / "versions.json").write_text(json.dumps(versions))
    invalid = run()
    assert invalid.returncode == 2, invalid.stderr
    assert "broken label" in invalid.stderr
    assert lines("labels.jsonl") == ["a", "b"]
    assert lines("calls.jsonl") == []
