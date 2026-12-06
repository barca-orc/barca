"""A reader with static keys can start on its completed upstream key (#1192)."""

import json
import textwrap

import pytest

from .helpers import barca, clean_env


@pytest.mark.parametrize("reader_keys", [["fast", "slow"], ["fast"]])
def test_static_keys_reader_does_not_wait_for_an_unrelated_upstream_key(tmp_path, reader_keys):
    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text(
        textwrap.dedent("""
        import json
        import time
        from pathlib import Path
        from barca import asset, partitions, partitions_from

        @asset
        def names() -> list[str]:
            return ["fast", "slow"]

        @asset(partitions={"key": partitions_from(names)})
        def producer(key: str) -> str:
            if key == "slow":
                deadline = time.monotonic() + 5
                while not Path("reader-finished").exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
                Path("observed.json").write_text(json.dumps(Path("reader-finished").exists()))
            return key

        @asset(partitions={"key": partitions(["fast", "slow"])})
        def other(key: str) -> str:
            return key

        @asset(partitions={"key": partitions(READER_KEYS)}, inputs={"value": producer, "other": other})
        def reader(key: str, value: str, other: str) -> str:
            if key == "fast":
                Path("reader-finished").write_text(value)
            return value
    """).replace("READER_KEYS", repr(reader_keys))
    )
    done = barca(tmp_path, "get", "reader", "--json", env=clean_env(BARCA_POOL_SIZE="4"))
    assert done.returncode == 0, done.stderr
    assert json.loads((tmp_path / "observed.json").read_text()), (
        "reader[fast] waited for producer[slow], whose result it does not read"
    )

    warm = barca(tmp_path, "get", "reader", "--json", env=clean_env(BARCA_POOL_SIZE="4"))
    assert warm.returncode == 0, warm.stderr
    assert json.loads(warm.stdout)["steps_executed"] == 0


def test_different_declarations_keep_failure_isolation_and_reuse_cached_keys(tmp_path):
    (tmp_path / "barca.toml").touch()
    (tmp_path / "fail-fast").touch()
    (tmp_path / "pipeline.py").write_text(
        textwrap.dedent("""
        from pathlib import Path
        from barca import asset, partitions, partitions_from

        @asset
        def names() -> list[str]:
            return ["fast", "slow"]

        @asset(partitions={"key": partitions_from(names)})
        def producer(key: str) -> str:
            if key == "fast" and Path("fail-fast").exists():
                raise ValueError("fail this key")
            return key

        @asset(partitions={"key": partitions(["fast", "slow"])})
        def other(key: str) -> str:
            return key

        @asset(partitions={"key": partitions(["fast", "slow"])}, inputs={"value": producer, "other": other})
        def reader(key: str, value: str, other: str) -> str:
            with Path("calls").open("a") as calls:
                calls.write(key + "\\n")
            return value
    """)
    )
    failed = barca(tmp_path, "get", "reader", "--json", env=clean_env(BARCA_POOL_SIZE="4"))
    assert failed.returncode == 1, failed.stderr
    assert (tmp_path / "calls").read_text().splitlines() == ["slow"]
    (tmp_path / "fail-fast").unlink()
    repaired = barca(tmp_path, "get", "reader", "--json", env=clean_env(BARCA_POOL_SIZE="4"))
    assert repaired.returncode == 0, repaired.stderr
    assert (tmp_path / "calls").read_text().splitlines() == ["slow", "fast"]
    warm = barca(tmp_path, "get", "reader", "--json", env=clean_env(BARCA_POOL_SIZE="4"))
    assert warm.returncode == 0, warm.stderr
    assert json.loads(warm.stdout)["steps_executed"] == 0


def test_an_absent_key_keeps_the_completed_producers_whole_result_fallback(tmp_path):
    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text(
        textwrap.dedent("""
        import json
        import time
        from pathlib import Path
        from barca import asset, partitions, partitions_from

        @asset
        def names() -> list[str]:
            return ["a"]

        @asset(partitions={"key": partitions_from(names)})
        def producer(key: str) -> str:
            time.sleep(0.2)
            return key

        @asset(partitions={"key": partitions(["a", "b"])})
        def other(key: str) -> str:
            return key

        @asset(partitions={"key": partitions(["a", "b"])}, inputs={"value": producer, "other": other})
        def reader(key: str, value, other: str) -> dict:
            Path("seen-" + key).write_text(json.dumps(value))
            return {"key": key, "value": value}
    """)
    )
    first = barca(tmp_path, "get", "reader", "--json", env=clean_env(BARCA_POOL_SIZE="4"))
    assert first.returncode == 0, first.stderr
    assert json.loads((tmp_path / "seen-a").read_text()) == "a"
    assert json.loads((tmp_path / "seen-b").read_text()) == ["a"]
    warm = barca(tmp_path, "get", "reader", "--json", env=clean_env(BARCA_POOL_SIZE="4"))
    assert warm.returncode == 0, warm.stderr
    assert json.loads(warm.stdout)["steps_executed"] == 0
