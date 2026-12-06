"""Explicit calls retain membership while their folded keys are prepared (#1192)."""

import pytest

from .test_multikey_preparation import (
    test_count_cut_preparation_keeps_cache_misses_in_domain_order as exercise,
)


@pytest.mark.parametrize("strict", [False, True])
def test_explicit_groups_prepare_from_their_own_keys(tmp_path, strict):
    exercise(
        tmp_path,
        "sensor",
        "producer",
        True,
        grouping=f'batches([["a", "b"], ["c", "d"], ["e", "f"]], strict={strict})',
    )


def test_strict_validation_waits_only_for_ungrouped_cache_decisions(tmp_path):
    import json
    import textwrap
    from .helpers import barca, clean_env

    (tmp_path / "barca.toml").touch()
    (tmp_path / "versions.json").write_text(json.dumps(dict.fromkeys("abcx", 1)))
    (tmp_path / "pipeline.py").write_text(
        textwrap.dedent("""
        import json
        import time
        from pathlib import Path
        from barca import asset, sensor, partitions, batches
        KEYS = list("abcx")

        @sensor(partitions={"k": partitions(KEYS)})
        def source(k: str) -> str:
            if k == "c" and Path("gate").exists():
                until = time.monotonic() + 3
                while not Path("first-call").exists() and time.monotonic() < until:
                    time.sleep(0.01)
                Path("overlap.json").write_text(json.dumps(Path("first-call").exists()))
            if k == "x":
                time.sleep(0.05)
                if Path("fail-x").exists():
                    raise ValueError("ungrouped producer failed")
            return str(json.loads(Path("versions.json").read_text())[k])

        @asset(partitions={"k": partitions(KEYS)}, inputs={"value": source},
               batch=batches([["a", "b"], ["c"]], strict=True))
        def reader(k: list[str], value: dict[str, str]) -> dict:
            with Path("calls.jsonl").open("a") as out:
                out.write(json.dumps(k) + "\\n")
            if k == ["a", "b"]:
                Path("first-call").touch()
            return value
    """)
    )
    env = clean_env(BARCA_POOL_SIZE="4")
    warm = barca(tmp_path, "get", "reader", "--json", "--batch", "1", env=env)
    assert warm.returncode == 0, warm.stderr
    (tmp_path / "calls.jsonl").write_text("")
    (tmp_path / "gate").touch()
    (tmp_path / "versions.json").write_text(json.dumps({"a": 2, "b": 2, "c": 1, "x": 1}))
    changed = barca(tmp_path, "get", "reader", "--json", env=env)
    assert changed.returncode == 0, changed.stderr
    assert json.loads((tmp_path / "overlap.json").read_text()), (
        "strict validation waited for a covered group"
    )
    assert [json.loads(line) for line in (tmp_path / "calls.jsonl").read_text().splitlines()] == [
        ["a", "b"]
    ]
    (tmp_path / "gate").unlink()
    (tmp_path / "first-call").unlink()
    (tmp_path / "calls.jsonl").write_text("")
    (tmp_path / "versions.json").write_text(json.dumps({"a": 3, "b": 3, "c": 1, "x": 2}))
    bad = barca(tmp_path, "get", "reader", "--json", env=env)
    assert bad.returncode == 2, bad.stderr
    assert "strict=True" in bad.stderr and "k=x" in bad.stderr
    assert (tmp_path / "calls.jsonl").read_text() == ""
    assert not (tmp_path / "first-call").exists()
    (tmp_path / "fail-x").touch()
    (tmp_path / "gate").touch()
    (tmp_path / "versions.json").write_text(json.dumps({"a": 4, "b": 4, "c": 1, "x": 2}))
    blocked = barca(tmp_path, "get", "reader", "--json", env=env)
    assert blocked.returncode == 1, blocked.stderr
    assert json.loads((tmp_path / "overlap.json").read_text()), (
        "a failed strict validator waited for the whole producer"
    )
    assert [json.loads(line) for line in (tmp_path / "calls.jsonl").read_text().splitlines()] == [
        ["a", "b"]
    ]


def test_all_group_keeps_one_call_across_preparation_windows(tmp_path):
    import json
    import textwrap
    from .helpers import barca, clean_env

    keys = list("abcdefghijklmnopqrstuvwx")
    (tmp_path / "barca.toml").touch()
    (tmp_path / "versions.json").write_text(json.dumps(dict.fromkeys(keys, 1)))
    (tmp_path / "pipeline.py").write_text(
        textwrap.dedent("""
        import json
        from pathlib import Path
        from barca import asset, sensor, partitions
        KEYS = list("abcdefghijklmnopqrstuvwx")
        @sensor(partitions={"k": partitions(KEYS)})
        def source(k: str) -> str:
            if k == "b" and Path("fail").exists():
                raise ValueError("failed producer")
            return str(json.loads(Path("versions.json").read_text())[k])
        @asset(partitions={"k": partitions(KEYS)}, inputs={"value": source}, batch="all")
        def reader(k: list[str], value: dict[str, str]) -> dict:
            assert set(k) == set(value)
            with Path("calls.jsonl").open("a") as out:
                out.write(json.dumps(k) + "\\n")
            return value
    """)
    )
    env = clean_env(BARCA_POOL_SIZE="4", BARCA_TEST_LOAD_WINDOW="2")

    def run(expected, *flags):
        (tmp_path / "calls.jsonl").write_text("")
        result = barca(tmp_path, "get", "reader", "--json", *flags, env=env)
        assert [
            json.loads(line) for line in (tmp_path / "calls.jsonl").read_text().splitlines()
        ] == expected, result.stderr
        return result

    assert run([keys]).returncode == 0
    assert run([]).returncode == 0
    (tmp_path / "versions.json").write_text(json.dumps(dict.fromkeys(keys, 1) | {"b": 2, "d": 2}))
    assert run([["b", "d"]]).returncode == 0
    (tmp_path / "fail").touch()
    assert run([[key for key in keys if key != "b"]], "--refresh-all").returncode == 1


def test_a_blocked_folded_key_preserves_its_ordinary_upstream_failure(tmp_path):
    import json
    import textwrap
    from .helpers import barca, clean_env

    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text(
        textwrap.dedent("""
        import time
        from pathlib import Path
        from barca import asset, Manual, partitions, batches
        KEYS = list("abcx")

        # A weight above one leases each key alone: X must be able to fail while C waits,
        # rather than follow C in the same adaptive transport batch.
        @asset(weight=2, partitions={"k": partitions(KEYS)})
        def source(k: str) -> str:
            if k == "x":
                raise ValueError("original failure")
            if k == "c":
                until = time.monotonic() + 3
                while not Path("first-call").exists() and time.monotonic() < until:
                    time.sleep(0.01)
                Path("overlap").write_text(str(Path("first-call").exists()))
            return k

        @asset(freshness=Manual, partitions={"k": partitions(KEYS)}, inputs={"value": source})
        def folded(k: str, value: str) -> str:
            return value

        @asset(partitions={"k": partitions(KEYS)}, inputs={"value": folded},
               batch=batches([["a", "b"], ["c"]], strict=True))
        def reader(k: list[str], value: dict[str, str]) -> dict:
            if k == ["a", "b"]:
                Path("first-call").touch()
            return value
    """)
    )
    result = barca(tmp_path, "get", "reader", "--json", env=clean_env(BARCA_POOL_SIZE="8"))
    assert result.returncode == 1, result.stderr
    assert (tmp_path / "overlap").read_text() == "True", result.stderr
    assert json.loads(result.stdout)["failed_node"] == "pipeline.py:source[k=x]"
