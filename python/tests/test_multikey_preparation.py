"""Prepare count-cut readers as their own folded keys settle (#1192)."""

import json
import textwrap

import pytest

from .helpers import barca, clean_env, key_artifacts


@pytest.mark.parametrize("kind", ["sensor", "manual", "cutoff"])
@pytest.mark.parametrize("domain", ["static", "names", "producer"])
@pytest.mark.parametrize("window", [False, True])
def test_count_cut_preparation_keeps_cache_misses_in_domain_order(
    tmp_path, kind, domain, window, grouping="2"
):
    (tmp_path / "barca.toml").touch()
    (tmp_path / "gate").touch()
    (tmp_path / "versions.json").write_text(json.dumps(dict.fromkeys("abcdef", 1)))
    (tmp_path / "pipeline.py").write_text(
        textwrap.dedent("""
        import json
        import time
        from pathlib import Path
        from barca import Manual, asset, sensor, partitions, partitions_from, batches
        KEYS = list("abcdef")

        @sensor(partitions={"k": partitions(KEYS)})
        def source(k: str) -> str:
            if k == "c" and Path("gate").exists():
                until = time.monotonic() + 3
                while not Path("first-call").exists() and time.monotonic() < until:
                    time.sleep(0.01)
                Path("overlap.json").write_text(json.dumps(Path("first-call").exists()))
            if k == "b" and Path("fail").exists():
                raise ValueError("failed producer key")
            return str(json.loads(Path("versions.json").read_text())[k])

        @asset
        def names() -> list[str]:
            return KEYS

        @asset(partitions={"k": partitions(KEYS)}, inputs={"value": source}, batch=2)
        def reader(k: list[str], value: dict[str, str]) -> dict:
            with Path("calls.jsonl").open("a") as out:
                out.write(json.dumps(k) + "\\n")
            if k == ["a", "b"]:
                Path("first-call").touch()
            return value
    """)
    )
    source = tmp_path / "pipeline.py"
    source.write_text(
        source.read_text()
        .replace(
            "@sensor(",
            {
                "sensor": "@sensor(",
                "manual": "@asset(freshness=Manual, ",
                "cutoff": "@asset(cutoff=True, ",
            }[kind],
        )
        .replace("batch=2", f"batch={grouping}")
        .replace(
            '@asset(partitions={"k": partitions(KEYS)}',
            {
                "static": '@asset(partitions={"k": partitions(KEYS)}',
                "names": '@asset(partitions={"k": partitions_from(names)}',
                "producer": '@asset(partitions={"k": partitions_from(source)}',
            }[domain],
        )
    )
    env = clean_env(BARCA_POOL_SIZE="4", **({"BARCA_TEST_LOAD_WINDOW": "2"} if window else {}))
    extra = ["--refresh", "source", "--no-cascade"] if kind != "sensor" else []
    cold = barca(tmp_path, "get", "reader", "--json", *extra, env=env)
    assert cold.returncode == 0, cold.stderr
    assert json.loads((tmp_path / "overlap.json").read_text()), (
        "first call waited for an unrelated producer key"
    )

    def calls():
        return sorted(
            json.loads(line) for line in (tmp_path / "calls.jsonl").read_text().splitlines()
        )

    assert calls() == [["a", "b"], ["c", "d"], ["e", "f"]]
    (tmp_path / "gate").unlink()
    (tmp_path / "calls.jsonl").write_text("")
    warm = barca(tmp_path, "get", "reader", "--json", *extra, env=env)
    assert warm.returncode == 0, warm.stderr
    assert json.loads(warm.stdout)["steps_executed"] == 6
    assert calls() == []
    # A missing held input is recovered before the same registered calls are loaded.
    artifacts = key_artifacts(tmp_path, "source")
    missing = artifacts["k=b"]
    missing.unlink()
    recovered = barca(
        tmp_path, "get", "reader", "--json", "--refresh", "reader", "--no-cascade", env=env
    )
    assert recovered.returncode == 0, recovered.stderr
    assert missing.is_file()
    assert calls() == [["a", "b"], ["c", "d"], ["e", "f"]]
    (tmp_path / "calls.jsonl").write_text("")
    (tmp_path / "versions.json").write_text(
        json.dumps({k: 2 if k in "bde" else 1 for k in "abcdef"})
    )
    changed = barca(tmp_path, "get", "reader", "--json", *extra, env=env)
    assert changed.returncode == 0, changed.stderr
    assert calls() == ([["b", "d"], ["e"]] if grouping == "2" else [["b"], ["d"], ["e"]])
    assert json.loads(changed.stdout)["steps_executed"] == 9

    (tmp_path / "calls.jsonl").write_text("")
    (tmp_path / "fail").touch()
    failed = barca(tmp_path, "get", "reader", "--json", "--refresh-all", env=env)
    assert failed.returncode == 1, failed.stderr
    assert calls() == (
        [["a", "c"], ["d", "e"], ["f"]] if grouping == "2" else [["a"], ["c", "d"], ["e", "f"]]
    )


def test_count_calls_cross_preparation_windows_and_keep_sparse_miss_order(tmp_path):
    (tmp_path / "barca.toml").touch()
    versions = dict.fromkeys("abcdefgh", 1)
    (tmp_path / "versions.json").write_text(json.dumps(versions))
    (tmp_path / "pipeline.py").write_text(
        textwrap.dedent("""
        import json
        from pathlib import Path
        from barca import asset, sensor, partitions

        @sensor(partitions={"k": partitions(["a", "b", "c", "d", "e", "f", "g", "h"])})
        def source(k: str) -> int:
            return json.loads(Path("versions.json").read_text())[k]

        @asset(partitions={"k": partitions(["a", "b", "c", "d", "e", "f", "g", "h"])},
               inputs={"value": source}, batch=3)
        def reader(k: list[str], value: dict[str, int]) -> dict:
            with Path("calls.jsonl").open("a") as out:
                out.write(json.dumps(k) + "\\n")
            return value
        """)
    )
    env = clean_env(BARCA_POOL_SIZE="2", BARCA_TEST_LOAD_WINDOW="2")
    cold = barca(tmp_path, "get", "reader", "--json", env=env)
    assert cold.returncode == 0, cold.stderr
    calls = tmp_path / "calls.jsonl"
    assert sorted(map(json.loads, calls.read_text().splitlines())) == [
        ["a", "b", "c"],
        ["d", "e", "f"],
        ["g", "h"],
    ]
    calls.write_text("")
    versions.update(dict.fromkeys("beh", 2))
    (tmp_path / "versions.json").write_text(json.dumps(versions))
    changed = barca(tmp_path, "get", "reader", "--json", env=env)
    assert changed.returncode == 0, changed.stderr
    assert list(map(json.loads, calls.read_text().splitlines())) == [["b", "e", "h"]]
