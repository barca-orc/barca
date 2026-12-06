"""Own-key readiness must not wait for a producer's last dispatch window (#1192)."""

import json
import re
import textwrap

import pytest

from .helpers import barca, clean_env


@pytest.mark.parametrize("kind", ["ordinary", "sensor", "manual", "cutoff"])
def test_a_dynamic_reader_starts_from_the_first_loaded_window(tmp_path, kind):
    (tmp_path / "barca.toml").touch()
    (tmp_path / "version").write_text("v1")
    (tmp_path / "pipeline.py").write_text(
        textwrap.dedent("""
        import json
        import time
        from pathlib import Path
        from barca import Manual, asset, sensor, partitions, partitions_from

        @asset
        def names() -> list[str]:
            return ["k00"]

        @SOURCE(partitions={"k": partitions([f"k{i:02}" for i in range(24)])})
        def source(k: str) -> str:
            if k in ("k03", "k11"):
                deadline = time.monotonic() + 5
                while not Path("reader-finished").exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
                Path(k + ".json").write_text(json.dumps(Path("reader-finished").exists()))
            return k + ":" + Path("version").read_text()

        @asset(partitions={"k": partitions_from(names)}, inputs={"value": source})
        def reader(k: str, value: str) -> str:
            Path("reader-finished").write_text(value)
            return value
    """)
    )
    source = tmp_path / "pipeline.py"
    source.write_text(
        source.read_text().replace(
            "@SOURCE(",
            {
                "ordinary": "@asset(",
                "sensor": "@sensor(",
                "manual": "@asset(freshness=Manual, ",
                "cutoff": "@asset(cutoff=True, ",
            }[kind],
        )
    )
    extra = ["--refresh", "source", "--no-cascade"] if kind == "manual" else []
    result = barca(
        tmp_path,
        "get",
        "reader",
        "--json",
        *extra,
        env=clean_env(
            BARCA_POOL_SIZE="4",
            BARCA_TEST_LOAD_WINDOW="2",
            BARCA_TRACE_TIMING="1",
        ),
    )
    assert result.returncode == 0, result.stderr
    # Preparation now cuts the domain before dispatch loading: each fragment may be
    # one load window. Check the bound at that earlier seam, not the old trace wording.
    prepared = [int(n) for n in re.findall(r"key_preparation (\d+) keys", result.stderr)]
    assert prepared and max(prepared) <= 2 and sum(prepared) >= 24, result.stderr
    assert json.loads((tmp_path / "k03.json").read_text()), (
        "the reader waited for windows blocked by unrelated source keys"
    )
    assert (tmp_path / "reader-finished").read_text() == "k00:v1"
    assert json.loads(result.stdout)["steps_executed"] == 26
    warm = barca(
        tmp_path,
        "get",
        "reader",
        "--json",
        *extra,
        env=clean_env(
            BARCA_POOL_SIZE="4",
            BARCA_TEST_LOAD_WINDOW="2",
        ),
    )
    assert warm.returncode == 0, warm.stderr
    assert json.loads(warm.stdout)["steps_executed"] == (24 if kind in ("sensor", "manual") else 0)
    if kind != "ordinary":
        (tmp_path / "version").write_text("v2")
        changed_extra = [] if kind == "sensor" else ["--refresh", "source", "--no-cascade"]
        changed = barca(
            tmp_path,
            "get",
            "reader",
            "--json",
            *changed_extra,
            env=clean_env(BARCA_POOL_SIZE="4", BARCA_TEST_LOAD_WINDOW="2"),
        )
        assert changed.returncode == 0, changed.stderr
        assert json.loads(changed.stdout)["steps_executed"] == 25
        assert (tmp_path / "reader-finished").read_text() == "k00:v2"


def test_a_whole_batch_reader_retains_domain_coverage_checks(tmp_path):
    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text(
        textwrap.dedent("""
        import json
        from pathlib import Path
        from barca import asset, partitions
        KEYS = [f"k{i:02}" for i in range(24)]
        @asset(partitions={"k": partitions(KEYS)})
        def source(k: str) -> str:
            return k
        @asset(partitions={"k": partitions(KEYS)}, inputs={"value": source}, batch="all")
        def reader(k: list[str], value: dict[str, str]) -> dict:
            assert set(k) == set(value) == set(KEYS)
            Path("call.json").write_text(json.dumps(k))
            return value
    """)
    )
    result = barca(
        tmp_path,
        "get",
        "reader",
        "--json",
        env=clean_env(
            BARCA_POOL_SIZE="4",
            BARCA_TEST_LOAD_WINDOW="2",
        ),
    )
    assert result.returncode == 0, result.stderr
    assert len(json.loads((tmp_path / "call.json").read_text())) == 24
    assert json.loads(result.stdout)["steps_executed"] == 48
