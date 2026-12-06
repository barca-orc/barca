"""A reader may decide one key after the folded input it reads is complete (#1192)."""

import json
import textwrap

import pytest

from .helpers import barca, clean_env


@pytest.mark.parametrize("kind", ["sensor", "manual", "cutoff"])
def test_a_folded_reader_and_chain_start_and_hash_each_completed_key(tmp_path, kind):
    (tmp_path / "barca.toml").touch()
    (tmp_path / "version").write_text("v1")
    (tmp_path / "pipeline.py").write_text(
        textwrap.dedent("""
        import json
        import time
        from pathlib import Path
        from barca import Manual, asset, partitions, sensor

        KEYS = ["fast", "slow"]

        @FEED(partitions={"key": partitions(KEYS)})
        def feed(key: str) -> str:
            if key == "slow":
                deadline = time.monotonic() + 5
                while not Path("reader-finished").exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
                Path("observed.json").write_text(json.dumps(Path("reader-finished").exists()))
                return "slow"
            return "fast:" + Path("version").read_text()

        @asset(partitions={"key": partitions(KEYS)}, inputs={"value": feed})
        def reader(key: str, value: str) -> str:
            with Path("calls").open("a") as calls:
                calls.write(key + "\\n")
            return value

        @asset(partitions={"key": partitions(KEYS)}, inputs={"value": reader})
        def tail(key: str, value: str) -> str:
            with Path("tail-calls").open("a") as calls:
                calls.write(key + "\\n")
            if key == "fast":
                Path("reader-finished").write_text(value)
            return value
    """).replace(
            "@FEED(",
            {
                "sensor": "@sensor(",
                "manual": "@asset(freshness=Manual, ",
                "cutoff": "@asset(cutoff=True, ",
            }[kind],
        )
    )

    def get():
        extra = [] if kind == "sensor" else ["--refresh", "feed", "--no-cascade"]
        result = barca(
            tmp_path, "get", "tail", "--json", *extra, env=clean_env(BARCA_POOL_SIZE="4")
        )
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    get()
    assert json.loads((tmp_path / "observed.json").read_text()), (
        "reader[fast] waited for the unrelated feed[slow] observation"
    )
    before = (tmp_path / "calls").read_text().splitlines()
    assert sorted(before) == ["fast", "slow"]
    warm = get()
    assert warm["steps_executed"] == 2  # folded producers execute; reader and tail keys stay cached
    assert (tmp_path / "calls").read_text().splitlines() == before
    (tmp_path / "version").write_text("v2")
    changed = get()
    assert changed["steps_executed"] == 4  # only the changed value invalidates its reader and tail
    assert (tmp_path / "calls").read_text().splitlines() == before + ["fast"]
    assert (tmp_path / "tail-calls").read_text().splitlines() == before + ["fast"]


def test_a_failed_observation_blocks_only_its_own_key_and_can_be_retried(tmp_path):
    (tmp_path / "barca.toml").touch()
    (tmp_path / "fail").touch()
    (tmp_path / "pipeline.py").write_text(
        textwrap.dedent("""
        from pathlib import Path
        from barca import asset, partitions, sensor
        KEYS = ["bad", "good"]
        @sensor(partitions={"key": partitions(KEYS)})
        def feed(key: str) -> str:
            if key == "bad" and Path("fail").exists():
                raise ValueError("bad observation")
            return key
        @asset(partitions={"key": partitions(KEYS)}, inputs={"value": feed})
        def reader(key: str, value: str) -> str:
            with Path("calls").open("a") as calls:
                calls.write(key + "\\n")
            return value
        @asset(partitions={"key": partitions(KEYS)}, inputs={"value": reader})
        def tail(key: str, value: str) -> str:
            with Path("tail-calls").open("a") as calls:
                calls.write(key + "\\n")
            return value
    """)
    )
    failed = barca(tmp_path, "get", "tail", "--json", env=clean_env(BARCA_POOL_SIZE="4"))
    assert failed.returncode == 1, failed.stderr
    assert (tmp_path / "calls").read_text().splitlines() == ["good"]
    assert (tmp_path / "tail-calls").read_text().splitlines() == ["good"]
    (tmp_path / "fail").unlink()
    repaired = barca(tmp_path, "get", "tail", "--json", env=clean_env(BARCA_POOL_SIZE="4"))
    assert repaired.returncode == 0, repaired.stderr
    assert json.loads(repaired.stdout)["steps_executed"] == 4
    assert (tmp_path / "calls").read_text().splitlines() == ["good", "bad"]
    assert (tmp_path / "tail-calls").read_text().splitlines() == ["good", "bad"]


def test_cancellation_preserves_a_reader_key_completed_beside_a_slow_poll(tmp_path):
    import signal
    import sqlite3
    import subprocess
    from barca.api import _find_binary
    from .helpers import RUN, wait_until

    (tmp_path / "barca.toml").touch()
    (tmp_path / "hold-slow").touch()
    (tmp_path / "pipeline.py").write_text(
        textwrap.dedent("""
        import time
        from pathlib import Path
        from barca import asset, partitions, sensor
        KEYS = ["fast", "slow"]
        @sensor(partitions={"key": partitions(KEYS)})
        def feed(key: str) -> str:
            if key == "slow" and Path("hold-slow").exists():
                time.sleep(30)
            return key
        @asset(partitions={"key": partitions(KEYS)}, inputs={"value": feed})
        def reader(key: str, value: str) -> str:
            with Path("calls").open("a") as calls:
                calls.write(key + "\\n")
            return value
    """)
    )
    proc = subprocess.Popen(
        [_find_binary(), "get", "reader", "--json"],
        cwd=tmp_path,
        env=clean_env(BARCA_POOL_SIZE="4"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    def recorded():
        db = tmp_path / ".barca/metadata.db"
        if not db.exists():
            return False
        try:
            with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as conn:
                return (
                    conn.execute(
                        "SELECT count(*) FROM materializations WHERE node_id=? AND status='success'",
                        ("pipeline.py:reader[key=fast]",),
                    ).fetchone()[0]
                    == 1
                )
        except sqlite3.OperationalError:
            return False

    try:
        wait_until(recorded, timeout=20)
        proc.send_signal(signal.SIGINT)
        _out, err = proc.communicate(timeout=RUN)
        assert proc.returncode == 130, err
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.communicate(timeout=RUN)
    assert (tmp_path / "calls").read_text().splitlines() == ["fast"]
    (tmp_path / "hold-slow").unlink()
    resumed = barca(tmp_path, "get", "reader", "--json", env=clean_env(BARCA_POOL_SIZE="4"))
    assert resumed.returncode == 0, resumed.stderr
    assert json.loads(resumed.stdout)["steps_executed"] == 3
    assert (tmp_path / "calls").read_text().splitlines() == ["fast", "slow"]


def test_batch_one_keeps_its_call_shape_while_reading_settled_sensor_keys(tmp_path):
    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text(
        textwrap.dedent("""
        import json
        import time
        from pathlib import Path
        from barca import asset, partitions, sensor
        KEYS = ["fast", "slow"]
        @sensor(partitions={"key": partitions(KEYS)})
        def feed(key: str) -> str:
            if key == "slow":
                deadline = time.monotonic() + 5
                while not Path("fast-done").exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
                Path("observed").write_text(json.dumps(Path("fast-done").exists()))
            return key
        @asset(partitions={"key": partitions(KEYS)}, inputs={"values": feed}, batch=1)
        def reader(key: list[str], values: dict[str, str]) -> dict:
            assert len(key) == 1 and set(values) == set(key)
            if key == ["fast"]:
                Path("fast-done").touch()
            return {k: {"value": values[k]} for k in key}
    """)
    )
    result = barca(tmp_path, "get", "reader", "--json", env=clean_env(BARCA_POOL_SIZE="4"))
    assert result.returncode == 0, result.stderr
    assert json.loads((tmp_path / "observed").read_text())
    reader = next(s for s in json.loads(result.stdout)["steps"] if s["id"].endswith(":reader"))
    assert reader["batch_execution"]["calls"] == 2
    assert reader["batch_execution"]["keys"] == 2
