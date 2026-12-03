"""Memory estimates and the opt-in memory budget (#1152).

A step's own peak memory is known per step only on Linux, so the estimates are seeded in the
metadata database (`cost_estimates`) instead of measured: the budget is what is under test,
not the measurement. Each step records when it started and ended; the assertions read how many
steps ran at once from those spans, not from wall time.
"""

import contextlib
import json
import os
import sqlite3
import textwrap

from .helpers import barca
from .test_step_capacity import SPAN, peak, spans

GB = 1_000_000_000

TWO = """
from barca import asset

@asset
def mem_a() -> int:
    span("mem_a", 0.8)
    return 1

@asset
def mem_b() -> int:
    span("mem_b", 0.8)
    return 2

@asset(inputs={"a": mem_a, "b": mem_b})
def total(a: int, b: int) -> int:
    return a + b
"""


def cli(root, *args, code=0, **env):
    proc = barca(
        root,
        *args,
        env={**os.environ, "BARCA_REMOTE": "off", "BARCA_POOL_SIZE": "4", **env},
    )
    assert proc.returncode == code, proc.stderr
    return proc


def write(root):
    (root / "p.py").write_text(SPAN + textwrap.dedent(TWO))
    (root / "spans.txt").unlink(missing_ok=True)


def seed(root, estimates):
    """Set the memory estimate of each node, as if its earlier runs had recorded it."""
    with contextlib.closing(sqlite3.connect(root / ".barca" / "metadata.db")) as conn:
        for node, (memory_bytes, observations) in estimates.items():
            conn.execute(
                "INSERT INTO cost_estimates (node_id, base_id, estimate_seconds, cpu_seconds, "
                "max_rss_bytes, samples, memory_bytes, memory_samples) "
                "VALUES (?1, ?1, 1.0, 1.0, ?2, ?3, ?2, ?3) "
                "ON CONFLICT(node_id) DO UPDATE SET memory_bytes = ?2, memory_samples = ?3",
                (node, memory_bytes, observations),
            )
        conn.commit()


def refresh(root, **env):
    """Compute mem_a and mem_b again, side by side if the budget lets them."""
    (root / "spans.txt").unlink(missing_ok=True)
    seed(root, {"p.py:mem_a": (6 * GB, 3), "p.py:mem_b": (6 * GB, 3)})
    proc = cli(
        root, "get", "total", "p.py", "--refresh", "mem_a,mem_b", "-o", "value", "--json", **env
    )
    return json.loads(proc.stdout), proc.stderr


def test_a_budget_runs_steps_one_after_the_other_unless_both_fit(tmp_path):
    write(tmp_path)
    first = json.loads(cli(tmp_path, "get", "total", "p.py", "-o", "value", "--json").stdout)
    assert first["final_output"] == 3

    # Without a budget the estimates change nothing: the two run together.
    _, _ = refresh(tmp_path)
    assert peak(spans(tmp_path), {"mem_a", "mem_b"}) == 2

    # 6 GB + 6 GB does not fit 10 GB: one after the other, and the run says why.
    tight, stderr = refresh(tmp_path, BARCA_MEMORY_BUDGET="10GB")
    assert peak(spans(tmp_path), {"mem_a", "mem_b"}) == 1
    assert "waits for memory: estimated 6 GB, 6 GB of the 10 GB memory budget in use" in stderr, (
        stderr
    )

    # A budget large enough for both lets them overlap.
    roomy, _ = refresh(tmp_path, BARCA_MEMORY_BUDGET="16GB")
    assert peak(spans(tmp_path), {"mem_a", "mem_b"}) == 2

    # The budget decides when steps run, never what they compute.
    assert tight["final_output"] == roomy["final_output"] == 3
    hashes = lambda doc: {s["id"]: s.get("run_hash") for s in doc["steps"]}  # noqa: E731
    assert hashes(tight) == hashes(roomy)


def test_a_step_larger_than_the_budget_still_runs(tmp_path):
    write(tmp_path)
    cli(tmp_path, "get", "total", "p.py")
    (tmp_path / "spans.txt").unlink(missing_ok=True)
    seed(tmp_path, {"p.py:mem_a": (50 * GB, 1), "p.py:mem_b": (1 * GB, 1)})
    doc = json.loads(
        cli(
            tmp_path,
            "get",
            "total",
            "p.py",
            "--refresh",
            "mem_a,mem_b",
            "-o",
            "value",
            "--json",
            BARCA_MEMORY_BUDGET="10GB",
        ).stdout
    )
    assert doc["final_output"] == 3
    # mem_a counts as the whole budget: it runs alone.
    assert peak(spans(tmp_path), {"mem_a", "mem_b"}) == 1


def test_the_dry_run_shows_each_estimate_and_the_budget(tmp_path):
    write(tmp_path)
    cli(tmp_path, "get", "total", "p.py")
    seed(tmp_path, {"p.py:mem_a": (6 * GB, 3)})
    (tmp_path / "barca.toml").write_text('[execution]\nmemory_budget = "12GB"\n')
    dry = json.loads(
        cli(tmp_path, "get", "total", "p.py", "--dry-run", "--refresh", "mem_a", "--json").stdout
    )
    assert dry["memory_budget"] == 12 * GB
    memory = {s["id"]: s.get("memory") for s in dry["steps"]}
    assert memory["p.py:mem_a"] == {"bytes": 6 * GB, "observations": 3, "source": "node"}
    # mem_b's estimate rests on what its first run measured: on Linux always, elsewhere only
    # when its step raised its worker's peak. Either way it is labelled.
    if memory["p.py:mem_b"] is not None:
        assert memory["p.py:mem_b"]["observations"] >= 1
        assert memory["p.py:mem_b"]["source"] == "node"

    (tmp_path / "barca.toml").write_text('[execution]\nmemory_budget = "50%"\n')
    bad = cli(tmp_path, "get", "total", "p.py", "--dry-run", code=2)
    assert "[execution] memory_budget" in bad.stderr
