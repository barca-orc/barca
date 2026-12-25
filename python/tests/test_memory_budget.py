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


FAN = """
from functools import partial
from barca import asset, parallel, task

@task()
def branch(i: int) -> int:
    span(f"branch_{i}", 1.2)
    return i

# The ready queue takes these in the reverse of this order: fan, mem_x, mem_y.

@asset
def mem_y() -> int:
    span("mem_y", 0.3)
    return 2

@asset
def mem_x() -> int:
    span("mem_x", 0.5)
    return 1

@asset
def fan() -> list:
    span("fan_start", 0.0)
    out = parallel(*[partial(branch, i) for i in range(2)])
    span("fan_end", 0.0)
    return out

@asset(inputs={"f": fan, "x": mem_x, "y": mem_y})
def total(f: list, x: int, y: int) -> int:
    return sum(f) + x + y
"""


def test_a_step_stopped_in_parallel_keeps_its_memory_and_its_branches_do_not_wait_for_it(tmp_path):
    """Real workers: `fan` is estimated at 8 GB of a 10 GB budget and stops in `parallel()`.

    Its branches have no estimate and reserve no memory; they queue behind `mem_y` in the ready
    order, so they start once `mem_x` has ended. While only `fan`'s memory is held, `mem_x` (6 GB)
    starts although 8 + 6 is over the budget: memory held only by a stopped step holds nothing
    back. `mem_y` (3 GB) then waits for `mem_x` to end: 6 + 3 fits the budget by itself, and
    does not with the 8 GB `fan` holds until its branches, which outlast `mem_x`, are done.
    """
    (tmp_path / "p.py").write_text(SPAN + textwrap.dedent(FAN))
    cli(tmp_path, "get", "total", "p.py")
    (tmp_path / "spans.txt").unlink(missing_ok=True)
    estimates = {"p.py:fan": (8 * GB, 3), "p.py:mem_x": (6 * GB, 3), "p.py:mem_y": (3 * GB, 3)}

    def refresh(**env):
        (tmp_path / "spans.txt").unlink(missing_ok=True)
        seed(tmp_path, estimates)
        proc = cli(
            tmp_path,
            "get",
            "total",
            "p.py",
            "--refresh",
            "fan,mem_x,mem_y",
            "-o",
            "value",
            "--json",
            **env,
        )
        return json.loads(proc.stdout)["final_output"], spans(tmp_path)

    # Without a budget the two overlap: what separates them below is the budget alone.
    value, got = refresh()
    assert value == 4
    assert peak(got, {"mem_x", "mem_y"}) == 2, got

    value, got = refresh(BARCA_MEMORY_BUDGET="10GB")
    assert value == 4
    assert {"branch_0", "branch_1", "fan_start", "fan_end", "mem_x", "mem_y"} <= set(got), got
    # What the rest stands on: `fan` was first in the queue, so `mem_x` waited for its memory.
    assert got["fan_start"][0] < got["mem_x"][0], got
    # `mem_x` ran while `fan` was stopped in `parallel()`, not after it.
    assert got["mem_x"][1] < got["fan_end"][0], got
    assert peak(got, {"mem_x", "mem_y"}) == 1, got


def fresh(root, name):
    """A project nothing has run in: no step has a recorded peak."""
    project = root / name
    project.mkdir()
    write(project)
    return project


def test_a_step_with_no_recorded_peak_reserves_the_memory_default(tmp_path):
    """Real workers, first runs: nothing is seeded, since no step has run before.

    `mem_a` and `mem_b` are ready together. Each reserves `memory_default` of the budget, so
    two defaults that do not fit it together run one after the other, and two that fit overlap.
    """

    def first_run(name, **env):
        project = fresh(tmp_path, name)
        proc = cli(project, "get", "total", "p.py", "-o", "value", "--json", **env)
        return json.loads(proc.stdout), proc.stderr, peak(spans(project), {"mem_a", "mem_b"})

    # Off by default: under a budget alone, a step with no estimate reserves nothing.
    _, stderr, together = first_run("budget_only", BARCA_MEMORY_BUDGET="10GB")
    assert together == 2
    assert "waits for memory" not in stderr

    # The default alone does nothing: there is no budget to reserve it of.
    _, _, together = first_run("default_only", BARCA_MEMORY_DEFAULT="6GB")
    assert together == 2

    # 6 GB + 6 GB does not fit 10 GB: one after the other, and the run says why.
    tight, stderr, together = first_run(
        "tight", BARCA_MEMORY_BUDGET="10GB", BARCA_MEMORY_DEFAULT="6GB"
    )
    assert together == 1
    assert (
        "waits for memory: no estimate, the default 6 GB, 6 GB of the 10 GB memory budget in use"
        in stderr
    ), stderr

    # 4 GB + 4 GB fits: they overlap.
    roomy, _, together = first_run("roomy", BARCA_MEMORY_BUDGET="10GB", BARCA_MEMORY_DEFAULT="4GB")
    assert together == 2

    # The default decides when steps run, never what they compute.
    assert tight["final_output"] == roomy["final_output"] == 3
    hashes = lambda doc: {s["id"]: s.get("run_hash") for s in doc["steps"]}  # noqa: E731
    assert hashes(tight) == hashes(roomy)


def test_a_recorded_peak_replaces_the_memory_default(tmp_path):
    """A step that has an estimate is counted at it, below the default or above it.

    Seeded, as in the tests above: 1 GB each, under a default of 6 GB and a budget of 10 GB,
    the two overlap where two steps with no estimate do not.
    """
    write(tmp_path)
    cli(tmp_path, "get", "total", "p.py")
    (tmp_path / "spans.txt").unlink(missing_ok=True)
    seed(tmp_path, {"p.py:mem_a": (1 * GB, 3), "p.py:mem_b": (1 * GB, 3)})
    cli(
        tmp_path,
        "get",
        "total",
        "p.py",
        "--refresh",
        "mem_a,mem_b",
        BARCA_MEMORY_BUDGET="10GB",
        BARCA_MEMORY_DEFAULT="6GB",
    )
    assert peak(spans(tmp_path), {"mem_a", "mem_b"}) == 2


def test_the_dry_run_shows_the_memory_default_and_which_steps_take_it(tmp_path):
    write(tmp_path)
    (tmp_path / "barca.toml").write_text(
        '[execution]\nmemory_budget = "10GB"\nmemory_default = "6GB"\n'
    )
    dry = json.loads(cli(tmp_path, "get", "total", "p.py", "--dry-run", "--json").stdout)
    assert dry["memory_budget"] == 10 * GB
    assert dry["memory_default"] == 6 * GB
    by_default = {"bytes": 6 * GB, "observations": 0, "source": "default"}
    assert {s["id"]: s.get("memory") for s in dry["steps"]} == {
        "p.py:mem_a": by_default,
        "p.py:mem_b": by_default,
        "p.py:total": by_default,
    }

    # Without the setting the key is absent and such a step has no `memory`.
    (tmp_path / "barca.toml").write_text('[execution]\nmemory_budget = "10GB"\n')
    dry = json.loads(cli(tmp_path, "get", "total", "p.py", "--dry-run", "--json").stdout)
    assert "memory_default" not in dry
    assert all("memory" not in s for s in dry["steps"])

    (tmp_path / "barca.toml").write_text('[execution]\nmemory_default = "50%"\n')
    bad = cli(tmp_path, "get", "total", "p.py", "--dry-run", code=2)
    assert "[execution] memory_default" in bad.stderr
