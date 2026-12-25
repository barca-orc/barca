"""`--partition` on a target below a fan-in (#1390, `barca docs partitions`, "Selecting keys"):
the selected keys read the fan-in, so it is computed whole, over every key of what it collects,
and then the selected keys. Nothing is computed from some of the keys it reads. Steps outside
the selection run only under `--with-upstream`; cache hits need no flag."""

import json
import os
import subprocess
from pathlib import Path

import barca
import pytest

from .helpers import RUN, clean_env
from .helpers import barca as run_barca
from .served import Serve

PIPELINE = """
from barca import asset, collect, partitions, task


@asset(partitions={"k": partitions(["a", "b", "c"])})
def base(k: str) -> int:
    return {"a": 1, "b": 2, "c": 3}[k]


@asset(partitions={"day": partitions(["d1", "d2"])})
def rate(day: str) -> int:
    return {"d1": 10, "d2": 20}[day]


@asset(inputs={"values": collect(base)})
def total(values: list) -> int:
    return sum(values)


@asset(inputs={"b": base, "t": total}, partitions={"k": partitions(["a", "b", "c"])})
def share(k: str, b: int, t: int) -> str:
    return f"{k}: {b} of {t}"


@asset(inputs={"s": share}, partitions={"k": partitions(["a", "b", "c"])})
def report(k: str, s: str) -> str:
    return s.upper()


@asset(
    inputs={"b": base, "t": total, "rates": collect(rate)},
    partitions={"k": partitions(["a", "b", "c"]), "day": partitions(["d1", "d2"])},
)
def detail(k: str, day: str, b: list, t: int, rates: list) -> str:
    return f"{k}/{day}: base={sorted(b)} of {t} rates={sorted(rates)}"


@task(inputs={"r": report}, partitions={"k": partitions(["a", "b", "c"])})
def notify(k: str, r: str) -> str:
    return f"sent {r}"
"""


def _env() -> dict[str, str]:
    env = {**os.environ, "BARCA_REMOTE": "off", "BARCA_POOL_SIZE": "2"}
    for key in ("BARCA_OUTPUT", "BARCA_SERVER"):
        env.pop(key, None)
    return env


def cli(project: Path, *args: str, code: int = 0) -> subprocess.CompletedProcess:
    proc = run_barca(project, *args, env=_env(), timeout=RUN)
    assert proc.returncode == code, proc.stderr
    return proc


def doc(proc: subprocess.CompletedProcess) -> dict:
    return json.loads(proc.stdout.strip().splitlines()[-1])


def error(proc: subprocess.CompletedProcess) -> dict:
    return json.loads(proc.stderr.strip().splitlines()[-1])


def steps(d: dict) -> dict[str, dict]:
    return {s["id"].split(":", 1)[1]: s for s in d["steps"]}


def ran(d: dict) -> dict[str, list[str] | None]:
    """Each step that ran (or would): its keys, `None` for an unpartitioned one."""
    out = {}
    for name, s in steps(d).items():
        p = s.get("partitions")
        if p and p["will_run"]:
            out[name] = sorted(p["will_run_keys"])
        elif not p and (s.get("status") == "ran" or s.get("action") == "run"):
            out[name] = None
    return out


def make(root: Path) -> Path:
    root.mkdir(exist_ok=True)
    (root / "pipeline.py").write_text(PIPELINE)
    (root / "barca.toml").write_text("")
    return root


@pytest.fixture()
def project(tmp_path):
    return make(tmp_path / "project")


SELECT_A = ("get", "report", "pipeline.py", "--partition", "k=a")
ALL_KEYS = ["k=a", "k=b", "k=c"]


def test_an_uncached_upstream_is_refused_before_anything_runs_and_names_the_flag(project):
    for extra in ((), ("--dry-run",)):
        e = error(cli(project, *SELECT_A, *extra, "--json", code=2))
        assert e["kind"] == "usage"
        assert e["error"] == (
            "--partition: the selected keys read 'base', 'total' whole, and bringing them up to "
            "date would run 3 steps outside the selection (base: 2 keys; total)."
        )
        assert "--with-upstream" in e["remediation"]
    assert not (project / ".barca" / "artifacts").exists()


def test_the_flag_computes_the_fan_in_whole_and_only_the_selected_key(project, tmp_path):
    dry = cli(project, *SELECT_A, "--with-upstream", "--dry-run", "--json")
    assert ran(doc(dry)) == {
        "base": ALL_KEYS,
        "total": None,
        "share": ["k=a"],
        "report": ["k=a"],
    }
    assert doc(dry)["summary"]["will_run"] == 6
    assert not (project / ".barca" / "artifacts").exists()

    proc = cli(project, *SELECT_A, "--with-upstream", "--json", "-o", "value")
    d = doc(proc)
    assert d["final_output"] == {"k=a": "A: 1 OF 6"}
    # Exactly what the dry run listed: every key of what the fan-in collects, the fan-in, and
    # the selected key of the nodes below it. No other key of `share` or `report`.
    assert ran(d) == ran(doc(dry))
    assert d["steps_executed"] == 6
    sel = d["partition_selection"]
    assert sel["upstream_nodes"] == ["pipeline.py:base", "pipeline.py:total"]
    assert sel["skipped_nodes"] == []
    assert {n["id"]: (n["selected"], n["skipped"]) for n in sel["nodes"]} == {
        "pipeline.py:share": (1, 2),
        "pipeline.py:report": (1, 2),
    }
    assert (
        "[barca] note: --partition: the selected keys read base, total whole: they are brought "
        "up to date over every key, from cache where fresh."
    ) in proc.stderr

    # The fan-in is the full build's: the same value under the same run hash, in a project
    # that never saw a selection.
    other = make(tmp_path / "full")
    full = doc(cli(other, "get", "report", "pipeline.py", "--json", "-o", "value"))
    assert full["final_output"]["k=a"] == d["final_output"]["k=a"]
    assert steps(full)["total"]["run_hash"] == steps(d)["total"]["run_hash"]
    whole = doc(cli(other, "get", "total", "pipeline.py", "--json", "-o", "value"))
    here = doc(cli(project, "get", "total", "pipeline.py", "--json", "-o", "value"))
    assert whole["final_output"] == here["final_output"] == 6
    assert steps(here)["total"]["status"] == "cached"

    # And a full build here computes only what the selection left out.
    rest = doc(cli(project, "get", "report", "pipeline.py", "--json"))
    assert ran(rest) == {"share": ["k=b", "k=c"], "report": ["k=b", "k=c"]}


def test_a_cached_upstream_needs_no_flag_and_costs_only_cache_hits(project):
    cli(project, "get", "total", "pipeline.py")
    dry = doc(
        cli(project, "get", "report", "pipeline.py", "--partition", "k=b", "--dry-run", "--json")
    )
    assert ran(dry) == {"share": ["k=b"], "report": ["k=b"]}
    d = doc(
        cli(project, "get", "report", "pipeline.py", "--partition", "k=b", "--json", "-o", "value")
    )
    assert d["final_output"] == {"k=b": "B: 2 OF 6"}
    assert ran(d) == {"share": ["k=b"], "report": ["k=b"]}
    assert d["steps_executed"] == 2
    s = steps(d)
    assert s["total"]["status"] == "cached"
    assert (s["base"]["partitions"]["cached"], s["base"]["partitions"]["total"]) == (3, 3)
    assert d["partition_selection"]["upstream_nodes"] == ["pipeline.py:base", "pipeline.py:total"]

    # The collected node's code changes: its other keys and the fan-in are work outside the
    # selection again (its selected key is the selection's own).
    source = (project / "pipeline.py").read_text()
    (project / "pipeline.py").write_text(source.replace('"c": 3}', '"c": 4}'))
    e = error(cli(project, "get", "report", "pipeline.py", "--partition", "k=a", "--json", code=2))
    assert "would run 3 steps outside the selection (base: 2 keys; total)" in e["error"]
    d = doc(cli(project, *SELECT_A, "--with-upstream", "--json", "-o", "value"))
    assert d["final_output"] == {"k=a": "A: 1 OF 7"}


def test_a_target_partitioned_differently_from_its_input_reads_it_whole(project, tmp_path):
    """`detail` has two dimensions: it reads `base` (one of them) and the fan-in whole, and
    collects `rate` over the other. Selecting on both, every key of `base` and `rate` is
    needed, and one key of `detail`."""
    select = ("get", "detail", "pipeline.py", "--partition", '{"k": "a", "day": "d1"}')
    e = error(cli(project, *select, "--json", code=2))
    assert "would run 4 steps outside the selection" in e["error"]
    for part in ("base: 2 keys", "rate: 1 key", "total"):
        assert part in e["error"], e["error"]
    d = doc(cli(project, *select, "--with-upstream", "--json", "-o", "value"))
    assert ran(d) == {
        "base": ALL_KEYS,
        "rate": ["day=d1", "day=d2"],
        "total": None,
        "detail": ["day=d1,k=a"],
    }
    assert d["steps_executed"] == 7
    assert sorted(d["partition_selection"]["upstream_nodes"]) == [
        "pipeline.py:base",
        "pipeline.py:rate",
        "pipeline.py:total",
    ]
    assert d["final_output"] == {"day=d1,k=a": "a/d1: base=[1, 2, 3] of 6 rates=[10, 20]"}
    full = doc(
        cli(make(tmp_path / "full"), "get", "detail", "pipeline.py", "--json", "-o", "value")
    )
    assert full["final_output"]["day=d1,k=a"] == d["final_output"]["day=d1,k=a"]
    assert steps(full)["total"]["run_hash"] == steps(d)["total"]["run_hash"]
    # Another value of one dimension afterwards: everything it reads is cached, and only its
    # own keys run, for both days.
    again = doc(cli(project, "get", "detail", "pipeline.py", "--partition", "k=b", "--json"))
    assert ran(again) == {"detail": ["day=d1,k=b", "day=d2,k=b"]}
    assert again["steps_executed"] == 2


def test_a_task_below_a_fan_in_runs_for_the_selected_key(project):
    select = ("run", "notify", "pipeline.py", "--partition", "k=c")
    e = error(cli(project, *select, "--json", code=2))
    assert "--with-upstream" in e["remediation"]
    d = doc(cli(project, *select, "--with-upstream", "--json"))
    assert ran(d) == {
        "base": ALL_KEYS,
        "total": None,
        "share": ["k=c"],
        "report": ["k=c"],
        "notify": ["k=c"],
    }
    assert d["final_output"] == {"k=c": "sent C: 3 OF 6"}


def test_the_python_api_passes_the_flag(project, monkeypatch):
    monkeypatch.chdir(project)
    for key, value in _env().items():
        monkeypatch.setenv(key, value)
    with pytest.raises(barca.BarcaError, match="--with-upstream"):
        barca.get("report", "pipeline.py", partition="k=a")
    assert barca.get("report", "pipeline.py", partition="k=a", with_upstream=True) == {
        "k=a": "A: 1 OF 6"
    }
    assert barca.run("notify", "pipeline.py", partition={"k": "b"}, with_upstream=True) == {
        "k=b": "sent B: 2 OF 6"
    }
    # Cached by now: no flag needed.
    assert barca.get("report", "pipeline.py", partition="k=c") == {"k=c": "C: 3 OF 6"}


def test_without_a_narrowed_target_a_fan_in_is_skipped_or_refused_as_before(project):
    d = doc(cli(project, "get", "pipeline.py", "--partition", "k=a", "--json"))
    assert set(d["partition_selection"]["skipped_nodes"]) == {
        "pipeline.py:total",
        "pipeline.py:share",
        "pipeline.py:report",
        "pipeline.py:detail",
    }
    assert "upstream_nodes" not in d["partition_selection"]
    assert ran(d) == {"base": ["k=a"], "rate": ["day=d1", "day=d2"]}
    err = cli(project, "get", "total", "pipeline.py", "--partition", "k=a", code=2)
    assert "'total' reads every key of 'base'" in err.stderr
    # The flag makes no fan-in a target computable for some keys.
    err = cli(
        project, "get", "total", "pipeline.py", "--partition", "k=a", "--with-upstream", code=2
    )
    assert "'total' reads every key of 'base'" in err.stderr
    err = cli(project, "get", "report", "pipeline.py", "--with-upstream", code=2)
    assert "--partition" in err.stderr


def test_the_flag_without_a_target_is_a_usage_error_not_ignored(project, monkeypatch):
    # With no target fan-ins are skipped, so there is nothing the flag could apply to.
    for files in (("pipeline.py",), ()):
        e = error(
            cli(project, "get", *files, "--partition", "k=a", "--with-upstream", "--json", code=2)
        )
        assert e["kind"] == "usage" and e["code"] == 2
        assert e["error"].startswith("--with-upstream needs a target")
        assert "barca get <target>" in e["remediation"]
    assert not (project / ".barca" / "artifacts").exists()
    monkeypatch.chdir(project)
    for key, value in _env().items():
        monkeypatch.setenv(key, value)
    with pytest.raises(barca.BarcaError, match="needs a target") as raised:
        barca.get("pipeline.py", partition="k=a", with_upstream=True)
    assert raised.value.kind == "usage"


def test_a_target_without_selected_keys_beside_one_with_them_is_refused_for_what_is_true(
    project,
):
    # `total` runs here (the selected key of `share` reads it), so the refusal of a second
    # target below it must not say the selection skips `total`.
    source = (project / "pipeline.py").read_text()
    (project / "pipeline.py").write_text(
        source
        + """

@asset(inputs={"t": total})
def doubled(t: int) -> int:
    return t * 2
"""
    )
    e = error(
        cli(
            project,
            "get",
            "share,doubled",
            "pipeline.py",
            "--partition",
            "k=a",
            "--with-upstream",
            "--json",
            code=2,
        )
    )
    assert e["error"] == (
        "--partition: 'doubled' has no selected keys and depends on 'total', which this run "
        "computes only for the selected keys of another target, so it cannot be computed for a "
        "selection of keys."
    )
    assert e["remediation"] == "Get 'doubled' without --partition."


def test_a_partitioned_sensor_above_the_fan_in_needs_the_flag_on_every_run(tmp_path):
    # A sensor is polled on every run, so its other keys are never cache hits.
    project = tmp_path / "sensors"
    project.mkdir()
    (project / "barca.toml").write_text("")
    (project / "pipeline.py").write_text(
        """
from barca import asset, collect, partitions, sensor


@sensor(partitions={"k": partitions(["a", "b", "c"])})
def feed(k: str) -> int:
    return {"a": 1, "b": 2, "c": 3}[k]


@asset(inputs={"values": collect(feed)})
def total(values: list) -> int:
    return sum(values)


@asset(inputs={"f": feed, "t": total}, partitions={"k": partitions(["a", "b", "c"])})
def share(k: str, f: int, t: int) -> str:
    return f"{k}: {f} of {t}"
"""
    )
    cli(project, "get", "share", "pipeline.py", "--json")
    select = ("get", "share", "pipeline.py", "--partition", "k=a")
    for _ in range(2):
        e = error(cli(project, *select, "--json", code=2))
        assert e["error"] == (
            "--partition: the selected keys read 'feed', 'total' whole, and bringing them up "
            "to date would run 2 steps outside the selection (feed: 2 keys)."
        )
        d = doc(cli(project, *select, "--with-upstream", "--json", "-o", "value"))
        assert d["final_output"] == {"k=a": "a: 1 of 6"}


def test_a_server_request_computes_a_cached_upstream_and_refuses_the_flag(project):
    server = Serve(project, "--no-schedule", env=clean_env(BARCA_POOL_SIZE="2"))
    url = f"http://127.0.0.1:{server.port}"
    try:
        select = ("get", "report", "--partition", "k=a", "--server", url)
        e = error(cli(project, *select, "--json", code=2))
        assert "would run 3 steps outside the selection" in e["error"]
        err = cli(project, *select, "--with-upstream", code=2)
        assert "--with-upstream is not sent to a server yet" in err.stderr
        cli(project, "get", "total", "--server", url)
        d = doc(cli(project, *select, "--json"))
        assert ran(d) == {"share": ["k=a"], "report": ["k=a"]}
        assert d["partition_selection"]["upstream_nodes"] == [
            "pipeline.py:base",
            "pipeline.py:total",
        ]
    finally:
        server.stop()
