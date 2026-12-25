"""A run-level switch for sinks (#1389): `--sinks off` and `--sinks local:<dir>`.

To run a pipeline as an experiment its `@sink`s must stay away from the destinations the code
declares, without editing the code. These tests check that:

- no sink is written under `off`, and every sink is written under `<dir>` at the documented
  path under `local:<dir>`;
- the declared destination is never opened for writing: a local one is byte-identical after
  the run (or still absent), a remote one's filesystem is never asked for, and the worker,
  the publisher and the helpers refuse a declared path that reaches them anyway;
- caching is not poisoned either way: a run hash is the same in every mode, a redirected or
  skipped write leaves the declared destination owed (a later run that writes sinks as
  declared publishes it, without running the step), and a result cached by such a run is
  still written under `<dir>` by a redirected run;
- the mode is in the run's JSON, the history and `barca status`;
- flag, then `BARCA_SINKS`, then `sinks` under `[env.<name>]`;
- a run on a server refuses the flag and the variable;
- `barca.sink_path` gives user code the path this run writes.
"""

import json
import os
from pathlib import Path

import pytest

from barca import _sinks

from .helpers import REPO, RUN, barca, clean_env

pytest.importorskip("pandas")
pytest.importorskip("pyarrow")

CASES = json.loads((REPO / "crates/barca-model/src/sinks_mode_cases.json").read_text())

PIPELINE = """
import pandas as pd
from barca import asset, partitions, sink


@asset()
@sink("exports/report.json")
@sink("s3://barca-test-no-such-bucket/exports/report.json")
def report() -> dict:
    return {"n": 1}


@asset(partitions={"k": partitions(["a", "b"])})
@sink("exports/scored/")
@sink("exports/by_key.csv")
def scored(k: str) -> pd.DataFrame:
    return pd.DataFrame({"k": [k], "n": [1]})
"""

LOCAL_ONLY = """
from barca import asset, sink


@asset()
@sink("exports/report.json")
def report() -> dict:
    return {"n": 1}
"""

# Loaded by every Python process of a run (PYTHONPATH): a remote filesystem that is asked for,
# or an upload, is written down and refused. Nothing in a run with sinks off or redirected
# may get that far.
TRIPWIRE = """
from barca import _storage


def _tripped(what):
    def refuse(*args, **kwargs):
        with open({log!r}, "a") as f:
            f.write(what + " " + repr(args[:1]) + "\\n")
        raise PermissionError("tripwire: " + what)
    return refuse


_storage.get_fs = _tripped("get_fs")
_storage.put_file = _tripped("put_file")
"""


def run(cwd: Path, *args: str, env: dict | None = None):
    full = clean_env(PYTHONPATH=f"{cwd}{os.pathsep}{os.environ.get('PYTHONPATH', '')}")
    full.update(env or {})
    return barca(cwd, *args, env=full, timeout=RUN)


def get(cwd: Path, *args: str, env: dict | None = None) -> tuple[dict, str]:
    proc = run(cwd, "get", "pipeline.py", "--json", *args, env=env)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    return json.loads(proc.stdout), proc.stderr


def project(tmp_path: Path, code: str = PIPELINE) -> Path:
    cwd = tmp_path / "proj"
    cwd.mkdir()
    (cwd / "pipeline.py").write_text(code)
    (cwd / "sitecustomize.py").write_text(TRIPWIRE.format(log=str(tmp_path / "tripped.txt")))
    return cwd


def tree(root: Path) -> dict[str, tuple[bytes, int]]:
    """Every file under `root` with its bytes and its modification time."""
    return {
        str(p.relative_to(root)): (p.read_bytes(), p.stat().st_mtime_ns)
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def status_of(cwd: Path, node: str, env: dict | None = None) -> dict:
    proc = run(cwd, "status", "pipeline.py", "--json", env=env)
    assert proc.returncode == 0, proc.stderr
    (found,) = [n for n in json.loads(proc.stdout)["nodes"] if n["id"] == node]
    return found["cache"]


# ─── The mapping ─────────────────────────────────────────────────────────────


@pytest.mark.parametrize("declared, written", CASES)
def test_a_declared_target_maps_as_the_coordinator_maps_it(declared, written):
    assert _sinks.local_target("/x", declared) == f"/x/{written}"


# ─── No sink reaches its declared destination ────────────────────────────────


def test_off_writes_no_sink_anywhere(tmp_path):
    cwd = project(tmp_path)

    result, stderr = get(cwd, "--sinks", "off")

    assert result["steps_executed"] == 3, result
    assert result["sinks_mode"] == {"mode": "off"}
    assert "sinks" not in result, result  # nothing is owed by this run
    assert "[barca] sinks: off for this run (--sinks)" in stderr
    assert not (cwd / "exports").exists()
    assert not (tmp_path / "tripped.txt").exists(), (tmp_path / "tripped.txt").read_text()
    # No staging is left behind either.
    assert [p.name for p in cwd.iterdir() if "barca-staging" in p.name] == []


def test_local_writes_every_sink_under_the_directory_and_leaves_the_declared_paths(tmp_path):
    cwd = project(tmp_path)
    # What the declared destinations hold before the experiment: someone else's files.
    (cwd / "exports/scored").mkdir(parents=True)
    (cwd / "exports/report.json").write_text('{"production": true}')
    (cwd / "exports/by_key_k_a.csv").write_text("production\n")
    (cwd / "exports/scored/_barca_sink.json").write_text('{"barca_sink": 1, "asset": "x"}')
    (cwd / "exports/scored/keep.parquet").write_bytes(b"production")
    before = tree(cwd / "exports")
    siblings = sorted(p.name for p in cwd.iterdir())

    result, stderr = get(cwd, "--sinks", "local:out/exp")

    out = cwd / "out/exp"
    assert result["sinks_mode"] == {"mode": "local", "dir": str(out)}
    assert "sinks" not in result, result
    assert f"[barca] sinks: redirected to {out}/ for this run (--sinks)" in stderr
    assert json.loads((out / "_rel/exports/report.json").read_text()) == {"n": 1}
    remote = out / "s3/barca-test-no-such-bucket/exports/report.json"
    assert json.loads(remote.read_text()) == {"n": 1}
    assert (out / "_rel/exports/scored/_barca_sink.json").exists()
    assert sorted(p.name for p in (out / "_rel/exports/scored").iterdir()) == [
        "_barca_sink.json",
        "k=a",
        "k=b",
    ]
    assert (out / "_rel/exports/by_key_k_a.csv").exists()
    assert (out / "_rel/exports/by_key_k_b.csv").exists()
    # The declared destinations: the same bytes, the same times, and nothing new beside them.
    assert tree(cwd / "exports") == before
    made = ("out", ".barca", "__pycache__")
    assert sorted(p.name for p in cwd.iterdir() if p.name not in made) == siblings
    assert not (tmp_path / "tripped.txt").exists(), (tmp_path / "tripped.txt").read_text()


def test_the_tripwire_is_on_the_path_of_a_run_that_writes_sinks_as_declared(tmp_path):
    """The control of the two tests above: without the switch the same pipeline asks for the
    remote filesystem and writes the local paths."""
    cwd = project(tmp_path)

    result, _ = get(cwd)

    assert "sinks_mode" not in result
    tripped = (tmp_path / "tripped.txt").read_text()
    assert "put_file" in tripped or "get_fs" in tripped, tripped
    assert result["sinks"]["owed"] == 1, result
    assert json.loads((cwd / "exports/report.json").read_text()) == {"n": 1}


def staged_file(tmp_path: Path) -> str:
    path = tmp_path / "staged.json"
    path.write_text("{}")
    return str(path)


@pytest.mark.parametrize("setting", ["off", "local:{out}", "nonsense"])
def test_a_declared_path_that_reaches_python_anyway_is_refused(tmp_path, monkeypatch, setting):
    """The coordinator hands a run's processes the paths the run writes. If one were handed a
    declared path all the same, it refuses it: every way a sink is written, claimed, swapped
    in or deleted goes through the guard."""
    pd = pytest.importorskip("pandas")
    declared = tmp_path / "declared"
    (declared / "ds").mkdir(parents=True)
    (declared / "file.json").write_text('{"production": true}')
    (declared / "ds/_barca_sink.json").write_text(
        json.dumps({"barca_sink": 1, "asset": "p.py:a", "dims": ["k"], "partition_by": []})
    )
    (declared / "ds/k=gone").mkdir()
    (declared / "ds/k=gone/part-0.parquet").write_bytes(b"production")
    before = tree(declared)
    monkeypatch.setenv("BARCA_SINKS", setting.format(out=tmp_path / "out"))
    monkeypatch.chdir(tmp_path)
    file_sink = {"path": str(declared / "file.json")}
    dataset = {"path": str(declared / "ds") + "/", "dims": ["k"]}
    remote = {"path": "s3://barca-test-no-such-bucket/x.json"}
    frame = pd.DataFrame({"n": [1]})
    step = {"sinks": [file_sink, dataset, remote], "partition": {"k": "a"}}
    staging = tmp_path / "staging/1/sinks-r"

    for sink, value in ((file_sink, {"n": 1}), (dataset, frame), (remote, {"n": 1})):
        with pytest.raises(_sinks.SinkError, match="refusing to write"):
            _sinks.write_sink(value, sink, step, "p.py:a[k=a]", "json")
        with pytest.raises(_sinks.SinkError, match="refusing to write"):
            _sinks.prepare_sink(value, sink, step, "p.py:a[k=a]", "json", None, staging)
    with pytest.raises(_sinks.SinkError):
        _sinks.write_sinks({"n": 1}, step, "p.py:a[k=a]", "json")
    published = [
        _sinks.publish_one(
            {"id": "1", "kind": "file", "staged": staged_file(tmp_path), "path": file_sink["path"]}
        ),
        _sinks.publish_one(
            {"id": "2", "kind": "file", "staged": staged_file(tmp_path), "path": remote["path"]}
        ),
        _sinks.publish_one(
            {
                "id": "3",
                "kind": "dataset",
                "staged": str(tmp_path / "nothing"),
                "prefix": str(declared / "ds"),
                "rel": "k=a",
                "layout": {"dims": ["k"], "partition_by": [], "format": "parquet"},
                "asset": "p.py:a",
            }
        ),
    ]
    assert [p["status"] for p in published] == ["failed"] * 3, published
    assert all("refusing to write" in p["error"] for p in published), published
    pruned = _sinks.prune(
        {
            "datasets": [
                {
                    "path": dataset["path"],
                    "asset": "p.py:a",
                    "dims": ["k"],
                    "keys": [["a"]],
                    "digest": "d",
                }
            ]
        }
    )
    assert "refusing to write" in pruned["datasets"][0]["error"], pruned
    artifact = tmp_path / "artifact.json"
    artifact.write_text('{"n": 1}')
    republished = _sinks.republish(
        {
            "items": [
                {
                    "node_id": "p.py:a",
                    "path": str(artifact),
                    "format": "json",
                    "sinks": [file_sink, remote],
                }
            ]
        }
    )
    errors = [s.get("error", "") for s in republished["items"][0]["sinks"]]
    assert all("refusing to write" in e for e in errors), republished

    assert tree(declared) == before
    assert sorted(p.name for p in tmp_path.iterdir() if "barca-staging" in p.name) == []


def test_a_symlink_out_of_the_directory_is_not_followed(tmp_path, monkeypatch):
    out = tmp_path / "out"
    (out / "_rel").mkdir(parents=True)
    production = tmp_path / "production.json"
    production.write_text('{"production": true}')
    (out / "_rel/report.json").symlink_to(production)
    monkeypatch.setenv("BARCA_SINKS", f"local:{out}")

    with pytest.raises(_sinks.SinkError, match="outside it"):
        _sinks.write_sink({"n": 1}, {"path": str(out / "_rel/report.json")}, {}, "p.py:a", "json")

    assert production.read_text() == '{"production": true}'


# ─── Caching ─────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("mode", ["off", "local:out"])
def test_a_later_run_still_writes_the_declared_destination(tmp_path, mode):
    """The experiment computes the step. The declared destination does not hold the result,
    `barca status` says so, and the next ordinary run publishes it from the cache."""
    cwd = project(tmp_path, LOCAL_ONLY)

    result, _ = get(cwd, "--sinks", mode)
    assert result["steps_executed"] == 1
    assert not (cwd / "exports").exists()
    cache = status_of(cwd, "pipeline.py:report")
    assert (cache["state"], cache["reason"]) == ("unsynced", "sink_owed"), cache
    assert "exports/report.json is not published" in cache["detail"], cache
    assert ("off" if mode == "off" else "redirected to") in cache["detail"], cache

    result, stderr = get(cwd)

    assert result["steps_executed"] == 0, result  # the run hash is the same in every mode
    assert "sink exports/report.json: republished the cached result of report" in stderr
    assert json.loads((cwd / "exports/report.json").read_text()) == {"n": 1}
    assert status_of(cwd, "pipeline.py:report")["state"] == "cached"
    # And a third run has nothing left to do.
    written = (cwd / "exports/report.json").stat().st_mtime_ns
    result, stderr = get(cwd)
    assert "republished" not in stderr
    assert (cwd / "exports/report.json").stat().st_mtime_ns == written


def test_a_result_cached_by_an_ordinary_run_is_still_written_under_the_directory(tmp_path):
    cwd = project(tmp_path, LOCAL_ONLY)
    get(cwd)
    get(cwd)  # proven fresh: the next ordinary run would not look at it again
    declared = tree(cwd / "exports")

    result, stderr = get(cwd, "--sinks", "local:out")

    out = cwd / "out/_rel/exports/report.json"
    assert result["steps_executed"] == 0, result
    assert f"sink {out}: republished the cached result of report" in stderr
    assert json.loads(out.read_text()) == {"n": 1}
    assert tree(cwd / "exports") == declared
    # The same directory again: it holds the result, nothing is written.
    written = out.stat().st_mtime_ns
    _, stderr = get(cwd, "--sinks", "local:out")
    assert "republished" not in stderr
    assert out.stat().st_mtime_ns == written
    # Another directory is another destination.
    get(cwd, "--sinks", "local:other")
    assert (cwd / "other/_rel/exports/report.json").exists()
    # The declared destination was current throughout: it is not owed.
    assert status_of(cwd, "pipeline.py:report")["state"] == "cached"
    _, stderr = get(cwd)
    assert "republished" not in stderr
    assert tree(cwd / "exports") == declared


def test_off_on_a_cached_result_changes_nothing(tmp_path):
    cwd = project(tmp_path, LOCAL_ONLY)
    get(cwd)
    declared = tree(cwd / "exports")

    result, _ = get(cwd, "--sinks", "off")

    assert result["steps_executed"] == 0
    assert tree(cwd / "exports") == declared
    assert status_of(cwd, "pipeline.py:report")["state"] == "cached"


# ─── Visibility ──────────────────────────────────────────────────────────────


def test_the_history_shows_where_a_run_wrote_its_sinks(tmp_path):
    cwd = project(tmp_path, LOCAL_ONLY)
    off, _ = get(cwd, "--sinks", "off")
    local, _ = get(cwd, "--sinks", "local:out", "--refresh-all")
    declared, _ = get(cwd)

    proc = run(cwd, "history", "--json")
    assert proc.returncode == 0, proc.stderr
    runs = {r["run_id"]: r for r in json.loads(proc.stdout)["runs"]}
    assert runs[off["run_id"]]["sinks_mode"] == {"mode": "off"}
    assert runs[local["run_id"]]["sinks_mode"] == {"mode": "local", "dir": str(cwd / "out")}
    assert "sinks_mode" not in runs[declared["run_id"]]

    proc = run(cwd, "history", local["run_id"], "--json")
    assert proc.returncode == 0, proc.stderr
    one = json.loads(proc.stdout)
    assert one["run"]["sinks_mode"] == {"mode": "local", "dir": str(cwd / "out")}, one
    proc = run(cwd, "history", local["run_id"], "--pretty")
    assert f"sinks redirected to {cwd / 'out'}/" in proc.stdout, proc.stdout

    proc = run(cwd, "history", "--pretty")
    assert proc.returncode == 0, proc.stderr
    assert "sinks off" in proc.stdout, proc.stdout
    assert f"sinks redirected to {cwd / 'out'}/" in proc.stdout, proc.stdout


def test_status_follows_the_environments_setting(tmp_path):
    """With the mode set for the environment (the variable, or barca.toml), its runs never
    write the declared destinations: they are not owed there, and status says which mode."""
    cwd = project(tmp_path, LOCAL_ONLY)
    env = {"BARCA_SINKS": "off"}
    get(cwd, env=env)

    proc = run(cwd, "status", "pipeline.py", "--json", env=env)
    assert proc.returncode == 0, proc.stderr
    status = json.loads(proc.stdout)
    assert status["sinks_mode"] == {"mode": "off"}, status.keys()
    (node,) = [n for n in status["nodes"] if n["id"] == "pipeline.py:report"]
    assert node["cache"]["state"] == "cached", node
    proc = run(cwd, "status", "pipeline.py", "--pretty", env=env)
    assert "Sinks: off in this environment" in proc.stdout, proc.stdout
    # Without the setting the same record reads as owed.
    assert status_of(cwd, "pipeline.py:report")["reason"] == "sink_owed"


# ─── Precedence and usage errors ─────────────────────────────────────────────


def test_the_flag_comes_before_the_variable_and_the_variable_before_the_file(tmp_path):
    cwd = project(tmp_path, LOCAL_ONLY)
    (cwd / "barca.toml").write_text('[env.default]\nsinks = "local:from-toml"\n')

    toml, stderr = get(cwd)
    assert toml["sinks_mode"] == {"mode": "local", "dir": str(cwd / "from-toml")}
    assert "(sinks in barca.toml)" in stderr

    var, stderr = get(cwd, env={"BARCA_SINKS": "local:from-var"})
    assert var["sinks_mode"] == {"mode": "local", "dir": str(cwd / "from-var")}
    assert "(BARCA_SINKS)" in stderr

    flag, _ = get(cwd, "--sinks", "off", env={"BARCA_SINKS": "local:from-var"})
    assert flag["sinks_mode"] == {"mode": "off"}

    declared, _ = get(cwd, "--sinks", "declared", env={"BARCA_SINKS": "off"})
    assert "sinks_mode" not in declared
    assert (cwd / "exports/report.json").exists()

    # The file's setting is the environment's own: another environment is not redirected.
    other, _ = get(cwd, "--env", "other")
    assert "sinks_mode" not in other


@pytest.mark.parametrize(
    "args, env, names",
    [
        (["--sinks", "on"], {}, "--sinks"),
        (["--sinks", "local:"], {}, "--sinks"),
        (["--sinks", "local:s3://bucket/x"], {}, "--sinks"),
        ([], {"BARCA_SINKS": "nowhere"}, "BARCA_SINKS"),
    ],
)
def test_a_value_that_is_not_a_mode_is_a_usage_error(tmp_path, args, env, names):
    cwd = project(tmp_path, LOCAL_ONLY)

    proc = run(cwd, "get", "pipeline.py", "--json", *args, env=env)

    assert proc.returncode == 2, proc.stdout + proc.stderr
    assert names in proc.stderr and "local:<dir>" in proc.stderr, proc.stderr
    assert not (cwd / "exports").exists()


def test_an_unknown_setting_in_the_file_is_a_usage_error(tmp_path):
    cwd = project(tmp_path, LOCAL_ONLY)
    (cwd / "barca.toml").write_text('[env.default]\nsinks = "elsewhere"\n')

    proc = run(cwd, "get", "pipeline.py", "--json")

    assert proc.returncode == 2, proc.stdout + proc.stderr
    assert "[env.default] sinks" in proc.stderr, proc.stderr
    assert not (cwd / "exports").exists()


@pytest.mark.parametrize(
    "args, env, asked",
    [
        (["--sinks", "off"], {}, "--sinks off"),
        (["--sinks", "local:out"], {}, "--sinks local:out"),
        ([], {"BARCA_SINKS": "off"}, "BARCA_SINKS=off"),
    ],
)
@pytest.mark.parametrize("command", [["get", "report"], ["run", "report"]])
def test_a_run_on_a_server_refuses_the_switch(tmp_path, command, args, env, asked):
    """A request to a server does not carry the mode, so the command stops before it sends
    anything: nothing listens at this address."""
    cwd = project(tmp_path, LOCAL_ONLY)

    proc = run(cwd, *command, "--server", "http://127.0.0.1:9", *args, env=env)

    assert proc.returncode == 2, proc.stdout + proc.stderr
    assert asked in proc.stderr and "--local" in proc.stderr, proc.stderr


def test_a_server_follows_its_own_setting_for_every_run(tmp_path, serve):
    """A `barca serve` started with the mode applies it to the runs it executes, and answers
    no request from the cache alone: the directory is filled."""
    cwd = project(tmp_path, LOCAL_ONLY)
    get(cwd)  # an ordinary run first: the result is cached, the declared sink written
    declared = tree(cwd / "exports")
    env = clean_env(
        BARCA_SINKS="local:out",
        PYTHONPATH=f"{cwd}{os.pathsep}{os.environ.get('PYTHONPATH', '')}",
    )
    server = serve("--no-schedule", root=cwd, env=env)

    proc = run(cwd, "get", "report", "--server", server.url, "--json")

    assert proc.returncode == 0, proc.stdout + proc.stderr
    result = json.loads(proc.stdout)
    assert result["sinks_mode"] == {"mode": "local", "dir": str(cwd / "out")}, result
    assert json.loads((cwd / "out/_rel/exports/report.json").read_text()) == {"n": 1}
    assert tree(cwd / "exports") == declared


def test_a_dry_run_writes_nothing(tmp_path):
    cwd = project(tmp_path, LOCAL_ONLY)

    proc = run(cwd, "get", "pipeline.py", "--dry-run", "--json", "--sinks", "local:out")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert not (cwd / "out").exists() and not (cwd / "exports").exists()


# ─── Reading a sink's file from user code ────────────────────────────────────

READER = """
import os

import barca
from barca import asset, sensor, sink


@asset()
@sink("exports/report.json")
def report() -> dict:
    return {"n": 1}


@sensor()
def report_file():
    path = barca.sink_path("exports/report.json")
    return {"path": path, "there": path is not None and os.path.exists(path)}


@asset(inputs={"seen": report_file})
def summary(seen: dict) -> dict:
    return seen
"""


@pytest.mark.parametrize(
    "args, path",
    [
        ([], "exports/report.json"),
        (["--sinks", "local:out"], "{cwd}/out/_rel/exports/report.json"),
        (["--sinks", "off"], None),
    ],
)
def test_user_code_asks_where_a_declared_target_is_written(tmp_path, args, path):
    cwd = project(tmp_path, READER)
    path = path and path.format(cwd=cwd)

    get(cwd, *args)
    # The second run's sensor sees the file the first run's sink wrote.
    result, _ = get(cwd, *args)

    proc = run(cwd, "get", "summary", "pipeline.py", "-o", "value", *args)
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout) == {"path": path, "there": path is not None}, result


def test_sink_path_outside_a_run_is_the_declared_path(monkeypatch):
    import barca

    monkeypatch.delenv("BARCA_SINKS", raising=False)
    assert barca.sink_path("s3://bucket/x.json") == "s3://bucket/x.json"
    monkeypatch.setenv("BARCA_SINKS", "local:/abs/out")
    assert barca.sink_path("s3://bucket/x.json") == "/abs/out/s3/bucket/x.json"
    assert barca.sink_path("exports/scored/") == "/abs/out/_rel/exports/scored/"
    monkeypatch.setenv("BARCA_SINKS", "off")
    assert barca.sink_path("s3://bucket/x.json") is None
    monkeypatch.setenv("BARCA_SINKS", "sideways")
    with pytest.raises(barca.BarcaError) as caught:
        barca.sink_path("s3://bucket/x.json")
    assert caught.value.kind == "usage"
