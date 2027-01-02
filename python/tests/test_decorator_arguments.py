"""An argument a barca decorator does not define is an error, not something to ignore (#284).

Until 0.18.1 `@asset(after=other)`, `@task(when=...)` or a misspelt `input=` planned and ran
with exit 0 and did nothing. The rule is in `barca docs assets`, "Accepted arguments". The
accepted names live in `crates/barca-python/src/decorator_args.rs` (where a Rust test holds the
Python stubs and the documentation tables to them); the parser cases are in
`crates/barca-service/tests/grammar_spec.rs`. This file tests what a user sees: the exit code and
the error on every command that reads the file, which commands a bad file stops, and what the
Python stubs do when the module is imported.
"""

from __future__ import annotations

import inspect
import json
import os
import subprocess
import sys
from pathlib import Path

import barca
import pytest
from .helpers import barca as run_barca

ASSET_ACCEPTS = (
    "@asset accepts: name, inputs, partitions, serializer, freshness, timeout_seconds, "
    "retries, retry_backoff, description, tags, env, weight, deterministic, cutoff, batch, extra_keys, sort_by"
)

GOOD = """
from barca import asset, task


@asset()
def fine() -> int:
    return 1


@task(inputs={"fine": fine})
def publish(fine: int) -> int:
    return fine
"""


def pipeline(decorator: str) -> str:
    return (
        "from barca import asset, task, sensor, sink, partitions, collect, Schedule\n\n\n"
        "@asset()\ndef raw() -> dict:\n    return {'x': 1}\n\n\n"
        f"{decorator}\ndef node(*args, **kwargs):\n    return 1\n"
    )


def barca_cmd(cwd: Path, *args: str) -> subprocess.CompletedProcess:
    return run_barca(cwd, *args, env=os.environ.copy())


def envelope(proc: subprocess.CompletedProcess) -> dict:
    return json.loads(
        next(line for line in reversed(proc.stderr.splitlines()) if line.startswith("{"))
    )


@pytest.mark.parametrize(
    ("decorator", "error", "remediation"),
    [
        (
            "@asset(after=raw)",
            f"`after` is not an argument of @asset. {ASSET_ACCEPTS}",
            "Remove `after`, or replace it with an argument @asset accepts. See `barca docs assets`.",
        ),
        (
            "@task(when='always')",
            "`when` is not an argument of @task. @task accepts: name, inputs, partitions, serializer, freshness, "
            "timeout_seconds, retries, retry_backoff, description, tags, env, weight, batch, extra_keys, sort_by",
            "Remove `when`, or replace it with an argument @task accepts. See `barca docs tasks`.",
        ),
        (
            "@asset(input={'raw': raw})",
            f"`input` is not an argument of @asset. Did you mean `inputs`? {ASSET_ACCEPTS}",
            "Rename `input` to `inputs`, or remove it. See `barca docs assets`.",
        ),
        (
            "@asset(partition={'k': partitions(['a'])})",
            f"`partition` is not an argument of @asset. Did you mean `partitions`? {ASSET_ACCEPTS}",
            "Rename `partition` to `partitions`, or remove it. See `barca docs assets`.",
        ),
        (
            "@asset(serialiser='pickle')",
            f"`serialiser` is not an argument of @asset. Did you mean `serializer`? {ASSET_ACCEPTS}",
            "Rename `serialiser` to `serializer`, or remove it. See `barca docs assets`.",
        ),
        (
            "@asset(**{'inputs': {'raw': raw}})",
            "@asset is called with `**` arguments. barca reads decorator arguments from the "
            f"source without running it, so it cannot see what they are. {ASSET_ACCEPTS}",
            'Write the arguments out, like `@asset(inputs={"param": upstream}, ...)`. '
            "See `barca docs assets`.",
        ),
        (
            "@asset(partitions={'k': partitions(values=['a', 'b'])})",
            "`values` is passed by keyword to partitions(), which takes it by position only. "
            "partitions() takes no keyword arguments",
            'Pass the value as the first argument, without `values=`, like `partitions(["a", "b"])`. '
            "See `barca docs partitions`.",
        ),
        (
            "@asset()\n@sink(path='out.json')",
            "`path` is passed by keyword to sink(), which takes it by position only. "
            "sink() accepts: asset, server_only, serializer, partition_by, rows_per_file",
            "Pass the value as the first argument, without `path=`, like "
            '`sink("path/to/file.json", asset=report, serializer="json")`. See `barca docs sinks`.',
        ),
        (
            "@asset(freshness=Schedule(cron='0 5 * * *'))",
            "`cron` is passed by keyword to Schedule(), which takes it by position only. "
            "Schedule() accepts: max_failures, timeout_seconds, batch",
            'Pass the value as the first argument, without `cron=`, like `Schedule("0 5 * * *")`. '
            "See `barca docs scheduling`.",
        ),
        # A value barca cannot read from the source (#665).
        (
            "@asset(inputs=make_inputs())",
            "`inputs=` must be a dict literal, got `make_inputs()`; barca reads decorator arguments "
            "from the source without running it, so it cannot see what this is",
            'Write it like `inputs={"param": upstream}`: a dict literal whose keys are parameter names '
            "as string literals and whose values name a step (`upstream`, `module.upstream`, "
            '`collect(upstream)` or `asset_ref("file.py:upstream")`). See `barca docs assets`.',
        ),
        (
            "@asset(timeout_seconds=LIMIT)",
            "`timeout_seconds=` must be a whole-number literal, got `LIMIT`; barca reads decorator "
            "arguments from the source without running it, so it cannot see what this is",
            "Write it like `timeout_seconds=600`. See `barca docs assets`.",
        ),
        (
            "@asset()\n@sink(EXPORT_PATH)",
            "the path of sink() must be a string literal, got `EXPORT_PATH`; barca reads decorator "
            "arguments from the source without running it, so it cannot see what this is",
            'Write the path as a string literal, like `sink("exports/report.parquet", asset=report)`. '
            "See `barca docs sinks`.",
        ),
        (
            "@asset()\n@sink('out.json', serializer='xml')",
            '`serializer=` names no serializer barca has: "xml"',
            'Write it like `serializer="json"`: one of "json", "pickle", "parquet" or "csv". '
            "See `barca docs sinks`.",
        ),
    ],
)
def test_the_error_names_the_node_the_argument_and_what_is_accepted(
    tmp_path: Path, decorator: str, error: str, remediation: str
) -> None:
    (tmp_path / "pipeline.py").write_text(pipeline(decorator))
    line = pipeline(decorator).splitlines().index(decorator.splitlines()[-1]) + 1

    proc = barca_cmd(tmp_path, "list", "pipeline.py", "--json")
    assert proc.returncode == 2
    assert proc.stdout == ""
    assert envelope(proc) == {
        "code": 2,
        "kind": "usage",
        "error": f"Parse error: pipeline.py:node (line {line}): {error}",
        "remediation": remediation,
    }

    # Human mode: the same two sentences as prose, the fix on the last line, once.
    proc = barca_cmd(tmp_path, "list", "pipeline.py", "--pretty")
    assert proc.returncode == 2
    assert proc.stderr == (f"Parse error: pipeline.py:node (line {line}): {error}\n{remediation}\n")


@pytest.mark.parametrize(
    "args",
    [
        ("list", "pipeline.py"),
        ("plan", "pipeline.py"),
        ("status", "pipeline.py"),
        ("get", "pipeline.py"),
        ("get", "raw", "pipeline.py"),
        ("get", "raw", "pipeline.py", "--dry-run"),
        ("run", "node", "pipeline.py"),
        ("stats", "raw", "pipeline.py"),
        ("sql", "select 1", "pipeline.py"),
    ],
)
def test_every_command_that_reads_the_file_exits_2_and_runs_nothing(
    tmp_path: Path, args: tuple[str, ...]
) -> None:
    (tmp_path / "pipeline.py").write_text(pipeline("@task(when='always')"))
    proc = barca_cmd(tmp_path, *args)
    assert proc.returncode == 2, proc.stderr
    assert "`when` is not an argument of @task" in proc.stderr
    assert proc.stdout == ""
    # Nothing ran: `raw` (asked for by name, and fine in itself) has no artifact.
    assert not (tmp_path / ".barca" / "artifacts").exists()


def test_one_bad_file_stops_every_command_that_reads_it_and_no_other(tmp_path: Path) -> None:
    """The scope is the file, as for a syntax error: a command that reads the file fails,
    whatever its target; a command given other files does not read it."""
    (tmp_path / "barca.toml").write_text("")
    (tmp_path / "good.py").write_text(GOOD)
    (tmp_path / "sub").mkdir()
    (tmp_path / "sub" / "bad.py").write_text(pipeline("@asset(after=raw)"))

    # No file arguments: the whole project is read, so the target's own file being fine
    # does not help.
    for args in (("list",), ("get", "fine"), ("run", "publish"), ("status", "fine")):
        proc = barca_cmd(tmp_path, *args, "--json")
        assert proc.returncode == 2, args
        assert envelope(proc)["error"].startswith(
            "Parse error: sub/bad.py:node (line 9): `after` is not an argument of @asset."
        ), args

    # Naming the files to read leaves the bad one out.
    proc = barca_cmd(tmp_path, "get", "fine", "good.py", "-o", "value", "--json")
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout)["final_output"] == 1

    # `history` reads no source file.
    assert barca_cmd(tmp_path, "history", "--json").returncode == 0


def test_a_decorator_that_is_not_barcas_is_not_checked(tmp_path: Path) -> None:
    (tmp_path / "pipeline.py").write_text(
        "import barca\n\n\n"
        "def asset(**options):\n    return lambda f: f\n\n\n"
        "@asset(owner='me')\ndef mine() -> int:\n    return 1\n"
    )
    proc = barca_cmd(tmp_path, "list", "pipeline.py", "--json")
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout)["nodes"] == []


# ─── Arguments that work are not rejected ─────────────────────────────────────

WORKING = """
from barca import asset, sensor, task, partitions


@sensor(partitions={"k": partitions(["a", "b"])}, serializer="pickle")
def watch(k: str):
    return (True, {"key": k})


@task(partitions={"k": partitions(["a", "b"])}, serializer="pickle")
def publish(k: str):
    print("publishing", k)
    return {"key": k}


@task(serializer="pickle")
def plain_task():
    return {1, 2}


@sensor(serializer="pickle")
def plain_sensor():
    return (True, {1, 2})
"""


def test_partitions_and_serializer_work_on_tasks_and_sensors_as_on_0_18_1(tmp_path: Path) -> None:
    """The check rejects only arguments that had no effect. These had one on 0.18.1, where
    this file produced the same runs and the same artifact files: a partitioned task or sensor
    runs once per key, and `serializer=` decides the format its value is stored in."""
    (tmp_path / "pipeline.py").write_text(WORKING)

    proc = barca_cmd(tmp_path, "run", "publish", "pipeline.py", "--json")
    assert proc.returncode == 0, proc.stderr
    result = json.loads(proc.stdout)
    assert result["steps_executed"] == 2
    assert [(s["id"], s["partitions"]["total"]) for s in result["steps"]] == [
        ("pipeline.py:publish", 2)
    ]
    logs = barca_cmd(tmp_path, "logs", result["run_id"], "--json")
    assert logs.returncode == 0, logs.stderr
    assert "publishing" not in proc.stderr
    assert sorted(row["line"] for row in json.loads(logs.stdout)) == [
        "publishing a",
        "publishing b",
    ]

    proc = barca_cmd(tmp_path, "get", "watch", "pipeline.py", "-o", "value", "--json")
    assert proc.returncode == 0, proc.stderr
    result = json.loads(proc.stdout)
    assert result["steps_executed"] == 2
    assert result["steps"][0]["partitions"]["total"] == 2

    for command, target in (("run", "plain_task"), ("get", "plain_sensor")):
        proc = barca_cmd(tmp_path, command, target, "pipeline.py", "--json")
        assert proc.returncode == 0, proc.stderr
        # A set is not JSON: only the forced pickle format can hold it.
        assert json.loads(proc.stdout)["final_output"]["_barca_artifact"]["format"] == "pickle"

    artifacts = sorted(
        (p.parent.parent.name, p.suffix)
        for p in (tmp_path / ".barca" / "artifacts").rglob("*")
        if p.is_file()
    )
    assert artifacts == [
        ("pipeline.py--plain_sensor", ".pkl"),
        ("pipeline.py--plain_task", ".pkl"),
        # Every partition of an asset is in the asset's directory.
        ("pipeline.py--publish", ".pkl"),
        ("pipeline.py--publish", ".pkl"),
        ("pipeline.py--watch", ".pkl"),
        ("pipeline.py--watch", ".pkl"),
    ]


@pytest.mark.parametrize(
    ("decorator", "error"),
    [
        (
            "@asset()\n@sink()",
            "sink() takes one positional argument (`path`), and is called with none.",
        ),
        (
            "@asset()\n@sink('out.txt', 'json')",
            "sink() takes one positional argument (`path`), and is called with 2.",
        ),
        (
            "@asset(partitions={'k': partitions(['a'], ['b'])})",
            "partitions() takes one positional argument (`values`), and is called with 2.",
        ),
        (
            "@asset(inputs={'raw': collect()})",
            "collect() takes one positional argument (`asset_fn`), and is called with none.",
        ),
    ],
)
def test_the_number_of_positional_arguments_is_checked(
    tmp_path: Path, decorator: str, error: str
) -> None:
    (tmp_path / "pipeline.py").write_text(pipeline(decorator))
    proc = barca_cmd(tmp_path, "list", "pipeline.py", "--json")
    assert proc.returncode == 2
    assert error in envelope(proc)["error"]
    # Python agrees: the module does not import.
    standalone = subprocess.run(
        [sys.executable, str(tmp_path / "pipeline.py")], capture_output=True, text=True
    )
    assert standalone.returncode == 1 and "TypeError" in standalone.stderr


# ─── The Python stubs ─────────────────────────────────────────────────────────

NODE_DECORATORS = (barca.asset, barca.sensor, barca.task)


@pytest.mark.parametrize(
    "stub",
    [
        *NODE_DECORATORS,
        barca.sink,
        barca.partitions,
        barca.partitions_from,
        barca.collect,
        barca.asset_ref,
        barca.Schedule,
    ],
)
def test_no_stub_takes_arbitrary_arguments(stub) -> None:
    kinds = {p.kind for p in inspect.signature(stub).parameters.values()}
    assert inspect.Parameter.VAR_KEYWORD not in kinds
    assert inspect.Parameter.VAR_POSITIONAL not in kinds


def test_an_unknown_argument_is_a_type_error_when_the_module_is_imported(tmp_path: Path) -> None:
    """`python pipeline.py` fails on the same argument the binary rejects."""
    for decorator, message in [
        ("@asset(after=raw)", "asset() got an unexpected keyword argument 'after'"),
        ("@task(when=1)", "task() got an unexpected keyword argument 'when'"),
        ("@sensor(inputs={})", "sensor() got an unexpected keyword argument 'inputs'"),
        ("@asset()\n@sink('o.json', mode='a')", "sink() got an unexpected keyword argument 'mode'"),
        (
            "@asset(freshness=Schedule(cron='* * * * *'))",
            "positional-only arguments passed as keyword",
        ),
        (
            "@asset(inputs={'r': collect(asset_fn=raw)})",
            "positional-only arguments passed as keyword",
        ),
        (
            "@asset(partitions={'k': partitions(values=[1])})",
            "positional-only arguments passed as keyword",
        ),
    ]:
        path = tmp_path / "pipeline.py"
        path.write_text(pipeline(decorator))
        proc = subprocess.run([sys.executable, str(path)], capture_output=True, text=True)
        assert proc.returncode == 1, decorator
        assert "TypeError" in proc.stderr and message in proc.stderr, (decorator, proc.stderr)


def test_every_documented_argument_still_works_standalone() -> None:
    """Each decorator still returns the function unchanged, with every argument it defines."""
    from barca import (
        Always,
        Manual,
        Schedule,
        asset,
        asset_ref,
        collect,
        partitions,
        sensor,
        sink,
        task,
    )

    def fn():
        return 1

    assert asset(fn) is fn and sensor(fn) is fn and task(fn) is fn
    common = dict(
        name="n",
        timeout_seconds=5,
        retries=2,
        retry_backoff=0.5,
        description="d",
        tags={"a": "b"},
        env=["HOME"],
    )
    assert (
        asset(
            inputs={"x": collect(fn), "y": asset_ref("p.py:fn")},
            partitions={"k": partitions(["a"]), "j": barca.partitions_from(fn)},
            serializer="json",
            freshness=Always,
            **common,
        )(fn)
        is fn
    )
    split = dict(partitions={"k": partitions(["a"])}, serializer="pickle")
    assert sensor(freshness=Schedule("*/5 * * * *"), **split, **common)(fn) is fn
    assert task(inputs={"x": fn}, freshness=Manual, **split, **common)(fn) is fn
    assert sink("out.json", asset=fn, serializer="json") is None
    assert Schedule("0 5 * * *").cron == "0 5 * * *"
