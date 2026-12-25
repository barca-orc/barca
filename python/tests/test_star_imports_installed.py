"""A star import of an installed library is not a reason to stop a project (#1373, #1374).

`from invoke import *`, `from fabric.api import *`, `from celery import *`: files like these
sit beside pipelines in a repository, decorate with that library's bare `@task` or `@sensor`,
call its `group(...)` or `parallel(...)`, and are not barca's business. A name the file never
binds, where star imports of modules that are not the project's (installed, or missing) are
all that can bind it, is taken for that module's, as up to 0.63.9: no error, no warning, the
same output.

`CORPUS` is those layouts. Every command below gives what the 0.63.9 wheel gives for it; with
`BARCA_STAR_BASELINE` set to another `barca` binary the test also compares exit code, stdout
and stderr with that binary byte for byte (how the expectations here were taken from 0.63.9).
`STILL_STOPS` is what does stop: a project module barca cannot answer for is among the star
imports.
"""

import json
import os
import shutil
import subprocess

import pytest

from .helpers import QUICK, barca, clean_env

PIPELINE = "from barca import asset\n\n\n@asset\ndef rows() -> int:\n    return 1\n"
TOTALS = "@asset\ndef totals() -> int:\n    return 2\n"


def task(name: str = "deploy", arg: str = "c") -> str:
    return f"@task\ndef {name}({arg}):\n    pass\n"


# A project: its files, and the ids a walk lists. Each has `pipeline.py` unless it says so.
CORPUS: dict[str, tuple[dict[str, str], list[str]]] = {
    # ── Not pipeline files; they mention barca, so a walk has always read them. ──
    "invoke tasks beside `import barca`": (
        {"tasks.py": "import barca\nfrom invoke import *\n\n\n" + task()},
        ["pipeline.py:rows"],
    ),
    "invoke tasks beside `from barca import get`": (
        {"tasks.py": "from barca import get\nfrom invoke import *\n\n\n" + task("show")},
        ["pipeline.py:rows"],
    ),
    "a fabfile beside `from barca import Client`": (
        {"fabfile.py": "from barca import Client\nfrom fabric.api import *\n\n\n" + task(arg="")},
        ["pipeline.py:rows"],
    ),
    "fabric's `@parallel` on a task": (
        {
            "fabfile.py": "import barca\nfrom fabric.api import *\n\n\n@task\n@parallel\n"
            "def deploy():\n    run('true')\n"
        },
        ["pipeline.py:rows"],
    ),
    "a star import of a module that does not exist": (
        {"tasks.py": "import barca\nfrom nowhere import *\n\n\n" + task()},
        ["pipeline.py:rows"],
    ),
    "two installed star imports": (
        {"tasks.py": "import barca\nfrom os.path import *\nfrom invoke import *\n\n\n" + task()},
        ["pipeline.py:rows"],
    ),
    # ── Not pipeline files, no barca line: a walk now reads them for the star import of ──
    # ── a project module that has one, and must find nothing in them.                  ──
    "invoke tasks that star-import a module with `import barca`": (
        {
            "common.py": "import barca\n\n\ndef latest():\n    return barca.get('rows')\n",
            "tasks.py": "from common import *\nfrom invoke import *\n\n\n" + task("show"),
        },
        ["pipeline.py:rows"],
    ),
    "invoke tasks that star-import a module with `from barca import get`": (
        {
            "common.py": "from barca import get\n\n\ndef latest():\n    return get('rows')\n",
            "tasks.py": "from invoke import *\nfrom common import *\n\n\n" + task("show"),
        },
        ["pipeline.py:rows"],
    ),
    "a fabfile that star-imports settings with `from barca import Client`": (
        {
            "settings.py": "from barca import Client\n\nHOST = 'localhost'\n",
            "fabfile.py": "from settings import *\nfrom fabric.api import *\n\n\n" + task(arg=""),
        },
        ["pipeline.py:rows"],
    ),
    "invoke tasks that star-import the pipeline file": (
        {"tasks.py": "from invoke import *\nfrom pipeline import *\n\n\n" + task("show")},
        ["pipeline.py:rows"],
    ),
    # ── Pipeline files that also use a library through a star import. ──
    "celery's bare `@task` in a pipeline file": (
        {
            "jobs.py": "from celery import *\nfrom barca import asset\n\napp = Celery('jobs')\n\n\n"
            + TOTALS
            + "\n\n"
            + task("send", "")
        },
        ["jobs.py:totals", "pipeline.py:rows"],
    ),
    "dagster's bare `@sensor` in a pipeline file": (
        {
            "defs.py": "from dagster import *\nfrom barca import asset\n\n\n"
            + TOTALS
            + "\n\n@sensor(job=None)\ndef tick(context):\n    pass\n"
        },
        ["defs.py:totals", "pipeline.py:rows"],
    ),
    "prefect's bare `@task` and `@flow` in a pipeline file": (
        {
            "flows.py": "from prefect import *\nfrom barca import asset\n\n\n"
            + task("step", "")
            + "\n\n@flow\ndef main():\n    return step()\n\n\n"
            + TOTALS
        },
        ["flows.py:totals", "pipeline.py:rows"],
    ),
    "airflow's bare `@task` and `@dag` in a pipeline file": (
        {
            "dags.py": "from airflow.decorators import *\nfrom barca import asset\n\n\n"
            + task("extract", "")
            + "\n\n@dag(schedule=None)\ndef daily():\n    extract()\n\n\n"
            + TOTALS
        },
        ["dags.py:totals", "pipeline.py:rows"],
    ),
    "celery's module-level `group(...)`": (
        {
            "jobs.py": "from celery import *\nfrom barca import asset\n\n\n"
            + TOTALS
            + "\n\njob = group(signature('a'), signature('b'))\n"
        },
        ["jobs.py:totals", "pipeline.py:rows"],
    ),
    "an installed library's `parallel(...)` in a node body": (
        {
            "work.py": "from joblib import *\nfrom barca import asset\n\n\n@asset\n"
            "def totals() -> int:\n    return len(parallel(lambda: 1, lambda: 2))\n"
        },
        ["pipeline.py:rows", "work.py:totals"],
    ),
    "an installed library's `Schedule` and `collect` beside a node": (
        {
            "work.py": "from toolkit import *\nfrom barca import asset\n\n"
            "EVERY = Schedule('hourly')\n\n\n@asset\ndef totals() -> int:\n"
            "    return len(collect([1, 2]))\n"
        },
        ["pipeline.py:rows", "work.py:totals"],
    ),
    # ── No barca line anywhere in the file: read only when it is named. ──
    "a fabfile, named": (
        {"fabfile.py": "from fabric.api import *\n\n\n" + task(arg="")},
        ["pipeline.py:rows"],
    ),
    "celery tasks and a `group(...)`, named": (
        {
            "jobs.py": "from celery import *\n\n\n"
            + task("send", "")
            + "\n\njob = group(send.s(), send.s())\n"
        },
        ["pipeline.py:rows"],
    ),
    "dagster's `@asset` and `@sensor`, named": (
        {
            "defs.py": "from dagster import *\n\n\n@asset\ndef table():\n    return 1\n\n\n"
            "@sensor(job=None)\ndef tick(context):\n    pass\n"
        },
        ["pipeline.py:rows"],
    ),
    "a bare `@asset` under `from os.path import *`, named": (
        {"a.py": "from os.path import *\n\n\n@asset\ndef own() -> int:\n    return 1\n"},
        ["pipeline.py:rows"],
    ),
    "`@barca.asset` under a star import of a missing module, named": (
        {"a.py": "from nowhere import *\n\n\n@barca.asset\ndef own() -> int:\n    return 1\n"},
        ["pipeline.py:rows"],
    ),
}

WALKS = (("list", "--json"), ("list", ".", "--json"), ("plan",))


def commands(files: dict[str, str]) -> list[tuple[str, ...]]:
    """The walks, and every file of the project named."""
    named = [
        command for file in sorted(files) for command in (("list", file, "--json"), ("plan", file))
    ]
    return [*WALKS, *named]


def write(root, files: dict[str, str]):
    root.mkdir(parents=True, exist_ok=True)
    (root / "barca.toml").touch()
    for name, text in {"pipeline.py": PIPELINE, **files}.items():
        (root / name).write_text(text)
    return root


def listed(stdout: str) -> list[str]:
    return [node["id"] for node in json.loads(stdout)["nodes"]]


def planned(stdout: str) -> list[str]:
    plan = json.loads(stdout)
    steps = [
        step for phase in plan["phases"] for stream in phase["streams"] for step in stream["steps"]
    ]
    assert len(steps) == plan["total_steps"]
    return sorted(steps)


@pytest.mark.parametrize("layout", CORPUS)
def test_a_star_import_of_an_installed_module_changes_nothing(tmp_path, layout):
    files, walked = CORPUS[layout]
    root = write(tmp_path / "p", files)
    files = {"pipeline.py": PIPELINE, **files}
    baseline = os.environ.get("BARCA_STAR_BASELINE")
    for command in commands(files):
        proc = barca(root, *command, env=clean_env(), timeout=QUICK)
        got = (proc.returncode, proc.stdout, proc.stderr)
        assert got[::2] == (0, ""), (command, proc.stderr)
        # A named file: its own nodes, which are the walk's nodes that are in it.
        file = next((arg for arg in command if arg.endswith(".py")), None)
        ids = [i for i in walked if file is None or i.startswith(f"{file}:")]
        assert sorted((listed if command[0] == "list" else planned)(proc.stdout)) == ids, command
        if baseline:
            shutil.rmtree(root / ".barca", ignore_errors=True)
            old = subprocess.run(
                [baseline, *command],
                cwd=root,
                env=clean_env(),
                capture_output=True,
                text=True,
                timeout=QUICK,
                stdin=subprocess.DEVNULL,
            )
            assert got == (old.returncode, old.stdout, old.stderr), command
            shutil.rmtree(root / ".barca", ignore_errors=True)


# What stops, where 0.63.9 listed the file's nodes wrongly or not at all: a project module
# barca cannot answer for is among the star imports that can bind the name. Python has the
# name the installed library's in each of these, and barca cannot know that.
STILL_STOPS = {
    # `common` binds `task` to barca's; the star import after it may bind it again. Named,
    # this was the error on 0.63.9 too; a walk did not read the file.
    "a later installed star import, after a project module that binds barca's name": (
        {
            "common.py": "from barca import asset, task\n",
            "tasks.py": "from common import *\nfrom invoke import *\n\n\n" + task(),
        },
        "cannot tell whether this decorator is barca's @task: `from invoke import *` (line 2) "
        "comes after the import from barca and may bind the name again",
    ),
    # `common` is not read (a star import of its own): what it binds is not known.
    "a project module with a star import of its own": (
        {
            "common.py": "import barca\nfrom fabric.api import *\n",
            "fabfile.py": "from common import *\n\n\n" + task(arg=""),
        },
        "only `from common import *` (line 1) can bind it, and barca cannot read what it "
        "binds: common.py (line 2) uses a star import of its own",
    ),
    "an installed star import beside such a module": (
        {
            "common.py": "import barca\n\nNAMES = globals()\n",
            "tasks.py": "from invoke import *\nfrom common import *\n\n\n" + task(),
        },
        "`from invoke import *` (line 1): it is not a module of this project (an installed or "
        "a missing one); `from common import *` (line 2): common.py (line 3) uses `globals`",
    ),
}


@pytest.mark.parametrize("layout", STILL_STOPS)
def test_a_project_module_barca_cannot_answer_for_still_stops_the_file(tmp_path, layout):
    """One such file fails a whole-project command (exit 2, no nodes on stdout). Importing the
    name by name, or leaving the file out of the walk, is the way past it."""
    files, message = STILL_STOPS[layout]
    root = write(tmp_path / "p", files)
    file = next(name for name in files if name != "common.py")
    for command in (("list", "--json"), ("plan",), ("list", file, "--json")):
        proc = barca(root, *command, env=clean_env(), timeout=QUICK)
        assert (proc.returncode, proc.stdout) == (2, ""), command
        assert message in json.loads(proc.stderr.strip().splitlines()[-1])["error"], command
    # By name from the library: the file is the library's, and the project lists.
    library = "fabric.api" if file == "fabfile.py" else "invoke"
    (root / file).write_text(
        files[file].replace("\n\n\n", f"\nfrom {library} import task\n\n\n", 1)
    )
    assert listed(barca(root, "list", "--json", env=clean_env(), timeout=QUICK).stdout) == [
        "pipeline.py:rows"
    ]
    # Left out of the walk: it lists; naming the file still reads it.
    (root / file).write_text(files[file])
    (root / "barca.toml").write_text(f'[discovery]\nexclude = ["{file}"]\n')
    proc = barca(root, "list", "--json", env=clean_env(), timeout=QUICK)
    assert (proc.returncode, proc.stderr, listed(proc.stdout)) == (0, "", ["pipeline.py:rows"])
    assert barca(root, "list", file, "--json", env=clean_env(), timeout=QUICK).returncode == 2
