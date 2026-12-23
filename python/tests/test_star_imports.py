"""A pipeline file with `from m import *` keeps its own nodes, or says why not (#1345).

Up to 0.63.4 a star import written after `from barca import asset` made every decorated
function below it disappear with no message, unless the imported module set a literal
`__all__`: barca could not tell whether the star import had bound `asset` again, and left
the functions out. Now it reads what the star import binds from the module's source
(a project file that sets a literal `__all__`, or never mentions `__all__`: its public
top-level names), and a star import it cannot read is an error that names both lines.
"""

import json
import subprocess
import sys
import time

import pytest

from .helpers import QUICK, barca, clean_env

OWN = """from barca import asset
{star}


@asset
def own() -> int:
    return 1
"""

HELPER = "VALUE = 3\n\n\ndef helper():\n    return VALUE\n"
PIPELINE_B = "from barca import asset\n\n\n@asset\ndef up() -> int:\n    return 41\n"


def run(root, *args, code=0):
    proc = barca(root, *args, env=clean_env(BARCA_POOL_SIZE="2"), timeout=QUICK)
    assert proc.returncode == code, proc.stdout[-2000:] + proc.stderr[-3000:]
    return proc


def ids(root, *files):
    return [n["id"] for n in json.loads(run(root, "list", *files, "--json").stdout)["nodes"]]


def error(proc) -> dict:
    return json.loads(proc.stderr.strip().splitlines()[-1])


def project(root, files: dict[str, str]):
    root.mkdir(parents=True, exist_ok=True)
    (root / "barca.toml").touch()
    for name, text in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    return root


READABLE = {
    "a helper": {"b.py": HELPER},
    "a pipeline file": {"b.py": PIPELINE_B},
    "a pipeline file that imports barca": {"b.py": "import barca\nfrom barca import asset, task\n"},
    "an empty module": {"b.py": ""},
    "a literal __all__": {"b.py": "__all__ = ['VALUE']\nVALUE = 3\nasset = None\n"},
    "a package": {"b/__init__.py": HELPER},
}


@pytest.mark.parametrize("module", READABLE)
def test_the_files_own_nodes_load_below_a_star_import(tmp_path, module):
    """The star import binds nothing that changes what `asset` is, so `own` is a node, as
    it is without the star import."""
    root = project(tmp_path, {**READABLE[module], "a.py": OWN.format(star="from b import *")})
    assert ids(root, "a.py") == ["a.py:own"]
    result = json.loads(run(root, "get", "own", "a.py", "-o", "value").stdout)
    assert result == 1
    # The whole project, read without file arguments, says the same of `a.py`.
    assert "a.py:own" in ids(root)


def test_a_relative_star_import_in_a_package(tmp_path):
    root = project(
        tmp_path,
        {
            "pkg/__init__.py": "",
            "pkg/b.py": HELPER,
            "pkg/a.py": OWN.format(star="from .b import *"),
        },
    )
    assert ids(root, "pkg/a.py") == ["pkg/a.py:own"]
    assert json.loads(run(root, "get", "own", "pkg/a.py", "-o", "value").stdout) == 1


def test_a_star_import_that_binds_the_decorators_name_to_something_else(tmp_path):
    """`b` defines its own `asset`: after the star import the name is `b`'s, in Python and
    here, so `own` is not a barca node. Not an error: the file says what it means."""
    root = project(
        tmp_path,
        {"b.py": "def asset(fn):\n    return fn\n", "a.py": OWN.format(star="from b import *")},
    )
    assert ids(root, "a.py") == []


UNREADABLE = {
    "no such module": ({}, "from nowhere import *"),
    "not a project file": ({}, "from os.path import *"),
    "a computed __all__": (
        {"b.py": "__all__ = [n for n in ('VALUE',)]\nVALUE = 3\n"},
        "from b import *",
    ),
    "its own star import": ({"b.py": "from c import *\n", "c.py": HELPER}, "from b import *"),
    "namespace reflection": ({"b.py": "globals()['VALUE'] = 3\n"}, "from b import *"),
}


@pytest.mark.parametrize("module", UNREADABLE)
def test_a_star_import_that_cannot_be_read_is_an_error_naming_both_lines(tmp_path, module):
    files, star = UNREADABLE[module]
    root = project(tmp_path, {**files, "a.py": OWN.format(star=star)})
    for args in (("list", "a.py", "--json"), ("get", "own", "a.py"), ("plan", "a.py")):
        failed = error(run(root, *args, code=2))
        assert failed["kind"] == "usage"
        assert failed["error"] == (
            "Parse error: a.py:own (line 5): cannot tell whether this decorator is barca's "
            f"@asset: `{star}` (line 2) comes after the import from barca and may bind the "
            "name again, and barca cannot read what it binds"
        )
        assert "Move the star import above the import from barca" in failed["remediation"]


@pytest.mark.parametrize("module", UNREADABLE)
def test_a_star_import_above_the_barca_import_needs_no_reading(tmp_path, module):
    """What the error says to do: the import from barca binds the name last."""
    files, star = UNREADABLE[module]
    source = f"{star}\nfrom barca import asset\n\n\n@asset\ndef own() -> int:\n    return 1\n"
    if module in ("no such module",):
        # The file could not be imported by a worker: only its nodes are checked.
        root = project(tmp_path, {**files, "a.py": source})
        assert ids(root, "a.py") == ["a.py:own"]
        return
    root = project(tmp_path, {**files, "a.py": source})
    assert ids(root, "a.py") == ["a.py:own"]
    assert json.loads(run(root, "get", "own", "a.py", "-o", "value").stdout) == 1


def test_an_unreadable_star_import_does_not_fail_a_file_whose_decorators_it_cannot_change(
    tmp_path,
):
    """No decorator from barca below it: nothing to be unsure of."""
    root = project(tmp_path, {"a.py": "from os.path import *\n\n\ndef plain():\n    return 1\n"})
    assert ids(root, "a.py") == []


CONSUMER = """from barca import asset
from b import *


@asset(inputs={"x": up})
def own(x: int) -> int:
    return x + 1
"""


def test_an_input_named_through_a_star_import_is_followed(tmp_path):
    """`up` is `b`'s node: with only `a.py` named, `b.py` is read as the file an explicit
    `from b import up` names would be."""
    root = project(tmp_path, {"b.py": PIPELINE_B, "a.py": CONSUMER})
    assert ids(root, "a.py") == ["b.py:up", "a.py:own"]
    assert json.loads(run(root, "get", "own", "a.py", "-o", "value").stdout) == 42


def test_a_name_the_star_import_does_not_bind_is_an_error_naming_the_line(tmp_path):
    root = project(tmp_path, {"b.py": HELPER, "a.py": CONSUMER})
    for args in (("list", "a.py", "--json"), ("get", "own", "a.py")):
        failed = error(run(root, *args, code=2))
        # `b` was read and has no `up`: the error does not suggest importing it from there.
        assert failed["error"] == (
            "DAG error: input 'x' on node 'a.py:own' references unknown upstream 'up'; a.py "
            "does not define 'up', and no star import in it binds that name: `from b import "
            "*` (line 2) was read, and no 'up' is bound at the top level of what it imports"
        )


def test_the_error_names_the_star_imports_that_could_supply_the_name(tmp_path):
    """Two star imports: `helper` was read and has no `up`, `later` cannot be read, so only
    `later` (the second, line 3) may have been meant to supply it."""
    a = "from helper import *\nfrom later import *\n" + CONSUMER.replace("from b import *\n", "")
    root = project(
        tmp_path, {"helper.py": HELPER, "later.py": "globals()['up'] = None\n", "a.py": a}
    )
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert failed["error"] == (
        "DAG error: input 'x' on node 'a.py:own' references unknown upstream 'up'; a.py does "
        "not define 'up', and barca did not find it through `from later import *` (line 2): "
        "it follows a star import only into a project module whose names it can read without "
        "running it, and only to a name that module binds at its top level. Import it by "
        "name (`from later import up`)"
    )


def test_a_name_from_a_star_import_that_was_not_read_is_an_error_naming_the_line(tmp_path):
    """The star import is above the barca import, so the file's nodes load without reading
    it; `b` cannot be read, so `up` is not followed into it."""
    b = "from barca import asset\nglobals()\n\n\n@asset\ndef up() -> int:\n    return 41\n"
    a = (
        "from b import *\nfrom barca import asset\n\n\n"
        '@asset(inputs={"x": up})\ndef own(x: int) -> int:\n    return x + 1\n'
    )
    root = project(tmp_path, {"b.py": b, "a.py": a})
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert failed["error"].startswith(
        "DAG error: input 'x' on node 'a.py:own' references unknown upstream 'up'; a.py does "
        "not define 'up', and barca did not find it through `from b import *` (line 1)"
    )
    # With both files read, the bare name is the one node called `up`, as it always was.
    assert ids(root, "a.py", "b.py") == ["b.py:up", "a.py:own"]


GROUPED = """from barca import asset, group
from b import *


@asset
def own() -> int:
    return 1


stage = group("Stage", members=[own, {member}], output=own)
"""


def test_a_group_member_named_through_a_star_import(tmp_path):
    root = project(tmp_path, {"b.py": PIPELINE_B, "a.py": GROUPED.format(member="up")})
    listed = json.loads(run(root, "list", "a.py", "b.py", "--groups", "--json").stdout)
    (stage,) = listed["groups"]
    assert sorted(stage["members"]) == ["a.py:own", "b.py:up"]


def test_a_group_member_the_star_import_does_not_bind_is_an_error_naming_the_line(tmp_path):
    root = project(tmp_path, {"b.py": HELPER, "a.py": GROUPED.format(member="missing")})
    failed = error(run(root, "list", "a.py", "--groups", "--json", code=2))
    assert "a.py: invalid group: unknown or ambiguous member" in failed["error"]
    assert (
        "a.py does not define 'missing', and no star import in it binds that name: "
        "`from b import *` (line 2) was read"
    ) in failed["error"]
    assert "from b import missing" not in failed["error"]


def test_through_a_server(tmp_path, serve):
    """A server loads the file's nodes below a star import and runs them, resolves an input
    named through it, and reports a star import it cannot read as that file's load error.
    `b.py` is named: a server reads the files it is given and does not follow an import to
    another pipeline file, explicit or star."""
    root = project(
        tmp_path,
        {
            "b.py": PIPELINE_B,
            "a.py": CONSUMER,
            "helper.py": HELPER,
            "c.py": OWN.format(star="from helper import *"),
            "d.py": OWN.format(star="from nowhere import *"),
        },
    )
    server = serve("--no-schedule", root=root, files=("a.py", "b.py", "c.py", "d.py"))
    code, assets = server.request("GET", "/assets")
    assert code == 200
    assert sorted(a["id"] for a in assets) == ["a.py:own", "b.py:up", "c.py:own"]
    code, health = server.request("GET", "/health")
    assert code == 200
    (problem,) = health["load_errors"]
    assert problem["file"] == "d.py"
    assert "`from nowhere import *` (line 2) comes after the import from barca" in problem["error"]
    status, accepted = server.request("POST", "/runs", {"command": "get", "targets": ["a.py:own"]})
    assert status == 202, accepted
    ended = server.finished(accepted["run_id"])
    assert ended["run"]["status"] == "success", ended["run"]
    assert {s["node_id"] for s in ended["steps"]} == {"a.py:own", "b.py:up"}
    # The CLI beside the server goes through it.
    assert json.loads(run(root, "get", "a.py:own", "-o", "value").stdout) == 42
    assert json.loads(run(root, "get", "c.py:own", "-o", "value").stdout) == 1


# ─── What a star import may or may not bind ──────────────────────────────────

BOTH = """from barca import asset, task
{star}


@asset
def own_asset() -> int:
    return 1


@task
def own_task() -> int:
    return 2
"""
BOTH_IDS = ["a.py:own_asset", "a.py:own_task"]


def python_keeps_barcas_task(root) -> bool:
    """What Python itself makes of `a.task` once `a.py` is imported."""
    proc = subprocess.run(
        [sys.executable, "-c", "import a, barca; print(a.task is barca.task)"],
        cwd=root,
        capture_output=True,
        text=True,
        timeout=QUICK,
    )
    assert proc.returncode == 0, proc.stderr
    return {"True": True, "False": False}[proc.stdout.strip()]


# `b.py`, and the line of it the error names. Python keeps barca's `task` in every one of
# them: each only may bind the name, and here does not.
MAY_BIND = {
    "an import in a try": (
        "try:\n    from fastjson_ import task\nexcept ImportError:\n    pass\n",
        2,
    ),
    "an assignment in an if": ("if False:\n    task = None\n", 2),
    "a loop variable": ("for task in []:\n    pass\n", 1),
    "an except name": ("try:\n    pass\nexcept Exception as task:\n    pass\n", 3),
    "a global in a function never called": ("def f():\n    global task\n    task = 1\n", 2),
    "a walrus in a function": ("def f():\n    return (task := 1)\n", 2),
    "a del in an if": ("from barca import task\nif False:\n    del task\n", 3),
    "an assignment in an if after the import from barca": (
        "from barca import task\nif False:\n    task = None\n",
        3,
    ),
}


@pytest.mark.parametrize("body", MAY_BIND)
def test_a_name_the_module_only_may_bind_is_an_error_naming_the_three_lines(tmp_path, body):
    """Up to this fix `own_task` was left out with no message (`barca list` showed only
    `own_asset`, exit 0), although Python keeps barca's `task`."""
    source, line = MAY_BIND[body]
    root = project(tmp_path, {"b.py": source, "a.py": BOTH.format(star="from b import *")})
    assert python_keeps_barcas_task(root)
    for args in (("list", "a.py", "--json"), ("get", "own_task", "a.py"), ("plan", "a.py")):
        failed = error(run(root, *args, code=2))
        assert failed["kind"] == "usage"
        assert failed["error"] == (
            "Parse error: a.py:own_task (line 10): cannot tell whether this decorator is "
            "barca's @task: `from b import *` (line 2) comes after the import from barca, "
            f"and b.py (line {line}) may bind `task` or not, depending on what runs"
        )
        assert "`from barca import task`" in failed["remediation"]
        assert "`from barca import task as barca_task`" in failed["remediation"]


@pytest.mark.parametrize("body", MAY_BIND)
@pytest.mark.parametrize("fix", ["again below", "another name"])
def test_what_the_error_says_to_do_loads_both_nodes(tmp_path, body, fix):
    if fix == "again below":
        a = BOTH.format(star="from b import *\nfrom barca import task")
    else:
        a = BOTH.format(star="from barca import task as barca_task\nfrom b import *").replace(
            "@task", "@barca_task"
        )
    root = project(tmp_path, {"b.py": MAY_BIND[body][0], "a.py": a})
    assert sorted(ids(root, "a.py")) == BOTH_IDS


@pytest.mark.parametrize("body", MAY_BIND)
def test_a_name_no_decorator_uses_is_not_flagged(tmp_path, body):
    """`a.py` decorates with `@asset` only: what `b` does to `task` changes nothing."""
    a = BOTH.format(star="from b import *").split("@task")[0]
    root = project(tmp_path, {"b.py": MAY_BIND[body][0], "a.py": a})
    assert ids(root, "a.py") == ["a.py:own_asset"]


# `b.py` leaves `task` unbound or barca's own: the star import changes nothing, in Python
# and here.
STILL_BARCAS = {
    "bound and deleted": "task = 1\ndel task\n",
    "annotated only": "task: int\n",
    "barca's, passed on": "from barca import task\n",
    "barca's, assigned to itself": "from barca import task\ntask = task\n",
    "a local of a function": "def f():\n    task = 1\n    return task\n",
    "an underscore name": "_task = 1\n",
    "not in a literal __all__": "__all__ = ['VALUE']\nVALUE = 1\ntask = None\n",
}


@pytest.mark.parametrize("body", STILL_BARCAS)
def test_a_name_the_module_does_not_bind_stays_barcas(tmp_path, body):
    root = project(
        tmp_path, {"b.py": STILL_BARCAS[body], "a.py": BOTH.format(star="from b import *")}
    )
    assert python_keeps_barcas_task(root)
    assert sorted(ids(root, "a.py")) == BOTH_IDS
    # A worker imports `a.py` and calls it: the decorator is barca's there too.
    run(root, "run", "own_task", "a.py")


# `b.py` binds `task` at its top level, outside any block: the name is `b`'s for certain.
ITS_OWN = {
    "a def": "def task(fn):\n    return fn\n",
    "a class": "class task:\n    def __init__(self, fn):\n        self.fn = fn\n",
    "an assignment": "task = lambda fn: fn\n",
    "an import": "from functools import wraps as task\n",
    "an assignment after an uncertain one": "if False:\n    task = None\ntask = lambda fn: fn\n",
    "a literal __all__": "__all__ = ['task']\ntask = lambda fn: fn\n",
}


@pytest.mark.parametrize("body", ITS_OWN)
def test_a_name_the_module_binds_for_certain_is_the_modules_as_if_imported_by_name(tmp_path, body):
    """The file behaves as with `from b import task`: `own_task` is not a barca node, and
    nothing is said, as nothing is said for the import by name."""
    root = project(tmp_path, {"b.py": ITS_OWN[body], "a.py": BOTH.format(star="from b import *")})
    assert not python_keeps_barcas_task(root)
    star = run(root, "list", "a.py", "--json")
    (root / "a.py").write_text(BOTH.format(star="from b import task"))
    by_name = run(root, "list", "a.py", "--json")
    assert [n["id"] for n in json.loads(star.stdout)["nodes"]] == ["a.py:own_asset"]
    assert json.loads(star.stdout)["nodes"] == json.loads(by_name.stdout)["nodes"]
    assert star.stderr == by_name.stderr


IN_A_BLOCK = {
    "if TYPE_CHECKING": "from typing import TYPE_CHECKING\n\nif TYPE_CHECKING:\n    from b import *",
    "try/except ImportError": "try:\n    from b import *\nexcept ImportError:\n    pass",
}


@pytest.mark.parametrize("block", IN_A_BLOCK)
def test_a_star_import_in_a_block_of_a_module_that_binds_the_name(tmp_path, block):
    """The star import may not run, so whether `task` is `b`'s is not in the source."""
    star = IN_A_BLOCK[block]
    root = project(
        tmp_path, {"b.py": "def task(fn):\n    return fn\n", "a.py": BOTH.format(star=star)}
    )
    line = 2 + star.splitlines().index("    from b import *")
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert failed["error"] == (
        f"Parse error: a.py:own_task (line {10 + star.count(chr(10))}): cannot tell whether "
        f"this decorator is barca's @task: `from b import *` (line {line}) comes after the "
        "import from barca inside a block that may not run, and b.py binds `task`"
    )
    assert "`from barca import task`" in failed["remediation"]


@pytest.mark.parametrize("block", IN_A_BLOCK)
@pytest.mark.parametrize("module", ["a helper", "barca's own names", "unreadable"])
def test_a_star_import_in_a_block_of_a_module_that_does_not_bind_the_name(tmp_path, block, module):
    """A module that binds no decorator of the file, or only barca's own under the same
    names, changes nothing whether the block runs or not. One that cannot be read is the
    error of any unreadable star import: up to 0.63.4 the file's nodes were left out in
    silence under both idioms."""
    b = {
        "a helper": HELPER,
        "barca's own names": "from barca import asset, task\n",
        "unreadable": "globals()['VALUE'] = 3\n",
    }[module]
    root = project(tmp_path, {"b.py": b, "a.py": BOTH.format(star=IN_A_BLOCK[block])})
    if module != "unreadable":
        assert sorted(ids(root, "a.py")) == BOTH_IDS
        return
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert (
        "cannot tell whether this decorator is barca's @asset: `from b import *`" in failed["error"]
    )
    assert failed["error"].endswith("and barca cannot read what it binds")


# ─── A package's submodules ──────────────────────────────────────────────────

SUBMODULE = {
    "the package imports it": (
        {"b/__init__.py": "from .task import run\n", "b/task.py": "def run():\n    return 1\n"},
        "from b import *",
    ),
    "the file imports it": (
        {"b/__init__.py": "", "b/task.py": "def run():\n    return 1\n"},
        "import b.task\nfrom b import *",
    ),
    "nobody imports it": (
        {"b/__init__.py": "", "b/task.py": "def run():\n    return 1\n"},
        "from b import *",
    ),
    "a subpackage": (
        {"b/__init__.py": "", "b/task/__init__.py": ""},
        "import b.task\nfrom b import *",
    ),
    "the package also has barca's": (
        {
            "b/__init__.py": "from barca import task\nfrom .task import run\n",
            "b/task.py": "run = 1\n",
        },
        "from b import *",
    ),
}


@pytest.mark.parametrize("layout", SUBMODULE)
def test_a_submodule_named_as_a_decorator_is_an_error(tmp_path, layout):
    """Python binds `b.task` to the module `b/task.py` once it is imported, by anyone, and a
    star import of `b` then takes it. Before this fix `own_task` was listed as a node and
    its run failed in the worker (`'module' object is not callable`)."""
    files, star = SUBMODULE[layout]
    root = project(tmp_path, {**files, "a.py": BOTH.format(star=star)})
    if layout != "nobody imports it":
        proc = subprocess.run(
            [sys.executable, "-c", "import a"], cwd=root, capture_output=True, text=True
        )
        assert "TypeError: 'module' object is not callable" in proc.stderr, proc.stderr
    path = "b/task/__init__.py" if layout == "a subpackage" else "b/task.py"
    lines = star.count("\n")
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert failed["error"] == (
        f"Parse error: a.py:own_task (line {10 + lines}): cannot tell whether this decorator "
        f"is barca's @task: `from b import *` (line {2 + lines}) comes after the import from "
        f"barca, and `task` is also a submodule of that package ({path}), which Python binds "
        "in its place once the submodule is imported"
    )
    assert "`from barca import task`" in failed["remediation"]


def test_a_submodule_does_not_matter_where_the_package_says_what_the_name_is(tmp_path):
    """A literal `__all__` without the name, or a name of the package's own: certain either
    way. A submodule no decorator is named after changes nothing."""
    sub = {"b/task.py": "run = 1\n", "b/other.py": "x = 1\n"}
    a = BOTH.format(star="from b import *")
    listed = project(
        tmp_path / "listed", {**sub, "b/__init__.py": "__all__ = ['V']\nV = 1\n", "a.py": a}
    )
    assert sorted(ids(listed, "a.py")) == BOTH_IDS
    own = project(
        tmp_path / "own", {**sub, "b/__init__.py": "def task(fn):\n    return fn\n", "a.py": a}
    )
    assert ids(own, "a.py") == ["a.py:own_asset"]
    other = project(tmp_path / "other", {"b/__init__.py": "", "b/other.py": "x = 1\n", "a.py": a})
    assert sorted(ids(other, "a.py")) == BOTH_IDS


# ─── A server ────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("watch", [True, False])
@pytest.mark.parametrize(
    "edit",
    ["unreadable", "its own asset", "a submodule appears"],
)
def test_a_server_loads_the_file_again_when_the_star_imported_module_changes(
    tmp_path, serve, watch, edit
):
    """Which functions of `a.py` are nodes depends on what `b` binds, so a change to `b` is
    a change to `a.py`'s nodes: with `--watch` and without, the next read says what
    `barca list a.py` says. Before this fix the server kept `a.py:own` and no load error
    until `a.py` itself was written."""
    package = edit == "a submodule appears"
    module = "b/__init__.py" if package else "b.py"
    root = project(tmp_path, {module: HELPER, "a.py": OWN.format(star="from b import *")})
    args = ("--watch", "--no-schedule") if watch else ("--no-schedule",)
    server = serve(*args, root=root, files=("a.py",))
    assert server.get("/health")["load_errors"] == []
    # A graph is kept only once its files have been still for two seconds: until then every
    # read loads it again, and the defect does not show.
    time.sleep(2.5)
    assert [a["id"] for a in server.get("/assets")] == ["a.py:own"]

    if edit == "unreadable":
        (root / "b.py").write_text(HELPER + "globals()['VALUE'] = 4\n")
    elif edit == "its own asset":
        (root / "b.py").write_text(HELPER + "\n\ndef asset(fn):\n    return fn\n")
    else:
        (root / "b" / "asset.py").write_text("x = 1\n")

    server.wait("a.py to be loaded again", lambda: server.get("/assets") == [], timeout=30)
    listed = run(root, "list", "a.py", "--json", code=0 if edit == "its own asset" else 2)
    errors = server.get("/health")["load_errors"]
    if edit == "its own asset":
        assert errors == []
        assert json.loads(listed.stdout)["nodes"] == []
    else:
        (problem,) = errors
        assert problem["file"] == "a.py"
        # A load error is the message and what to do about it in one text.
        assert problem["error"].startswith(error(listed)["error"])

    # And back: the file's node returns.
    if package:
        (root / "b" / "asset.py").unlink()
    else:
        (root / "b.py").write_text(HELPER)
    server.wait(
        "a.py:own to return",
        lambda: [a["id"] for a in server.get("/assets")] == ["a.py:own"],
        timeout=30,
    )
    assert server.get("/health")["load_errors"] == []
