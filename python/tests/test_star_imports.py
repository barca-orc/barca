"""A pipeline file with `from m import *` keeps its own nodes, or says why not (#1345).

Up to 0.63.6 a star import written after `from barca import asset` made every decorated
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
        {"b.py": "VALUE = 3\n__all__ = [n for n in ('VALUE',)]\n"},
        "from b import *",
    ),
    "its own star import": ({"b.py": "from c import *\n", "c.py": HELPER}, "from b import *"),
    "namespace reflection": ({"b.py": "globals()['VALUE'] = 3\n"}, "from b import *"),
}

# What the error says of a project module that parses and is not read: the construct and
# its line in the module.
REFUSED = {
    "a computed __all__": ": b.py (line 2) uses an `__all__` that is not set once to a literal list",
    "its own star import": ": b.py (line 1) uses a star import of its own",
    "namespace reflection": ": b.py (line 1) uses `globals`",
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
            "name again, and barca cannot read what it binds" + REFUSED.get(module, "")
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
    # Select the deployed files explicitly, including the healthy subset.
    assert json.loads(run(root, "get", "--server=project", "a.py:own", "-o", "value").stdout) == 42
    assert json.loads(run(root, "get", "--server=project", "c.py:own", "-o", "value").stdout) == 1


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
    error of any unreadable star import: up to 0.63.6 the file's nodes were left out in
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
    assert failed["error"].endswith(
        "and barca cannot read what it binds: b.py (line 1) uses `globals`"
    )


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


# ─── A helper's name in doubt ────────────────────────────────────────────────

HEAD = "from barca import asset, sensor, task, partitions\nfrom barca import {name}\n{star}\n\n\n"

# Each barca name the frontend reads besides the node decorators: the rest of `a.py`, the
# text of the use, and what the error's first line names after the file.
HELPERS = {
    "partitions": (
        '@asset(partitions={"region": partitions(["emea", "amer"])})\n'
        'def sales(region="emea"):\n    return region\n',
        "partitions([",
        "sales",
    ),
    "partitions_from": (
        '@asset\ndef regions():\n    return ["emea"]\n\n\n'
        '@asset(partitions={"region": partitions_from(regions)})\n'
        "def sales(region):\n    return region\n",
        "partitions_from(",
        "sales",
    ),
    "collect": (
        '@asset(partitions={"k": partitions(["x", "y"])})\ndef up(k):\n    return k\n\n\n'
        '@asset(inputs={"xs": collect(up)})\ndef down(xs):\n    return len(xs)\n',
        "collect(",
        "down",
    ),
    "asset_ref": (
        "@asset\ndef up():\n    return 1\n\n\n"
        '@asset(inputs={"x": asset_ref("a.py:up")})\ndef down(x):\n    return x\n',
        "asset_ref(",
        "down",
    ),
    "batches": (
        '@asset(partitions={"k": partitions(["x", "y"])}, batch=batches([["x"], ["y"]]))\n'
        "def rows(k):\n    return k\n",
        "batches(",
        "rows",
    ),
    "batches_by": (
        "def side(k):\n    return k\n\n\n"
        '@asset(partitions={"k": partitions(["x", "y"])}, batch=batches_by(side, max_size=2))\n'
        "def rows(k):\n    return k\n",
        "batches_by(",
        "rows",
    ),
    "Schedule": (
        '@sensor(freshness=Schedule("0 5 * * *"))\ndef tick():\n    return 1\n',
        "Schedule(",
        "tick",
    ),
    "Manual": ("@asset(freshness=Manual)\ndef kept():\n    return 1\n", "=Manual", "kept"),
    "Always": ("@asset(freshness=Always)\ndef kept():\n    return 1\n", "=Always", "kept"),
    "sink": (
        '@asset\ndef exported():\n    return {"a": 1}\n\nsink("out/x.json", asset=exported)\n',
        "sink(",
        "sink",
    ),
    "unsafe": ("@unsafe\n@asset\ndef risky():\n    return 1\n", "@unsafe", "risky"),
    "parallel": (
        "@task\ndef fan():\n    return parallel(lambda: 1, lambda: 2)\n",
        "parallel(",
        "fan",
    ),
    "parallel_map": (
        "@task\ndef fan():\n    return parallel_map(str, [1, 2])\n",
        "parallel_map(",
        "fan",
    ),
    "group": (
        '@asset\ndef up():\n    return 1\n\n\ntraining = group("training", members=[up], output=up)\n',
        "group(",
        "training",
    ),
}


def helper_file(name: str, star: str = "from b import *") -> tuple[str, int]:
    """`a.py` for one helper, and the line the helper is used on."""
    body, use, _ = HELPERS[name]
    source = HEAD.format(name=name, star=star) + body
    return source, next(i for i, line in enumerate(source.splitlines(), 1) if use in line)


def python_keeps(root, name: str) -> bool:
    """What Python itself makes of `a.<name>` once `a.py` is imported."""
    code = f"import a, barca; print(a.{name} is barca.{name})"
    proc = subprocess.run(
        [sys.executable, "-c", code], cwd=root, capture_output=True, text=True, timeout=QUICK
    )
    assert proc.returncode == 0, proc.stderr
    return {"True": True, "False": False}[proc.stdout.strip()]


@pytest.mark.parametrize("name", HELPERS)
def test_a_helper_the_module_only_may_bind_is_an_error_naming_the_three_lines(tmp_path, name):
    """Before this fix the helper was read as somebody else's function and the file loaded,
    exit 0, with another meaning: `sales` without its partitions, the group undeclared,
    `fan` without its branches. Python keeps barca's."""
    source, line = helper_file(name)
    root = project(tmp_path, {"b.py": f"if False:\n    {name} = None\n", "a.py": source})
    assert python_keeps(root, name)
    for args in (("list", "a.py", "--groups", "--json"), ("status", "a.py", "--json")):
        failed = error(run(root, *args, code=2))
        assert failed["kind"] == "usage"
        assert failed["error"] == (
            f"Parse error: a.py:{HELPERS[name][2]} (line {line}): cannot tell whether "
            f"`{name}` here is barca's: `from b import *` (line 3) comes after the import "
            f"from barca, and b.py (line 2) may bind `{name}` or not, depending on what runs"
        )
        assert f"(`from barca import {name}`)" in failed["remediation"]
        assert f"`from barca import {name} as barca_{name}`" in failed["remediation"]
        assert "collect(upstream)" not in failed["remediation"]


@pytest.mark.parametrize("name", HELPERS)
def test_a_helper_imported_again_below_the_star_import_is_barcas(tmp_path, name):
    """What the error says to do. The file loads, and reads the helper as it does without
    the star import."""
    source, _ = helper_file(name, star=f"from b import *\nfrom barca import {name}")
    plain, _ = helper_file(name, star="")
    root = project(tmp_path / "fixed", {"b.py": f"if False:\n    {name} = None\n", "a.py": source})
    without = project(tmp_path / "plain", {"a.py": plain})

    def shown(root):
        nodes = json.loads(run(root, "status", "a.py", "--json").stdout)["nodes"]
        plan = json.loads(run(root, "plan", "a.py").stdout)
        return [
            [{key: node[key] for key in ("id", "kind", "inputs", "partitioned")} for node in nodes],
            json.loads(run(root, "list", "a.py", "--groups", "--json").stdout)["groups"],
            plan["total_steps"],
            plan["phases"],
        ]

    assert shown(root) == shown(without)


@pytest.mark.parametrize("name", HELPERS)
def test_a_helper_in_doubt_that_no_node_uses_is_not_reported(tmp_path, name):
    """Imported from barca, perhaps bound again, and used only where barca reads nothing."""
    a = HEAD.format(name=name, star="from b import *") + (
        f"@asset\ndef own():\n    return 1\n\n\ndef not_a_node():\n    return {name}\n"
    )
    root = project(tmp_path, {"b.py": f"if False:\n    {name} = None\n", "a.py": a})
    assert ids(root, "a.py") == ["a.py:own"]


@pytest.mark.parametrize("name", HELPERS)
def test_a_helper_the_module_binds_for_certain_is_as_if_imported_by_name(tmp_path, name):
    """A top-level `def` in `b.py`: the name is `b`'s in Python, and barca does with the
    file what it does when the name is imported from `b` by name, error or not."""
    b = f"def {name}(*args, **kwargs):\n    return lambda fn: fn\n"
    star, _ = helper_file(name)
    by_name, _ = helper_file(name, star=f"from b import {name}")
    one = project(tmp_path / "star", {"b.py": b, "a.py": star})
    assert not python_keeps(one, name)
    two = project(tmp_path / "by_name", {"b.py": b, "a.py": by_name})
    results = []
    for root in (one, two):
        proc = barca(
            root,
            "list",
            "a.py",
            "--groups",
            "--json",
            env=clean_env(BARCA_POOL_SIZE="2"),
            timeout=QUICK,
        )
        out = proc.stdout.replace(str(root), "") + proc.stderr.replace(str(root), "")
        results.append((proc.returncode, out))
    assert "cannot tell whether" not in results[0][1]
    if name in ("collect", "asset_ref"):
        # Both are refused as an `inputs=` value that names no step; under the star import
        # the error says whose the name is, since the file does import it from barca.
        assert [code for code, _ in results] == [2, 2]
        assert f"`{name}` here is b.py's, not barca's" in results[0][1]
        assert f"`{name}` here is" not in results[1][1]
        return
    assert results[0] == results[1]


def test_the_layouts_of_the_second_review(tmp_path):
    """A submodule named like a helper, an import in a `try`, the module's name, an alias,
    a `group(...)` on its own line."""
    a, line = helper_file("partitions", star="from shared import *")
    sub = project(
        tmp_path / "sub",
        {"shared/__init__.py": "LIMIT = 3\n", "shared/partitions.py": "R = []\n", "a.py": a},
    )
    assert python_keeps(sub, "partitions")
    assert error(run(sub, "status", "a.py", "--json", code=2))["error"] == (
        f"Parse error: a.py:sales (line {line}): cannot tell whether `partitions` here is "
        "barca's: `from shared import *` (line 3) comes after the import from barca, and "
        "`partitions` is also a submodule of that package (shared/partitions.py), which "
        "Python binds in its place once the submodule is imported"
    )

    a, line = helper_file("partitions")
    b = "try:\n    from fancy_ import partitions\nexcept ImportError:\n    pass\n"
    tried = project(tmp_path / "tried", {"b.py": b, "a.py": a})
    assert python_keeps(tried, "partitions")
    assert (
        "b.py (line 2) may bind `partitions`" in error(run(tried, "get", "a.py", code=2))["error"]
    )

    a = (
        "import barca\nfrom barca import asset\nfrom b import *\n\n\n"
        '@asset(partitions={"region": barca.partitions(["emea"])})\n'
        "def sales(region):\n    return region\n"
    )
    module = project(tmp_path / "module", {"b.py": "if False:\n    barca = None\n", "a.py": a})
    failed = error(run(module, "list", "a.py", "--json", code=2))
    assert failed["error"].startswith(
        "Parse error: a.py:sales (line 6): cannot tell whether `barca.partitions` here is "
        "barca's: `from b import *` (line 3)"
    )
    assert "(`import barca`)" in failed["remediation"]

    a = (
        "from barca import asset, partitions as keys\nfrom b import *\n\n\n"
        '@asset(partitions={"region": keys(["emea"])})\n'
        "def sales(region):\n    return region\n"
    )
    alias = project(tmp_path / "alias", {"b.py": "if False:\n    keys = None\n", "a.py": a})
    assert error(run(alias, "list", "a.py", "--json", code=2))["error"].startswith(
        "Parse error: a.py:sales (line 5): cannot tell whether `keys` here is barca's "
        "`partitions`: `from b import *` (line 2)"
    )

    a = (
        "from barca import asset, group\nfrom b import *\n\n\n"
        '@asset\ndef up():\n    return 1\n\n\ngroup("training", members=[up], output=up)\n'
    )
    bare = project(tmp_path / "bare", {"b.py": "if False:\n    group = None\n", "a.py": a})
    assert error(run(bare, "list", "a.py", "--groups", "--json", code=2))["error"].startswith(
        "Parse error: a.py:group(...) (line 10): cannot tell whether `group` here is barca's"
    )


def test_a_local_of_the_function_is_not_the_name_in_doubt(tmp_path):
    """`parallel` assigned inside the function is the function's own."""
    a = (
        "from barca import task, parallel\nfrom b import *\n\n\n"
        "@task\ndef fan():\n    parallel = max\n    return parallel(1, 2)\n"
    )
    root = project(tmp_path, {"b.py": "if False:\n    parallel = None\n", "a.py": a})
    assert ids(root, "a.py") == ["a.py:fan"]


def test_a_star_imported_module_with_a_syntax_error_is_named(tmp_path):
    """It was reported as a module barca "cannot read", without the reason."""
    root = project(
        tmp_path, {"b.py": "VALUE = 3\ndef broken(:\n", "a.py": OWN.format(star="from b import *")}
    )
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert failed["error"].startswith(
        "Parse error: a.py:own (line 5): cannot tell whether this decorator is barca's "
        "@asset: `from b import *` (line 2) comes after the import from barca and may bind "
        "the name again, and barca cannot read what it binds: b.py has a syntax error "
        "(line 2, column 12: "
    )
    assert "Fix the syntax error in b.py" in failed["remediation"]


# `b.py`, and whether Python keeps barca's `task` in `a.py`.
READ_NOW = {
    "del of a tuple": ("task = 1\nother = 2\ndel (task, other)\n", True),
    "del of a list": ("task = 1\ndel [task]\n", True),
    "from barca import *": ("from barca import *\n", True),
    "from barca import * and its own after": (
        "from barca import *\n\n\ndef task(fn):\n    return fn\n",
        False,
    ),
}


@pytest.mark.parametrize("body", READ_NOW)
def test_what_python_is_certain_of_is_read(tmp_path, body):
    """These were the error although the source says what `task` is."""
    source, kept = READ_NOW[body]
    root = project(tmp_path, {"b.py": source, "a.py": BOTH.format(star="from b import *")})
    assert python_keeps_barcas_task(root) is kept
    assert sorted(ids(root, "a.py")) == (BOTH_IDS if kept else ["a.py:own_asset"])


def test_a_module_that_names_sys_modules_is_not_read(tmp_path):
    """`sys.modules[__name__].task = ...` binds a name of the module with no statement that
    says so: such a module is one barca cannot read, as with `setattr`."""
    b = "import sys\n\nsys.modules[__name__].task = lambda fn: fn\n"
    root = project(tmp_path, {"b.py": b, "a.py": BOTH.format(star="from b import *")})
    assert not python_keeps_barcas_task(root)
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert failed["error"].endswith(
        "and barca cannot read what it binds: b.py (line 3) uses `sys.modules`"
    )
    assert "`sys.modules`" in failed["remediation"]


# `b.py`, and what the error names in it. Every construct that keeps a module from being
# read: the remediation lists them all.
REFUSED_FOR = {
    "globals": ("VALUE = 3\nglobals()['x'] = 1\n", "(line 2) uses `globals`"),
    "locals": ("VALUE = 3\nlocals()['x'] = 1\n", "(line 2) uses `locals`"),
    "vars": ("VALUE = 3\nvars()['x'] = 1\n", "(line 2) uses `vars`"),
    "exec": ("exec('x = 1')\n", "(line 1) uses `exec`"),
    "eval": ("VALUE = eval('3')\n", "(line 1) uses `eval`"),
    "builtins.eval": (
        "import builtins\n\nV = builtins.eval('3')\n",
        "(line 3) uses `builtins.eval`",
    ),
    "setattr": ("import b\n\nsetattr(b, 'x', 1)\n", "(line 3) uses `setattr`"),
    "delattr": ("import b\n\n\ndef f():\n    delattr(b, 'x')\n", "(line 5) uses `delattr`"),
    "__dict__ of an object": (
        "class Row:\n    def fields(self):\n        return self.__dict__\n",
        "(line 3) uses `self.__dict__`",
    ),
    "__builtins__": ("NAMES = __builtins__\n", "(line 1) uses `__builtins__`"),
    'the string "__all__"': ("NAME = '__all__'\n", '(line 1) uses the string `"__all__"`'),
    "sys.modules under an alias": (
        "import sys as s\n\nme = s.modules[__name__]\n",
        "(line 3) uses `s.modules`",
    ),
    "from sys import modules": ("from sys import modules\n", "(line 1) uses `sys.modules`"),
    "an imported exec": ("from builtins import exec\n", "(line 1) uses `exec`"),
    "a literal __all__ beside reflection": (
        "__all__ = ['VALUE']\nVALUE = 3\nvars()['x'] = 1\n",
        "(line 3) uses `vars`",
    ),
}


@pytest.mark.parametrize("construct", REFUSED_FOR)
def test_a_module_that_is_not_read_is_named_with_the_construct_and_its_line(tmp_path, construct):
    """The error listed `globals()`, `exec`, `setattr`, `sys.modules` and a star import
    whatever the module had, and gave no line in it."""
    b, named = REFUSED_FOR[construct]
    root = project(tmp_path, {"b.py": b, "a.py": OWN.format(star="from b import *")})
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert failed["error"] == (
        "Parse error: a.py:own (line 5): cannot tell whether this decorator is barca's "
        "@asset: `from b import *` (line 2) comes after the import from barca and may bind "
        f"the name again, and barca cannot read what it binds: b.py {named}"
    )
    for listed in (
        "a star import of its own",
        "`globals`",
        "`locals`",
        "`vars`",
        "`exec`",
        "`eval`",
        "`setattr`",
        "`delattr`",
        "`__dict__`",
        "`__builtins__`",
        "`sys.modules`",
        'the string `"__all__"`',
    ):
        assert listed in failed["remediation"], listed
    assert "Move the star import above the import from barca" in failed["remediation"]


# A method that shares a name with the builtin `eval` or with `sys.modules` is neither.
METHODS = {
    "model.eval()": "def score(model):\n    model.eval()\n    return model\n",
    "model.modules()": "def layers(model):\n    return list(model.modules())\n",
    "an attribute named modules": "import torch\n\nKINDS = torch.nn.modules\nALL = torch.modules\n",
    "model.eval() beside a literal __all__": (
        "__all__ = ['score']\n\n\ndef score(model):\n    model.eval()\n    return model\n"
    ),
}


@pytest.mark.parametrize("method", METHODS)
def test_a_method_named_like_eval_or_modules_does_not_keep_a_module_from_being_read(
    tmp_path, method
):
    """These were the error, with causes listed that the module did not have."""
    root = project(tmp_path, {"b.py": METHODS[method], "a.py": BOTH.format(star="from b import *")})
    assert sorted(ids(root, "a.py")) == BOTH_IDS


# ─── A file with no import from barca of its own ─────────────────────────────

NO_IMPORT = (
    "from common import *\n\n\n@asset\ndef one():\n    return 1\n\n\n"
    '@asset(partitions={"k": partitions(["x", "y"])})\ndef two(k):\n    return k\n'
)
VIA_MODULE = (
    "from common import *\n\n\n@barca.asset\ndef one():\n    return 1\n\n\n"
    "@barca.asset\ndef two():\n    return 2\n"
)
# `common.py` and `a.py`.
THROUGH_A_STAR_IMPORT = {
    "the names": ("from barca import asset, partitions\n", NO_IMPORT),
    "a literal __all__": (
        '__all__ = ["asset", "partitions"]\nfrom barca import asset, partitions\n',
        NO_IMPORT,
    ),
    "the module": ("import barca\n", VIA_MODULE),
}


@pytest.mark.parametrize("layout", THROUGH_A_STAR_IMPORT)
def test_a_file_gets_barcas_names_through_a_readable_star_import(tmp_path, layout):
    """`a.py` has no import from barca: the star-imported module passes barca's names on,
    as in Python, and the decorated functions are nodes. Up to 0.63.6 such a file listed
    no nodes, so they appear on upgrade."""
    common, a = THROUGH_A_STAR_IMPORT[layout]
    root = project(tmp_path, {"common.py": common, "a.py": a})
    check = "import a, barca; print(getattr(a, 'asset', None) is barca.asset or a.barca is barca)"
    proc = subprocess.run(
        [sys.executable, "-c", check], cwd=root, capture_output=True, text=True, timeout=QUICK
    )
    assert proc.stdout.strip() == "True", proc.stderr
    nodes = json.loads(run(root, "status", "a.py", "--json").stdout)["nodes"]
    assert sorted(node["id"] for node in nodes) == ["a.py:one", "a.py:two"]
    if a is NO_IMPORT:
        assert {node["id"]: node["partitioned"] for node in nodes} == {
            "a.py:one": False,
            "a.py:two": True,
        }
    run(root, "get", "a.py")
    assert json.loads(run(root, "get", "one", "a.py", "-o", "value").stdout) == 1


# `common.py` and `a.py`: Python makes these nodes' decorators barca's; barca lists none.
NOT_FOLLOWED = {
    "import barca.api in the module": ("import barca.api\n", VIA_MODULE),
}


@pytest.mark.parametrize("layout", NOT_FOLLOWED)
def test_what_a_file_without_an_import_from_barca_does_not_get(tmp_path, layout):
    """Documented limits, as on 0.63.6: no nodes and no message."""
    common, a = NOT_FOLLOWED[layout]
    root = project(tmp_path, {"common.py": common, "a.py": a})
    assert ids(root, "a.py") == []


def test_a_star_import_in_a_block_that_is_the_only_way_to_barcas_name_is_an_error(tmp_path):
    """Up to 0.63.9 the file listed no nodes and said nothing (#1374). Python has `asset`
    barca's whenever the file imports at all; barca does not decide whether the `try` runs."""
    a = (
        "try:\n    from common import *\nexcept ImportError:\n    pass\n\n\n"
        "@asset\ndef one():\n    return 1\n"
    )
    root = project(tmp_path, {"common.py": "from barca import asset, partitions\n", "a.py": a})
    for files in (("a.py",), ()):
        failed = error(run(root, "list", *files, "--json", code=2))
        assert failed["error"] == (
            "Parse error: a.py:one (line 7): cannot tell whether this decorator is barca's "
            "@asset: this file does not import `asset`, only `from common import *` (line 2) "
            "can bind it, and it is inside a block that may not run (common.py binds the name "
            "to barca's)"
        )
    assert "Move the star import out of the block, or import the name" in failed["remediation"]
    (root / "a.py").write_text("from common import *\n\n\n@asset\ndef one():\n    return 1\n")
    assert ids(root) == ["a.py:one"]


# `b.py` (or the package `shared`), `a.py`, and what Python makes of the name: barca's
# (`True`), or the submodule (`False`).
CERTAIN_IN_PYTHON = {
    'under if __name__ == "__main__"': (
        {"b.py": 'LIMIT = 1\nif __name__ == "__main__":\n    task = None\n'},
        "from barca import asset, task\nfrom b import *\n\n\n@task\ndef job():\n    return 1\n",
        True,
        "b.py (line 3) may bind `task` or not",
    ),
    "a data directory named like a helper": (
        {"shared/__init__.py": "LIMIT = 3\n", "shared/partitions/part-0.csv": "k\n"},
        "from barca import asset, partitions\nfrom shared import *\n\n\n"
        '@asset(partitions={"k": partitions(["x"])})\ndef two(k):\n    return k\n',
        True,
        "`partitions` is also a submodule of that package (shared/partitions)",
    ),
    "a package that imports its own sink submodule": (
        {
            "shared/__init__.py": "from .sink import write\n",
            "shared/sink.py": "def write():\n    pass\n",
        },
        "from barca import asset, sink\nfrom shared import *\n\n\n"
        "RESULT = sink\n\n\n@asset\ndef rows():\n    return []\n",
        False,
        None,
    ),
}


@pytest.mark.parametrize("layout", CERTAIN_IN_PYTHON)
def test_what_python_is_certain_of_and_barca_reports_as_in_doubt(tmp_path, layout):
    """Documented limits: Python has one answer for each, and barca exits 2 when a node
    uses the name."""
    files, a, kept, named = CERTAIN_IN_PYTHON[layout]
    name = a.split("import asset, ")[1].split("\n")[0]
    root = project(tmp_path, {**files, "a.py": a})
    assert python_keeps(root, name) is kept
    if named is None:
        # No node uses the name here; with `@sink(...)` on a node Python fails the import.
        a += '\nsink("out/", asset=rows)\n'
        (root / "a.py").write_text(a)
        named = "`sink` is also a submodule of that package (shared/sink.py)"
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert "cannot tell whether" in failed["error"]
    assert named in failed["error"]


def test_a_collect_the_star_import_made_the_modules_own_says_so(tmp_path):
    """`def collect` at the top level of `b.py`: the name is `b`'s for certain. The error
    said the value must name a step and to write `collect(upstream)`, which is what the
    file has."""
    a = (
        "from barca import asset, collect, partitions\nfrom b import *\n\n\n"
        '@asset(partitions={"k": partitions(["x", "y"])})\ndef per_region(k):\n    return k\n\n\n'
        '@asset(inputs={"xs": collect(per_region)})\ndef down(xs):\n    return xs\n'
    )
    root = project(tmp_path, {"b.py": "def collect(xs):\n    return xs\n", "a.py": a})
    assert not python_keeps(root, "collect")
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert failed["error"] == (
        "Parse error: a.py:down (line 10): the inputs= key `xs` must name a step, got "
        "`collect(per_region)`: `collect` here is b.py's, not barca's, since `from b import *` "
        "(line 2) comes after the import from barca and b.py binds `collect`"
    )
    assert "collect(upstream)" not in failed["remediation"]
    assert "`from barca import collect`" in failed["remediation"]
    # What the remediation says to do.
    (root / "a.py").write_text(
        a.replace("from b import *\n", "from b import *\nfrom barca import collect\n")
    )
    assert sorted(ids(root, "a.py")) == ["a.py:down", "a.py:per_region"]


# `b.py` binds `task` to barca's own export, in a way barca does not follow.
INDIRECT = {
    "an attribute of the module": "import barca\n\ntask = barca.task\n",
    "an alias assigned": "from barca import task as t\n\ntask = t\n",
    "a chained assignment": "from barca import task\n\nx = task = task\n",
    "another module's import of it": "from helper import task\n",
}


@pytest.mark.parametrize("body", INDIRECT)
def test_a_name_bound_to_barcas_export_indirectly_is_read_as_the_modules(tmp_path, body):
    """A documented limit. Python keeps barca's `task`; barca reads the name as `b`'s own,
    for the star import as for `from b import task`: `own_task` is not a node, exit 0."""
    files = {"b.py": INDIRECT[body], "helper.py": "from barca import task\n"}
    star = project(tmp_path / "star", {**files, "a.py": BOTH.format(star="from b import *")})
    assert python_keeps_barcas_task(star)
    assert ids(star, "a.py") == ["a.py:own_asset"]
    by_name = project(
        tmp_path / "by_name", {**files, "a.py": BOTH.format(star="from b import task")}
    )
    assert ids(by_name, "a.py") == ["a.py:own_asset"]


def test_a_package_that_imports_its_submodule_and_then_barcas_name_is_still_the_error(tmp_path):
    """A documented limit: Python is certain here (the later import decides), barca is not."""
    files = {
        "b/__init__.py": "from .task import run\nfrom barca import task\n",
        "b/task.py": "run = 1\n",
    }
    root = project(tmp_path, {**files, "a.py": BOTH.format(star="from b import *")})
    assert python_keeps_barcas_task(root)
    assert (
        "is also a submodule of that package (b/task.py)"
        in (error(run(root, "list", "a.py", "--json", code=2))["error"])
    )


# ─── Follow-ups (#1363) ──────────────────────────────────────────────────────

# `b.py` rebinds `task` through `builtins` or `sys` under another name, and what the error
# names in it. Python has `task` rebound in every one of them; up to 0.63.7 barca read the
# module and listed `own_task`. The first nine are the issue's.
REACHED = {
    "builtins imported under another name": (
        "import builtins as b\n\nb.eval('(task := id)')\n",
        "(line 3) uses `b.eval`",
    ),
    "builtins assigned to a name": (
        "import builtins\n\nB = builtins\nB.eval('(task := id)')\n",
        "(line 3) uses `builtins` bound to another name",
    ),
    "__import__('builtins')": (
        "__import__('builtins').eval('(task := id)')\n",
        "(line 1) uses a dynamic import of `builtins`",
    ),
    "importlib.import_module('builtins')": (
        "import importlib\n\nimportlib.import_module('builtins').eval('(task := id)')\n",
        "(line 3) uses a dynamic import of `builtins`",
    ),
    "sys assigned to a name": (
        "import sys\n\ns = sys\ns.modules[__name__].task = id\n",
        "(line 3) uses `sys` bound to another name",
    ),
    "sys imported from os": (
        "from os import sys as s\n\ns.modules[__name__].task = id\n",
        "(line 3) uses `s.modules`",
    ),
    "getattr(builtins, 'exec')": (
        "import builtins\n\ngetattr(builtins, 'exec')('task = id')\n",
        '(line 3) uses `getattr(builtins, "exec")`',
    ),
    "os.sys.modules": (
        "import os\n\nos.sys.modules[__name__].task = id\n",
        "(line 3) uses `os.sys.modules`",
    ),
    "importlib.import_module(__name__)": (
        "import importlib\n\nimportlib.import_module(__name__).task = id\n",
        "(line 3) uses a dynamic import of the module itself (`__name__`)",
    ),
    "sys as what a for iterates over": (
        "import sys\n\nfor s in [sys]:\n    s.modules[__name__].task = id\n",
        "(line 3) uses `sys` bound to another name",
    ),
    "sys in a walrus": (
        "import sys\n\n(s := sys).modules[__name__].task = id\n",
        "(line 3) uses `sys` bound to another name",
    ),
    "os.sys assigned to a name": (
        "import os\n\ns = os.sys\ns.modules[__name__].task = id\n",
        "(line 3) uses `os.sys` bound to another name",
    ),
    "getattr(sys, 'modules')": (
        "import sys\n\ngetattr(sys, 'modules')[__name__].task = id\n",
        '(line 3) uses `getattr(sys, "modules")`',
    ),
    "import_module with package='sys'": (
        "import importlib\n\n"
        "importlib.import_module('.', package='sys').modules[__name__].task = id\n",
        "(line 3) uses a dynamic import of `sys`",
    ),
    # A dynamic import of `sys` used as anything but an attribute `sys.<name>` is read with.
    "__import__('sys') bound to a name": (
        "m = __import__('sys')\nm.modules[__name__].task = id\n",
        "(line 1) uses a dynamic import of `sys`",
    ),
    "getattr(builtins, '__import__') called": (
        "import builtins\n\ngetattr(builtins, '__import__')('sys').modules[__name__].task = id\n",
        "(line 3) uses a dynamic import of `sys`",
    ),
    "import_module fetched by a string and called": (
        "import importlib\n\ngetattr(importlib, 'import_module')(__name__).task = id\n",
        "(line 3) uses a dynamic import of the module itself (`__name__`)",
    ),
    "with nullcontext(sys) as s": (
        "import contextlib\nimport sys\n\n"
        "with contextlib.nullcontext(sys) as s:\n    s.modules[__name__].task = id\n",
        "(line 4) uses `sys` bound to another name",
    ),
    "match sys with a capture": (
        "import sys\n\nmatch sys:\n    case s:\n        s.modules[__name__].task = id\n",
        "(line 3) uses `sys` bound to another name",
    ),
    "sys on os.path imported by name": (
        "from os import path\n\npath.sys.modules[__name__].task = id\n",
        "(line 3) uses `path.sys.modules`",
    ),
    "sys on importlib.util imported by name": (
        "from importlib import util\n\nutil.sys.modules[__name__].task = id\n",
        "(line 3) uses `util.sys.modules`",
    ),
    "builtins under another name beside a literal __all__": (
        "import builtins as b\n\n__all__ = ['task']\nfrom barca import task\n"
        "b.eval('(task := id)')\n",
        "(line 5) uses `b.eval`",
    ),
}


@pytest.mark.parametrize("form", REACHED)
def test_a_module_that_reaches_builtins_or_sys_under_another_name_is_not_read(tmp_path, form):
    b, named = REACHED[form]
    root = project(tmp_path, {"b.py": b, "a.py": BOTH.format(star="from b import *")})
    assert not python_keeps_barcas_task(root)
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert failed["error"] == (
        "Parse error: a.py:own_asset (line 5): cannot tell whether this decorator is barca's "
        "@asset: `from b import *` (line 2) comes after the import from barca and may bind "
        f"the name again, and barca cannot read what it binds: b.py {named}"
    )
    for listed in (
        "`builtins` or `sys` bound to another name or reached through one",
        "a dynamic import of `builtins`, `sys` or `__name__`",
    ):
        assert listed in failed["remediation"], listed
    # The remediation ends with what to do, after the list of constructs.
    assert failed["remediation"].endswith(
        "Move the star import above the import from barca, or import the names you use "
        "from it by name. See `barca docs assets`."
    )


# Modules that name `builtins`, `sys` or `importlib` and do not reach either module under
# another name: read up to 0.63.7 and read now, with the same nodes.
STILL_READ = {
    "builtins.<name>": "import builtins\n\nSIZE = builtins.len([])\n",
    "builtins under another name": "import builtins as b\n\nopen_file = b.open\n",
    "sys.<name>": "import sys\n\nsys.path.insert(0, '.')\nARGS = sys.argv\nPY = sys.version_info\n",
    "sys under another name": "import sys as s\n\nNEW = s.version_info >= (3, 12)\n",
    "sys from os": "from os import sys\nimport os\n\nA = sys.platform\nB = os.sys.platform\n",
    "a literal dynamic import": (
        "import importlib\nfrom importlib import import_module\n\n"
        "json = importlib.import_module('json')\nos_path = import_module('os.path')\n"
        "csv = __import__('csv')\n"
    ),
    "a relative dynamic import": (
        "import importlib\n\nhelper = importlib.import_module('.helper', package='pkg')\n"
    ),
    "importlib's other names": (
        "import importlib\nimport importlib.util\n\nSPEC = importlib.util.find_spec('json')\n"
    ),
    "sys routes beside a literal __all__": (
        "import sys\n\n__all__ = ['VALUE']\nVALUE = 3\ns = sys\n"
        "me = __import__('sys').modules[__name__]\n"
    ),
    # `getattr` and `hasattr` with a literal name are the attribute.
    "getattr and hasattr of sys": (
        "import sys\n\nFROZEN = getattr(sys, 'frozen', False)\nINTERACTIVE = hasattr(sys, 'ps1')\n"
        "LOADED = hasattr(sys, 'modules')\n"
    ),
    "getattr and hasattr of builtins": (
        "import builtins\n\nOPEN = getattr(builtins, 'open')\nHAS = hasattr(builtins, 'exec')\n"
    ),
    # `getattr(builtins, "__import__")` is `builtins.__import__`.
    "getattr(builtins, '__import__')": (
        "import builtins\n\nload = getattr(builtins, '__import__')\nold = builtins.__import__\n"
    ),
    # An attribute taken at once from a dynamic import of `sys` or `builtins` is the
    # attribute of `sys` or `builtins`.
    "__import__('sys').<name>": (
        "def say(message):\n    __import__('sys').stdout.write(message)\n\n\n"
        "SIZE = __import__('builtins').len([])\n"
    ),
    "importlib.import_module('sys').<name>": (
        "import importlib\n\nPLATFORM = importlib.import_module('sys').platform\n"
        "ARGS = importlib.import_module(name='sys').argv[1:]\n"
    ),
    "sys in a with and a match that do not bind it": (
        "import contextlib\nimport sys\nfrom unittest import mock\n\n"
        "with mock.patch.object(sys, 'argv', ['x']) as patched:\n    pass\n"
        "with contextlib.nullcontext(sys):\n    pass\n"
        "match sys.platform:\n    case 'darwin' | 'linux' as known:\n        pass\n"
        "    case _:\n        pass\n"
    ),
    "os.path and importlib.util imported by name": (
        "from importlib import util\nfrom os import path\n\n"
        "JOINED = path.join('a', 'b')\nSPEC = util.find_spec('json')\n"
    ),
    # The module as an argument, or compared, binds nothing in the module.
    "mock.patch.object(sys, 'argv')": (
        "import sys\nfrom unittest import mock\n\nPATCH = mock.patch.object(sys, 'argv', ['x'])\n"
    ),
    "mock.patch.object(builtins, 'open')": (
        "import builtins\nfrom unittest import mock\n\nPATCH = mock.patch.object(builtins, 'open')\n"
    ),
    "sys printed, typed and compared": (
        "import sys\nimport types\n\nprint(sys, file=sys.stderr)\nMODULE = type(sys)\n"
        "if sys is not None:\n    IS = isinstance(sys, types.ModuleType)\n"
    ),
    # A name `sys` that no import of the module binds is the module's own.
    "sys assigned with no import of it": (
        "class control:\n    @staticmethod\n    def tf(*args):\n        return args\n\n\n"
        "sys = control.tf([1], [1, 2])\nplant = sys\n"
    ),
    "a parameter named sys": (
        "def step(sys):\n    plant = sys\n    return plant\n\n\n"
        "respond = lambda sys: [s for s in [sys]]\n"
    ),
    "a parameter named sys beside the import": (
        "import sys\n\n\ndef step(sys):\n    plant = sys\n    return plant\n\n\nARGS = sys.argv\n"
    ),
    "an attribute named sys": (
        "class cfg:\n    sys = 1\n    builtins = 2\n\n\ndef f(value):\n    return value\n\n\n"
        "A = f(cfg.sys)\nB = cfg.sys\nC = cfg.builtins\n"
    ),
    # A module named at run time is not followed.
    "a dynamic import of a computed name": (
        "import importlib\nfrom importlib import import_module\n\nname = 'json'\nBACKEND = 'path'\n"
        "A = importlib.import_module(f'{name}')\nB = import_module(name)\nC = __import__(name)\n"
        "D = importlib.import_module('os.' + BACKEND)\nload = importlib.import_module\n"
    ),
    "a method named import_module": (
        "class Loader:\n    def import_module(self, name):\n        return name\n\n"
        "    def load(self, name):\n        return self.import_module(name)\n\n\n"
        "LOADED = Loader().load('x')\n"
    ),
}


@pytest.mark.parametrize("module", STILL_READ)
def test_a_module_that_names_builtins_sys_or_importlib_plainly_is_still_read(tmp_path, module):
    files = {"b.py": STILL_READ[module]}
    if "package='pkg'" in STILL_READ[module]:
        files = {"pkg/__init__.py": "", "pkg/helper.py": "", "pkg/b.py": STILL_READ[module]}
        star = "from pkg.b import *"
    else:
        star = "from b import *"
    root = project(tmp_path, {**files, "a.py": BOTH.format(star=star)})
    assert python_keeps_barcas_task(root)
    assert sorted(ids(root, "a.py")) == BOTH_IDS


# Documented limits: nothing here is one of the constructs barca names, Python has `task`
# rebound, and barca reads the module and lists `own_task`.
NOT_FOUND = {
    "a self-import and an attribute": "import b\n\nb.task = id\n",
    "a literal dynamic self-import": (
        "import importlib\n\nimportlib.import_module('b').task = id\n"
    ),
    "sys fetched by a string": ("import os\n\ngetattr(os, 'sys').modules[__name__].task = id\n"),
    "operator.attrgetter": (
        "import operator\nimport os\n\noperator.attrgetter('sys.modules')(os)[__name__].task = id\n"
    ),
    "sys._getframe": "import sys\n\nsys._getframe().f_globals['task'] = id\n",
    "inspect.currentframe": ("import inspect\n\ninspect.currentframe().f_globals['task'] = id\n"),
    "a dynamic import of a computed name": (
        "import importlib\n\nname = 'sys'\n"
        "importlib.import_module(name).modules[__name__].task = id\n"
    ),
    "getattr with a computed name": (
        "import builtins\n\nname = 'exec'\ngetattr(builtins, name)('task = id')\n"
    ),
    "the module passed as an argument": (
        "import sys\n\n\ndef rebind(s):\n    s.modules[__name__].task = id\n\n\nrebind(sys)\n"
    ),
    "sys as an attribute of another module": (
        "import logging\n\nlogging.sys.modules[__name__].task = id\n"
    ),
    "an import in a class body": (
        "class K:\n    import sys as s\n\n\nK.s.modules[__name__].task = id\n"
    ),
    "sys in a display, subscripted": "import sys\n\n[sys][0].modules[__name__].task = id\n",
    "an importer bound to a name": (
        "import importlib\n\nload = importlib.import_module\n"
        "load('sys').modules[__name__].task = id\n"
    ),
    "a function's __globals__": "def f():\n    pass\n\n\nf.__globals__['task'] = id\n",
    "__getattribute__": ("import builtins as b\n\nb.__getattribute__('exec')('task = id')\n"),
    "pkgutil.resolve_name": (
        "import pkgutil\n\npkgutil.resolve_name('sys').modules[__name__].task = id\n"
    ),
}


@pytest.mark.parametrize("route", NOT_FOUND)
def test_a_route_barca_does_not_name_is_read(tmp_path, route):
    root = project(
        tmp_path, {"b.py": NOT_FOUND[route], "a.py": BOTH.format(star="from b import *")}
    )
    assert not python_keeps_barcas_task(root)
    assert sorted(ids(root, "a.py")) == BOTH_IDS


# ─── A name only a star import that was not read can bind (#1363) ────────────

# `a.py` never imports from barca: `asset` can only come from `b`.
ONLY_STAR = "from b import *\n\n\n@asset\ndef own() -> int:\n    return 1\n"
B_NOT_READ = "from barca import asset, task\n\nNAMES = globals()\n"


@pytest.mark.parametrize("command", [("list", "--json"), ("plan",), ("get",)])
def test_a_decorator_only_an_unread_star_import_can_bind_is_an_error(tmp_path, command):
    """Up to 0.63.7 the file listed no nodes, `plan` gave an empty plan and `get` reported
    success with no steps, all with exit 0 and nothing on stderr."""
    root = project(tmp_path, {"b.py": B_NOT_READ, "a.py": ONLY_STAR})
    failed = error(run(root, command[0], "a.py", *command[1:], code=2))
    assert failed["error"] == (
        "Parse error: a.py:own (line 4): cannot tell whether this decorator is barca's "
        "@asset: this file does not import `asset`, only `from b import *` (line 1) can bind "
        "it, and barca cannot read what it binds: b.py (line 3) uses `globals`"
    )
    assert failed["remediation"].endswith(
        "Import the name from barca in this file, below the star import "
        "(`from barca import asset`), or by name from the module that defines it when it is "
        "not barca's. See `barca docs assets`."
    )
    # What the remediation says to do.
    (root / "a.py").write_text(ONLY_STAR.replace("\n\n\n", "\nfrom barca import asset\n\n\n", 1))
    assert ids(root, "a.py") == ["a.py:own"]
    assert json.loads(run(root, "get", "own", "a.py", "-o", "value").stdout) == 1


WALKS = (("list", "--json"), ("list", ".", "--json"), ("status", "--json"))


def test_a_walk_reads_a_file_whose_only_way_to_barca_is_a_star_import(tmp_path, serve):
    """Up to 0.63.9 a walk kept a file only if a line of it started `from barca` or `import
    barca`: this one was never read, its node was not listed and nothing was reported, while
    naming it loaded it (#1374). A walk now follows its star import to `b.py`."""
    root = project(tmp_path, {"b.py": "from barca import asset\n", "a.py": ONLY_STAR})
    for command in WALKS:
        proc = run(root, *command)
        assert [n["id"] for n in json.loads(proc.stdout)["nodes"]] == ["a.py:own"], command
        assert proc.stderr == "", command
    assert json.loads(run(root, "plan").stdout)["total_steps"] == 1
    assert ids(root, "a.py") == ids(root)
    run(root, "get")
    assert json.loads(run(root, "get", "own", "-o", "value").stdout) == 1
    server = serve("--no-schedule", root=root, files=())
    code, assets = server.request("GET", "/assets")
    assert (code, [a["id"] for a in assets]) == (200, ["a.py:own"])
    assert server.request("GET", "/health")[1]["load_errors"] == []


def test_a_walk_reports_the_star_import_it_cannot_read_as_naming_the_file_does(tmp_path, serve):
    """`b.py` is not read: the walk used to list nothing, exit 0, and the error #1366 added
    only reached a named file."""
    root = project(tmp_path, {"b.py": B_NOT_READ, "a.py": ONLY_STAR})
    named = error(run(root, "list", "a.py", "--json", code=2))
    assert "only `from b import *` (line 1) can bind it" in named["error"]
    for command in (*WALKS, ("plan",), ("get",)):
        assert error(run(root, *command, code=2)) == named, command
    server = serve("--no-schedule", root=root, files=())
    assert server.request("GET", "/assets") == (200, [])
    (problem,) = server.request("GET", "/health")[1]["load_errors"]
    assert problem["file"] == "a.py"
    assert "only `from b import *` (line 1) can bind it" in problem["error"]


# `a.py` reaches barca through more than one star import, or from inside a package.
WALK_REACHES = {
    "through a second star import": {
        "c.py": "from barca import asset\n",
        "b.py": "from c import *\n",
        "a.py": ONLY_STAR,
    },
    "a relative star import in a package": {
        "pkg/__init__.py": "",
        "pkg/common.py": "import barca\nfrom barca import asset\n",
        "pkg/a.py": ONLY_STAR.replace("from b import", "from .common import"),
    },
}


@pytest.mark.parametrize("layout", WALK_REACHES)
def test_a_walk_and_the_named_file_agree(tmp_path, layout):
    """The walk reads the file, and gives what naming it gives: its node, or the error for a
    module that has a star import of its own."""
    root = project(tmp_path, WALK_REACHES[layout])
    file = next(name for name in WALK_REACHES[layout] if name.endswith("a.py"))
    named = run(root, "list", file, "--json", code=2 if "second" in layout else 0)
    walked = run(root, "list", "--json", code=named.returncode)
    assert (walked.stdout, walked.stderr) == (named.stdout, named.stderr)
    if named.returncode:
        assert "b.py (line 1) uses a star import of its own" in error(named)["error"]
    else:
        assert [n["id"] for n in json.loads(named.stdout)["nodes"]] == [f"{file}:own"]


# Files a walk still does not read, with no message (`barca docs discovery`): nothing the
# file star-imports from the project has a line starting `from barca` or `import barca`.
NOT_WALKED = {
    "a module that never mentions barca": {"b.py": "VALUE = 3\n", "a.py": ONLY_STAR},
    "a module that is not in the project": {
        "a.py": ONLY_STAR.replace("from b import", "from os.path import")
    },
    "a module that gets barca another way": {
        "b.py": "asset = __import__('barca').asset\n",
        "a.py": ONLY_STAR,
    },
}


@pytest.mark.parametrize("layout", NOT_WALKED)
def test_what_a_walk_still_does_not_read(tmp_path, layout):
    """Documented limits. `other.py` is there so that the walk finds a file."""
    root = project(tmp_path, {**NOT_WALKED[layout], "other.py": PIPELINE_B})
    proc = run(root, "list", "--json")
    assert [n["id"] for n in json.loads(proc.stdout)["nodes"]] == ["other.py:up"]
    assert proc.stderr == ""


def test_a_file_with_a_star_import_and_no_way_to_barca_is_not_parsed_by_a_walk(tmp_path):
    """A settings module that star-imports another, with a syntax error: the walk does not
    read it, as before."""
    files = {
        "settings/__init__.py": "",
        "settings/base.py": "DEBUG = False\n",
        "settings/local.py": "from .base import *\ndef broken(:\n",
        "other.py": PIPELINE_B,
    }
    assert ids(project(tmp_path, files)) == ["other.py:up"]


# A star import written so that a line of the file does not start `from` and end `import *`.
STAR_FORMS = {
    "continued with a backslash": "from b \\\n    import *\n",
    "after a semicolon": "import os; from b import *\n",
    "tabs": "from\tb\timport\t*\n",
    "a byte order mark": "\ufefffrom b import *\n",
    "on the line of a try": "try: from b import *\nexcept ImportError: raise\n",
    "no space before the star": "from b import*\n",
}


@pytest.mark.parametrize("form", STAR_FORMS)
def test_a_walk_finds_a_star_import_however_it_is_written(tmp_path, form):
    """The walk reads the text and does not parse: each of these was a star import the named
    file had and the walk missed."""
    a = STAR_FORMS[form] + "\n\n@asset\ndef own() -> int:\n    return 1\n"
    root = project(tmp_path, {"b.py": "from barca import asset\n", "a.py": a})
    code = 2 if "try" in form else 0
    named = run(root, "list", "a.py", "--json", code=code)
    walked = run(root, "list", "--json", code=code)
    assert (walked.stdout, walked.stderr) == (named.stdout, named.stderr)
    if code == 0:
        assert [n["id"] for n in json.loads(named.stdout)["nodes"]] == ["a.py:own"]
    else:
        assert "it is inside a block that may not run" in error(named)["error"]


def test_a_byte_order_mark_before_the_import_from_barca(tmp_path):
    """A walk did not take `\\ufefffrom barca import asset` for a line that starts `from
    barca`: the file was read only when named."""
    root = project(
        tmp_path, {"a.py": "\ufeff" + PIPELINE_B, "c.py": "from a import *\n" + ONLY_STAR[16:]}
    )
    assert sorted(ids(root)) == ["a.py:up", "c.py:own"]


def test_a_walk_reads_a_file_with_something_that_can_be_barcas(tmp_path):
    """A file with no decorator line and no `group` has no node to list: the modules a chain
    of star imports goes through are not read as pipeline files, whatever is wrong in them."""
    files = {
        "common.py": "from barca import asset\n",
        "middle.py": "from common import *\nVALUE = 1\ndef broken(:\n",
        "settings.py": "from common import *\nDEBUG = False\n",
        "other.py": PIPELINE_B,
    }
    root = project(tmp_path, files)
    assert ids(root) == ["other.py:up"]
    # A `group(...)` declaration is something that can be barca's.
    (root / "common.py").write_text("from barca import asset, group\nfrom other import up\n")
    (root / "settings.py").write_text(
        'from common import *\n\nnightly = group("Nightly", members=[up], output=up)\n'
    )
    walked = json.loads(run(root, "list", "--groups", "--json").stdout)
    assert [(g["name"], g["members"]) for g in walked["groups"]] == [("Nightly", ["other.py:up"])]


def test_a_file_read_for_its_star_import_that_does_not_parse_fails_the_walk(tmp_path):
    """As a file with a line `from barca import asset` does. The walk skipped it."""
    broken = "\n\n@asset\ndef own(:\n    return 1\n"
    root = project(
        tmp_path, {"b.py": "from barca import asset\n", "a.py": "from b import *" + broken}
    )
    through = error(run(root, "list", "--json", code=2))
    assert through["error"].startswith("Parse error: syntax error in a.py: line 4")
    assert through["error"] == error(run(root, "list", "a.py", "--json", code=2))["error"]
    (root / "a.py").write_text("from barca import asset" + broken)
    assert error(run(root, "list", "--json", code=2)) == through


# Layouts a walk passed over in silence up to 0.63.9, the node missing, and now stops on
# (`barca docs assets`): the file, what the error says, and the edit that lists the node.
WALK_STOPS = {
    "a chain of star imports two deep": (
        {
            "m0.py": "from barca import asset\n",
            "m1.py": "from m0 import *\n",
            "leaf.py": ONLY_STAR.replace("from b import", "from m1 import"),
        },
        "only `from m1 import *` (line 1) can bind it, and barca cannot read what it binds: "
        "m1.py (line 1) uses a star import of its own",
        ("\n\n\n", "\nfrom barca import asset\n\n\n"),
    ),
    "a package that re-exports with a star import": (
        {
            "pkg/__init__.py": "from .common import *\n",
            "pkg/common.py": "from barca import asset\n",
            "leaf.py": ONLY_STAR.replace("from b import", "from pkg import"),
        },
        "pkg/__init__.py (line 1) uses a star import of its own",
        ("\n\n\n", "\nfrom barca import asset\n\n\n"),
    ),
    "a sibling module in a directory that is not a package": (
        {
            "jobs/common.py": "from barca import asset\n",
            "jobs/leaf.py": ONLY_STAR.replace("from b import", "from common import"),
        },
        "has conflicting import identities 'jobs.common' and 'common'",
        ("from common import", "from jobs.common import"),
    ),
}


@pytest.mark.parametrize("layout", WALK_STOPS)
def test_a_walk_stops_on_what_naming_the_file_stops_on(tmp_path, layout):
    """One such file fails the whole-project command. The edit the manual gives lists the
    node, and `[discovery] exclude` passes over the file as 0.63.9 did."""
    files, message, (old, new) = WALK_STOPS[layout]
    root = project(tmp_path, {**files, "other.py": PIPELINE_B})
    leaf = next(name for name in files if name.endswith("leaf.py"))
    for command in (("list", "--json"), ("plan",), ("status", "--json")):
        proc = run(root, *command, code=2)
        assert proc.stdout == "", command
        assert message in error(proc)["error"], command
    (root / "barca.toml").write_text(f'[discovery]\nexclude = ["{leaf}"]\n')
    assert "other.py:up" in ids(root)
    assert f"{leaf}:own" not in ids(root)
    (root / "barca.toml").write_text("")
    (root / leaf).write_text(files[leaf].replace(old, new, 1))
    assert {"other.py:up", f"{leaf}:own"} <= set(ids(root))


def test_a_branch_that_binds_barcas_name_is_not_the_modules_own(tmp_path):
    """`try: from barca import asset` / `except ImportError: asset = None`: the name may be
    barca's, so the file is not left without its node in silence."""
    b = "try:\n    from barca import asset\nexcept ImportError:\n    asset = None\n\nN = globals()\n"
    root = project(tmp_path, {"b.py": b, "a.py": ONLY_STAR})
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert "only `from b import *` (line 1) can bind it" in failed["error"]


def test_a_star_import_of_a_module_with_a_syntax_error_is_named_too(tmp_path):
    root = project(tmp_path, {"b.py": "def broken(:\n", "a.py": ONLY_STAR})
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert (
        "this file does not import `asset`, only `from b import *` (line 1) can bind it"
        in (failed["error"])
    )
    assert "b.py has a syntax error" in failed["error"]
    assert failed["remediation"].startswith("Fix the syntax error in b.py, or import the name")


def only_star_helper(name: str) -> tuple[str, int]:
    """`a.py` for one helper of `HELPERS`: the decorators are imported from barca below the
    star import, the helper is not imported at all. With the line the helper is used on."""
    body, use, _ = HELPERS[name]
    more = "" if name == "partitions" else ", partitions"
    source = f"from b import *\nfrom barca import asset, sensor, task{more}\n\n\n{body}"
    return source, next(i for i, line in enumerate(source.splitlines(), 1) if use in line)


@pytest.mark.parametrize("name", HELPERS)
def test_a_helper_only_an_unread_star_import_can_bind_is_an_error(tmp_path, name):
    """Up to 0.63.9 the helper was read as the module's own function (#1373): an asset was
    planned without its partitions, exit 0, and `get` then failed in the step. Python has the
    name barca's."""
    a, line = only_star_helper(name)
    function = HELPERS[name][2]
    b = f"from barca import {name}\n\nNAMES = globals()\n"
    root = project(tmp_path, {"b.py": b, "a.py": a})
    assert python_keeps(root, name)
    for command in (
        ("list", "a.py", "--json"),
        ("plan", "a.py"),
        ("get", "a.py"),
        ("list", "--json"),
    ):
        failed = error(run(root, *command, code=2))
        assert failed["error"] == (
            f"Parse error: a.py:{function} (line {line}): cannot tell whether `{name}` here "
            f"is barca's: this file does not import `{name}`, only `from b import *` (line 1) "
            "can bind it, and barca cannot read what it binds: b.py (line 3) uses `globals`"
        ), command
    assert failed["remediation"].endswith(
        f"Import the name from barca in this file, below the star import (`from barca import "
        f"{name}`), or by name from the module that defines it when it is not barca's. See "
        "`barca docs assets`."
    )
    # What the remediation says to do gives what a module barca reads gives.
    (root / "a.py").write_text(a.replace("\n\n\n", f"\nfrom barca import {name}\n\n\n", 1))
    fixed = run(root, "plan", "a.py").stdout
    (root / "a.py").write_text(a)
    (root / "b.py").write_text(f"from barca import {name}\n")
    assert json.loads(run(root, "plan", "a.py").stdout) == json.loads(fixed)


def test_the_issues_asset_keeps_its_partitions_or_says_why_not(tmp_path):
    """The reproduction of #1373: one step where there are two."""
    a = (
        "from b import *\nfrom barca import asset\n\n\n"
        '@asset(partitions={"k": partitions(["x", "y"])})\ndef per(k):\n    return k\n'
    )
    root = project(
        tmp_path, {"b.py": "from barca import partitions\n\nNAMES = globals()\n", "a.py": a}
    )
    for command in (("plan", "a.py"), ("list", "a.py", "--json"), ("get", "a.py")):
        failed = error(run(root, *command, code=2))
        assert failed["error"].startswith(
            "Parse error: a.py:per (line 5): cannot tell whether `partitions` here is barca's"
        )
    (root / "a.py").write_text(a.replace("import asset\n", "import asset, partitions\n"))
    assert json.loads(run(root, "plan", "a.py").stdout)["total_steps"] == 2
    run(root, "get", "a.py")
    (root / "a.py").write_text(a)
    (root / "b.py").write_text("from barca import partitions\n")
    assert json.loads(run(root, "plan", "a.py").stdout)["total_steps"] == 2
    run(root, "get", "a.py")


# `b.py` and `a.py`: a helper's name the star import cannot make barca's, or that no node
# uses. Each loads as on 0.63.9.
HELPER_UNCHANGED = {
    "the module's own function": (
        "def partitions(keys):\n    return keys\n\n\nNAMES = globals()\n",
        "from b import *\nfrom barca import asset\n\n\n"
        "KEYS = partitions(['x'])\n\n\n@asset\ndef own():\n    return KEYS\n",
    ),
    "used outside any node": (
        "from barca import partitions\n\nNAMES = globals()\n",
        "from b import *\nfrom barca import asset\n\n\n"
        "def keys():\n    return partitions(['x'])\n\n\n@asset\ndef own():\n    return 1\n",
    ),
    "a local of the function": (
        "NAMES = globals()\n",
        "from b import *\nfrom barca import task\n\n\n"
        "@task\ndef own(parallel=len):\n    return parallel([1])\n",
    ),
}


@pytest.mark.parametrize("case", HELPER_UNCHANGED)
def test_a_helpers_name_that_is_not_in_doubt_loads_as_before(tmp_path, case):
    b, a = HELPER_UNCHANGED[case]
    root = project(tmp_path, {"b.py": b, "a.py": a})
    assert ids(root, "a.py") == ["a.py:own"]


def test_the_module_itself_through_an_unread_star_import(tmp_path):
    """`@barca.asset` in a file that never imports barca: listed no nodes, exit 0."""
    a = "from b import *\n\n\n@barca.asset\ndef own() -> int:\n    return 1\n"
    root = project(tmp_path, {"b.py": "import barca\n\nNAMES = globals()\n", "a.py": a})
    for files in (("a.py",), ()):
        failed = error(run(root, "list", *files, "--json", code=2))
        assert failed["error"] == (
            "Parse error: a.py:own (line 4): cannot tell whether this decorator is barca's "
            "@asset: this file does not import barca, only `from b import *` (line 1) can "
            "bind it, and barca cannot read what it binds: b.py (line 3) uses `globals`"
        )
    assert "(`import barca`)" in failed["remediation"]
    (root / "a.py").write_text(a.replace("\n\n\n", "\nimport barca\n\n\n", 1))
    assert ids(root) == ["a.py:own"]


# ─── A star import of a module that is not the project's (#1374) ─────────────


@pytest.mark.parametrize("module", ["os.path", "nowhere"])
def test_a_star_import_of_an_installed_or_missing_module_beside_it_is_named_too(tmp_path, module):
    """Up to 0.63.9 the file listed no nodes, exit 0 and nothing on stderr: a module outside
    the project may bind anything, so barca said nothing. With `os.path` Python has `asset`
    barca's."""
    a = f"from {module} import *\n" + ONLY_STAR
    root = project(tmp_path, {"b.py": B_NOT_READ, "a.py": a})
    for files in (("a.py",), ()):
        failed = error(run(root, "list", *files, "--json", code=2))
        assert failed["error"] == (
            "Parse error: a.py:own (line 5): cannot tell whether this decorator is barca's "
            "@asset: this file does not import `asset`, only its star imports can bind it, "
            f"and barca cannot tell what they bind: `from {module} import *` (line 1): it is "
            "not a module of this project (an installed or a missing one); `from b import *` "
            "(line 2): b.py (line 3) uses `globals`"
        )
    assert failed["remediation"].endswith(
        "Import the name from barca in this file, below the star imports (`from barca import "
        "asset`), or by name from the module that defines it when it is not barca's. See "
        "`barca docs assets`."
    )
    (root / "a.py").write_text(a.replace("\n\n\n", "\nfrom barca import asset\n\n\n", 1))
    assert ids(root) == ["a.py:own"]


def test_a_star_import_of_an_installed_module_alone_is_not_an_error(tmp_path):
    """Star imports of modules that are not the project's, alone: the name is taken for
    that module's, as up to 0.63.9, and the file lists no node and says nothing. (An error
    here stopped every invoke, fabric and celery file a project keeps beside its pipelines:
    `test_star_imports_installed.py`.) A walk does not read the file (`NOT_WALKED`)."""
    a = ONLY_STAR.replace("from b import", "from os.path import")
    root = project(tmp_path, {"a.py": a})
    for source in (
        a,
        a.replace("from os.path", "from nowhere"),
        "from os.path import *\nfrom nowhere import *\n" + a,
        "from functools import *\n\n\n@lru_cache\ndef own():\n    return 1\n",
        "from os.path import *\nfrom invoke import asset\n\n\n@asset\ndef own():\n    return 1\n",
    ):
        (root / "a.py").write_text(source)
        proc = run(root, "list", "a.py", "--json")
        assert (json.loads(proc.stdout)["nodes"], proc.stderr) == ([], ""), source
    # Imported from barca, it is a node.
    (root / "a.py").write_text(a.replace("\n\n\n", "\nfrom barca import asset\n\n\n", 1))
    assert ids(root, "a.py") == ["a.py:own"]


# Files that load as on 0.63.7: no decorator written with a name only the star import can
# bind, or a star import that is not what leaves the name unbound.
UNCHANGED = {
    "no decorator": ("from b import *\n\n\ndef own() -> int:\n    return VALUE\n", B_NOT_READ),
    "somebody else's decorator": (
        "from b import *\n\n\n@cached\ndef own() -> int:\n    return 1\n",
        "def cached(fn):\n    return fn\n\n\nNAMES = globals()\n",
    ),
    "a name the module binds to its own": (
        ONLY_STAR,
        "def asset(fn):\n    return fn\n\n\nNAMES = globals()\n",
    ),
    # In a `try`, an `if` or a `with` at the module's top level too, when no branch binds
    # barca's.
    "a name the module binds to its own in a try": (
        ONLY_STAR,
        "try:\n    from invoke import asset\nexcept ImportError:\n    asset = None\n\n"
        "NAMES = globals()\n",
    ),
    "a name the module binds to its own in an if": (
        ONLY_STAR,
        "import os\n\nif os.environ.get('X'):\n    from invoke import asset\nelse:\n"
        "    def asset(fn):\n        return fn\n\nNAMES = globals()\n",
    ),
    "a name the file binds": (
        "from b import *\n\n\ndef asset(fn):\n    return fn\n\n\n@asset\ndef own():\n    return 1\n",
        B_NOT_READ,
    ),
}


@pytest.mark.parametrize("case", UNCHANGED)
def test_a_file_without_such_a_decorator_lists_what_it_did(tmp_path, case):
    a, b = UNCHANGED[case]
    root = project(tmp_path, {"b.py": b, "a.py": a})
    assert ids(root, "a.py") == []


def test_the_all_refusal_names_the_line_of_the_statement(tmp_path):
    """It named the line of the first `__all__` in the text: here the docstring's."""
    b = '"""Sets __all__ below."""\n# __all__ is computed\nVALUE = 3\n\n__all__ = [n for n in ("VALUE",)]\n'
    root = project(tmp_path, {"b.py": b, "a.py": OWN.format(star="from b import *")})
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert failed["error"].endswith(
        "b.py (line 5) uses an `__all__` that is not set once to a literal list"
    )


ALIASED = (
    "from barca import asset, collect as c, partitions\nfrom b import *\n\n\n"
    '@asset(partitions={"k": partitions(["x", "y"])})\ndef per_region(k):\n    return k\n\n\n'
    '@asset(inputs={"xs": c(per_region)})\ndef down(xs):\n    return xs\n'
)


def test_a_name_imported_under_an_alias_is_named_as_written(tmp_path):
    """`from barca import collect as c` and a module that binds `c`: the error said the
    module binds `collect` and suggested `from barca import collect`, which leaves `c` the
    module's."""
    root = project(tmp_path, {"b.py": "def c(xs):\n    return xs\n", "a.py": ALIASED})
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert failed["error"] == (
        "Parse error: a.py:down (line 10): the inputs= key `xs` must name a step, got "
        "`c(per_region)`: `c` here is b.py's, not barca's `collect`, since `from b import *` "
        "(line 2) comes after the import from barca and b.py binds `c`"
    )
    assert "`from barca import collect as c`" in failed["remediation"]
    assert "`from barca import collect`" not in failed["remediation"]
    # What the remediation says to do.
    (root / "a.py").write_text(
        ALIASED.replace("from b import *\n", "from b import *\nfrom barca import collect as c\n")
    )
    assert sorted(ids(root, "a.py")) == ["a.py:down", "a.py:per_region"]


def test_a_name_in_doubt_under_an_alias_suggests_the_alias(tmp_path):
    """The module only may bind `c`: the error named `c`, and suggested an import that does
    not bind it."""
    root = project(tmp_path, {"b.py": "if False:\n    c = None\n", "a.py": ALIASED})
    failed = error(run(root, "list", "a.py", "--json", code=2))
    assert "cannot tell whether `c` here is barca's `collect`" in failed["error"]
    assert "b.py (line 2) may bind `c` or not" in failed["error"]
    assert "`from barca import collect as c`" in failed["remediation"]
    assert "`from barca import collect`" not in failed["remediation"]
    (root / "a.py").write_text(
        ALIASED.replace("from b import *\n", "from b import *\nfrom barca import collect as c\n")
    )
    assert sorted(ids(root, "a.py")) == ["a.py:down", "a.py:per_region"]
