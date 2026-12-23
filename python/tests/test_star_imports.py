"""A pipeline file with `from m import *` keeps its own nodes, or says why not (#1345).

Up to 0.63.3 a star import written after `from barca import asset` made every decorated
function below it disappear with no message, unless the imported module set a literal
`__all__`: barca could not tell whether the star import had bound `asset` again, and left
the functions out. Now it reads what the star import binds from the module's source
(a project file that sets a literal `__all__`, or never mentions `__all__`: its public
top-level names), and a star import it cannot read is an error that names both lines.
"""

import json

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
        assert failed["error"] == (
            "DAG error: input 'x' on node 'a.py:own' references unknown upstream 'up'; a.py "
            "does not define 'up', and barca did not find it through `from b import *` "
            "(line 2): it follows a star import only into a project module whose names it "
            "can read without running it, and only to a name that module binds. Import it "
            "by name (`from b import up`)"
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
        "a.py does not define 'missing', and barca did not find it through "
        "`from b import *` (line 2)"
    ) in failed["error"]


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
