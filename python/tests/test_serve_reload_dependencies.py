"""A served file is loaded again when a file its load depended on changes or appears (#1334)."""

import json
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from .helpers import QUICK, barca, clean_env, wait_until
from .served import Serve

BASE = "from barca import asset\n\n@asset()\ndef base(): return 1\n"
COMBOS = "from barca import asset\n\n@asset()\ndef combos(): return 2\n"
GROUPS = (
    "from barca import group\n"
    "from pipeline.combos import combos\n\n"
    'group("Combos", members=[combos], output=combos)\n'
)
MEMBER = "pipeline/combos.py:combos"


@pytest.fixture
def project(tmp_path):
    (tmp_path / "barca.toml").write_text("")
    package = tmp_path / "pipeline"
    package.mkdir()
    (package / "base.py").write_text(BASE)
    return tmp_path


def start(root, *args, files=(".",)) -> Serve:
    return Serve(root, "--no-schedule", *args, files=files, env=clean_env(BARCA_POOL_SIZE="2"))


def nodes(server) -> set[str]:
    return {a["id"] for a in server.get("/assets")}


def errors(server) -> list[dict]:
    """What did not load, after a request that loads: `GET /health` reports the last load and
    starts none, so without `--watch` it changes only when a request reads the graph."""
    server.get("/assets")
    return server.get("/health")["load_errors"]


def watched_errors(server) -> list[dict]:
    """What did not load, as `GET /health` alone says: only the watcher has loaded."""
    return server.get("/health")["load_errors"]


def groups(server) -> list[list[str]]:
    return [g["members"] for g in server.get("/groups")]


def value_of(server, target):
    """`POST /get/<target>` on the server, waited for: its status code and, when it ran, its value."""
    code, handle = server.request("POST", f"/get/{target}")
    if code != 200:
        return code, handle

    def terminal():
        result = server.get(f"/status/{handle['run_id']}")
        return result if result["run"]["status"] in {"success", "failed", "cancelled"} else None

    result = wait_until(terminal, "run completion")
    assert result["run"]["status"] == "success", result
    path = result["run"]["outcome"]["final_output"]["_barca_artifact"]["path"]
    return code, json.loads((server.root / path).read_text())


@pytest.mark.parametrize("watch", [True, False])
def test_a_group_file_loads_once_the_module_it_imports_a_member_from_appears(project, watch):
    """The issue: `groups.py` arrives before `combos.py`. The group is reported as not loaded
    with the member named as it is written, and loads when the module is there."""
    (project / "pipeline" / "groups.py").write_text(GROUPS)
    changed = watched_errors if watch else errors
    with start(project, *(["--watch"] if watch else [])) as server:
        (failed,) = errors(server)
        assert failed["file"] == "pipeline/groups.py"
        assert "unknown or ambiguous member combos (from pipeline.combos)" in failed["error"]
        assert "Imported {" not in server.stderr
        assert groups(server) == [] and nodes(server) == {"pipeline/base.py:base"}
        (project / "pipeline" / "combos.py").write_text(COMBOS)
        wait_until(lambda: changed(server) == [], "the group file to load")
        assert groups(server) == [[MEMBER]]
        assert MEMBER in nodes(server)
        assert value_of(server, "combos") == (200, 2)


def test_a_group_file_loads_once_the_module_it_imports_from_parses(project):
    """A member's module that does not parse is not one the member is found in: the group is
    not loaded, and loads when the module is repaired."""
    (project / "pipeline" / "groups.py").write_text(GROUPS)
    (project / "pipeline" / "combos.py").write_text(
        "from barca import asset\n@asset()\ndef combos(: pass\n"
    )
    with start(project, "--watch", files=("pipeline/base.py", "pipeline/groups.py")) as server:
        assert [e["file"] for e in errors(server)] == ["pipeline/groups.py"]
        (project / "pipeline" / "combos.py").write_text(COMBOS)
        wait_until(lambda: watched_errors(server) == [], "the group file to load")
        assert groups(server) == [[MEMBER]]


@pytest.mark.parametrize("files", [(".",), ("pipeline/base.py", "pipeline/groups.py")])
def test_a_loaded_group_says_so_when_its_member_s_module_goes_and_recovers_when_it_returns(
    project, files
):
    """The reverse order, with the member's module one of the server's files (`.`) and read
    only because the group names it."""
    (project / "pipeline" / "groups.py").write_text(GROUPS)
    (project / "pipeline" / "combos.py").write_text(COMBOS)
    with start(project, "--watch", files=files) as server:
        assert errors(server) == [] and groups(server) == [[MEMBER]]
        (project / "pipeline" / "combos.py").unlink()
        failed = wait_until(
            lambda: [e for e in watched_errors(server) if e["file"] == "pipeline/groups.py"],
            "the group to be reported",
        )
        assert "unknown or ambiguous member combos (from pipeline.combos)" in failed[0]["error"]
        assert groups(server) == [] and MEMBER not in nodes(server)
        assert server.request("POST", "/get/combos")[0] == 404
        (project / "pipeline" / "combos.py").write_text(COMBOS)
        wait_until(lambda: watched_errors(server) == [], "the group file to load again")
        assert groups(server) == [[MEMBER]]
        assert value_of(server, "combos") == (200, 2)


DOWN = (
    "from barca import asset\n"
    "from pipeline.combos import combos\n\n"
    '@asset(inputs={"value": combos})\n'
    "def down(value): return value + 1\n"
)


@pytest.mark.parametrize("watch", [True, False])
def test_an_asset_loads_once_the_module_it_imports_an_input_from_appears(project, watch):
    """An input from a module that appears, changes and is deleted after the server started:
    each state is the one the next request sees."""
    (project / "pipeline" / "down.py").write_text(DOWN)
    changed = watched_errors if watch else errors
    with start(project, *(["--watch"] if watch else [])) as server:
        (failed,) = errors(server)
        assert failed["affected_nodes"] == ["pipeline/down.py:down"]
        assert server.request("POST", "/get/down")[0] == 404
        combos = project / "pipeline" / "combos.py"
        combos.write_text(COMBOS)
        wait_until(lambda: changed(server) == [], "the asset to load")
        assert nodes(server) == {"pipeline/base.py:base", "pipeline/down.py:down", MEMBER}
        assert value_of(server, "down") == (200, 3)
        combos.write_text(COMBOS.replace("return 2", "return 40"))
        assert value_of(server, "down") == (200, 41)
        combos.unlink()
        wait_until(lambda: changed(server), "the asset to be reported")
        assert nodes(server) == {"pipeline/base.py:base"}
        assert server.request("POST", "/get/down")[0] == 404
        combos.write_text(COMBOS)
        wait_until(lambda: changed(server) == [], "the asset to load again")
        assert value_of(server, "down") == (200, 3)


def test_only_what_a_loaded_file_names_is_read_from_a_file_added_later(project):
    """A file added after the server started is read for the nodes a loaded file names and
    what they depend on. Its other nodes need a restart, as before."""
    (project / "pipeline" / "down.py").write_text(DOWN)
    with start(project) as server:
        (project / "pipeline" / "combos.py").write_text(
            COMBOS
            + "\n@asset()\ndef seed(): return 1\n"
            + '\n@asset(inputs={"seed": seed})\ndef unrelated(seed): return seed\n'
        )
        wait_until(lambda: errors(server) == [], "the asset to load")
        assert nodes(server) == {"pipeline/base.py:base", "pipeline/down.py:down", MEMBER}
        assert server.request("POST", "/get/unrelated")[0] == 404


def test_the_schedule_takes_a_job_whose_input_s_module_appears(project):
    """With `--watch` the scheduler's job set follows: a scheduled asset that could not load
    is scheduled once the module its input comes from is there."""
    (project / "pipeline" / "down.py").write_text(
        DOWN.replace("import asset", "import asset, Schedule").replace(
            "inputs={", 'freshness=Schedule("0 0 1 1 *"), inputs={'
        )
    )
    with Serve(project, "--watch", files=(".",), env=clean_env(BARCA_POOL_SIZE="2")) as server:
        assert server.get("/schedule") == []
        (project / "pipeline" / "combos.py").write_text(COMBOS)
        wait_until(
            lambda: [job["id"] for job in server.get("/schedule")] == ["pipeline/down.py:down"],
            "the job to be scheduled",
        )


HELPER_USER = (
    "from barca import asset\n"
    "from pipeline.helper import value\n\n"
    "@asset()\n"
    "def uses(): return value()\n"
)


def test_a_helper_module_that_appears_breaks_and_changes_is_what_the_next_run_uses(project):
    """A helper is not a pipeline file: its absence is a run error, not a load error. A run
    reads it as it is when the run starts, without `--watch`."""
    (project / "pipeline" / "uses.py").write_text(HELPER_USER)
    helper = project / "pipeline" / "helper.py"

    def failure():
        code, handle = server.request("POST", "/get/uses")
        assert code == 200

        def terminal():
            run = server.get(f"/status/{handle['run_id']}")["run"]
            return run if run["status"] in {"success", "failed", "cancelled"} else None

        run = wait_until(terminal, "run completion")
        assert run["status"] == "failed", run
        return json.dumps(run["outcome"])

    with start(project) as server:
        assert errors(server) == []
        assert "No module named 'pipeline.helper'" in failure()
        helper.write_text("def value(: return 1\n")
        assert "syntax error in pipeline/helper.py" in failure()
        helper.write_text("def value(): return 1\n")
        assert value_of(server, "uses") == (200, 1)
        helper.write_text("def value(): return 2\n")
        assert value_of(server, "uses") == (200, 2)
        helper.unlink()
        assert "No module named 'pipeline.helper'" in failure()


def test_a_group_file_named_alone_brings_its_members_files_along(project):
    """One-shot: the member's file is read for the member and what it depends on, and a
    member whose module is missing stops the command with the member named as written."""
    (project / "pipeline" / "groups.py").write_text(GROUPS)
    missing = barca(project, "list", "pipeline/groups.py", "--groups", "--json", timeout=QUICK)
    assert missing.returncode == 2, missing.stderr
    assert "unknown or ambiguous member combos (from pipeline.combos)" in missing.stderr
    assert "Imported {" not in missing.stderr
    (project / "pipeline" / "combos.py").write_text(
        "from barca import asset\n\n@asset()\ndef seed(): return 1\n"
        '\n@asset(inputs={"seed": seed})\ndef combos(seed): return seed + 1\n'
        "\n@asset()\ndef unrelated(): return 3\n"
    )
    listed = barca(project, "list", "pipeline/groups.py", "--groups", "--json", timeout=QUICK)
    assert listed.returncode == 0, listed.stderr
    assert [g["members"] for g in json.loads(listed.stdout)["groups"]] == [[MEMBER]]
    flat = barca(project, "list", "pipeline/groups.py", "--json", timeout=QUICK)
    assert flat.returncode == 0, flat.stderr
    assert {n["id"] for n in json.loads(flat.stdout)["nodes"]} == {
        "pipeline/combos.py:seed",
        MEMBER,
    }


def test_a_node_reached_by_following_is_scheduled_and_its_file_s_other_nodes_are_not_loaded(
    project,
):
    """What following means: the node a served file takes as an input is a node of the
    server's graph like any other, so it is listed and its schedule runs. The other nodes of
    its file are not loaded, scheduled or not."""
    (project / "pipeline" / "down.py").write_text(DOWN)
    (project / "pipeline" / "combos.py").write_text(
        "from barca import asset, Schedule\n\n"
        '@asset(freshness=Schedule("0 0 1 1 *"))\ndef combos(): return 2\n\n'
        '@asset(freshness=Schedule("0 0 1 1 *"))\ndef sibling(): return 3\n'
    )
    env = clean_env(BARCA_POOL_SIZE="2")
    with Serve(project, files=("pipeline/down.py",), env=env) as server:
        assert errors(server) == []
        assert nodes(server) == {"pipeline/down.py:down", MEMBER}
        # The scheduler takes its jobs a moment after the server answers.
        jobs = wait_until(lambda: server.get("/schedule"), "the scheduler to take its jobs")
        assert [job["id"] for job in jobs] == [MEMBER]
        assert server.request("POST", "/get/sibling")[0] == 404


def gated(gate, file="pipeline/combos.py") -> str:
    """`pipeline/down.py` with partition keys whose evaluation, which is part of loading the
    graph, says that it started (`gate/started`), waits for `gate/go` and counts itself in
    `gate/loads`. The input's file has been read by then. The input is named with
    `asset_ref`, so the module imports, and the keys evaluate, whether that file is there or
    not."""
    return (
        "import pathlib, time\n"
        "from barca import asset, asset_ref, partitions\n\n"
        f"GATE = pathlib.Path({str(gate)!r})\n\n"
        "def keys():\n"
        "    with (GATE / 'loads').open('a') as loads:\n"
        "        loads.write('load\\n')\n"
        "    (GATE / 'started').touch()\n"
        "    deadline = time.monotonic() + 60\n"
        "    while not (GATE / 'go').exists() and time.monotonic() < deadline:\n"
        "        time.sleep(0.01)\n"
        "    return ['k']\n\n"
        "@asset(partitions={'key': partitions(keys())})\n"
        "def parts(key): return key\n\n"
        f"@asset(inputs={{'value': asset_ref('{file}:combos')}})\n"
        "def down(value): return value + 1\n"
    )


@pytest.fixture
def gate(tmp_path_factory):
    gate = tmp_path_factory.mktemp("gate")
    (gate / "go").touch()
    return gate


OTHER = "from barca import asset\n\n@asset()\ndef other(): return 2\n"
ALL = {"pipeline/down.py:down", "pipeline/down.py:parts", MEMBER}
WITHOUT = {"pipeline/down.py:parts"}


@pytest.mark.parametrize(
    "before, during, expected",
    [(COMBOS, None, WITHOUT), (COMBOS, OTHER, WITHOUT), (None, COMBOS, ALL)],
    ids=["deleted", "rewritten", "appears"],
)
def test_a_followed_file_that_changes_while_the_graph_loads_is_loaded_again(
    project, gate, before, during, expected
):
    """A file the load followed to is deleted, rewritten or created while that load is still
    running (it has read the file and is evaluating partition keys). The request that was
    loading answers with the files as they are now, as it does for a file the server was
    started with, and so does every request after it. A deleted file used to leave the graph
    that still held its nodes in force until something else changed."""
    combos = project / "pipeline" / "combos.py"
    if before is not None:
        combos.write_text(before)
    down = project / "pipeline" / "down.py"
    down.write_text(gated(gate))
    with start(project, files=("pipeline/down.py",)) as server:
        assert nodes(server) == (ALL if before is not None else WITHOUT)
        # The next request loads (a served file changed) and stops in the key evaluation.
        (gate / "go").unlink()
        (gate / "started").unlink()
        down.write_text(gated(gate) + "\n# edited\n")
        with ThreadPoolExecutor(1) as pool:
            loading = pool.submit(nodes, server)
            try:
                wait_until((gate / "started").exists, "the load to reach the keys")
                if during is None:
                    combos.unlink()
                else:
                    combos.write_text(during)
            finally:
                (gate / "go").touch()
            assert loading.result(timeout=QUICK) == expected
        assert nodes(server) == expected
        affected = [e["affected_nodes"] for e in errors(server)]
        assert affected == ([] if expected == ALL else [["pipeline/down.py:down"]])
        code = server.request("POST", "/get/down")[0]
        assert code == (200 if expected == ALL else 404)


def test_watch_reloads_for_the_files_the_graph_was_read_from_and_not_for_their_neighbours(
    project, gate
):
    """`--watch` watches the directory of each file the graph was read from, and a directory
    reports every file in it. A write to a `.py` file there that the graph does not depend on
    loads nothing; a module appearing where an input was looked for, and a later write to it,
    load the graph without a request."""
    lib = project / "lib"
    lib.mkdir()
    (lib / "scratch.py").write_text("x = 0\n")
    (project / "scratch.py").write_text("x = 0\n")
    (project / "pipeline" / "down.py").write_text(gated(gate, "lib/combos.py"))

    def loads() -> int:
        return len((gate / "loads").read_text().splitlines())

    def polled() -> int:
        server.get("/state")
        return loads()

    still = {"count": -1, "since": 0.0}

    def quiet() -> bool:
        """Polls have loaded nothing for half a second: the graph is kept (its files have
        been still for a moment), and no load that began before it was kept is still
        evaluating keys."""
        count = polled()
        if count != still["count"]:
            still.update(count=count, since=time.monotonic())
        return time.monotonic() - still["since"] > 0.5

    with start(project, "--watch", files=("pipeline/down.py",)) as server:
        assert [e["affected_nodes"] for e in errors(server)] == [["pipeline/down.py:down"]]
        wait_until(quiet, "the graph to be kept")
        count = loads()
        # Unrelated files in the two directories watched for a path that was looked for.
        deadline = time.monotonic() + 2
        i = 0
        while time.monotonic() < deadline:
            i += 1
            (lib / "scratch.py").write_text(f"x = {i}\n")
            (project / "scratch.py").write_text(f"x = {i}\n")
            assert polled() == count, "an unrelated write loaded the graph again"
            time.sleep(0.05)
        # The module that was looked for appears: `GET /health` starts no load.
        (lib / "combos.py").write_text(COMBOS)
        wait_until(lambda: watched_errors(server) == [], "the watcher to load the asset")
        assert MEMBER.replace("pipeline", "lib") in nodes(server)
        wait_until(quiet, "the graph to be kept")
        # A write to it loads again, with no request made.
        count = loads()
        (lib / "combos.py").write_text(COMBOS.replace("return 2", "return 40"))
        wait_until(lambda: loads() > count, "the watcher to load the edit")
        assert value_of(server, "down") == (200, 41)


@pytest.mark.parametrize(
    "file, reference",
    [
        ("down.py", "asset_ref('../outside/x.py:up')"),
        ("down.py", "asset_ref('{outside}/x.py:up')"),
        ("pkg/down.py", "up"),
    ],
    ids=["dotdot", "absolute", "relative-import"],
)
def test_a_server_does_not_follow_an_input_to_a_file_outside_its_project_root(
    tmp_path, file, reference
):
    """A reference that leads outside the project root is not followed by a server, which
    reports the input as not loaded and says why; nothing from outside is listed, scheduled
    or run. A one-shot command follows it, as before."""
    root, outside = tmp_path / "project", tmp_path / "outside"
    (root / "pkg").mkdir(parents=True)
    outside.mkdir()
    (root / "barca.toml").write_text("")
    (root / "pkg" / "__init__.py").write_text("")
    (outside / "x.py").write_text(
        "from barca import asset, Schedule\n\n"
        '@asset(freshness=Schedule("0 0 1 1 *"))\ndef up(): return 1\n'
    )
    relative = "from ...outside.x import up\n" if reference == "up" else ""
    (root / file).write_text(
        "from barca import asset, asset_ref\n"
        f"{relative}\n"
        f"@asset(inputs={{'value': {reference.format(outside=outside)}}})\n"
        "def down(value): return value\n"
    )
    env = clean_env(BARCA_POOL_SIZE="2")
    with Serve(root, files=(file,), env=env) as server:
        (failed,) = errors(server)
        assert failed["affected_nodes"] == [f"{file}:down"]
        assert "is outside the project root" in failed["error"], failed
        assert "x.py" in failed["error"]
        assert nodes(server) == set()
        assert server.get("/schedule") == []
        # A run request is checked against the files read as a one-shot command reads them,
        # so one that names the node is accepted. The run has no such node and runs nothing.
        code, handle = server.request("POST", "/get/up")
        if code == 200:

            def finished():
                run = server.get(f"/status/{handle['run_id']}")["run"]
                return run if run["status"] in {"success", "failed", "cancelled"} else None

            run = wait_until(finished, "run completion")
            assert run["status"] == "failed" and run["steps_executed"] == 0, run
            assert "Asset 'up' not found" in run["error"], run
        else:
            assert code == 404, handle
    listed = barca(root, "list", file, "--json", "--local", timeout=QUICK)
    assert listed.returncode == 0, listed.stderr
    ids = sorted(n["id"].rpartition(":")[2] for n in json.loads(listed.stdout)["nodes"])
    assert ids == ["down", "up"]


def test_a_server_does_not_follow_a_group_member_to_a_file_outside_its_project_root(tmp_path):
    """The same for a group's member: the group is not loaded, and its message says why."""
    root, outside = tmp_path / "project", tmp_path / "outside"
    (root / "pkg").mkdir(parents=True)
    outside.mkdir()
    (root / "barca.toml").write_text("")
    (root / "pkg" / "__init__.py").write_text("")
    (outside / "x.py").write_text("from barca import asset\n\n@asset()\ndef up(): return 1\n")
    (root / "pkg" / "groups.py").write_text(
        "from barca import asset, group\nfrom ...outside.x import up\n\n"
        "@asset()\ndef own(): return 0\n\n"
        'group("G", members=[own, up], output=own)\n'
    )
    with start(root, files=("pkg/groups.py",)) as server:
        (failed,) = errors(server)
        assert failed["file"] == "pkg/groups.py"
        assert "unknown or ambiguous member up (from ...outside.x)" in failed["error"]
        assert "'../outside/x.py' is outside the project root" in failed["error"], failed
        assert nodes(server) == {"pkg/groups.py:own"} and groups(server) == []
