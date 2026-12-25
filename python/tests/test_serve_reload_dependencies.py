"""A served file is loaded again when a file its load depended on changes or appears (#1334)."""

import json
import os
import shutil
import threading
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


def churning(gate, schedule: bool = False) -> str:
    """`pipeline/down.py` with partition keys whose evaluation, which is part of loading the
    graph, counts itself in `gate/loads` and, while `gate/churn` exists, changes the file the
    load followed to (`pipeline/combos.py`, read by then): every load is one during which a
    file it read changed, with no clock involved. `gate/churn` holds how it ends: nothing
    (it goes on), `end` (this evaluation is the last) or a number (that many evaluations; a load
    makes `EVALUATIONS` of them).
    The last one does what `gate/last` names instead of rewriting: `delete` the file, with
    more than two seconds of the load left, or write it `plain`, without its schedule."""
    combos = SCHEDULED if schedule else COMBOS
    return (
        "import pathlib, time\n"
        "from barca import asset, asset_ref, partitions\n\n"
        f"GATE = pathlib.Path({str(gate)!r})\n"
        "COMBOS = pathlib.Path(__file__).parent / 'combos.py'\n\n"
        "def keys():\n"
        "    with (GATE / 'loads').open('a') as loads:\n"
        "        loads.write('load\\n')\n"
        "    churn = GATE / 'churn'\n"
        "    if not churn.exists():\n"
        "        return ['k']\n"
        "    with (GATE / 'churned').open('a') as churned:\n"
        "        churned.write('load\\n')\n"
        "    done = len((GATE / 'churned').read_text().splitlines())\n"
        "    how = churn.read_text()\n"
        "    if how == 'end' or (how and done >= int(how)):\n"
        "        churn.unlink()\n"
        "        if (GATE / 'last').read_text() == 'delete':\n"
        "            COMBOS.unlink()\n"
        "            time.sleep(2.2)\n"
        "        else:\n"
        f"            COMBOS.write_text({COMBOS!r})\n"
        "    else:\n"
        f"        COMBOS.write_text({combos!r} + '# ' + str(done) + '\\n')\n"
        "    return ['k']\n\n"
        "@asset(partitions={'key': partitions(keys())})\n"
        "def parts(key): return key\n\n"
        "@asset(inputs={'value': asset_ref('pipeline/combos.py:combos')})\n"
        "def down(value): return value + 1\n"
    )


SCHEDULED = COMBOS.replace("import asset", "import asset, Schedule").replace(
    "@asset()", '@asset(freshness=Schedule("* * * * * *"))'
)


def load_count(gate) -> int:
    loads = gate / "loads"
    return len(loads.read_text().splitlines()) if loads.exists() else 0


# One load of the graph evaluates the keys twice.
EVALUATIONS = 2


def cost(gate, request) -> float:
    """How many times the graph was loaded for `request`, by the evaluations of the keys.
    (`GET /assets` and `GET /health` evaluate nothing else; `GET /state` does.)"""
    before = load_count(gate)
    request()
    return (load_count(gate) - before) / EVALUATIONS


def kept(server, gate) -> None:
    """Wait until a request is answered with the graph in force, without loading: its files
    have been still for a moment, and the server's own first `GET /state` computation, which
    loads once a moment after startup, is over."""
    still = {"count": -1, "since": time.monotonic()}

    def quiet() -> bool:
        free = cost(gate, lambda: server.get("/assets")) == 0
        count = load_count(gate)
        if count != still["count"]:
            still.update(count=count, since=time.monotonic())
        return free and time.monotonic() - still["since"] > 2.5

    wait_until(quiet, "the graph to be in force")


def test_files_that_keep_changing_while_the_graph_loads_cost_a_request_one_load(project, gate):
    """A load during which one of its files changed is done once more, so that the request
    answers with the files as they are. When the load before it was such a load too, the files
    are changing all the time, and the request is answered with one load, as it was before the
    server followed to those files: each request used to load three times."""
    (project / "pipeline" / "combos.py").write_text(COMBOS)
    down = project / "pipeline" / "down.py"
    down.write_text(churning(gate))
    with start(project, files=("pipeline/down.py",)) as server:
        kept(server, gate)
        down.write_text(churning(gate) + "\n# edited\n")
        assert cost(gate, lambda: server.get("/assets")) == 1, "EVALUATIONS is not what a load does"
        kept(server, gate)
        (gate / "churn").touch()
        down.write_text(churning(gate) + "\n# edited again\n")
        costs = [cost(gate, lambda: server.get("/assets")) for _ in range(4)]
        assert costs == [2, 1, 1, 1]
        assert server.get("/health")["graph_stale"] is True
        # The files stop changing: one load, which is in force once they have been still.
        (gate / "churn").unlink()
        assert cost(gate, lambda: nodes(server)) == 1
        assert nodes(server) == ALL
        kept(server, gate)
        assert server.get("/health")["graph_stale"] is False


@pytest.mark.parametrize("dated, each", [("combos.py", 0), ("helper.py", 0), ("down.py", 1)])
def test_a_file_dated_ahead_of_the_clock_did_not_change_while_the_graph_loaded(
    project, gate, dated, each
):
    """Whether a file changed during a load was read off the clock: a file whose modification
    time is ahead of it had changed during every load, so every request loaded three times.
    A followed file or a helper module dated ahead now costs nothing. A file the server was
    started with costs one load a request, as it did before: its state is not trusted while
    its time is not in the past."""
    package = project / "pipeline"
    (package / "combos.py").write_text(COMBOS)
    (package / "helper.py").write_text("X = 1\n")
    (package / "down.py").write_text("from pipeline import helper\n" + churning(gate))
    ahead = time.time() + 3600
    os.utime(package / dated, (ahead, ahead))
    with start(project, files=("pipeline/down.py",)) as server:
        assert nodes(server) == ALL
        wait_until(
            lambda: cost(gate, lambda: server.get("/assets")) == each,
            f"a request to cost {each} load(s)",
            timeout=QUICK,
            interval=0.5,
        )
        assert [cost(gate, lambda: server.get("/assets")) for _ in range(3)] == [each] * 3
        assert nodes(server) == ALL


def test_the_load_a_server_starts_after_an_edit_is_the_one_the_next_request_uses(project, gate):
    """`--watch` loads the graph a moment after a served file is written. That graph was not
    in force afterwards, because its file had been written less than two seconds before the
    load began, so the first request after every edit loaded once more."""
    (project / "pipeline" / "combos.py").write_text(COMBOS)
    down = project / "pipeline" / "down.py"
    down.write_text(churning(gate))
    with start(project, "--watch", files=("pipeline/down.py",)) as server:
        kept(server, gate)
        count = load_count(gate)
        edited = time.monotonic()
        down.write_text(churning(gate) + "\n# edited\n")
        wait_until(lambda: load_count(gate) > count, "the watcher to load the edit")
        assert time.monotonic() - edited < 2, "the load began after the file had settled"
        # A request need not load once the edit is two seconds old (`barca docs discovery`).
        time.sleep(max(0.0, edited + 2.5 - time.monotonic()))
        count = load_count(gate)
        assert cost(gate, lambda: nodes(server)) == 0
        assert load_count(gate) == count
        assert server.get("/health")["graph_stale"] is False


def state_ids(server) -> set[str]:
    return {row["id"] for row in server.get("/state")}


def test_a_graph_whose_files_changed_in_every_load_is_not_kept_by_the_read_routes(project, gate):
    """While `GET /state` is polled the server computes it again by itself after a change. The
    followed file changes in each of the three loads that computation made, the last change a
    deletion with more than two seconds of the load left. The read routes kept the graph they
    were given, because its files had been still for two seconds when the load ended, and
    `GET /state` listed the deleted file's node from then on while `GET /assets` did not."""
    combos = project / "pipeline" / "combos.py"
    combos.write_text(COMBOS)
    down = project / "pipeline" / "down.py"
    down.write_text(churning(gate))
    with start(project, files=("pipeline/down.py",)) as server:
        assert state_ids(server) == ALL
        kept(server, gate)
        (gate / "last").write_text("delete")
        # The third load is the one during which the file is deleted.
        (gate / "churn").write_text(str(2 * EVALUATIONS + 1))
        down.write_text(churning(gate) + "\n# edited\n")
        # No request: the server loads, and goes on until a load is one to keep.
        wait_until(lambda: not (gate / "churn").exists(), "the server to load the edit")
        still = {"count": -1, "since": time.monotonic()}

        def quiet() -> bool:
            count = load_count(gate)
            if count != still["count"]:
                still.update(count=count, since=time.monotonic())
            return time.monotonic() - still["since"] > 2.5

        wait_until(quiet, "the server to stop loading")
        assert not combos.exists()
        assert cost(gate, lambda: state_ids(server)) == 0, "the graph was kept"
        assert state_ids(server) == nodes(server) == WITHOUT
        assert server.get("/health")["graph_stale"] is False


def test_the_scheduler_reads_its_jobs_again_after_a_graph_whose_files_changed_as_it_loaded(
    project, gate
):
    """Without `--watch` the scheduler reads its jobs once, at startup. When the files changed
    during every load of that graph, the jobs were of a graph that nothing kept and that the
    files may never have given, and they stayed until a restart. The scheduler now reads
    them again every five seconds until a load is one whose files stayed as they were."""
    (project / "pipeline" / "combos.py").write_text(SCHEDULED)
    (project / "pipeline" / "down.py").write_text(churning(gate, schedule=True))
    (gate / "last").write_text("plain")
    (gate / "churn").touch()
    env = clean_env(BARCA_POOL_SIZE="2")
    with Serve(project, files=("pipeline/down.py",), env=env) as server:
        jobs = wait_until(lambda: server.get("/schedule"), "the scheduler to take its jobs")
        assert [job["id"] for job in jobs] == [MEMBER]
        # Reading the jobs again does not keep their ticks from running.
        wait_until(lambda: server.get("/runs?limit=5")["runs"], "a tick to start a run")
        # The next load is the last during which the file changes: it loses its schedule.
        (gate / "churn").write_text("end")
        wait_until(lambda: server.get("/schedule") == [], "the scheduler to read its jobs again")
        assert "Schedule" not in (project / "pipeline" / "combos.py").read_text()


def test_watch_follows_the_files_of_a_graph_a_request_loaded(project, gate):
    """A directory that is not there cannot be watched, so a module appearing in a new one is
    seen by the next request (`barca docs discovery`). From that request's load on the file is
    one the graph was read from: `--watch` loads its next edit with no request. It used to
    watch it only after some other watched file had changed."""
    (project / "pipeline" / "down.py").write_text(gated(gate, "later/combos.py"))
    later = project / "later"
    with start(project, "--watch", files=("pipeline/down.py",)) as server:
        assert [e["affected_nodes"] for e in errors(server)] == [["pipeline/down.py:down"]]
        later.mkdir()
        (later / "combos.py").write_text(COMBOS)
        wait_until(lambda: errors(server) == [], "a request to load the new file")
        assert "later/combos.py:combos" in nodes(server)
        # `GET /health` starts no load: only the watcher can have noticed.
        (later / "combos.py").write_text(OTHER)
        wait_until(
            lambda: [e["affected_nodes"] for e in watched_errors(server)]
            == [["pipeline/down.py:down"]],
            "the watcher to load the edit",
            timeout=QUICK,
        )
        (later / "combos.py").write_text(COMBOS)
        wait_until(
            lambda: watched_errors(server) == [], "the watcher to load it again", timeout=QUICK
        )


def test_watch_follows_a_directory_that_was_deleted_and_made_again(project, gate):
    """A directory the graph was read from is deleted and made again under the same name. On
    Linux the watch was of the directory that was deleted, so nothing in the new one was
    reported and `--watch` loaded no later edit there until a restart. Each load now asks for
    its directories again: the next request loads the file that is back, and from that load on
    `--watch` loads its edits with no request, as for a directory that was not there before."""
    (project / "pipeline" / "down.py").write_text(gated(gate, "later/combos.py"))
    later = project / "later"
    later.mkdir()
    (later / "combos.py").write_text(COMBOS)

    def loads() -> int:
        return len((gate / "loads").read_text().splitlines())

    still = {"count": -1, "since": 0.0}

    def quiet() -> bool:
        """Requests have loaded nothing for half a second: the graph is kept. Not `GET /state`:
        a server that is polled for it loads by itself for a while, watcher or not."""
        server.get("/assets")
        count = loads()
        if count != still["count"]:
            still.update(count=count, since=time.monotonic())
        return time.monotonic() - still["since"] > 0.5

    down = [["pipeline/down.py:down"]]

    def watched() -> list[list[str]]:
        return [e["affected_nodes"] for e in watched_errors(server)]

    with start(project, "--watch", files=("pipeline/down.py",)) as server:
        assert errors(server) == []
        shutil.rmtree(later)
        wait_until(lambda: watched() == down, "the watcher to load the deletion", timeout=QUICK)
        later.mkdir()
        (later / "combos.py").write_text(COMBOS)
        wait_until(lambda: errors(server) == [], "a request to load the file that is back")
        wait_until(quiet, "the graph to be kept")
        # `GET /health` starts no load: only the watcher can have noticed.
        (later / "combos.py").write_text(OTHER)
        wait_until(lambda: watched() == down, "the watcher to load the edit", timeout=QUICK)
        (later / "combos.py").write_text(COMBOS.replace("return 2", "return 40"))
        wait_until(lambda: watched() == [], "the watcher to load it again", timeout=QUICK)
        assert value_of(server, "down") == (200, 41)


def test_watch_loads_a_followed_directory_that_is_deleted_and_the_one_made_again(project, gate):
    """A directory the graph was read from is deleted some seconds after it was read, and
    made again, with only `GET /health` asked, which starts no load. On macOS the deletion
    was often reported as the removal of the directory alone, and the watcher, which looked
    at `.py` paths only, loaded nothing (missed in 10 of 14 runs, #1362). And a directory
    that was not there at the last load was not watched for on any platform: the file that
    came back in it was loaded by the next request, not by the watcher."""
    (project / "pipeline" / "down.py").write_text(gated(gate, "later/combos.py"))
    later = project / "later"
    later.mkdir()
    (later / "combos.py").write_text(COMBOS)
    down = [["pipeline/down.py:down"]]

    def watched() -> list[list[str]]:
        return [e["affected_nodes"] for e in watched_errors(server)]

    with start(project, "--watch", files=("pipeline/down.py",)) as server:
        assert errors(server) == []
        # Right after a load the deletion was always seen.
        time.sleep(3)
        shutil.rmtree(later)
        wait_until(lambda: watched() == down, "the watcher to load the deletion", timeout=QUICK)
        time.sleep(1)
        later.mkdir()
        (later / "combos.py").write_text(COMBOS)
        wait_until(lambda: watched() == [], "the watcher to load the file that is back")
        (later / "combos.py").write_text(OTHER)
        wait_until(lambda: watched() == down, "the watcher to load an edit in the new directory")
        # Two directories down from one that is there.
        (project / "pipeline" / "down.py").write_text(gated(gate, "pkg/sub/combos.py"))
        time.sleep(1)
        (project / "pkg" / "sub").mkdir(parents=True)
        time.sleep(1)
        (project / "pkg" / "sub" / "combos.py").write_text(COMBOS)
        wait_until(lambda: watched() == [], "the watcher to load the file two directories down")


def test_watch_loads_a_change_no_file_event_reports(project, gate):
    """The watcher loaded for the file events it was given and for nothing else. macOS drops
    events while the machine is busy, a directory over the limit on watches has none, and
    some changes have no event the watcher takes for one: here a followed directory is a
    symlink that is pointed at another directory, which was "noticed by the next request
    only". With only `GET /health` asked the old graph stayed for as long as no request came
    (#1362). The watcher now looks at the graph's files every few seconds, and `GET /health`
    says how many directories it needs to watch and how many of them it does not."""
    (project / "pipeline" / "down.py").write_text(gated(gate, "later/combos.py"))
    for name, source in (("v1", COMBOS), ("v2", OTHER)):
        (project / name).mkdir()
        (project / name / "combos.py").write_text(source)
    later = project / "later"
    later.symlink_to("v1")
    down = [["pipeline/down.py:down"]]

    def watched() -> list[list[str]]:
        return [e["affected_nodes"] for e in watched_errors(server)]

    with start(project, "--watch", files=("pipeline/down.py",)) as server:
        assert errors(server) == []
        # The watcher follows a request's load a moment after it: the served file's
        # directory, then the followed one too.
        wait_until(
            lambda: server.get("/health")["watch"]["directories"] >= 2,
            "the watcher to follow the load",
            timeout=QUICK,
        )
        assert server.get("/health")["watch"]["unwatched"] == 0
        time.sleep(3)
        later.unlink()
        later.symlink_to("v2")
        assert server.get("/health")["graph_stale"] is True
        wait_until(lambda: watched() == down, "the watcher to look at the files", timeout=QUICK)
        later.unlink()
        later.symlink_to("v1")
        wait_until(lambda: watched() == [], "the watcher to look at them again", timeout=QUICK)
    with start(project, files=("pipeline/down.py",)) as server:
        assert "watch" not in server.get("/health"), "no watcher without --watch"


def test_watch_loads_a_served_file_outside_the_root_whose_directory_is_made_again(tmp_path):
    """The served file is outside the project root (`barca serve ../ext/base.py --watch`) and
    only `GET /health` is asked. Its directory is deleted, made again, and the file edited.
    A missing directory was watched for inside the project root only, the served file's own
    included, so once the directory was gone the watcher stopped watching for it: it loaded
    neither the file that came back nor an edit to it afterwards (#1362, review; before that
    change macOS missed the deletion and Linux the directory made again)."""
    root, ext = tmp_path / "project", tmp_path / "ext"
    root.mkdir()
    (root / "barca.toml").write_text("")
    ext.mkdir()
    (ext / "base.py").write_text(BASE)
    edited = (
        "from barca import asset, asset_ref\n\n"
        "@asset(inputs={'value': asset_ref('nowhere/x.py:x')})\n"
        "def edited(value): return value\n"
    )

    def watched() -> str:
        return json.dumps(watched_errors(server))

    with start(root, "--watch", files=("../ext/base.py",)) as server:
        assert errors(server) == []
        time.sleep(3)
        shutil.rmtree(ext)
        wait_until(lambda: "base.py" in watched(), "the watcher to load the deletion")
        time.sleep(1)
        ext.mkdir()
        (ext / "base.py").write_text(BASE)
        wait_until(lambda: watched() == "[]", "the watcher to load the file that is back")
        time.sleep(1)
        (ext / "base.py").write_text(edited)
        wait_until(lambda: "edited" in watched(), "the watcher to load an edit to the file")


def test_watch_loads_while_a_file_the_graph_was_read_from_keeps_changing(project):
    """A helper module is rewritten ten times a second and a load takes half a second, so
    every load sees a file change under it. The watcher waited for the files to be still
    before it loaded, which they never were: with only `GET /health` asked, a node deleted
    from another file was not reported for as long as the rewriting went on (40 s and
    counting, #1362). The wait has a limit now."""
    package = project / "pipeline"
    (package / "helper.py").write_text("X = 0\n")
    (package / "combos.py").write_text(COMBOS)
    (package / "down.py").write_text(
        "import time\n"
        "from barca import asset, asset_ref, partitions\n"
        "from pipeline.helper import X\n\n"
        "def keys():\n"
        "    time.sleep(0.5)\n"
        "    return ['k']\n\n"
        "@asset(partitions={'key': partitions(keys())})\n"
        "def parts(key): return key\n\n"
        "@asset(inputs={'value': asset_ref('pipeline/combos.py:combos')})\n"
        "def down(value): return value + X\n"
    )
    stop = threading.Event()

    def rewrite():
        i = 0
        while not stop.is_set():
            i += 1
            (package / "helper.py").write_text(f"X = {i}\n")
            time.sleep(0.1)

    with start(project, "--watch", files=("pipeline/down.py",)) as server:
        assert errors(server) == []
        writer = threading.Thread(target=rewrite)
        writer.start()
        try:
            # The load the first rewrite starts has ended: the watcher is waiting.
            time.sleep(5)
            (package / "combos.py").write_text(OTHER)
            wait_until(
                lambda: [e["affected_nodes"] for e in watched_errors(server)]
                == [["pipeline/down.py:down"]],
                "the watcher to load while the helper keeps changing",
                timeout=20,
            )
            # Not in force: its files changed while it loaded, and a request loads again.
            assert server.get("/health")["graph_stale"] is True
        finally:
            stop.set()
            writer.join()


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
