"""A served file is loaded again when a file its load depended on changes or appears (#1334)."""

import json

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
