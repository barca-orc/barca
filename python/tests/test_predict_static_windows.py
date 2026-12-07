"""Static planning keeps ordinal chunks and prediction materializes only a decision window."""

import shutil

import pytest

from .test_predict_windows import PIPELINE, edit, get, lose, same, write

STATIC = """

from barca import partitions

@asset(partitions={"z": partitions(["z", "a", "b", "m", "k", "p", "q"]), "left": partitions([0, 1, 2, 3])},
       inputs={"config": config})
def cell(left: str, z: str, config: dict) -> str:
    if state()["fail"] == left + ":" + z:
        raise ValueError("cell failed")
    return (left + ":" + z) * config["factor"]

@asset(partitions={"z": partitions(["z", "a", "b", "m", "k", "p", "q"]), "left": partitions([0, 1, 2, 3])},
       inputs={"value": cell})
def cell_next(left: str, z: str, value: str) -> str:
    return value * 2

@asset(partitions={"retailer": partitions(["r00", "r01", "r02", "r03", "r04", "r05", "r06"])}, batch=4)
def fixed_batch(retailer: list[str]) -> dict:
    return {key: key for key in retailer}

@asset(inputs={"values": collect(cell_next)})
def cell_total(values: list) -> int:
    return len(values)

@task(inputs={"value": cell_total})
def fixed_publish(value: int) -> int:
    return value
"""


@pytest.fixture(scope="module")
def static_recorded(tmp_path_factory):
    project = tmp_path_factory.mktemp("static-windows") / "recorded"
    project.mkdir()
    (project / "barca.toml").touch()
    (project / "pipeline.py").write_text(PIPELINE + STATIC)
    write(project)
    get(project, "pipeline.py")
    return project


@pytest.fixture
def static(static_recorded, tmp_path):
    kept = tmp_path / "kept"
    shutil.copytree(static_recorded, kept)
    yield static_recorded
    shutil.rmtree(static_recorded)
    shutil.copytree(kept, static_recorded)


@pytest.mark.parametrize("change", ["warm", "edited", "keys", "order", "failed", "missing"])
@pytest.mark.parametrize("refresh", [(), ("--refresh=cell[left=3]",), ("--refresh-all",)])
def test_static_ranges_preserve_full_prediction_reports(static, change, refresh):
    if change == "edited":
        edit(
            static,
            'return (left + ":" + z) * config["factor"]',
            'return (left + ":" + z) * config["factor"] + "!"',
        )
    elif change == "keys":
        edit(static, "partitions([0, 1, 2, 3])", "partitions([0, 1, 2, 3, 4])")
    elif change == "order":
        edit(
            static,
            'partitions(["z", "a", "b", "m", "k", "p", "q"])',
            'partitions(["q", "p", "k", "m", "b", "a", "z"])',
        )
    elif change == "failed":
        write(static, fail="0:z")
        get(static, "cell", "pipeline.py", "--refresh=cell[left=0]", "--no-cascade", ok=(1,))
    elif change == "missing":
        assert lose(static, "cell", 3) > 0
    commands = (
        ("get", "pipeline.py", "--dry-run", "--json", *refresh),
        ("run", "fixed_publish", "pipeline.py", "--dry-run", "--json", *refresh),
    )
    same(static, commands)
    if not refresh:
        same(static, (("status", "pipeline.py", "--json"),))


def test_static_ranges_and_polled_sources_share_one_prediction(static):
    from .test_dry_run_poll_sensors import files_under

    edit(static, 'return True, state()["versions"]', 'return state()["versions"]')
    edit(static, 'return True, state()["names"]', 'return state()["names"]')
    before = files_under(static / ".barca")
    same(static, (("get", "pipeline.py", "--dry-run", "--poll-sensors", "--json"),))
    assert files_under(static / ".barca") == before


@pytest.mark.parametrize("kind", ["cutoff=True", "freshness=Manual"])
def test_static_ranges_fall_back_before_evaluating_an_unsupported_plan(tmp_path, kind):
    from .helpers import barca, clean_env
    from .test_predict_windows import scrub
    import json

    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text(f"""
from barca import asset, partitions, Manual
@asset(partitions={{"x": partitions(["a", "b", "c"])}}, {kind})
def held(x: str) -> str: return x
""")
    documents = []
    for window in ("0", "1"):
        proc = barca(
            tmp_path,
            "get",
            "pipeline.py",
            "--dry-run",
            "--json",
            env=clean_env(BARCA_TEST_PREDICT_WINDOW=window),
        )
        assert proc.returncode == 0, proc.stderr
        documents.append(scrub(json.loads(proc.stdout)))
    assert documents[0] == documents[1]


def test_empty_static_declarations_preserve_the_existing_planner_semantics(tmp_path):
    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text("""
from barca import asset, partitions
@asset(partitions={"x": partitions([]), "y": partitions(["a", "b"])})
def partly_empty(x: str = "ignored", y: str = "ignored") -> str: return y
@asset(partitions={"x": partitions([])})
def empty(x: str = "ignored") -> str: return x
""")
    get(tmp_path, "pipeline.py")
    same(
        tmp_path,
        (("get", "pipeline.py", "--dry-run", "--json"), ("status", "pipeline.py", "--json")),
    )
