"""Compound source domains keep ordinal order and hashes without expanding their product."""

import shutil

import pytest

from .test_predict_windows import PIPELINE, STATE, edit, get, lose, same, write

COMPOUND = """

@sensor()
def other_versions() -> dict:
    return {name: len(name) for name in state()["names"]}


@asset(partitions={"right": partitions_from(other_versions), "left": partitions_from(versions)},
       inputs={"left_value": versions, "right_value": other_versions})
def joint(left: str, right: str, left_value: int, right_value: int) -> int:
    if state()["fail"] == left + ":" + right:
        raise ValueError("joint failed")
    return left_value + right_value


@asset(partitions={"right": partitions_from(other_versions), "left": partitions_from(versions)},
       inputs={"previous": joint})
def joint_next(left: str, right: str, previous: int, versions: int, other_versions: int) -> int:
    return previous * 2


@asset(inputs={"values": collect(joint_next)})
def joint_total(values: list) -> int:
    return sum(values)


@task(inputs={"value": joint_total})
def joint_publish(value: int) -> int:
    return value
"""


@pytest.fixture(scope="module")
def compound_recorded(tmp_path_factory):
    project = tmp_path_factory.mktemp("compound-windows") / "recorded"
    project.mkdir()
    (project / "barca.toml").touch()
    (project / "pipeline.py").write_text(PIPELINE + COMPOUND)
    write(project)
    get(project, "pipeline.py")
    return project


@pytest.fixture
def compound(compound_recorded, tmp_path):
    kept = tmp_path / "kept"
    shutil.copytree(compound_recorded, kept)
    yield compound_recorded
    shutil.rmtree(compound_recorded)
    shutil.copytree(kept, compound_recorded)


@pytest.mark.parametrize(
    "change", ["warm", "edited", "values", "keys", "order", "failed", "missing", "empty"]
)
@pytest.mark.parametrize(
    "refresh",
    [
        (),
        ("--refresh=joint[left=r22]",),
        ("--refresh=joint[left=r22],joint[right=n8]", "--no-cascade"),
    ],
)
def test_compound_predictions_match_the_full_domain_in_bounded_windows(compound, change, refresh):
    if change == "edited":
        edit(compound, "return left_value + right_value", "return left_value + right_value + 1")
    elif change == "values":
        write(compound, versions={**STATE["versions"], "r00": 2})
    elif change == "keys":
        write(compound, names=[name for name in STATE["names"] if name != "n2"] + ["new"])
    elif change == "order":
        write(
            compound,
            versions=dict(reversed(list(STATE["versions"].items()))),
            names=list(reversed(STATE["names"])),
        )
    elif change == "failed":
        write(compound, fail="r00:n0")
        get(compound, "joint", "pipeline.py", "--refresh=joint[left=r00]", "--no-cascade", ok=(1,))
    elif change == "missing":
        assert lose(compound, "joint", 3) > 0
    elif change == "empty":
        write(compound, versions={})
    if change in {"values", "keys", "order", "empty"}:
        get(compound, "versions", "names", "other_versions", "pipeline.py")
    commands = (
        ("get", "pipeline.py", "--dry-run", "--json", *refresh),
        ("run", "joint_publish", "pipeline.py", "--dry-run", "--json", *refresh),
    )
    same(compound, commands)
    if not refresh:
        same(compound, (("status", "pipeline.py", "--json"),))


def test_polled_compound_sources_use_the_current_product_without_recording_it(compound):
    from .test_dry_run_poll_sensors import files_under

    edit(compound, 'return True, state()["versions"]', 'return state()["versions"]')
    edit(compound, 'return True, state()["names"]', 'return state()["names"]')
    write(compound, versions={**STATE["versions"], "new": 4})
    before = files_under(compound / ".barca")
    same(compound, (("get", "pipeline.py", "--dry-run", "--poll-sensors", "--json"),))
    assert files_under(compound / ".barca") == before


def test_shared_source_axes_and_batched_readers_preserve_the_product(tmp_path):
    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text("""
from barca import asset, partitions_from, collect

@asset
def keys() -> list[str]:
    return [f"k{i}" for i in range(65)]

@asset(partitions={"z": partitions_from(keys), "a": partitions_from(keys)})
def product(a: str, z: str) -> str:
    return a + z

@asset(partitions={"z": partitions_from(keys), "a": partitions_from(keys)}, batch=4,
       inputs={"value": product})
def batched(a: list[str], z: list[str], value: dict[str, str]) -> list[str]:
    return [value[f"a={left},z={right}"] for left, right in zip(a, z)]

@asset(inputs={"values": collect(batched)})
def total(values: list[str]) -> int:
    return len(values)
""")
    get(tmp_path, "keys", "pipeline.py")
    same(
        tmp_path,
        (("get", "pipeline.py", "--dry-run", "--json"), ("status", "pipeline.py", "--json")),
    )
