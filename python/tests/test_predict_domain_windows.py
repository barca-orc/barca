"""Unaligned inputs preserve exact-id precedence, whole-input hashes and recovery."""

import pytest

from .test_predict_windows import edit, get, lose, same


@pytest.mark.parametrize("kind", ["source", "dict", "literal", "mixed"])
@pytest.mark.parametrize("shape", ["reordered", "partial", "disjoint", "dimensions", "duplicates"])
@pytest.mark.parametrize("change", ["cold", "warm", "edited", "missing", "refresh", "no_cascade"])
def test_different_domains_preserve_full_prediction(tmp_path, kind, shape, change):
    (tmp_path / "barca.toml").touch()
    left = ["z", "a", "m", "b", "x]", "x"]
    if shape == "duplicates":
        left += ["z", "a"]
    right = {
        "reordered": list(reversed(left)),
        "partial": ["q", "a", "x", "z", "y"],
        "disjoint": ["q", "r", "s"],
        "dimensions": ["z", "a", "q"],
        "duplicates": ["a", "z", "y", "a"],
    }[shape]
    dim = "j" if shape == "dimensions" else "k"
    a = f"partitions({left!r})" if kind in ("literal", "mixed") else "partitions_from(left)"
    b = f"partitions({right!r})" if kind == "literal" else "partitions_from(right)"
    left_values = {key: at for at, key in enumerate(left)} if kind == "dict" else left
    right_values = {key: at for at, key in enumerate(right)} if kind == "dict" else right
    source_type = "dict" if kind == "dict" else "list"
    pipeline = f'''
from barca import asset, collect, partitions, partitions_from, task
@asset
def left() -> {source_type}:
    return {left_values!r}
@asset
def right() -> {source_type}:
    return {right_values!r}
@asset(partitions={{"k": {a}}})
def first(k: str) -> str:
    return k + "!"
@asset(partitions={{"{dim}": {b}}}, inputs={{"value": first}})
def second({dim}: str, value) -> int:
    return len(value)
@asset(inputs={{"values": collect(second)}})
def total(values: list) -> int:
    return sum(values)
@task(inputs={{"value": total}})
def publish(value: int) -> int:
    return value
'''
    (tmp_path / "pipeline.py").write_text(pipeline)
    if change == "cold":
        get(tmp_path, "left", "right", "pipeline.py")
    else:
        get(tmp_path, "total", "pipeline.py")
    if change == "edited":
        edit(tmp_path, "return len(value)", "return len(value) + 1")
    elif change == "missing":
        assert lose(tmp_path, "first", 2)
        edit(tmp_path, "return len(value)", "return len(value) + 1")
    options = ("--refresh=first[k=a]",) if change in ("refresh", "no_cascade") else ()
    if change == "no_cascade":
        options += ("--no-cascade",)
    same(
        tmp_path,
        (
            ("get", "pipeline.py", "--dry-run", "--json", *options),
            ("run", "publish", "pipeline.py", "--dry-run", "--json", *options),
        ),
    )
    if not options:
        same(tmp_path, (("status", "pipeline.py", "--json"),), windowed=False)


@pytest.mark.parametrize("pool", ["1", "3"])
def test_recovery_maps_positions_through_multiple_different_domains(tmp_path, pool):
    from .test_predict_windows import read

    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text("""
from barca import asset, collect, partitions
@asset(partitions={"k": partitions(["a", "b", "c"])})
def first(k: str) -> str:
    return k
@asset(partitions={"k": partitions(["b", "x"])}, inputs={"value": first})
def second(k: str, value) -> int:
    return len(value)
@asset(partitions={"k": partitions(["c", "x", "b"])}, inputs={"value": second})
def third(k: str, value) -> int:
    return value if isinstance(value, int) else sum(value)
@asset(inputs={"values": collect(third)})
def total(values: list) -> int:
    return sum(values)
""")
    get(tmp_path, "total", "pipeline.py")
    assert lose(tmp_path, "first", 1)
    assert lose(tmp_path, "second", 1)
    edit(tmp_path, "return value if", "return 1 + value if")
    args = ("get", "pipeline.py", "--dry-run", "--json")
    held, _ = read(tmp_path, args, pool, "0")
    for size in ("1", "2", "4096"):
        found, windows = read(tmp_path, args, pool, size)
        assert windows > 0
        assert found == held
