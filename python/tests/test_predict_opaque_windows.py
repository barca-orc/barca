"""Display-id parsing quirks preserve full-domain change explanations in windows."""

import pytest

from .test_predict_windows import edit, get, lose, same

KEYS = ["x]", "x", "a,b=2", "a", "plain", "p=q", "a[b", "nul\0tail"]


@pytest.mark.parametrize("kind", ["list", "dict", "literal"])
@pytest.mark.parametrize(
    "change",
    ["cold", "warm", "upstream", "downstream", "missing", "refresh", "no_cascade", "refresh_all"],
)
def test_opaque_keys_preserve_the_complete_prediction(tmp_path, kind, change):
    (tmp_path / "barca.toml").touch()
    values = {key: at + 1 for at, key in enumerate(KEYS)} if kind == "dict" else KEYS
    declaration = f"partitions({KEYS!r})" if kind == "literal" else "partitions_from(source)"
    downstream = declaration if kind == "literal" else "partitions_from(first)"
    parameter = ", source: int" if kind == "dict" else ""
    value = "source" if kind == "dict" else "2"
    pipeline = f"""
from barca import asset, collect, partitions, partitions_from, task
@asset
def source():
    return {values!r}
@asset(partitions={{"k": {declaration}}})
def first(k: str{parameter}) -> str:
    return k * {value}
@asset(partitions={{"k": {downstream}}}, inputs={{"first": first}})
def second(k: str, first: str) -> str:
    return first + "!"
@asset(inputs={{"values": collect(second)}})
def total(values: list) -> int:
    return len(values)
@task(inputs={{"value": total}})
def publish(value: int) -> int:
    return value
"""
    (tmp_path / "pipeline.py").write_text(pipeline)
    get(tmp_path, "source" if change == "cold" else "total", "pipeline.py")
    if change == "upstream":
        edit(tmp_path, f"return k * {value}", f'return k * {value} + "?"')
    elif change == "downstream":
        edit(tmp_path, 'return first + "!"', 'return first + "?"')
    elif change == "missing":
        assert lose(tmp_path, "first", 2)
    options = {
        "refresh": ("--refresh=first[k=x]",),
        "no_cascade": ("--refresh=first[k=x]", "--no-cascade"),
        "refresh_all": ("--refresh-all",),
    }.get(change, ())
    same(
        tmp_path,
        (
            ("get", "pipeline.py", "--dry-run", "--json", *options),
            ("run", "publish", "pipeline.py", "--dry-run", "--json", *options),
        ),
        windowed=change != "refresh_all" or kind == "literal",
    )


@pytest.mark.parametrize(
    "options", [(), ("--refresh=first[b=x]",), ("--refresh=first[b=x]", "--no-cascade")]
)
def test_opaque_compound_dictionary_keys_preserve_components_and_refresh_roots(tmp_path, options):
    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text("""
from barca import asset, partitions_from
@asset
def source() -> dict:
    return {"x]": 1, "x": 2, "a,b=2": 3, "a": 4}
@asset(partitions={"a": partitions_from(source), "b": partitions_from(source)})
def first(a: str, b: str, source: int) -> str:
    return a + b + str(source)
@asset(partitions={"a": partitions_from(source), "b": partitions_from(source)}, inputs={"value": first})
def second(a: str, b: str, value: str) -> str:
    return value + "!"
""")
    get(tmp_path, "pipeline.py")
    edit(tmp_path, 'return value + "!"', 'return value + "?"')
    same(tmp_path, (("get", "pipeline.py", "--dry-run", "--json", *options),))
