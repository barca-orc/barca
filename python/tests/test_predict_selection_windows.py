"""Partition selection preserves exact counts, chunks, fan-in skips and cache hashes."""

import json

import pytest

from .helpers import barca, clean_env
from .test_predict_windows import edit, get, lose, same, scrub


def write_pipeline(root, kind):
    left = ["z", "a", "m"]
    right = ["1", "2"]
    values = (
        ({key: i for i, key in enumerate(left)}, {str(key): i for i, key in enumerate(right)})
        if kind == "dict"
        else (left, right)
    )
    a = f"partitions({left!r})" if kind == "literal" else "partitions_from(left)"
    b = f"partitions({right!r})" if kind == "literal" else "partitions_from(right)"
    parameters = ", left: int, right: int" if kind == "dict" else ""
    extra = " + str(left) + str(right)" if kind == "dict" else ""
    axes = f'{{"a": {a}, "b": {b}}}'
    (root / "barca.toml").touch()
    (root / "pipeline.py").write_text(f"""
from barca import asset, collect, partitions, partitions_from, task
@asset
def left(): return {values[0]!r}
@asset
def right(): return {values[1]!r}
@asset(partitions={axes})
def first(a: str, b: str{parameters}) -> str:
    return a + b{extra}
@asset(partitions={axes}, inputs={{"value": first}})
def second(a: str, b: str, value: str) -> str:
    return value + "!"
@asset(inputs={{"values": collect(second)}})
def total(values: list) -> int:
    return len(values)
@task(partitions={axes}, inputs={{"value": second}})
def publish(a: str, b: str, value: str) -> str:
    return value
""")


@pytest.mark.parametrize("kind", ["literal", "list", "dict"])
@pytest.mark.parametrize(
    "selected", ["a=a", '{"a":["a","z"],"b":"1"}', '[{"a":"a","b":"1"},{"a":"z","b":"2"}]']
)
@pytest.mark.parametrize("change", ["warm", "edited", "missing", "refresh", "no_cascade"])
def test_partition_selection_preserves_full_prediction_reports(tmp_path, kind, selected, change):
    write_pipeline(tmp_path, kind)
    get(tmp_path, "pipeline.py")
    if change in ("edited", "missing"):
        edit(tmp_path, 'return value + "!"', 'return value + "?"')
    if change == "missing":
        assert lose(tmp_path, "first", 2)
    options = ("--refresh=first[a=a]",) if change in ("refresh", "no_cascade") else ()
    if change == "no_cascade":
        options += ("--no-cascade",)
    same(
        tmp_path,
        (
            ("get", "pipeline.py", "--dry-run", "--json", "--partition", selected, *options),
            (
                "run",
                "publish",
                "pipeline.py",
                "--dry-run",
                "--json",
                "--partition",
                selected,
                *options,
            ),
        ),
    )


@pytest.mark.parametrize("kind", ["literal", "list", "dict"])
@pytest.mark.parametrize(
    ("target", "selected"), [("first", "missing=x"), ("total", "a=a"), ("first", "a=absent")]
)
def test_selection_usage_errors_and_empty_domains_match(tmp_path, kind, target, selected):
    write_pipeline(tmp_path, kind)
    get(tmp_path, "pipeline.py")
    documents = []
    for window in ("0", "1"):
        proc = barca(
            tmp_path,
            "get",
            target,
            "pipeline.py",
            "--dry-run",
            "--json",
            "--partition",
            selected,
            env=clean_env(BARCA_TEST_PREDICT_WINDOW=window),
        )
        assert proc.returncode in (0, 2), proc.stderr
        envelope = (
            json.loads(proc.stdout)
            if proc.returncode == 0
            else json.loads(proc.stderr.splitlines()[-1])
        )
        documents.append((proc.returncode, scrub(envelope)))
    assert documents[0] == documents[1]


@pytest.mark.parametrize("kind", ["literal", "list", "dict"])
@pytest.mark.parametrize("selected", ["k=a", "k=z", "k=q", '[{"k":"a"},{"k":"q"}]'])
def test_selection_across_different_domains_and_empty_nodes(tmp_path, kind, selected):
    left = ["z", "a", "b"]
    right = ["q", "a", "m"]
    a = f"partitions({left!r})" if kind == "literal" else "partitions_from(left)"
    b = f"partitions({right!r})" if kind == "literal" else "partitions_from(right)"
    if kind == "dict":
        left, right = ({key: i for i, key in enumerate(keys)} for keys in (left, right))
    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text(f"""
from barca import asset, partitions, partitions_from
@asset
def left(): return {left!r}
@asset
def right(): return {right!r}
@asset(partitions={{"k": {a}}})
def first(k: str) -> str: return k
@asset(partitions={{"k": {b}}}, inputs={{"value": first}})
def second(k: str, value) -> int: return len(value)
""")
    get(tmp_path, "pipeline.py")
    edit(tmp_path, "return len(value)", "return len(value) + 1")
    assert lose(tmp_path, "first", 1)
    args = ("get", "pipeline.py", "--dry-run", "--json", "--partition", selected)
    held = barca(tmp_path, *args, env=clean_env(BARCA_TEST_PREDICT_WINDOW="0"))
    if held.returncode == 0:
        # `second` with a selected key `first` lacks is skipped (#1403); when `first` has
        # none of the selected keys either, no key is left to decide by window.
        nodes = json.loads(held.stdout)["partition_selection"]["nodes"]
        same(tmp_path, (args,), windowed=any(node["selected"] != 0 for node in nodes))
    else:
        # The ordinary predictor refuses an input whose static domain was removed entirely.
        assert held.returncode == 3, held.stderr
        expected = next(
            json.loads(line) for line in held.stderr.splitlines() if line.startswith("{")
        )
        for window in ("1", "7", "4096"):
            result = barca(
                tmp_path,
                *args,
                env=clean_env(BARCA_TEST_PREDICT_WINDOW=window, BARCA_TRACE_TIMING="1"),
            )
            assert result.returncode == 3, result.stderr
            assert "windows stopped" not in result.stderr
            assert (
                next(
                    json.loads(line) for line in result.stderr.splitlines() if line.startswith("{")
                )
                == expected
            )


@pytest.mark.parametrize("kind", ["literal", "list"])
def test_cold_duplicate_coordinates_keep_selection_multiplicity(tmp_path, kind):
    write_pipeline(tmp_path, kind)
    source = (
        (tmp_path / "pipeline.py")
        .read_text()
        .replace("['z', 'a', 'm']", "['z', 'a', 'm', 'a']")
        .replace("['1', '2']", "[1, '1', 2]")
    )
    (tmp_path / "pipeline.py").write_text(source)
    get(tmp_path, "left", "right", "pipeline.py")
    for selected in ("a=a", '[{"a":"a","b":"1"},{"a":"z","b":"2"}]'):
        same(tmp_path, (("get", "pipeline.py", "--dry-run", "--json", "--partition", selected),))


def test_selected_repeated_object_members_keep_the_ordinary_projection_semantics(tmp_path):
    write_pipeline(tmp_path, "dict")
    get(tmp_path, "pipeline.py")
    artifacts = [
        path
        for path in (tmp_path / ".barca" / "artifacts").rglob("*.json")
        if any(part.endswith("--left") for part in path.parts)
    ]
    assert len(artifacts) == 1
    artifacts[0].write_text('{"z":0,"a":0,"m":2,"a":1}')
    same(tmp_path, (("get", "pipeline.py", "--dry-run", "--json", "--partition", "a=a"),))


@pytest.mark.parametrize("kind", ["literal", "list", "dict"])
def test_refresh_outside_the_selected_domain_keeps_the_same_usage_error(tmp_path, kind):
    write_pipeline(tmp_path, kind)
    get(tmp_path, "pipeline.py")
    errors = []
    for window in ("0", "1", "7"):
        result = barca(
            tmp_path,
            "get",
            "first",
            "pipeline.py",
            "--dry-run",
            "--json",
            "--partition",
            "a=a",
            "--refresh=first[a=z]",
            env=clean_env(BARCA_TEST_PREDICT_WINDOW=window, BARCA_TRACE_TIMING="1"),
        )
        assert result.returncode == 2, result.stderr
        assert "windows stopped" not in result.stderr
        errors.append(
            next(json.loads(line) for line in result.stderr.splitlines() if line.startswith("{"))
        )
    assert all(error == errors[0] for error in errors)


def test_late_source_key_selection_and_unchanged_metadata(tmp_path):
    from .test_dry_run_poll_sensors import files_under

    (tmp_path / "barca.toml").touch()
    (tmp_path / "pipeline.py").write_text("""
from barca import asset, partitions_from
@asset
def source() -> list: return [str(i) for i in range(5003)]
@asset(partitions={"k": partitions_from(source)})
def value(k: str) -> str: return k * 2
""")
    get(tmp_path, "source", "pipeline.py")
    before = files_under(tmp_path / ".barca")
    same(tmp_path, (("get", "pipeline.py", "--dry-run", "--json", "--partition", "k=5002"),))
    assert files_under(tmp_path / ".barca") == before


@pytest.mark.parametrize("kind", ["literal", "list", "dict"])
def test_a_reader_of_exact_tuples_its_input_lacks_is_skipped_by_every_window(tmp_path, kind):
    (tmp_path / "barca.toml").touch()
    values = [["a"], ["2"], ["a", "z"], ["1", "2"]]
    declarations = [
        f"partitions({value!r})" if kind == "literal" else f"partitions_from(s{i})"
        for i, value in enumerate(values)
    ]
    if kind == "dict":
        values = [{key: i for i, key in enumerate(value)} for value in values]
    sources = "\n".join(f"@asset\ndef s{i}(): return {value!r}" for i, value in enumerate(values))
    (tmp_path / "pipeline.py").write_text(f"""
from barca import asset, partitions, partitions_from
{sources}
@asset(partitions={{"a": {declarations[0]}, "b": {declarations[1]}}})
def first(a: str, b: str) -> str: return a + b
@asset(partitions={{"a": {declarations[2]}, "b": {declarations[3]}}}, inputs={{"value": first}})
def second(a: str, b: str, value) -> int: return len(value)
""")
    get(tmp_path, "s0", "s1", "s2", "s3", "pipeline.py")
    # `first` has neither selected tuple, so `second` would read it whole: with no target
    # it is skipped, not computed from the selected keys of `first` (#1403; this ended with
    # exit 3, "no selected keys", before).
    documents = []
    selected = '[{"a":"a","b":"1"},{"a":"z","b":"2"}]'
    for window in ("0", "1", "7"):
        result = barca(
            tmp_path,
            "get",
            "pipeline.py",
            "--dry-run",
            "--json",
            "--partition",
            selected,
            env=clean_env(BARCA_TEST_PREDICT_WINDOW=window, BARCA_TRACE_TIMING="1"),
        )
        assert result.returncode == 0, result.stderr
        assert "windows stopped" not in result.stderr
        documents.append(scrub(json.loads(result.stdout)))
    assert documents[0]["partition_selection"]["skipped_nodes"] == ["pipeline.py:second"]
    assert all(document == documents[0] for document in documents)
