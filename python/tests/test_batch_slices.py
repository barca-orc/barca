"""Already grouped batch tables split into views of their original buffers (#1192)."""

import pytest

from barca import _batch


@pytest.mark.parametrize("kind", ["arrow", "polars", "pandas"])
def test_grouped_table_values_share_the_producers_buffers(tmp_path, kind):
    import numpy as np
    import pandas as pd
    import polars as pl
    import pyarrow as pa

    arrow = pa.table({"k": ["a", "a", "b", "b"], "value": [9, 2, 8, 1]})
    table = {
        "arrow": lambda: arrow,
        "polars": lambda: pl.from_arrow(arrow),
        "pandas": lambda: pd.DataFrame(arrow.to_pydict()),
    }[kind]()
    result = _batch.split(table, ["a", "b"], ["k"], tmp_path / "split")
    a = result["a"]
    if kind == "arrow":
        assert isinstance(a, pa.Table)
        assert (
            a.column("value").chunk(0).buffers()[1].address
            == arrow.column("value").chunk(0).buffers()[1].address
        )
        assert a.column("value").to_pylist() == [9, 2]
    elif kind == "polars":
        assert isinstance(a, pl.DataFrame)
        assert (
            a["value"].to_arrow().buffers()[1].address
            == table["value"].to_arrow().buffers()[1].address
        )
        assert a["value"].to_list() == [9, 2]
    else:
        assert np.shares_memory(table["value"].to_numpy(), a["value"].to_numpy())
        assert a["value"].tolist() == [9, 2]
        assert a.index.tolist() == [0, 1]
    assert not list((tmp_path / "split").glob("**/*.parquet"))


@pytest.mark.parametrize("kind", ["arrow", "polars", "pandas", "duckdb"])
def test_native_empty_keys_are_encoded_once_and_keep_their_table_type(tmp_path, monkeypatch, kind):
    from types import SimpleNamespace
    from pathlib import Path
    import pandas as pd
    import polars as pl
    import pyarrow as pa
    import pyarrow.parquet as pq
    from barca import _artifacts
    import duckdb

    table = {
        "arrow": lambda: pa.table({"k": ["a"], "value": [7]}),
        "polars": lambda: pl.DataFrame({"k": ["a"], "value": [7]}),
        "pandas": lambda: pd.DataFrame({"k": ["a"], "value": [7]}),
        "duckdb": lambda: duckdb.sql("select 'a' as k, 7 as value"),
    }[kind]()
    result = _batch.split(table, ["a", "empty1", "empty2"], ["k"], tmp_path / "split")
    if kind != "duckdb":
        assert result["empty1"] is result["empty2"]
    assert _batch.is_empty_key(result["empty1"])
    native, prewritten = _batch.key_result(result["empty1"], "csv")
    assert type(native) is type(table) and prewritten is None
    assert (native.shape[0] if kind == "duckdb" else len(native)) == 0
    calls = []
    original = _artifacts.serialize_hashed

    def encode(*args, **kwargs):
        calls.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(_artifacts, "serialize_hashed", encode)
    written = []

    def write(step, value, path, facts):
        assert value is None and facts[2] == 0
        assert pq.read_table(path).num_rows == 0
        assert pq.read_table(path).column_names == ["k", "value"]
        if written:  # The coordinator may stop the worker as soon as this report is sent.
            assert not list((tmp_path / "split").glob("*encoded*"))
        written.append(Path(path).read_bytes())

    keys = ["empty1", "empty2"]
    reported = set()
    _batch.write_keys(
        _batch.Keys(["k"], keys, keys),
        [{"node_id": key} for key in keys],
        result,
        None,
        write,
        0.0,
        at=SimpleNamespace(phase=""),
        reported=reported,
    )
    assert len(calls) == 1
    assert written[0] == written[1]
    assert reported == set(keys)
    assert not list((tmp_path / "split").glob("*encoded*"))


def test_chunk_boundaries_and_compound_keys_keep_shared_arrow_values(tmp_path):
    import pyarrow as pa

    table = pa.table(
        {"region": ["x", "x", "y"], "k": [1, 1, 2], "value": pa.chunked_array([[9], [2, 7]])}
    )
    result = _batch.split(table, [("x", "1"), ("y", "2")], ["region", "k"], tmp_path)
    part = result[("x", "1")]
    assert part.column("value").to_pylist() == [9, 2]
    assert (
        part.column("value").chunk(1).buffers()[1].address
        == table.column("value").chunk(1).buffers()[1].address
    )


def test_interleaved_runs_keep_native_values_and_explicit_sort_keeps_its_order(tmp_path):
    import duckdb
    import pyarrow as pa

    table = pa.table({"k": ["a", "b", "a"], "value": [9, 7, 2]})
    result = _batch.split(table, ["a", "b"], ["k"], tmp_path / "general")
    assert isinstance(result["a"], pa.Table)
    assert result["a"].column("value").to_pylist() == [9, 2]
    grouped = pa.table({"k": ["a", "a", "b"], "value": [9, 2, 7]})
    sorted_ = _batch.split(grouped, ["a", "b"], ["k"], tmp_path / "sorted", sort_by=["value"])
    assert duckdb.read_parquet(sorted_["a"][1]).project("value").fetchall() == [(2,), (9,)]


def test_extra_and_null_keys_retain_their_validation(tmp_path):
    import pyarrow as pa

    table = pa.table({"k": ["a", "outside"], "value": [1, 2]})
    with pytest.raises(ValueError, match="outside"):
        _batch.split(table, ["a"], ["k"], tmp_path / "error")
    dropped = _batch.split(table, ["a"], ["k"], tmp_path / "drop", drop_extra=True)
    assert dropped["a"].column("value").to_pylist() == [1]
    with pytest.raises(ValueError):
        _batch.split(pa.table({"k": [None], "value": [1]}), ["a"], ["k"], tmp_path / "null")


def test_native_profile_preserves_the_artifacts_native_values(tmp_path):
    import json
    import pyarrow as pa

    table = pa.table({"k": ["a", "a"], "value": [9, 2]})
    profile = tmp_path / "profile.json"
    result = _batch.split(table, ["a"], ["k"], tmp_path / "split", profile=profile)
    assert result["a"].equals(table)
    assert json.loads(profile.read_text())["value_buffers_copied"] is False


@pytest.mark.parametrize("kind", ["arrow", "polars", "pandas"])
def test_layout_and_profiling_keep_each_keys_artifact_bytes(tmp_path, kind):
    import pandas as pd
    import polars as pl
    import pyarrow as pa
    from barca._artifacts import serialize_hashed

    table = pa.table({"k": ["a", "a", "b", "b"], "value": [9, 2, 8, 1]})
    convert = {
        "arrow": lambda t: t,
        "polars": pl.from_arrow,
        "pandas": lambda t: pd.DataFrame(t.to_pydict()),
    }[kind]
    layouts = [table, table.take(pa.array([0, 2, 1, 3]))]
    encoded = []
    for i, layout in enumerate(layouts):
        # Profiling must preserve the writer too; pandas has no split profile.
        profiles = [None, tmp_path / f"profile-{i}.json"] if kind != "pandas" else [None]
        for j, profile in enumerate(profiles):
            split = _batch.split(
                convert(layout), ["a", "b"], ["k"], tmp_path / f"split-{i}-{j}", profile=profile
            )
            paths = []
            for key in ["a", "b"]:
                value, prewritten = _batch.key_result(split[key], None)
                assert prewritten is None
                path = tmp_path / f"{i}-{j}-{key}.parquet"
                serialize_hashed(value, str(path), "parquet")
                paths.append(path.read_bytes())
            encoded.append(paths)
    assert all(value == encoded[0] for value in encoded)


def test_arrow_views_preserve_dictionary_timezone_and_null_values(tmp_path):
    import datetime
    import pyarrow as pa
    import pyarrow.parquet as pq
    from barca._artifacts import serialize_hashed

    table = pa.table(
        {
            "k": ["a", "a", "b"],
            "category": pa.array(["red", None, "blue"]).dictionary_encode(),
            "time": pa.array(
                [datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc), None, None],
                type=pa.timestamp("us", "UTC"),
            ),
        }
    )
    split = _batch.split(table, ["a", "b"], ["k"], tmp_path)
    assert split["a"].schema == table.schema
    path = tmp_path / "a.parquet"
    serialize_hashed(split["a"], str(path), "parquet")
    assert pq.read_table(path).equals(table.slice(0, 2))
