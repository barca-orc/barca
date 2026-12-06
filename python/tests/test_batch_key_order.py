"""Batch splitting groups keys without imposing a value-column order (#1192)."""

import pytest

from barca import _batch, _duckdb


@pytest.mark.parametrize("kind", ["duckdb", "arrow", "polars"])
def test_default_split_groups_keys_without_sorting_their_value_columns(tmp_path, kind):
    import duckdb
    import polars as pl
    import pyarrow as pa

    table = pa.table({"k": ["b", "a", "b", "a"], "value": [3, 9, 1, 2]})
    value = {
        "duckdb": lambda: _duckdb.connection().from_arrow(table),
        "arrow": lambda: table,
        "polars": lambda: pl.from_arrow(table),
    }[kind]()
    result = _batch.split(value, ["a", "b"], ["k"], tmp_path / "split")
    # The split must not silently turn an unordered producer into a value-sorted one.
    for key, expected in [("a", [9, 2]), ("b", [3, 1])]:
        format_, paths = result[key]
        assert format_ == "parquet"
        assert duckdb.read_parquet(paths, hive_partitioning=False).fetchall() == [
            (key, value) for value in expected
        ]
    assert _batch.last_split["reordered_keys"] == 0


def test_explicit_sort_by_still_orders_each_key(tmp_path):
    table = _duckdb.connection().sql("select * from (values ('a', 9), ('a', 2)) t(k, value)")
    result = _batch.split(table, ["a"], ["k"], tmp_path / "split", sort_by=["value"])
    assert _duckdb.connection().read_parquet(result["a"][1]).fetchall() == [("a", 2), ("a", 9)]
