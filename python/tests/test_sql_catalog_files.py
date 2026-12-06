"""SQL listings open their one supplied sample file, including remote and packed results."""

import pytest


@pytest.mark.parametrize("storage", ["remote", "packed"])
def test_catalog_columns_open_the_supplied_unnamed_result(tmp_path, storage):
    from barca import _sql
    import fsspec

    payload = b'[{"n": 7}]'
    if storage == "remote":
        path = "memory://sql-listing-result/result.json"
        with fsspec.open(path, "wb") as file:
            file.write(payload)
    else:
        pack = tmp_path / "result.pack"
        pack.write_bytes(b"prefix" + payload)
        path = f"{pack}#6+{len(payload)}.json"
    result = _sql.run(
        {
            "query": "select table_name, column_name from information_schema.columns order by all",
            "open_unnamed": True,
            "cache_dir": str(tmp_path / "cache"),
            "views": [
                {
                    "name": "result",
                    "format": "json",
                    "partitioned": True,
                    "files": [{"path": path, "partition": "k=a"}],
                }
            ],
        }
    )
    assert "error" not in result, result
    columns = {(row["table_name"], row["column_name"]) for row in result["rows"]}
    assert ("result", "n") in columns, result
    assert ("result", "partition") in columns, result
    assert ("result", "not_fetched") not in columns, result


@pytest.mark.parametrize("storage", ["remote", "packed"])
def test_catalog_keeps_the_view_name_when_its_listing_file_is_missing(tmp_path, storage):
    from barca import _sql

    path = (
        "memory://sql-listing-result/missing.json"
        if storage == "remote"
        else f"{tmp_path}/missing.pack#0+10.json"
    )
    result = _sql.run(
        {
            "query": "show tables",
            "open_unnamed": True,
            "cache_dir": str(tmp_path / "cache"),
            "views": [
                {
                    "name": "missing_result",
                    "format": "json",
                    "partitioned": True,
                    "files": [{"path": path, "partition": "k=a"}],
                }
            ],
        }
    )
    assert result["rows"] == [{"name": "missing_result"}], result
