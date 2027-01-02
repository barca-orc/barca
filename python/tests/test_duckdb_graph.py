"""SQL graph execution with no Python executable in the child environment."""

import json
import os
import shutil
import subprocess

import pytest
from barca.api import _find_binary

from .helpers import clean_env


@pytest.mark.skipif(not shutil.which("duckdb"), reason="needs DuckDB CLI")
def test_partitioned_sql_collects_and_publishes_without_python(tmp_path):
    (tmp_path / "barca.toml").touch()
    (tmp_path / "duckdb").symlink_to(shutil.which("duckdb"))
    binary = shutil.copy(_find_binary(), tmp_path / "barca")
    common = {"kind": "asset", "runtime": "duckdb", "output_format": "parquet"}
    source = {
        **common,
        "id": "region",
        "partitions": {"area": {"type": "static", "values": ["east", "west"]}},
        "content": {"sql": "select getvariable('barca_area') as area"},
    }
    total = {
        **common,
        "id": "report",
        "sort_by": ["area"],
        "inputs": {"rows_in": {"node": "region", "mode": "collect", "format": "parquet"}},
        "content": {"sql": "select * from rows_in"},
    }
    doc = {
        "schema_version": 1,
        "graph_id": "regions",
        "nodes": [source, total],
        "sinks": [{"asset": "region", "destination": {"path": "part.parquet"}}],
    }

    def run(target="report"):
        env = clean_env()
        env.pop("VIRTUAL_ENV", None)
        env["PATH"] = str(tmp_path)
        proc = subprocess.run(
            [binary, "graph", "-", target],
            input=json.dumps(doc),
            env=env,
            cwd=tmp_path,
            capture_output=True,
            text=True,
            timeout=45,
        )
        assert proc.returncode == 0, proc.stderr + proc.stdout
        return json.loads(proc.stdout)

    doc["sinks"].append({"asset": "report", "destination": {"path": "selected.parquet"}})
    first = run("sink=selected.parquet")
    assert first["steps_executed"] == 3
    assert (tmp_path / "selected.parquet").is_file()
    assert not list(tmp_path.glob("part_area_*.parquet"))
    assert run("sink=part.parquet")["steps_executed"] == 0
    for area in ["east", "west"]:
        assert (tmp_path / f"part_area_{area}.parquet").is_file()
    doc["sinks"].append({"asset": "report", "destination": {"path": "report.parquet"}})
    assert run()["steps_executed"] == 0
    report = tmp_path / "report.parquet"
    assert subprocess.check_output(
        ["duckdb", "-csv", "-noheader", "-c", "select * from 'report.parquet'"],
        cwd=tmp_path,
        text=True,
    ).splitlines() == ["east", "west"]
    os.utime(report, (1, 1))
    source["content"]["sql"] += " where true"
    assert run()["steps_executed"] == 2
    assert report.stat().st_mtime == 1


@pytest.mark.skipif(not shutil.which("duckdb"), reason="needs DuckDB CLI")
def test_sql_uploads_parquet_to_configured_store(tmp_path):
    (tmp_path / "barca.toml").touch()
    store = tmp_path / "store"
    store.mkdir()
    doc = {
        "schema_version": 1,
        "graph_id": "remote",
        "nodes": [
            {
                "id": "answer",
                "kind": "asset",
                "runtime": "duckdb",
                "output_format": "parquet",
                "content": {"sql": "select 42 as answer"},
            }
        ],
    }
    proc = subprocess.run(
        [_find_binary(), "graph", "-", "answer"],
        input=json.dumps(doc),
        env=clean_env(BARCA_REMOTE_URI=str(store)),
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=45,
    )
    assert proc.returncode == 0, proc.stderr + proc.stdout
    (artifact,) = store.rglob("*.parquet")
    assert (
        subprocess.check_output(
            ["duckdb", "-csv", "-noheader", "-c", f"select * from '{artifact}'"],
            text=True,
        ).strip()
        == "42"
    )


@pytest.mark.skipif(not shutil.which("duckdb"), reason="needs DuckDB CLI")
def test_batched_sql_and_datasets_without_python(tmp_path):
    (tmp_path / "barca.toml").touch()
    (tmp_path / "duckdb").symlink_to(shutil.which("duckdb"))
    binary = shutil.copy(_find_binary(), tmp_path / "barca")
    keys = ["east", "north/west"]
    source = {
        "id": "sales",
        "kind": "asset",
        "runtime": "duckdb",
        "output_format": "parquet",
        "batch": {"type": "all"},
        "partitions": {"area": {"type": "static", "values": keys}},
        "content": {
            "sql": "select getvariable('barca_area') as area, getvariable('barca_batch_size') as size, 'a' as category, i from range(5) as t(i)"
        },
    }
    dest = {"path": "out/", "partition_by": ["category"], "rows_per_file": 2}
    doc = {
        "schema_version": 1,
        "graph_id": "batch",
        "nodes": [source],
        "sinks": [{"asset": "sales", "destination": dest}],
    }

    def run():
        env = clean_env()
        env.pop("VIRTUAL_ENV", None)
        env["PATH"] = str(tmp_path)
        proc = subprocess.run(
            [binary, "graph", "-", "sales"],
            input=json.dumps(doc),
            cwd=tmp_path,
            env=env,
            capture_output=True,
            text=True,
            timeout=45,
        )
        assert proc.returncode == 0, proc.stderr + proc.stdout
        assert "warning:" not in proc.stderr, proc.stderr
        return json.loads(proc.stdout)["steps_executed"]

    assert run() == 2
    assert len(list((tmp_path / "out/area=north%2Fwest/category=a").glob("*.parquet"))) == 3
    assert (
        subprocess.check_output(
            [
                "duckdb",
                "-csv",
                "-noheader",
                "-c",
                "select size,count(*) from read_parquet('out/**/*.parquet') group by size",
            ],
            cwd=tmp_path,
            text=True,
        ).strip()
        == "2,10"
    )
    dest["path"] = "fresh/"
    assert run() == 0
    assert len(list((tmp_path / "fresh").rglob("*.parquet"))) == 6
    keys.pop()
    run()
    assert not (tmp_path / "fresh/area=north%2Fwest").exists()
