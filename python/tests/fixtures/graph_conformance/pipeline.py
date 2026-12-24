"""Decorated Python equivalent of the submitted graph conformance fixture."""

import json
from pathlib import Path

import duckdb
import pandas as pd

from barca import Manual, Schedule, asset, collect, partitions_from, sensor, task

HERE = Path(__file__).parent


def _record(node, keys=()):
    with (HERE / "calls.jsonl").open("a") as stream:
        stream.write(json.dumps([node, list(keys)]) + "\n")


@sensor(freshness=Schedule("* * * * * *"), serializer="json")
def manifest() -> dict[str, int]:
    _record("manifest")
    return json.loads((HERE / "manifest.json").read_text())


@asset(partitions={"delivery": partitions_from(manifest)}, serializer="parquet")
def decode(delivery: str, manifest: int) -> pd.DataFrame:
    _record("decode", [delivery])
    return pd.DataFrame({"delivery": [delivery], "revision": [manifest]})


@asset(partitions={"delivery": partitions_from(decode)}, batch=2, serializer="parquet")
def score(delivery: list[str], decode: duckdb.DuckDBPyRelation) -> duckdb.DuckDBPyRelation:
    _record("score", delivery)
    return decode.project("delivery, revision * 10 AS score")


@asset(inputs={"scores": collect(score)}, serializer="json")
def summary(scores: list[pd.DataFrame]) -> dict[str, int]:
    _record("summary")
    values = {
        delivery: points
        for frame in scores
        for delivery, points in frame.itertuples(index=False, name=None)
    }
    assert len(values) == len(scores)
    return values


@task(inputs={"summary": summary}, freshness=Manual)
def publish(summary: dict[str, int]) -> None:
    _record("publish")
    with (HERE / "published.jsonl").open("a") as stream:
        stream.write(json.dumps(summary, sort_keys=True) + "\n")
