"""Dataset sinks: ``sink("exports/scored/", asset=scored)`` writes a Hive-partitioned dataset.

A sink path ending in ``/`` is a dataset prefix. Each run of one of the asset's keys writes the
key's own directory (``retailer=r1/``, one level per partition dimension of the asset, in
declared order), and ``partition_by=[...]`` adds levels from columns of the returned table
below it. An unpartitioned asset's key directory is the prefix itself.

How a key is written:

1. The prefix is claimed: it must be empty, missing, or hold ``_barca_sink.json`` written for
   this asset. A prefix with other files is refused, so a typo can never delete someone's data.
2. The writer of the returned value (DuckDB for a relation, polars for a polars frame, pyarrow
   for a pandas frame or an Arrow table) writes the key into a local staging directory. File
   names are made the same for every writer: ``part-0.parquet``, ``part-1.parquet``, ...
3. The staging directory is swapped in for the key's directory. On a local disk the swap is a
   rename (an exchange of the two directories on Linux), so a reader sees the old key or the
   new one. On an object store each file is uploaded (one object at a time is atomic), then the
   key's old files that the new write does not have are deleted.

A sink whose path is a file (no trailing ``/``) is one artifact written at the user's path
(``write_sink``); ``write_sinks`` writes every sink a step declares.

``python -m barca._sinks prune`` deletes the directories of keys that no longer exist (the
coordinator runs it after a run with the asset's whole key set). ``python -m barca._sinks
republish`` writes the sinks of cached steps from their cached artifacts, when a sink holds
another run hash's output (#662).

stdlib only at import time: pyarrow, polars and duckdb are imported when a writer needs them.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any
from urllib.parse import quote

from barca import _storage
from barca._artifacts import (
    FORMAT_OF_EXTENSION,
    _file_sha256,
    copy_file,
    resolve_format,
    safe_node_id,
    serialize,
)

MARKER = "_barca_sink.json"
# The Hive name of a null (or empty) partition value, as pyarrow, polars and DuckDB write it.
DEFAULT_PARTITION = "__HIVE_DEFAULT_PARTITION__"
# JSON is written as JSON Lines, `.jsonl`: a `**/*.json` glob would also match the marker.
EXTENSIONS = {"parquet": ".parquet", "csv": ".csv", "json": ".jsonl"}
FORMATS = tuple(EXTENSIONS)

# Size warnings: a write that creates more directories than this, or at least
# `SMALL_FILES_MIN_COUNT` files averaging under `SMALL_FILE_BYTES`, usually partitions by a
# column with too many distinct values.
WARN_DIRECTORIES = 1000
SMALL_FILES_MIN_COUNT = 100
SMALL_FILE_BYTES = 1 << 20

_STAGING_SUFFIX = ".barca-staging"

# Publishing (`python -m barca._sinks publish`, #1006 and #1158). A step prepares its sinks as
# local files and the coordinator hands them to one publisher process for the run, so no step
# waits for a destination. Sinks of up to `SMALL_SINK_BYTES` are published
# `PUBLISH_CONCURRENCY` at once: a small sink is a few requests that mostly wait for the
# store. A larger one is published one at a time beside them, so the bytes in flight stay under
# `PUBLISH_CONCURRENCY * SMALL_SINK_BYTES` plus one large sink.
PUBLISH_CONCURRENCY = 16
SMALL_SINK_BYTES = 8 * _storage.MIB
# Where a run's prepared sinks wait (`.barca/staging/<coordinator pid>/sinks-<run id>/`); the
# coordinator sets it for its workers. Unset (a worker driven in-process), a step writes its
# sinks itself.
STAGING_ENV = "BARCA_SINK_STAGING"
# A step also writes its sinks itself while more than this many bytes wait to be published: a
# destination slower than the steps then slows them down instead of filling the disk. The
# coordinator resolves `[execution] sink_staging_max_size` (8 GiB by default) and sets it for
# its workers; unset is no limit (`off`).
STAGING_BUDGET_ENV = "BARCA_SINK_STAGING_BUDGET"


# Where the run writes its sinks (#1389): unset or `declared` (at the paths the code declares),
# `off` (nowhere) or `local:<absolute dir>` (under that directory). The coordinator decides:
# it hands a step, the publisher and the helpers the paths the run writes, and sets this for
# them. Nothing here redirects a write. `_guard` refuses one that is outside the mode, so a
# path that reached this module some other way is an error and never a write to a declared
# destination.
MODE_ENV = "BARCA_SINKS"


class SinkError(Exception):
    """A sink could not be written. The step that returned the value fails."""


def mode() -> tuple[str, str | None]:
    """The run's sinks mode: ``("declared", None)``, ``("off", None)`` or ``("local", dir)``.
    A value that is none of those is ``("invalid", raw)``: every sink write is then refused."""
    raw = os.environ.get(MODE_ENV, "").strip()
    if raw in ("", "declared"):
        return ("declared", None)
    if raw == "off":
        return ("off", None)
    if raw.startswith("local:") and raw[len("local:") :] and "://" not in raw:
        return ("local", raw[len("local:") :].rstrip("/") or "/")
    return ("invalid", raw)


def _guard(dest: str) -> None:
    """Refuse to write a sink at `dest` unless the run's mode allows it: called before every
    write, claim, swap and deletion at a sink's path. Under ``off`` nothing is allowed; under
    ``local:<dir>`` only a local path inside ``<dir>``, symlinks resolved."""
    kind, value = mode()
    if kind == "declared":
        return
    if kind == "off":
        raise SinkError(f"sinks are off for this run ({MODE_ENV}=off): refusing to write {dest}")
    if kind == "invalid":
        raise SinkError(
            f"{MODE_ENV}={value} is not off, local:<dir> or declared: refusing to write {dest}"
        )
    assert value is not None
    local = _storage.local_path_of(str(dest))
    root = os.path.realpath(value)
    real = os.path.realpath(local) if local is not None else None
    if real is None or not (real == root or real.startswith(root.rstrip(os.sep) + os.sep)):
        raise SinkError(
            f"sinks are redirected to {value}/ for this run ({MODE_ENV}): refusing to write "
            f"{dest}, which is outside it"
        )


def _segment(raw: str) -> str:
    if raw == "":
        return "%2F"
    if raw == ".":
        return "%2E"
    if raw == "..":
        return "%2E%2E"
    return raw.replace("%", "%25")


def local_target(directory: str, declared: str) -> str:
    """Where ``local:<directory>`` writes a sink declared at `declared`. The same mapping as
    `barca_model::sinks_mode::local_target`, which decides it for a run; both are tested
    against one table (`crates/barca-model/src/sinks_mode_cases.json`)."""
    dataset = declared.endswith("/")
    body = declared[:-1] if dataset else declared
    scheme, sep, rest = body.partition("://")
    valid = (
        bool(sep)
        and scheme[:1].isascii()
        and scheme[:1].isalpha()
        and all(c.isascii() and (c.isalnum() or c in "+.-") for c in scheme)
    )
    if valid and scheme.lower() == "file":
        top, local = "file", True
    elif valid:
        top, local = scheme, False
    elif body.startswith("/"):
        top, rest, local = "_abs", body, True
    else:
        top, rest, local = "_rel", body, True
    parts = [directory, top]
    for raw in rest.split("/"):
        if local and raw in ("", "."):
            continue
        parts.append(_segment(raw))
    return "/".join(parts) + ("/" if dataset else "")


def redirected(declared: str) -> str | None:
    """Where this run writes a sink declared at `declared` (`barca.sink_path`): the path
    itself when sinks are written as declared, the path under the redirect directory, or
    None when sinks are off."""
    kind, value = mode()
    if kind == "declared":
        return declared
    if kind == "local":
        assert value is not None
        return local_target(value, declared)
    if kind == "off":
        return None
    raise SinkError(f"{MODE_ENV}={value} is not off, local:<dir> or declared")


def is_dataset(path: str) -> bool:
    return str(path).endswith("/")


def hive_value(value: Any) -> str:
    """A partition value as a Hive directory name segment, encoded as pyarrow encodes it."""
    if value is None or value == "":
        return DEFAULT_PARTITION
    return quote(str(value), safe="")


def key_dir(dims: list[str], values: dict[str, Any]) -> str:
    """``retailer=r1/region=eu`` for the asset key ``values``; "" for an unpartitioned asset."""
    return "/".join(f"{d}={hive_value(values[d])}" for d in dims)


def _prefix(path: str) -> str:
    """The dataset prefix without its trailing slash (``s3://b/x/`` -> ``s3://b/x``)."""
    stripped = str(path).rstrip("/")
    if stripped.endswith(":/") or stripped.endswith(":") or not stripped:
        # `s3://bucket/` keeps its bucket: `s3://bucket`.
        return str(path)[:-1] if str(path).endswith("/") else str(path)
    return stripped


# ─── Writing one key ─────────────────────────────────────────────────────────


class _Staged:
    """One key of a dataset sink, written to local staging and not yet swapped in."""

    __slots__ = (
        "target",
        "stage",
        "rel",
        "layout",
        "where",
        "sink_path",
        "partition_by",
        "stats",
        "asset",
    )

    def __init__(
        self,
        target: Any,
        stage: Path,
        rel: str,
        layout: dict,
        where: str,
        sink_path: str,
        partition_by: list[str],
        stats: dict,
        asset: str,
    ) -> None:
        self.target = target
        self.stage = stage
        self.rel = rel
        self.layout = layout
        self.where = where
        self.sink_path = sink_path
        self.partition_by = partition_by
        self.stats = stats
        self.asset = asset


def _stage(
    result: Any, sink: dict, key: dict[str, Any], asset: str, root: Path | None = None
) -> _Staged:
    """Write one key into a local staging directory. Without `root` the prefix is claimed
    first, and the key is swapped in by this process (`write`). With `root`, the run's sink
    staging directory, the key is only prepared: the publisher claims the prefix and swaps
    the key in, after this process may have gone."""
    from barca._artifacts import dataframe_library

    prefix = _prefix(sink["path"])
    dims = list(sink.get("dims") or [])
    partition_by = list(sink.get("partition_by") or [])
    rows_per_file = sink.get("rows_per_file")
    kind = dataframe_library(result)
    fmt = sink.get("serializer") or ("parquet" if kind else "json")
    if fmt not in FORMATS:
        raise SinkError(
            f"a dataset sink writes parquet, csv or json, not {fmt}; drop serializer= or "
            "set it to one of those"
        )
    if kind is None and (fmt != "json" or partition_by or rows_per_file):
        what = "partition_by=" if partition_by else "rows_per_file=" if rows_per_file else fmt
        raise SinkError(
            f"a {type(result).__name__} cannot be written as a dataset with {what}; return a "
            "DataFrame, Arrow table or DuckDB relation"
        )
    missing = [d for d in dims if d not in key]
    if missing:
        raise SinkError(f"the step has no value for the partition dimension {missing[0]!r}")
    rel = key_dir(dims, key)
    layout = {"dims": dims, "partition_by": partition_by, "format": fmt}
    target = _target(prefix)
    if root is None:
        target.claim(asset, layout)
    stage = target.new_stage(root)
    try:
        if kind is None:
            _write_json_value(result, stage)
        else:
            _write_table(result, kind, stage, fmt, partition_by, rows_per_file, set(dims))
        files = _normalize(stage, EXTENSIONS[fmt])
        stats = _stats(stage, files)
    except BaseException:
        target.drop_stage(stage)
        raise
    where = f"{prefix}/{rel}" if rel else prefix
    return _Staged(target, stage, rel, layout, where, sink["path"], partition_by, stats, asset)


def _publish(staged: _Staged) -> dict:
    """Swap a staged key in for its directory. Returns the outcome recorded for the step."""
    try:
        _crash_point()
        staged.target.swap_in(staged.stage, staged.rel, staged.layout if not staged.rel else None)
    finally:
        staged.target.drop_stage(staged.stage)
    outcome: dict = {
        "path": staged.where + "/",
        "status": "ok",
        "size_bytes": staged.stats["bytes"],
        "files": staged.stats["files"],
    }
    warning = _size_warning(staged.sink_path, staged.partition_by, staged.stats)
    if warning:
        outcome["warning"] = warning
    return outcome


def write(result: Any, sink: dict, key: dict[str, Any], asset: str) -> dict:
    """Write one key of a dataset sink. Returns the outcome recorded for the step."""
    return _publish(_stage(result, sink, key, asset))


def _crash_point() -> None:
    """Between staging and the swap. A test replaces it to crash a write there."""


def _stats(stage: Path, files: list[Path]) -> dict:
    size = sum(f.stat().st_size for f in files)
    dirs = {f.parent for f in files if f.parent != stage}
    return {"files": len(files), "bytes": size, "directories": len(dirs)}


def _size_warning(path: str, partition_by: list[str], stats: dict) -> str | None:
    cols = ", ".join(partition_by)
    if stats["directories"] > WARN_DIRECTORIES:
        return (
            f"sink {path}: one write created {stats['directories']} directories "
            f"(partition_by=[{cols}]). A column with this many distinct values makes many "
            'small files; partition by a coarser column (`barca docs sinks`, "How to choose '
            'partition columns")'
        )
    if (
        stats["files"] >= SMALL_FILES_MIN_COUNT
        and stats["bytes"] / stats["files"] < SMALL_FILE_BYTES
    ):
        avg = stats["bytes"] / stats["files"] / 1024
        why = f"partition_by=[{cols}]" if partition_by else "rows_per_file="
        return (
            f"sink {path}: one write created {stats['files']} files averaging {avg:.0f} KB "
            f"({why}). Files under about 1 MB are slow to read; partition by a coarser column "
            'or raise rows_per_file (`barca docs sinks`, "How to choose partition columns")'
        )
    return None


def _normalize(stage: Path, ext: str) -> list[Path]:
    """Name the data files of every directory `part-0`, `part-1`, ... in the writer's order,
    so that every writer produces the same layout. Returns the data files."""
    out: list[Path] = []
    for root, dirnames, filenames in os.walk(stage):
        dirnames.sort()
        data = sorted(f for f in filenames if f.endswith(ext) and not f.startswith((".", "_")))
        for junk in set(filenames) - set(data):
            # Writers' side files (`.crc`, `_SUCCESS`) are not part of the dataset.
            os.unlink(os.path.join(root, junk))
        wanted = [f"part-{i}{ext}" for i in range(len(data))]
        if data != wanted and sorted(data) != sorted(wanted):
            moved = []
            for i, name in enumerate(data):
                tmp = os.path.join(root, f".rename-{i}")
                os.rename(os.path.join(root, name), tmp)
                moved.append(tmp)
            for tmp, name in zip(moved, wanted, strict=False):
                os.rename(tmp, os.path.join(root, name))
        elif data != wanted:
            # The same names, sorted as text (`part-10` before `part-2`): already canonical.
            pass
        out.extend(Path(root) / name for name in wanted)
    return out


# ─── Writers ─────────────────────────────────────────────────────────────────


def _write_json_value(value: Any, stage: Path) -> None:
    """A value that is not a table, as one JSON document on one line."""
    with open(stage / "part-0.jsonl", "w") as f:
        json.dump(value, f)
        f.write("\n")


def _check_columns(columns: list[str], partition_by: list[str], drop: set[str]) -> list[str]:
    missing = [c for c in partition_by if c not in columns]
    if missing:
        raise SinkError(
            f"partition_by column {missing[0]!r} is not a column of the returned table "
            f"(columns: {', '.join(columns)})"
        )
    kept = [c for c in columns if c not in drop]
    if not [c for c in kept if c not in partition_by]:
        raise SinkError(
            "every column of the returned table is a partition column, so the files would "
            "have no columns; return at least one other column"
        )
    return kept


def _write_table(result, kind, stage: Path, fmt, partition_by, rows_per_file, drop) -> None:
    if kind == "duckdb":
        _write_duckdb(result, stage, fmt, partition_by, rows_per_file, drop)
    elif kind == "polars":
        _write_polars(result, stage, fmt, partition_by, rows_per_file, drop)
    else:
        import pyarrow as pa

        table = pa.Table.from_pandas(result) if kind == "pandas" else result
        kept = _check_columns(list(table.column_names), partition_by, drop)
        if len(kept) != len(table.column_names):
            table = table.select(kept)
        _write_arrow(table, stage, fmt, partition_by, rows_per_file)


def _write_duckdb(rel, stage: Path, fmt, partition_by, rows_per_file, drop) -> None:
    """DuckDB writes a relation itself, streaming: nothing is loaded into Python.

    DuckDB's COPY cannot combine PARTITION_BY with a file size limit, its row group sizes are
    approximate, and it has no partitioned JSON. For `rows_per_file=` and JSON the relation is
    streamed as Arrow record batches into pyarrow's dataset writer instead, still in batches.
    """
    kept = _check_columns(list(rel.columns), partition_by, drop)
    if len(kept) != len(rel.columns):
        rel = rel.project(", ".join('"' + c.replace('"', '""') + '"' for c in kept))
    if fmt == "json" or rows_per_file:
        from barca import _duckdb

        reader = _duckdb.arrow_reader(rel)
        _write_arrow(reader, stage, fmt, partition_by, rows_per_file)
        return
    if fmt == "parquet":
        if partition_by:
            rel.to_parquet(
                str(stage), compression="zstd", partition_by=partition_by, overwrite=True
            )
        else:
            rel.to_parquet(str(stage / "part-0.parquet"), compression="zstd")
    else:
        if partition_by:
            rel.to_csv(str(stage), header=True, partition_by=partition_by, overwrite=True)
        else:
            rel.to_csv(str(stage / "part-0.csv"), header=True)


def _write_polars(frame, stage: Path, fmt, partition_by, rows_per_file, drop) -> None:
    """polars writes a polars frame; a LazyFrame streams through `sink_parquet`."""
    import polars as pl

    lazy = frame if isinstance(frame, pl.LazyFrame) else frame.lazy()
    columns = list(lazy.collect_schema().names())
    kept = _check_columns(columns, partition_by, drop)
    if len(kept) != len(columns):
        lazy = lazy.select(kept)
    partition = getattr(pl, "PartitionBy", None)
    if fmt == "json" or partition is None:
        # polars has no partitioned JSON writer, and polars before 2.0 no `PartitionBy`.
        _write_arrow(lazy.collect().to_arrow(), stage, fmt, partition_by, rows_per_file)
        return
    options: dict = {"approximate_bytes_per_file": None}
    if partition_by:
        options.update(key=partition_by, include_key=False)
    if rows_per_file:
        options["max_rows_per_file"] = rows_per_file
    target = partition(str(stage), **options)
    if fmt == "parquet":
        lazy.sink_parquet(target, compression="zstd", mkdir=True)
    else:
        lazy.sink_csv(target, include_header=True, mkdir=True)
    if not any(stage.iterdir()) and not partition_by:
        # An empty frame: polars writes no file, the others one with no rows.
        empty = lazy.limit(0).collect()
        if fmt == "parquet":
            empty.write_parquet(stage / "part-0.parquet", compression="zstd")
        else:
            empty.write_csv(stage / "part-0.csv")


def _write_arrow(data, stage: Path, fmt, partition_by, rows_per_file) -> None:
    """pyarrow's dataset writer, Hive flavor: an Arrow table or a stream of record batches."""
    import pyarrow.dataset as pds

    if fmt == "json":
        # Partitioned like parquet, then each file is rewritten as JSON lines in place, so the
        # directory names are the ones the parquet writers produce.
        _write_arrow(data, stage, "parquet", partition_by, None)
        for path in sorted(stage.rglob("*.parquet")):
            _parquet_to_json_lines(path, path.with_suffix(".jsonl"))
            path.unlink()
        return
    kwargs: dict = {
        "basename_template": "part-{i}" + EXTENSIONS[fmt],
        "existing_data_behavior": "overwrite_or_ignore",
    }
    if partition_by:
        kwargs.update(partitioning=partition_by, partitioning_flavor="hive")
    if rows_per_file:
        kwargs.update(
            max_rows_per_file=rows_per_file, max_rows_per_group=min(rows_per_file, 1 << 20)
        )
    if fmt == "parquet":
        file_format = pds.ParquetFileFormat()
        kwargs["file_options"] = file_format.make_write_options(compression="zstd")
    else:
        file_format = pds.CsvFileFormat()
    schema = data.schema
    pds.write_dataset(data, str(stage), format=file_format, **kwargs)
    if not partition_by and not any(stage.iterdir()):
        # An empty table: write one file with no rows, so the dataset still has its columns.
        pds.write_dataset(schema.empty_table(), str(stage), format=file_format, **kwargs)


def _json_default(value):
    import datetime
    import decimal

    if isinstance(value, datetime.date | datetime.datetime | datetime.time):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    if isinstance(value, datetime.timedelta):
        return value.total_seconds()
    return str(value)


def _parquet_to_json_lines(src: Path, dest: Path) -> None:
    import pyarrow.parquet as pq

    pf = pq.ParquetFile(src)
    with open(dest, "w") as out:
        for batch in pf.iter_batches():
            for row in batch.to_pylist():
                out.write(json.dumps(row, default=_json_default))
                out.write("\n")


# ─── Targets: a local directory or an object store prefix ────────────────────


def _target(prefix: str):
    # Every operation on a dataset prefix goes through its target: the claim, the marker,
    # the staging beside a local prefix, the swap and the pruning.
    _guard(prefix)
    if _storage.is_remote(prefix):
        return _RemoteTarget(prefix)
    return _LocalTarget(prefix)


def _marker_body(asset: str, layout: dict, digest: str | None = None) -> dict:
    body = {"barca_sink": 1, "asset": asset, **layout}
    if digest is not None:
        body["keys_digest"] = digest
    return body


def _refuse_foreign(prefix: str, sample: str) -> SinkError:
    return SinkError(
        f"the dataset prefix {prefix}/ holds files barca did not write (for example "
        f"{sample}) and no {MARKER}. A dataset sink owns its prefix: barca replaces and "
        "deletes what is in it. Point the sink at an empty or new prefix, or empty this one"
    )


def _check_owner(prefix: str, marker: dict, asset: str) -> None:
    owner = marker.get("asset")
    if owner and owner != asset:
        raise SinkError(
            f"the dataset prefix {prefix}/ belongs to the asset {owner} ({MARKER}); two "
            "assets cannot share a dataset prefix. Give this sink its own prefix, or delete "
            f"{prefix}/{MARKER} to hand the prefix to {asset}"
        )


def _same_layout(marker: dict, asset: str, layout: dict) -> bool:
    return marker.get("asset") == asset and all(marker.get(k) == v for k, v in layout.items())


def _receipt(dest: str | Path) -> Path:
    # Never put a URL or a credential in the filename or receipt.
    key = hashlib.sha256(str(dest).encode()).hexdigest()
    return Path(".barca", "publications", key[:2], key)


def _remember_upload(source: Path, dest: str | Path) -> None:
    """Only successful uploads earn a fallback when the store denies reads."""
    path = _receipt(dest)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        digest = _file_sha256(source)
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
            tmp.write(digest.encode())
        try:
            os.replace(tmp.name, path)
        finally:
            Path(tmp.name).unlink(missing_ok=True)
    except OSError:
        # A lost optimization must not mark an already published object owed.
        return


def _same_bytes(source: Path, dest: str | Path) -> bool:
    """Compare the encoded sink bytes, including after a change in the run hash.

    On denied remote reads, compare with this project’s last confirmed upload.
    """
    try:
        local = _storage.local_path_of(dest)
        if local is not None:
            if (
                local.is_symlink()
                or not local.is_file()
                or local.stat().st_size != source.stat().st_size
            ):
                return False
            reader = local.open("rb")
        else:
            reader = _storage.get_fs(str(dest)).open(str(dest), "rb")
        with reader as previous, source.open("rb") as current:
            while True:
                block = current.read(_storage.MIB)
                if previous.read(len(block) or 1) != block:
                    return False
                if not block:
                    return True
    except (PermissionError, NotImplementedError):
        if _storage.local_path_of(dest) is None:
            try:
                return _receipt(dest).read_bytes() == _file_sha256(source).encode()
            except OSError:
                pass
        return False
    except OSError:
        return False


def _publish_file(source: str | Path, dest: str | Path) -> int:
    if _same_bytes(Path(source), dest):
        return Path(source).stat().st_size
    remote = _storage.local_path_of(dest) is None
    if remote:
        _receipt(dest).unlink(missing_ok=True)
    size = copy_file(source, dest)
    if remote:
        _remember_upload(Path(source), dest)
    return size


def _same_tree(stage: Path, dest: Path) -> bool:
    if not dest.is_dir() or dest.is_symlink():
        return False
    files = {p.relative_to(stage) for p in stage.rglob("*") if p.is_file()}
    existing = set()
    for path in dest.rglob("*"):
        if path.is_symlink():
            return False
        if path.is_file():
            existing.add(path.relative_to(dest))
    return files == existing and all(_same_bytes(stage / name, dest / name) for name in files)


class _LocalTarget:
    def __init__(self, prefix: str):
        local = _storage.local_path_of(prefix)
        assert local is not None
        # A prefix that is a symlink: the directory it points to is the dataset.
        self.shown = prefix
        self.root = Path(os.path.realpath(local))
        self.staging = self.root.parent / f".{self.root.name}{_STAGING_SUFFIX}"

    def _no_symlink(self, path: Path) -> None:
        """With sinks redirected (#1389), refuse `path` when a symlink is on the way to it
        below the dataset, or is it: called before anything is created, replaced or removed
        there. The prefix was checked to be inside the redirect directory (`_guard`), and a
        symlink below it leads wherever it points, so a key directory that is one would take
        the run's writes and deletions out of the directory. A run that writes sinks as
        declared follows such a link, as it always did."""
        if mode()[0] == "declared":
            return
        real = os.path.realpath(path)
        if real != os.path.normpath(str(path)):
            raise SinkError(
                f"sinks are redirected for this run ({MODE_ENV}): {path} is reached through "
                f"a symlink (it is {real}); refusing to write or delete through it. Remove "
                "the symlink, or redirect to another directory"
            )
        _guard(real)

    def _read_marker(self) -> dict | None:
        try:
            with open(self.root / MARKER) as f:
                return json.load(f)
        except FileNotFoundError:
            return None
        except (OSError, ValueError) as exc:
            raise SinkError(f"cannot read {self.shown}/{MARKER}: {exc}") from exc

    def claim(self, asset: str, layout: dict) -> None:
        if self.root.exists() and not self.root.is_dir():
            raise SinkError(f"the dataset prefix {self.shown}/ is a file, not a directory")
        marker = self._read_marker()
        if marker is None and self.root.is_dir():
            foreign = sorted(e for e in os.listdir(self.root) if not e.startswith("."))
            if MARKER in foreign:
                # Another of the asset's keys claimed the prefix in between.
                marker = self._read_marker()
            elif foreign:
                raise _refuse_foreign(self.shown, foreign[0])
        if marker is not None:
            _check_owner(self.shown, marker, asset)
            if _same_layout(marker, asset, layout):
                return
        self.root.mkdir(parents=True, exist_ok=True)
        self.write_marker(_marker_body(asset, layout))

    def write_marker(self, body: dict) -> None:
        # Written beside the prefix and renamed in: never half written, and never a file in
        # the prefix that is not the marker.
        tmp = self.root.parent / f".{self.root.name}.marker-{os.getpid()}-{uuid.uuid4().hex}"
        try:
            tmp.write_text(json.dumps(body, indent=2) + "\n")
            os.replace(tmp, self.root / MARKER)
        finally:
            tmp.unlink(missing_ok=True)

    def new_stage(self, root: Path | None = None) -> Path:
        # A prepared key outlives the worker that staged it: it is named for the coordinator,
        # so no writer takes it for a dead writer's leftovers (`_clean_dead_stages`).
        owner = _owner_pid(root) if root is not None else os.getpid()
        self._no_symlink(self.staging)
        while True:
            self.staging.mkdir(parents=True, exist_ok=True)
            try:
                _clean_dead_stages(self.staging)
                stage = self.staging / f"{owner}-{uuid.uuid4().hex}"
                stage.mkdir()
                return stage
            except FileNotFoundError:
                # A finishing writer can remove the empty shared parent between
                # mkdir and the scan or child mkdir. Once our child exists, its
                # parent's rmdir cannot succeed until we drop that child.
                continue

    def drop_stage(self, stage: Path) -> None:
        shutil.rmtree(stage, ignore_errors=True)
        try:
            self.staging.rmdir()
        except OSError:
            pass

    def swap_in(self, stage: Path, rel: str, marker_layout: dict | None) -> None:
        if not rel:
            # An unpartitioned asset: the whole prefix is its one key, marker included.
            shutil.copy2(self.root / MARKER, stage / MARKER)
            dest = self.root
        else:
            dest = self.root / rel
            # Before the key's parents are made: none of them, nor the key, is a symlink.
            self._no_symlink(dest)
            dest.parent.mkdir(parents=True, exist_ok=True)
        if not dest.exists():
            os.rename(stage, dest)
            return
        if _same_tree(stage, dest):
            return
        if _exchange(stage, dest):
            return  # `stage` now holds the old files; drop_stage removes them
        # No atomic exchange here: move the old directory aside, the new one in, then
        # remove the old one. A reader in between finds the key missing, never mixed.
        aside = self.staging / f"old-{os.getpid()}-{uuid.uuid4().hex}"
        try:
            os.rename(dest, aside)
        except OSError:
            # The prefix itself cannot be renamed (a mount point): replace its entries.
            _replace_entries(stage, dest)
            return
        os.rename(stage, dest)
        shutil.rmtree(aside, ignore_errors=True)

    # Pruning ------------------------------------------------------------------

    def prune(self, asset: str, dims: list[str], keep: set[str], digest: str) -> dict:
        marker = self._read_marker()
        if marker is None:
            return {"removed": 0}
        _check_owner(self.shown, marker, asset)
        removed = 0

        def levels(directory: Path, depth: int) -> None:
            # The directories `walk` descends into, before it removes anything: with sinks
            # redirected, one that is a symlink is refused (`_no_symlink`), and nothing of
            # the dataset is removed.
            for entry in sorted(os.listdir(directory)):
                path = directory / entry
                if entry.startswith(f"{dims[depth]}=") and path.is_dir():
                    self._no_symlink(path)
                    if depth + 2 < len(dims):
                        levels(path, depth + 1)

        if len(dims) > 1 and self.root.is_dir() and mode()[0] != "declared":
            levels(self.root, 0)

        def walk(directory: Path, depth: int, rel: str) -> None:
            nonlocal removed
            for entry in sorted(os.listdir(directory)):
                if entry.startswith(".") or (depth == 0 and entry == MARKER):
                    continue
                path = directory / entry
                sub = f"{rel}/{entry}" if rel else entry
                is_level = path.is_dir() and entry.startswith(f"{dims[depth]}=")
                if is_level and depth + 1 < len(dims):
                    walk(path, depth + 1, sub)
                    try:
                        path.rmdir()  # only when it emptied
                    except OSError:
                        pass
                    continue
                if is_level and sub in keep:
                    continue
                if path.is_dir() and not path.is_symlink():
                    shutil.rmtree(path)
                else:
                    path.unlink()
                removed += 1

        if dims and self.root.is_dir():
            walk(self.root, 0, "")
        self.write_marker({**marker, "keys_digest": digest})
        return {"removed": removed}


def _replace_entries(stage: Path, dest: Path) -> None:
    new = set(os.listdir(stage))
    for name in new:
        target = dest / name
        if target.is_dir() and not target.is_symlink():
            aside = dest / f".{name}.old-{uuid.uuid4().hex}"
            os.rename(target, aside)
            os.rename(stage / name, target)
            shutil.rmtree(aside, ignore_errors=True)
        else:
            os.replace(stage / name, target)
    for name in set(os.listdir(dest)) - new:
        if name.startswith("."):
            continue
        path = dest / name
        if path.is_dir() and not path.is_symlink():
            shutil.rmtree(path)
        else:
            path.unlink()


def _exchange(a: Path, b: Path) -> bool:
    """Swap two directories in one step (Linux `renameat2(RENAME_EXCHANGE)`)."""
    if not sys.platform.startswith("linux"):
        return False
    try:
        import ctypes

        libc = ctypes.CDLL(None, use_errno=True)
        renameat2 = libc.renameat2
    except (OSError, AttributeError):
        return False
    at_fdcwd, rename_exchange = -100, 2
    renameat2.argtypes = [
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_uint,
    ]
    return renameat2(at_fdcwd, os.fsencode(a), at_fdcwd, os.fsencode(b), rename_exchange) == 0


def _clean_dead_stages(staging: Path) -> None:
    """Remove what writers that are no longer running left in the staging directory."""
    from barca._artifacts import _pid_alive

    for entry in staging.iterdir():
        pid = entry.name.split("-", 2)[1 if entry.name.startswith("old-") else 0]
        if pid.isdigit() and not _pid_alive(int(pid)):
            if entry.is_dir():
                shutil.rmtree(entry, ignore_errors=True)
            else:
                entry.unlink(missing_ok=True)


class _RemoteTarget:
    def __init__(self, prefix: str):
        self.shown = prefix
        self.root = prefix
        self.fs = _storage.get_fs(prefix)

    def _read_marker(self) -> dict | None:
        uri = f"{self.root}/{MARKER}"
        try:
            with self.fs.open(uri, "rb") as f:
                return json.loads(f.read())
        except FileNotFoundError:
            return None
        except ValueError as exc:
            raise SinkError(f"cannot read {self.shown}/{MARKER}: {exc}") from exc

    def _objects(self, under: str) -> list[str]:
        self.fs.invalidate_cache(under)
        try:
            found = self.fs.find(under)
        except FileNotFoundError:
            return []
        # Not the prefix itself, nor the empty "directory" objects some stores list.
        base = self._key(under)
        return sorted(o for o in found if o.rstrip("/") != base and not o.endswith("/"))

    def claim(self, asset: str, layout: dict) -> None:
        marker = self._read_marker()
        if marker is None:
            existing = self._objects(self.root)
            existing = [o for o in existing if not o.rsplit("/", 1)[-1].startswith(".")]
            if any(o.rsplit("/", 1)[-1] == MARKER for o in existing):
                # Another of the asset's keys claimed the prefix in between.
                marker = self._read_marker()
            elif existing:
                raise _refuse_foreign(self.shown, existing[0].rsplit("/", 1)[-1])
        if marker is not None:
            _check_owner(self.shown, marker, asset)
            if _same_layout(marker, asset, layout):
                return
        self.write_marker(_marker_body(asset, layout))

    def write_marker(self, body: dict) -> None:
        # One request (not a multi-part upload): several keys may claim the prefix at once.
        self.fs.pipe(f"{self.root}/{MARKER}", (json.dumps(body, indent=2) + "\n").encode())

    def new_stage(self, root: Path | None = None) -> Path:
        from barca._artifacts import _staging_dir

        stage = (root or _staging_dir()) / f"dataset-{uuid.uuid4().hex}"
        stage.mkdir(parents=True)
        return stage

    def drop_stage(self, stage: Path) -> None:
        shutil.rmtree(stage, ignore_errors=True)

    def swap_in(self, stage: Path, rel: str, marker_layout: dict | None) -> None:
        base = f"{self.root}/{rel}" if rel else self.root
        local, remote = [], []
        for path in sorted(p for p in stage.rglob("*") if p.is_file()):
            local.append(str(path))
            remote.append(f"{base}/{path.relative_to(stage).as_posix()}")
        new = {self._key(r) for r in remote}
        changed = [
            (src, dst)
            for src, dst in zip(local, remote, strict=True)
            if not _same_bytes(Path(src), dst)
        ]
        if changed:
            local, remote = map(list, zip(*changed, strict=True))
            sizes = [os.path.getsize(p) for p in local]
            blocked = sum(n > _storage.AZURE_SINGLE_PUT_MAX for n in sizes)
            options = _storage.upload_options(self.root, max(sizes), blocked)
            for dst in remote:
                _receipt(dst).unlink(missing_ok=True)
            self.fs.put(local, remote, **options)
            for src, dst in zip(local, remote, strict=True):
                _remember_upload(Path(src), dst)
        old = [o for o in self._objects(base) if self._key(o) not in new]
        old = [o for o in old if self._key(o) != self._key(f"{self.root}/{MARKER}")]
        if old:
            for obj in old:
                _receipt(f"{base}/{self._key(obj)[len(self._key(base)) + 1 :]}").unlink(
                    missing_ok=True
                )
            self.fs.rm(old)

    def _key(self, uri: str) -> str:
        """An object's path as `find` returns it (without the scheme)."""
        return self.fs._strip_protocol(uri).rstrip("/")

    def prune(self, asset: str, dims: list[str], keep: set[str], digest: str) -> dict:
        marker = self._read_marker()
        if marker is None:
            return {"removed": 0}
        _check_owner(self.shown, marker, asset)
        root = self._key(self.root)
        doomed = []
        keys = set()
        for obj in self._objects(self.root):
            rel = obj[len(root) :].lstrip("/")
            if rel == MARKER:
                continue
            parts = rel.split("/")
            levels = parts[: len(dims)]
            ok = len(parts) > len(dims) and all(
                p.startswith(f"{d}=") for p, d in zip(levels, dims, strict=False)
            )
            if not ok or "/".join(levels) not in keep:
                doomed.append(obj)
                keys.add("/".join(levels) if ok else rel)
        if doomed:
            for obj in doomed:
                _receipt(f"{self.root}/{self._key(obj)[len(root) + 1 :]}").unlink(missing_ok=True)
            self.fs.rm(doomed)
        self.write_marker({**marker, "keys_digest": digest})
        return {"removed": len(keys)}


# ─── File sinks, and every sink of a step ────────────────────────────────────


def _sink_dest(path: str, node_id: str) -> str:
    """Sink destination path, with a partition suffix injected before the
    extension for partitioned assets so partitions don't clobber each other
    (e.g. out.parquet → out_ticker_AAPL.parquet). A partition step's id is
    `<base>[<key>]`; the suffix comes from the bracketed key."""
    bracket = node_id.find("[")
    if bracket < 0:
        return path
    part = safe_node_id(node_id[bracket:])
    ext = _storage.suffix(path)
    if ext:
        return path[: -len(ext)] + part + ext
    return path + part


def _through_symlink(dest: str) -> str:
    """Where a sink is really written when its path is a symlink.

    A sink path is the user's: barca writes the file there and changes nothing else.
    `serialize` installs a file by renaming a temp file over its path, which would replace a
    symlink by a regular file. So the link is followed first: the file it points to is
    written (as `open(path, "w")` would do) and the link stays. A link to a directory then
    fails the sink like a directory does.
    """
    local = _storage.local_path_of(dest)
    if local is not None and os.path.islink(local):
        return os.path.realpath(local)
    return dest


def _partition_values(step: dict, node_id: str) -> dict[str, Any]:
    """The partition key of the step being written, by dimension name."""
    values = dict(step.get("partition") or {})
    values.update(step.get("direct_kwargs") or {})
    bracket = node_id.find("[")
    if bracket >= 0 and node_id.endswith("]"):
        for pair in node_id[bracket + 1 : -1].split(","):
            name, sep, value = pair.partition("=")
            if sep:
                values.setdefault(name, value)
    return values


def file_format(sink: dict, primary_fmt: str) -> str:
    """The format a file sink is written in: `serializer=`, else its path's extension, else
    the artifact's."""
    dest = sink.get("path", "")
    return sink.get("serializer") or FORMAT_OF_EXTENSION.get(_storage.suffix(dest)) or primary_fmt


def copies_artifact(sink: dict, primary_fmt: str) -> bool:
    """Whether a sink is written by copying the artifact's bytes (#1005): a file sink in the
    artifact's own format. Its bytes are then the artifact's, and the result is not encoded
    again (a returned DuckDB relation or lazy frame is not computed a second time)."""
    return not is_dataset(sink.get("path", "")) and file_format(sink, primary_fmt) == primary_fmt


def write_sink(
    result: Any,
    sink: dict,
    step: dict,
    node_id: str,
    primary_fmt: str,
    source: str | None = None,
) -> dict:
    """Write one `sink` of a step: a dataset (`write`) or one file at the sink's path.

    `source` is a local file holding this step's artifact bytes (in `primary_fmt`). A file
    sink in that format is a copy of it; any other sink encodes `result`. Without `source`
    every sink encodes `result`.
    """
    started = time.perf_counter()
    dest = sink.get("path", "")
    _guard(dest)
    if is_dataset(dest):
        base = node_id.split("[", 1)[0]
        outcome = write(result, sink, _partition_values(step, node_id), base)
        outcome["seconds"] = time.perf_counter() - started
        return _note_redirect(outcome, sink)
    fmt = file_format(sink, primary_fmt)
    if fmt not in ("json", "pickle", "parquet", "csv"):
        raise ValueError(
            f"sink serializer '{fmt}' is not supported yet (supported: json, pickle, parquet, csv)"
        )
    dest = _sink_dest(dest, node_id)
    final = _through_symlink(dest)
    _guard(final)
    if source is not None and fmt == primary_fmt:
        size = _publish_file(source, final)
    else:
        if fmt == "parquet" and resolve_format(result, fmt, warn=False) != "parquet":
            # An artifact may fall back to pickle (barca picks its file name), but a sink's
            # path is the user's promise to another system: never write pickle bytes there.
            raise ValueError(
                f"a {type(result).__name__} cannot be written as parquet; return a DataFrame, "
                "Arrow table or DuckDB relation, or sink it as json or pickle"
            )
        with tempfile.TemporaryDirectory() as directory:
            encoded = Path(directory) / ("value" + _storage.suffix(str(final)))
            serialize(result, encoded, fmt)
            size = _publish_file(encoded, final)
    return _note_redirect(
        {
            "path": str(dest),
            "status": "ok",
            "size_bytes": size,
            "seconds": time.perf_counter() - started,
        },
        sink,
    )


def _note_redirect(outcome: dict, sink: dict) -> dict:
    """Record on a sink's outcome the path its code declares, when the run redirected it."""
    if sink.get("declared"):
        outcome["redirected_from"] = sink["declared"]
    return outcome


def write_sinks(
    result: Any, step: dict, node_id: str, primary_fmt: str, source: str | None = None
) -> list[dict]:
    """Write each sink declared on the step (`write_sink`).

    Every sink is attempted. If any failed, the step fails with a `SinkError` naming each
    failed sink: a missing export must not pass unnoticed in automation.
    """
    outcomes = []
    failures = []
    for sink in step.get("sinks") or []:
        dest = sink.get("path", "")
        try:
            outcomes.append(write_sink(result, sink, step, node_id, primary_fmt, source))
        except Exception as exc:
            failures.append(f"sink {dest}: {type(exc).__name__}: {exc}")
    if failures:
        raise SinkError("; ".join(_storage.safe_error(f) for f in failures))
    return outcomes


# ─── Preparing: what a step does when the coordinator publishes its sinks ────


def staging_root() -> Path | None:
    """The run's sink staging directory, when the coordinator publishes the sinks."""
    root = os.environ.get(STAGING_ENV)
    return Path(root) if root else None


def _owner_pid(root: Path) -> int:
    """The coordinator's pid: the run's staging directory is `.../<pid>/sinks-<run id>`."""
    name = root.parent.name
    return int(name) if name.isdigit() else os.getpid()


# (when it was measured, bytes): the staging directory is not walked for every step.
_waiting: tuple[float, int] = (0.0, 0)


def staging_budget() -> int | None:
    """The most bytes of prepared sinks that may wait to be published, or None for no limit."""
    raw = os.environ.get(STAGING_BUDGET_ENV, "")
    return int(raw) if raw.isdigit() else None


def over_budget(root: Path) -> bool:
    """Whether more than the staging budget of prepared sinks waits to be published."""
    global _waiting
    budget = staging_budget()
    if budget is None:
        return False
    now = time.monotonic()
    if now - _waiting[0] >= 1.0:
        total = 0
        for directory, _dirs, files in os.walk(root):
            for name in files:
                try:
                    total += os.lstat(os.path.join(directory, name)).st_size
                except OSError:
                    pass
        _waiting = (now, total)
    return _waiting[1] > budget


def prepare_sink(
    result: Any,
    sink: dict,
    step: dict,
    node_id: str,
    primary_fmt: str,
    source: str | None,
    root: Path,
) -> dict:
    """Reduce one `sink` of a step to local files that only need to be moved to the sink's
    path: the outcome says where they are (`status: "prepared"`, `publish`), and the publisher
    does the rest (`publish_one`, which takes `publish` with the outcome's `sink`, `path` and
    `size_bytes` beside it).

    A file sink in its artifact's format is a hard link to the artifact's bytes (`source`,
    #1005); in another format the result is encoded to a staging file; a dataset key is
    written to a staging directory. What can fail here fails the step, as before: an
    unsupported format, a value that cannot be encoded, a missing partition column.
    """
    from barca._artifacts import _pin_file

    started = time.perf_counter()
    declared = sink.get("path", "")
    _guard(declared)
    if is_dataset(declared):
        base = node_id.split("[", 1)[0]
        staged = _stage(result, sink, _partition_values(step, node_id), base, root)
        outcome: dict = {
            "path": staged.where + "/",
            "size_bytes": staged.stats["bytes"],
            "files": staged.stats["files"],
            "publish": {
                "kind": "dataset",
                "staged": str(staged.stage),
                "prefix": _prefix(declared),
                "rel": staged.rel,
                "layout": staged.layout,
                "asset": staged.asset,
            },
        }
        warning = _size_warning(declared, staged.partition_by, staged.stats)
        if warning:
            outcome["warning"] = warning
    else:
        fmt = file_format(sink, primary_fmt)
        if fmt not in ("json", "pickle", "parquet", "csv"):
            raise ValueError(
                f"sink serializer '{fmt}' is not supported yet "
                "(supported: json, pickle, parquet, csv)"
            )
        root.mkdir(parents=True, exist_ok=True)
        staged_file = root / f"file-{uuid.uuid4().hex}{_storage.suffix(declared)}"
        if source is not None and fmt == primary_fmt:
            _pin_file(source, staged_file)
        else:
            if fmt == "parquet" and resolve_format(result, fmt, warn=False) != "parquet":
                raise ValueError(
                    f"a {type(result).__name__} cannot be written as parquet; return a "
                    "DataFrame, Arrow table or DuckDB relation, or sink it as json or pickle"
                )
            try:
                serialize(result, staged_file, fmt)
            except BaseException:
                staged_file.unlink(missing_ok=True)
                raise
        outcome = {
            "path": str(_sink_dest(declared, node_id)),
            "size_bytes": staged_file.stat().st_size,
            "publish": {"kind": "file", "staged": str(staged_file)},
        }
    outcome.update(sink=declared, status="prepared", seconds=time.perf_counter() - started)
    return _note_redirect(outcome, sink)


def discard_prepared(outcome: dict) -> None:
    """Remove what `prepare_sink` staged for a sink that will not be published."""
    publish = outcome.get("publish") or {}
    staged = publish.get("staged")
    if not staged:
        return
    if publish.get("kind") == "dataset":
        _target(publish["prefix"]).drop_stage(Path(staged))
    else:
        Path(staged).unlink(missing_ok=True)


def prepare_sinks(
    result: Any, step: dict, node_id: str, primary_fmt: str, source: str | None, root: Path
) -> list[dict]:
    """Prepare each sink declared on the step (`prepare_sink`).

    Every sink is attempted. If any cannot be prepared, the step fails with a `SinkError`
    naming each, and nothing of the step is published.
    """
    outcomes = []
    failures = []
    for sink in step.get("sinks") or []:
        dest = sink.get("path", "")
        try:
            outcomes.append(prepare_sink(result, sink, step, node_id, primary_fmt, source, root))
        except Exception as exc:
            failures.append(f"sink {dest}: {type(exc).__name__}: {exc}")
    if failures:
        for outcome in outcomes:
            discard_prepared(outcome)
        raise SinkError("; ".join(_storage.safe_error(f) for f in failures))
    return outcomes


# ─── Publishing: `python -m barca._sinks publish` ────────────────────────────

_claimed: set[tuple[str, str, str]] = set()
_claim_lock = threading.Lock()


def publish_one(item: dict) -> dict:
    """Move one prepared sink to its path: copy a file, or claim a dataset's prefix (once per
    prefix for this process) and swap the key in. Returns what the run records for the sink;
    never raises. The staged files are removed either way: a sink that failed is published
    again from its step's artifact (`republish`)."""
    started = time.perf_counter()
    answer = {key: item.get(key) for key in ("id", "node_id", "sink", "path")}
    try:
        if item.get("kind") == "duckdb_dataset":
            from barca import _duckdb

            declaration = item["declaration"]
            _guard(declaration["path"])
            try:
                result = _duckdb.connection().read_parquet(item["staged"], hive_partitioning=False)
                write(result, declaration, item["partition"], item["asset"])
            finally:
                Path(item["staged"]).unlink(missing_ok=True)
        elif item.get("kind") == "dataset":
            target = _target(item["prefix"])
            layout = item["layout"]
            stage = Path(item["staged"])
            try:
                claim = (item["prefix"], item["asset"], json.dumps(layout, sort_keys=True))
                with _claim_lock:
                    if claim not in _claimed:
                        target.claim(item["asset"], layout)
                        _claimed.add(claim)
                _crash_point()
                target.swap_in(stage, item["rel"], layout if not item["rel"] else None)
            finally:
                target.drop_stage(stage)
        else:
            try:
                final = _through_symlink(item["path"])
                _guard(final)
                _publish_file(item["staged"], final)
            finally:
                Path(item["staged"]).unlink(missing_ok=True)
        answer["status"] = "ok"
    except Exception as exc:
        answer["status"] = "failed"
        answer["error"] = _storage.safe_error(f"{type(exc).__name__}: {exc}")
    answer["seconds"] = time.perf_counter() - started
    return answer


def serve_publish(requests: Any, answers: Any) -> None:
    """Publish the prepared sinks named on `requests`, one JSON document per line, until it
    ends, writing one answer line per sink to `answers` as each is done."""
    # Imported here: `concurrent.futures` brings `logging` and `traceback`, and every worker
    # imports this module at start-up while only the publish helper runs this (#1253).
    from concurrent.futures import ThreadPoolExecutor

    small = ThreadPoolExecutor(max_workers=PUBLISH_CONCURRENCY, thread_name_prefix="barca-sink")
    large = ThreadPoolExecutor(max_workers=1, thread_name_prefix="barca-sink-large")
    lock = threading.Lock()

    def run(item: dict) -> None:
        answer = publish_one(item)
        with lock:
            answers.write(json.dumps(answer) + "\n")
            answers.flush()

    try:
        for line in requests:
            line = line.strip()
            if not line:
                continue
            item = json.loads(line)
            pool = small if int(item.get("size_bytes") or 0) <= SMALL_SINK_BYTES else large
            pool.submit(run, item)
    finally:
        small.shutdown(wait=True)
        large.shutdown(wait=True)


# ─── Pruning: `python -m barca._sinks prune` ─────────────────────────────────


def prune(request: dict) -> dict:
    """Delete the keys of each dataset that its asset no longer has.

    The request: ``{"datasets": [{"path", "asset", "dims", "keys": [[value, ...], ...],
    "digest"}]}``, keys in ``dims`` order. Answers ``{"datasets": [{"path", "removed"} or
    {"path", "error"}]}``.
    """
    out = []
    for ds in request.get("datasets", []):
        path = ds["path"]
        try:
            dims = list(ds["dims"])
            keep = {key_dir(dims, dict(zip(dims, k, strict=False))) for k in ds["keys"]}
            target = _target(_prefix(path))
            done = target.prune(ds["asset"], dims, keep, ds["digest"])
            out.append({"path": path, **done})
        except Exception as exc:
            out.append({"path": path, "error": _storage.safe_error(f"{type(exc).__name__}: {exc}")})
    return {"datasets": out}


# ─── Republishing: `python -m barca._sinks republish` ────────────────────────


def _cached_value(item: dict) -> Any:
    """The cached result of a step, read as the step's annotated return type."""
    from barca._artifacts import deserialize

    fmt = item["format"]
    if fmt == "pickle" and item.get("source_file"):
        # A pickled value may hold instances of the user's classes: import the module as the
        # worker does, so they resolve.
        from barca._source_import import load_pipeline_module

        load_pipeline_module(item["source_file"])
    frame_type = item.get("frame_type")
    if frame_type == "pyarrow_dataset":
        frame_type = "pyarrow"
    if fmt not in ("parquet", "csv"):
        return deserialize(item["path"], fmt)
    try:
        return deserialize(item["path"], fmt, frame_type=frame_type or "pandas")
    except ImportError:
        if frame_type:
            raise
        return deserialize(item["path"], fmt, frame_type="pyarrow")


def republish(request: dict) -> dict:
    """Write the sinks of cached steps from their cached artifacts (#662).

    The request: ``{"items": [{"node_id", "path", "format", "frame_type", "source_file",
    "partition", "sinks": [...]}]}``. Each sink is written as the worker writes it when the
    step runs. Answers ``{"items": [{"node_id", "sinks": [{"path"} | {"path", "error"}]}]}``
    (a dataset sink's size warning as ``warning``).
    """
    out = []
    for item in request.get("items", []):
        node_id = item["node_id"]
        sinks = item.get("sinks") or []
        step = {"sinks": sinks, "partition": item.get("partition") or {}}
        fmt = item["format"]
        local = _storage.local_path_of(item["path"])
        # A packed result (`_packs`) is a range of a pack, not a file to copy: its value is read.
        if local is not None and ".pack#" in str(local):
            local = None
        source = str(local) if local is not None else None
        try:
            # A sink in the artifact's format is a copy of the cached bytes (#1005); the value is
            # read only when some sink is written in another format, or as a dataset.
            needs_value = source is None or not all(copies_artifact(s, fmt) for s in sinks)
            if needs_value and item.get("copy_only"):
                raise SinkError("a handed-off pickle can only be copied to a pickle file")
            value = _cached_value(item) if needs_value else None
        except Exception as exc:
            why = _storage.safe_error(
                f"the cached result could not be read: {type(exc).__name__}: {exc}"
            )
            failed = [{"path": s["path"], "error": why} for s in sinks]
            out.append({"node_id": node_id, "sinks": failed})
            continue
        results = []
        for sink in sinks:
            try:
                outcome = write_sink(value, sink, step, node_id, fmt, source)
                done: dict = {"path": sink["path"]}
                if outcome.get("warning"):
                    done["warning"] = outcome["warning"]
                results.append(done)
            except Exception as exc:
                results.append(
                    {
                        "path": sink["path"],
                        "error": _storage.safe_error(f"{type(exc).__name__}: {exc}"),
                    }
                )
        out.append({"node_id": node_id, "sinks": results})
    return {"items": out}


def main(argv: list[str]) -> int:
    commands = {"prune": prune, "republish": republish}
    if len(argv) != 1 or argv[0] not in (*commands, "publish"):
        print(
            "usage: python -m barca._sinks prune|republish < request.json\n"
            "       python -m barca._sinks publish < requests.jsonl",
            file=sys.stderr,
        )
        return 2
    # Imported here: the worker imports this module for `write_sinks`, never the envelope.
    from barca import _helper

    if argv[0] == "publish":
        # A line protocol on stdout for the life of the process; stdin ends when the run has
        # no more sinks (or the coordinator is gone), and what was asked for is finished.
        serve_publish(sys.stdin, _helper.protocol_stdout())
        return 0

    request = _helper.stdin_request()
    # The answer is the only thing on stdout: what user code or a library prints goes to stderr.
    _helper.answer(lambda: commands[argv[0]](request))
    return 0


if __name__ == "__main__":
    # Run as the module `barca._sinks`, not as a second copy named `__main__`: what a test
    # (or `sitecustomize`) replaces on the module is then what runs here.
    from barca import _helper
    from barca import _sinks as module

    _helper.run(lambda: module.main(sys.argv[1:]))
