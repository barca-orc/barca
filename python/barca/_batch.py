"""Batched partitions (RFC-0013): one call of a step function computes several partition keys.

The coordinator leases the keys of one call to one worker together (an ``execute_batch``
message with a ``call``). The worker calls the function once, with:

- each partition parameter as the list of the call's keys, in key order;
- an input from a partitioned upstream (the same dimension) as a dict of key to that key's
  value, or, when annotated ``duckdb.DuckDBPyRelation``, ``polars.LazyFrame`` or
  ``pyarrow.dataset.Dataset``, as one lazy table over every key's artifact with the dimension
  as a column;
- a keyed ``partitions_from`` source's value as a dict of key to value;
- an unpartitioned input as the whole value, once.

It returns a dict of key to value, or a table with the dimension as a column, which is split
into one value per key. Each key is then written and reported on its own, so each keeps its
own artifact, run hash and materialization.

A key of a call with several dimensions is a tuple of its values, in the order of the
dimension names, sorted.
"""

from __future__ import annotations

import os
import threading
from collections.abc import Callable
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import Any


class Failed:
    """Return ``barca.Failed("reason")`` as one key's value from a batched step to fail that
    key alone: the other keys of the call succeed and are cached."""

    def __init__(self, reason: str = "") -> None:
        self.reason = str(reason)

    def __repr__(self) -> str:
        return f"Failed({self.reason!r})"


class BatchFailed(Exception):
    """A key that a batched call returned ``barca.Failed`` for, or no result for."""


LAZY_TYPES = ("duckdb", "polars_lazy", "pyarrow_dataset")


def key_dims(steps: list[dict]) -> list[str]:
    """The partition dimensions of a call's keys, sorted."""
    return sorted((steps[0].get("direct_kwargs") or {}).keys())


def key_of(step: dict, dims: list[str]):
    """The key a call's function sees for one of its steps: the value, or a tuple of values."""
    kw = step.get("direct_kwargs") or {}
    if len(dims) == 1:
        return kw[dims[0]]
    return tuple(kw[d] for d in dims)


def key_text(key, dims: list[str]) -> str:
    """``retailer=r7`` (or ``month=2026-10,retailer=r7``), for messages."""
    if len(dims) == 1:
        return f"{dims[0]}={key}"
    return ",".join(f"{d}={v}" for d, v in zip(dims, key, strict=False))


def _norm(key, dims: list[str]):
    """A returned key, matched to the call's keys by its string form (``1`` is ``"1"``)."""
    if len(dims) == 1:
        return str(key)
    if isinstance(key, tuple | list) and len(key) == len(dims):
        return tuple(str(v) for v in key)
    if isinstance(key, dict):
        try:
            return tuple(str(key[d]) for d in dims)
        except KeyError:
            return None
    return None


# The formats DuckDB reads as a table; a pickle artifact is not one.
class Keys:
    """The keys of one batched call."""

    __slots__ = ("dims", "keys", "texts")

    def __init__(self, dims: list[str], keys: list[Any], texts: list[str]) -> None:
        self.dims = dims  # the partition dimensions, sorted
        self.keys = keys  # what the function sees for each step: a value, or a tuple of values
        self.texts = texts  # `retailer=r7`, for messages

    @classmethod
    def of(cls, steps: list[dict]) -> Keys:
        dims = key_dims(steps)
        keys = [key_of(st, dims) for st in steps]
        return cls(dims, keys, [key_text(k, dims) for k in keys])


_TABULAR_FORMATS = ("parquet", "csv", "json")


def _tabular_format(path: str) -> str | None:
    from barca._artifacts import FORMAT_OF_EXTENSION

    fmt = FORMAT_OF_EXTENSION.get(Path(path).suffix)
    return fmt if fmt in _TABULAR_FORMATS else None


def _json_records(path: str) -> bool:
    """Whether a JSON artifact holds a list of records (it starts with `[`)."""
    from barca import _packs

    with _packs.open_binary(path) as f:
        head = f.read(64).lstrip()
    return head.startswith(b"[")


def _not_tabular(param: str, frame_type: str, key: str, path: str) -> TypeError:
    annotation = {
        "duckdb": "duckdb.DuckDBPyRelation",
        "polars_lazy": "polars.LazyFrame",
        "pyarrow_dataset": "pyarrow.dataset.Dataset",
    }[frame_type]
    return TypeError(
        f"the input '{param}' of a batched call is annotated {annotation}, a lazy table over "
        f"its keys' artifacts, which needs tabular artifacts (parquet, CSV, or a JSON list of "
        f"records); the artifact of {key} is not ({path}). Annotate it dict[str, T] to "
        f"receive each key's value instead."
    )


def lazy_table(param: str, frame_type: str, dims: list[str], keys: list, paths: list[str], texts):
    """One lazy table over ``paths`` (one artifact per key) with the column ``dim`` holding
    each row's key. Nothing is loaded until the table is queried."""
    formats = set()
    if any(".pack#" in p for p in paths):
        # DuckDB and polars read a JSON file by its path: a packed result is written out.
        from barca import _packs

        paths = [_packs.as_file(p) for p in paths]
    for i, (k, p) in enumerate(zip(texts, paths, strict=False)):
        fmt = _tabular_format(p)
        if fmt is None or (frame_type == "pyarrow_dataset" and fmt == "json"):
            raise _not_tabular(param, frame_type, k, p)
        if fmt == "json" and i == 0 and not _json_records(p):
            raise _not_tabular(param, frame_type, k, p)
        formats.add(fmt)
    if len(formats) > 1:
        raise TypeError(
            f"the input '{param}' of a batched call mixes artifact formats "
            f"({', '.join(sorted(formats))}); a lazy table reads one format"
        )
    fmt = formats.pop() if formats else "parquet"
    columns = {d: [str(k if len(dims) == 1 else k[i]) for k in keys] for i, d in enumerate(dims)}
    if frame_type == "duckdb":
        return _duckdb_table(param, fmt, columns, paths)
    if frame_type == "polars_lazy":
        return _polars_table(fmt, columns, paths)
    return _arrow_dataset(fmt, columns, paths)


# Views bound for the lazy duckdb inputs of the call in progress; dropped after it is written.
_bound: list[str] = []


def _duckdb_table(param: str, fmt: str, dimensions: dict, paths: list[str]):
    import pyarrow as pa

    from barca import _artifacts, _duckdb, _storage

    paths = [_artifacts.duckdb_remote_path(p) if _storage.is_remote(p) else p for p in paths]
    con = _duckdb.connection()
    mapping = f"__barca_keys_{param}"
    con.register(mapping, pa.table({"__barca_file": paths, **dimensions}))
    _bound.append(mapping)
    q = _duckdb._quote
    if fmt == "parquet":
        if len(paths) > 1 and any(_storage.is_remote(p) for p in paths):
            # DuckDB 1.x binds union_by_name files in parallel while create_view
            # holds the GIL. Python filesystem callbacks then deadlock, including
            # when this input is rebound by name or returned as a batch result.
            # Bind each file separately and let SQL align the schemas instead.
            scans = [con.read_parquet(p, filename=True).sql_query() for p in paths]
            reader = con.sql(" UNION ALL BY NAME ".join(f"({sql})" for sql in scans))
        else:
            reader = con.read_parquet(paths, filename=True, union_by_name=True)
    elif fmt == "csv":
        reader = con.read_csv(paths, filename=True, union_by_name=True, header=True)
    else:
        reader = con.read_json(paths, format="array", filename=True)
    source = f"__barca_files_{param}"
    reader.create_view(source, replace=True)
    _bound.append(source)
    columns = [c for c in reader.columns if c != "filename"]
    keep = ", ".join(f"f.{q(c)}" for c in columns if c not in dimensions)
    select = f"{keep}, " if keep else ""
    return con.sql(
        f"SELECT {select}{', '.join(f'm.{q(d)}' for d in dimensions)} "
        f"FROM {q(source)} f JOIN {q(mapping)} m "
        f"ON f.filename = m.__barca_file"
    )


def _polars_table(fmt: str, dimensions: dict, paths: list[str]):
    import polars as pl

    from barca import _artifacts, _storage

    mapping = pl.LazyFrame({"__barca_file": paths, **dimensions})
    if fmt == "parquet" and any(_storage.is_remote(p) for p in paths):
        lf = pl.concat(
            [
                _artifacts.deserialize(p, fmt, frame_type="polars_lazy").with_columns(
                    pl.lit(p).alias("__barca_file")
                )
                for p in paths
            ],
            how="diagonal_relaxed",
        )
    elif fmt == "parquet":
        lf = pl.scan_parquet(paths, include_file_paths="__barca_file")
    elif fmt == "csv":
        lf = pl.scan_csv(paths, include_file_paths="__barca_file")
    else:
        frames = []
        for p in paths:
            frames.append(pl.read_json(p).with_columns(pl.lit(p).alias("__barca_file")))
        lf = pl.concat(frames, how="diagonal_relaxed").lazy()
    present = lf.collect_schema().names()
    lf = lf.drop([d for d in dimensions if d in present])
    return lf.join(mapping, on="__barca_file", how="inner").drop("__barca_file")


def _arrow_dataset(fmt: str, dimensions: dict, paths: list[str]):
    import pyarrow as pa
    import pyarrow.dataset as ds
    import pyarrow.fs as pafs

    file_format = ds.ParquetFileFormat() if fmt == "parquet" else ds.CsvFileFormat()
    filesystem = pafs.LocalFileSystem()
    if paths:
        schema = ds.dataset(paths[0], format=file_format, filesystem=filesystem).schema
    else:
        schema = pa.schema([])
    for dim in dimensions:
        if dim not in schema.names:
            schema = schema.append(pa.field(dim, pa.string()))
    partitions = []
    for i in range(len(paths)):
        expression = ds.scalar(True)
        for dim, values in dimensions.items():
            expression = expression & (ds.field(dim) == pa.scalar(values[i]))
        partitions.append(expression)
    return ds.FileSystemDataset.from_paths(
        [str(Path(p).resolve()) for p in paths],
        schema=schema,
        format=file_format,
        filesystem=filesystem,
        partitions=partitions,
    )


def unbind() -> None:
    """Drop the views the call's lazy duckdb inputs bound (idempotent, never raises)."""
    if not _bound:
        return
    try:
        from barca import _duckdb

        con = _duckdb.connection()
    except Exception:
        _bound.clear()
        return
    for name in reversed(_bound):
        for kind in ("view", "table"):
            try:
                con.execute(f"drop {kind} if exists {name}")
            except Exception:
                pass
        try:
            con.unregister(name)
        except Exception:
            pass
    _bound.clear()


# ─── Outputs ────────────────────────────────────────────────────────────────


# Where the last `split` of this process spent its time, for the call's report (#1104):
# `copy_seconds` is DuckDB's partitioned write (a returned relation's own query runs in it),
# `reorder_seconds` the second pass over keys it could not leave sorted in one file,
# `reordered_keys` how many those were, `empty_keys` the keys it returned no rows for.
# `query_calls` is 1 when the result was a DuckDB relation, whose own query the copy ran
# (#1183); `duckdb_peak_bytes` the most memory DuckDB held during the split, as sampled, and
# `duckdb_memory_limit_bytes` its `memory_limit` then.
last_split: dict[str, float] = {}


class _EmptyTable:
    """One native empty table shared by the absent keys of a call."""

    def __init__(self, value: Any, path: Path):
        self.value = value
        self.path = path


def split(
    result,
    keys: list,
    dims: list[str],
    staging: Path,
    drop_extra: bool = False,
    sort_by: list[str] | None = None,
    profile: Path | None = None,
) -> dict:
    """What a batched call returned, as {normalized key: value}. A missing key is absent; an
    extra key, or a result that is neither a dict nor a table with the dimension columns, is a
    ``TypeError``/``ValueError`` for the whole call. With ``drop_extra``
    (``extra_keys="drop"``, #668) what was returned for keys outside the call is left out
    instead, with a warning that says how many keys.

    Native tables with string/integer dimensions use native per-key views; contiguous
    runs share value buffers. Other Arrow/Polars tables and a DuckDB relation use DuckDB
    with
    ``COPY ... PARTITION_BY`` into ``staging``: such a key's value is ``("parquet", [files])``.
    Rows are grouped by partition key only. ``sort_by`` (the step's ``sort_by=``, #1184)
    additionally orders rows within each key when given. ``profile`` is a file DuckDB's
    JSON profile of that copy is written to, or native split metadata (#1183).
    """
    last_split.clear()
    wanted = {_norm(k, dims): k for k in keys}
    if isinstance(result, dict):
        out = {}
        extra = []
        for k, v in result.items():
            n = _norm(k, dims)
            if n not in wanted:
                extra.append(n)
                continue
            out[n] = v
        _outside(extra, wanted, dims, drop_extra, "a result")
        return out
    from barca._artifacts import dataframe_library

    kind = dataframe_library(result)
    if kind is None:
        raise TypeError(
            f"a batched step returns a dict of key to value, or a table with the column"
            f"{'s' if len(dims) > 1 else ''} {', '.join(dims)}; it returned "
            f"{type(result).__name__}"
        )
    columns = _columns(result, kind)
    missing = [d for d in dims if d not in columns]
    if missing:
        raise ValueError(
            f"the table a batched step returns is split into keys by the column"
            f"{'s' if len(dims) > 1 else ''} {', '.join(dims)}, and it has no column "
            f"{', '.join(missing)} (its columns: {', '.join(columns)})"
        )
    if (
        kind in ("pandas", "polars", "pyarrow")
        and (kind == "pandas" or not sort_by)
        and (kind != "pandas" or profile is None)
    ):
        from barca._batch_slices import split_table

        if kind == "polars" and type(result).__name__ == "LazyFrame":
            result = result.collect()
        sliced = split_table(result, kind, dims)
        if sliced is not None:
            extra = [key for key in sliced.values if key not in wanted]
            _outside(extra, wanted, dims, drop_extra, "rows")
            out = {key: value for key, value in sliced.values.items() if key in wanted}
            empty_count = len(wanted) - len(out)
            if empty_count:
                staging.mkdir(parents=True, exist_ok=True)
                empty = _EmptyTable(sliced.empty, staging / "__empty.parquet")
                for key in wanted:
                    out.setdefault(key, empty)
            last_split.update(
                copy_seconds=0.0,
                reorder_seconds=0.0,
                reordered_keys=0,
                empty_keys=empty_count,
                query_calls=0,
            )
            if profile is not None:
                import json

                profile.parent.mkdir(parents=True, exist_ok=True)
                profile.write_text(
                    json.dumps(
                        {
                            "backend": "native_table_slices",
                            "library": kind,
                            "rows": len(result),
                            "keys": len(wanted),
                            "empty_keys": empty_count,
                            "value_buffers_copied": sliced.copied,
                        },
                        indent=2,
                    )
                )
            return out
    if kind == "pandas":
        return _split_pandas(result, dims, wanted, drop_extra)
    if sort_by:
        absent = [c for c in sort_by if c not in columns]
        if absent:
            raise ValueError(
                f"sort_by= names the column{'s' if len(absent) > 1 else ''} "
                f"{', '.join(absent)}, which the table the batched step returned does not have "
                f"(its columns: {', '.join(columns)})"
            )
    return _split_duckdb(result, kind, dims, wanted, staging, drop_extra, sort_by, profile)


def _columns(value, kind: str) -> list[str]:
    if kind == "pandas":
        return [str(c) for c in value.columns]
    if kind == "polars":
        if type(value).__name__ == "LazyFrame":
            return list(value.collect_schema().names())
        return list(value.columns)
    if kind == "pyarrow":
        return list(value.schema.names)
    return list(value.columns)


# How many keys an error or warning about keys outside a call names before it counts the rest.
_KEYS_SHOWN = 10


def _some(keys: list, dims: list[str]) -> str:
    """Up to `_KEYS_SHOWN` of `keys` (normalized), then how many more."""
    shown = ", ".join(key_text(k, dims) for k in keys[:_KEYS_SHOWN])
    more = len(keys) - _KEYS_SHOWN
    return f"{shown} and {more} more" if more > 0 else shown


def _outside(extra: list, wanted: dict, dims: list[str], drop: bool, what: str) -> None:
    """Keys a batched call returned `what` for that are not its own (#668): an error that
    names them and the call's keys, or with `drop` a warning that they were left out."""
    if not extra:
        return
    extra = sorted(set(extra), key=str)
    n = len(extra)
    named = f"{n} key{'s' if n != 1 else ''} that {'are' if n != 1 else 'is'} not in the call"
    own = f"the call's {len(wanted)} key{'s' if len(wanted) != 1 else ''}: "
    own += _some(list(wanted), dims)
    if drop:
        import sys

        print(
            f"[barca] warning: the batched call returned {what} for {named} "
            f'({_some(extra, dims)}); left out (extra_keys="drop"). {own[0].upper()}{own[1:]}',
            file=sys.stderr,
            flush=True,
        )
        return
    raise ValueError(
        f"the batched call returned {what} for {named}: {_some(extra, dims)}. "
        f"{own[0].upper()}{own[1:]}. Return only the call's keys (filter the input by them), or "
        f'declare extra_keys="drop" to leave the others out'
    )


def _split_pandas(df, dims: list[str], wanted: dict, drop_extra: bool = False) -> dict:
    out = {}
    extra = []
    by = dims[0] if len(dims) == 1 else dims
    for value, part in df.groupby(by, sort=False, dropna=False):
        values = value if isinstance(value, tuple) else (value,)
        n = _norm(values[0] if len(dims) == 1 else values, dims)
        if n not in wanted:
            extra.append(n)
            continue
        out[n] = part.reset_index(drop=True)
    _outside(extra, wanted, dims, drop_extra, "rows")
    for n in wanted:
        if n not in out:
            out[n] = df.iloc[0:0].reset_index(drop=True)
    return out


def _native_order(dtype) -> bool:
    """Whether DuckDB 2's partition writer can sort a column of this type (it crashes on
    BIT and BIGNUM, also nested in a list, struct, map or union)."""
    if dtype.id in ("bit", "bignum", "varint"):
        return False
    if dtype.id in ("list", "array", "struct", "map", "union"):
        return all(_native_order(child) for _, child in dtype.children if hasattr(child, "id"))
    return True


@contextmanager
def _without_statistics_propagation(con):
    """DuckDB 2's Parquet writer marks a column REQUIRED when plan statistics prove it has no
    nulls, and a key's statistics differ between its single-file and multi-file writes. The
    same ordered rows should have consistent metadata, so no write of the split sees them."""
    before = con.execute("SELECT current_setting('disabled_optimizers')").fetchall()[0][0]
    disabled = [item for item in before.split(",") if item]
    if "statistics_propagation" in disabled:
        yield
        return
    con.execute("SET disabled_optimizers = ?", [",".join([*disabled, "statistics_propagation"])])
    try:
        yield
    finally:
        con.execute("SET disabled_optimizers = ?", [before])


_BYTE_UNITS = {
    "bytes": 1,
    "kb": 10**3,
    "mb": 10**6,
    "gb": 10**9,
    "tb": 10**12,
    "kib": 2**10,
    "mib": 2**20,
    "gib": 2**30,
    "tib": 2**40,
}


def _memory_limit_bytes(con) -> int | None:
    """DuckDB's `memory_limit` on `con` in bytes (it reads as text, `768.0 MiB`)."""
    try:
        text = con.execute("SELECT current_setting('memory_limit')").fetchall()[0][0]
        number, _, unit = str(text).strip().partition(" ")
        return int(float(number) * _BYTE_UNITS[unit.strip().lower() or "bytes"])
    except Exception:
        return None


class _MemorySampler:
    """The most memory DuckDB's buffer manager held while the block ran (#1183), read from
    `duckdb_memory()` on a second cursor several times a second: a sample, so a peak shorter
    than the interval can be missed. Left in `last_split`, unless it could not be read at all."""

    INTERVAL = 0.1

    def __init__(self, con):
        self.peak: int | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        try:
            self._cursor = con.cursor()
        except Exception:
            self._cursor = None

    def _sample(self) -> bool:
        if self._cursor is None:
            return False
        try:
            used = self._cursor.execute(
                "SELECT coalesce(sum(memory_usage_bytes), 0) FROM duckdb_memory()"
            ).fetchall()[0][0]
        except Exception:
            return False
        self.peak = max(self.peak or 0, int(used))
        return True

    def _run(self) -> None:
        while not self._stop.wait(self.INTERVAL):
            if not self._sample():
                return

    def __enter__(self):
        if self._sample():
            self._thread = threading.Thread(target=self._run, name="barca-memory", daemon=True)
            self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
            self._sample()
        if self.peak is not None:
            last_split["duckdb_peak_bytes"] = self.peak
        if self._cursor is not None:
            try:
                self._cursor.close()
            except Exception:
                pass


@contextmanager
def _profiled(con, path: Path | None):
    """Have DuckDB write its JSON profile of the statements in the block to `path` (#1183):
    the plan as run, with each operator's time and rows. Nothing when `path` is None."""
    if path is None:
        yield
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    escaped = str(path).replace("'", "''")
    con.execute("SET enable_profiling = 'json'")
    con.execute(f"SET profiling_output = '{escaped}'")
    try:
        yield
    finally:
        try:
            con.execute("RESET enable_profiling")
            con.execute("RESET profiling_output")
        except Exception:
            pass


def _split_duckdb(
    value,
    kind: str,
    dims: list[str],
    wanted: dict,
    staging: Path,
    drop_extra: bool = False,
    sort_by: list[str] | None = None,
    profile: Path | None = None,
) -> dict:
    """Stream a table into one parquet file per key with DuckDB's ``COPY ... PARTITION_BY``."""
    import shutil
    from urllib.parse import unquote

    import duckdb

    from barca import _duckdb

    con = _duckdb.connection()
    q = _duckdb._quote
    name = "__barca_batch_result"
    if kind == "duckdb":
        rel = value
    else:
        if kind == "polars" and type(value).__name__ == "LazyFrame":
            value = value.collect()
        rel = con.from_arrow(value.to_arrow() if kind == "polars" else value)
    rel.create_view(name, replace=True)
    try:
        shutil.rmtree(staging, ignore_errors=True)
        staging.mkdir(parents=True, exist_ok=True)
        dim_list = ", ".join(q(d) for d in dims)
        # Group by key without sorting value columns by default. An explicit sort_by
        # retains per-key ordering: DuckDB 2 can do it during COPY, while older writers
        # and multi-file keys need the existing rewrite pass.
        native = int(duckdb.__version__.split(".")[0]) >= 2 and all(map(_native_order, rel.types))
        sort_list = ", ".join(q(c) for c in (sort_by or []))
        order_by = f", ORDER_BY ({sort_list})" if native and sort_by else ""
        import time

        last_split["query_calls"] = 1 if kind == "duckdb" else 0
        limit = _memory_limit_bytes(con)
        if limit is not None:
            last_split["duckdb_memory_limit_bytes"] = limit
        with ExitStack() as stack:
            if native:
                stack.enter_context(_without_statistics_propagation(con))
            stack.enter_context(_MemorySampler(con))
            copy_start = time.perf_counter()
            with _profiled(con, profile):
                con.execute(
                    f"COPY (SELECT * FROM {q(name)} ORDER BY {dim_list}) TO '{staging}' "
                    f"(FORMAT parquet, PARTITION_BY ({dim_list}), WRITE_PARTITION_COLUMNS true, "
                    f"OVERWRITE_OR_IGNORE true{order_by})"
                )
            last_split["copy_seconds"] = time.perf_counter() - copy_start
            reorder_seconds, reordered = 0.0, 0
            empty = None
            out: dict = {}
            extra = []
            for root, _dirs, files in os.walk(staging):
                parquet = sorted(f for f in files if f.endswith(".parquet"))
                if not parquet:
                    continue
                rel_dir = Path(root).relative_to(staging)
                values = {}
                for part in rel_dir.parts:
                    d, _, v = part.partition("=")
                    values[unquote(d)] = unquote(v)
                if len(dims) == 1:
                    n = values.get(dims[0])
                    if n is None:
                        raise ValueError(
                            f"the batched call returned rows with no {dims[0]} (null); every row "
                            f"needs a key"
                        )
                else:
                    n = tuple(values.get(d) for d in dims)
                if n not in wanted:
                    extra.append(n)
                    continue
                paths = [str(Path(root) / f) for f in parquet]
                if sort_by and (not native or len(paths) > 1):
                    reorder_start = time.perf_counter()
                    ordered = str(Path(root) / "__ordered.parquet")
                    con.read_parquet(paths, hive_partitioning=False).order(sort_list).write_parquet(
                        ordered
                    )
                    for path in paths:
                        os.remove(path)
                    paths = [ordered]
                    reorder_seconds += time.perf_counter() - reorder_start
                    reordered += 1
                out[n] = ("parquet", paths)
            _outside(extra, wanted, dims, drop_extra, "rows")
            last_split["reorder_seconds"] = reorder_seconds
            last_split["reordered_keys"] = reordered
            last_split["empty_keys"] = len(wanted) - len(out)
            if len(out) < len(wanted):
                # A key with no rows: an empty table with the schema.
                empty = staging / "__empty.parquet"
                con.execute(f"COPY (SELECT * FROM {q(name)} LIMIT 0) TO '{empty}' (FORMAT parquet)")
                for n in wanted:
                    out.setdefault(n, ("parquet", [str(empty)]))
            return out
    finally:
        try:
            con.execute(f"drop view if exists {q(name)}")
        except Exception:
            pass


# ─── Writing each key ───────────────────────────────────────────────────────


def is_empty_key(value: Any) -> bool:
    """Whether `split` gave this key the call's one empty table (the key had no rows)."""
    return isinstance(value, _EmptyTable) or (
        isinstance(value, tuple)
        and len(value) == 2
        and value[0] == "parquet"
        and len(value[1]) == 1
        and Path(value[1][0]).name == "__empty.parquet"
    )


def _encode_empty(empty: str | _EmptyTable) -> tuple[str, int, str]:
    """Encode the call's empty table once, with its native artifact writer."""
    from barca._artifacts import serialize_hashed

    if isinstance(empty, _EmptyTable):
        value, path = empty.value, empty.path
    else:
        import duckdb

        value, path = duckdb.read_parquet([empty]), Path(empty)
    encoded = str(path.with_name("__empty-encoded.parquet"))
    size, digest = serialize_hashed(value, encoded, "parquet")
    return encoded, size, digest


def key_result(value: Any, explicit: str | None) -> tuple[Any, str | None]:
    """One key's value as `split` left it: the value itself, or, for a key DuckDB wrote to
    parquet, `(None, file)` when that file can be installed as the artifact as it is, else a
    relation over the files."""
    if isinstance(value, _EmptyTable):
        return value.value, None
    if not (isinstance(value, tuple) and len(value) == 2 and value[0] == "parquet"):
        return value, None
    files = value[1]
    if (
        len(files) == 1
        and Path(files[0]).name != "__empty.parquet"
        and explicit in (None, "parquet")
    ):
        return None, files[0]
    import duckdb

    return duckdb.read_parquet(files), None


def write_keys(
    batch: Keys,
    steps: list[dict],
    values: dict,
    explicit: str | None,
    write: Callable[..., Any],
    elapsed: float,
    *,
    at: Any,
    reported: set[str],
) -> None:
    """Write and report each key of a call that ran, on its own: `values` is what `split` made
    of the call's result, `explicit` the step's declared serializer.

    `write(step, value, prewritten[, facts])` writes one key's artifact, reports it and
    returns the artifact (the worker's `_materialize`). A call's keys with no rows all hold
    the same empty table: it is encoded once per call, and each of them gets a copy of those
    bytes with their size, hash and row count, which are not read again (#1104, #1192). A
    key the call returned `barca.Failed` or nothing for, or whose write fails, is reported
    as that key's error, and the keys after it are still written: the worker goes on. A
    failure that leaves duckdb's database invalidated is raised on instead: it is the
    worker's, and the keys left would all fail on it. `elapsed` is each key's share of the
    call's time. Every key dealt with is added to `reported`, and `at.phase` is kept at where
    the key in hand is, so that whoever catches what this lets through (an interrupt, a
    socket that is gone) knows which
    keys are left and where the call was.
    """
    import shutil

    from barca import _duckdb, _failure, _runtime

    # The call's empty table as an artifact encodes it: (file, size, SHA-256), made for the
    # first key with no rows.
    empty_encoded: tuple[str, int, str] | None = None
    copies = 0
    empty_left = sum(is_empty_key(values.get(_norm(key, batch.dims))) for key in batch.keys)
    for k, text, st in zip(batch.keys, batch.texts, steps, strict=True):
        node_id = st["node_id"]
        n_key = _norm(k, batch.dims)
        # The call's own failure of this key (`barca.Failed`) is the step's.
        at.phase = _failure.SPLIT_OUTPUT
        try:
            if n_key not in values:
                raise BatchFailed(f"batch returned no result for {text}")
            value = values[n_key]
            if isinstance(value, Failed):
                at.phase = _failure.USER_CODE
                raise BatchFailed(value.reason or f"{text} failed")
            facts = None
            if is_empty_key(value) and explicit in (None, "parquet"):
                at.phase = _failure.WRITE_OUTPUT
                empty_path = value.path if isinstance(value, _EmptyTable) else Path(value[1][0])
                if empty_encoded is None:
                    empty_encoded = _encode_empty(
                        value if isinstance(value, _EmptyTable) else str(empty_path)
                    )
                    # The native path has no source file. A DuckDB empty file is no longer
                    # needed once its one artifact encoding has finished.
                    empty_path.unlink(missing_ok=True)
                # The encoded bytes, installed as this key's artifact.
                copies += 1
                prewritten = str(empty_path.with_name(f"__empty-{copies}.parquet"))
                shutil.copyfile(empty_encoded[0], prewritten)
                empty_left -= 1
                if empty_left == 0:
                    # The last report can stop the worker before its call cleanup runs.
                    Path(empty_encoded[0]).unlink()
                facts = (empty_encoded[1], empty_encoded[2], 0)
                value = None
            else:
                value, prewritten = key_result(value, explicit)
            at.phase = _failure.WRITE_OUTPUT
            if facts is None:
                write(st, value, prewritten)
            else:
                write(st, value, prewritten, facts)
            reported.add(node_id)
        except (BrokenPipeError, ConnectionResetError):
            raise
        except Exception as exc:
            if _duckdb.invalidated(exc):
                # Not this key's failure: no later key can be written on this database
                # either. Raised on, so the runner reports this key and the ones left and
                # the worker stops (#1083).
                raise
            reported.add(node_id)
            if at.phase == _failure.WRITE_OUTPUT:
                at.phase = _failure.output_phase(exc)
            if isinstance(exc, BatchFailed):
                error_type, traceback = "BatchKeyFailed", ""
            else:
                error_type, traceback = type(exc).__name__, _failure.traceback_for(exc, at.phase)
            _runtime.emit_step_error(
                node_id=node_id,
                error_type=error_type,
                message=str(exc),
                traceback=traceback,
                elapsed=elapsed,
                worker_continues=True,
                phase=at.phase,
            )
