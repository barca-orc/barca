"""Artifact serialization for Barca — format detection, read/write, path management.

Supports three formats:
  - json:    dicts, lists, primitives (stdlib json)
  - pickle:  arbitrary Python objects (stdlib pickle, protocol 5)
  - parquet: pandas/polars DataFrames, pyarrow Tables, duckdb relations (requires pyarrow)

Destinations may be local paths or remote URIs (abfss://, s3://, gs://, ...
— see barca._storage). Every write is staged through a local temp file and
then finalized with an atomic os.replace (local) or a chunked upload
(remote), so serialized payloads are never buffered fully in memory and a
crash mid-write never leaves a partial artifact at the destination.
"""

import errno
import hashlib
import json
import os
import pickle
import re
import shutil
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from barca import _duckdb, _storage

# The one map from an artifact file's extension to its format (the extension table in
# specs/interfaces/artifact-formats.md; a test keeps Rust's `artifact_format::FORMAT_OF_EXTENSION`
# equal to it).
FORMAT_OF_EXTENSION = {
    ".json": "json",
    ".pkl": "pickle",
    ".pickle": "pickle",
    ".parquet": "parquet",
    ".csv": "csv",
}
# The extension an artifact of each format is written with (`.pickle` is only ever read).
_FORMAT_EXTENSIONS = {
    "json": ".json",
    "pickle": ".pkl",
    "parquet": ".parquet",
    "csv": ".csv",
}

# Staging area for remote uploads/downloads. Deliberately on project disk
# rather than the system tempdir: /tmp is commonly tmpfs on Linux, which
# would put multi-hundred-MB payloads back in RAM.
_STAGING_DIR = ".barca/staging"


def dataframe_library(value: Any) -> str | None:
    """Which dataframe library `value` belongs to, without importing any of them.

    Returns "pandas", "polars" (a DataFrame or LazyFrame), "pyarrow" (a Table), "duckdb" (a
    relation), or None for anything that is not a frame. Matching is by type/module name so
    none of these libraries has to be importable here.
    """
    type_name = type(value).__name__
    module = type(value).__module__ or ""

    if type_name in ("DataFrame", "LazyFrame"):
        if module.startswith("pandas"):
            return "pandas"
        if module.startswith("polars"):
            return "polars"
    if type_name == "Table" and module.startswith("pyarrow"):
        return "pyarrow"
    # The relation class lives in the `_duckdb` extension module.
    if type_name == "DuckDBPyRelation" and module.lstrip("_").startswith("duckdb"):
        return "duckdb"
    return None


def sort_rows(value: Any, sort_by: list[str]) -> Any:
    """A table a step returned, with its rows sorted by the step's ``sort_by=`` columns
    (#1294). Anything that is not a table (a list, a dict, a scalar) is returned as it is: its
    order is the step's.

    Each library sorts its own table, so the artifact is written by the same writer and with
    the same schema as without ``sort_by=``. Ascending, nulls last, and stable where the
    library offers it. Rows that are equal in every named column keep no promised order: the
    columns are the step's promise of a total order, as for a batched call (``_batch.split``).

    A DuckDB relation and a Polars LazyFrame stay lazy: the sort runs when the artifact is
    written, inside the engine and under its memory limit, never in Python.
    """
    kind = dataframe_library(value)
    if kind is None:
        return value
    if kind == "pandas":
        columns = [str(c) for c in value.columns]
    elif kind == "polars":
        lazy = type(value).__name__ == "LazyFrame"
        columns = list(value.collect_schema().names() if lazy else value.columns)
    elif kind == "pyarrow":
        columns = list(value.column_names)
    else:
        columns = list(value.columns)
    absent = [c for c in sort_by if c not in columns]
    if absent:
        raise ValueError(
            f"sort_by= names the column{'s' if len(absent) > 1 else ''} "
            f"{', '.join(absent)}, which the table the step returned does not have "
            f"(its columns: {', '.join(columns)})"
        )
    if kind == "duckdb":
        from barca._duckdb import _quote

        # Spelled out: the session's `default_order` and `default_null_order` do not apply.
        return value.order(", ".join(f"{_quote(c)} ASC NULLS LAST" for c in sort_by))
    if kind == "polars":
        return value.sort(sort_by, nulls_last=True, maintain_order=True)
    if kind == "pyarrow":
        try:
            return value.sort_by([(c, "ascending") for c in sort_by])
        except Exception as exc:
            # Arrow sorts no nested column (a list, a struct, a map); DuckDB and polars do.
            raise TypeError(
                f"sort_by= cannot sort this pyarrow table by {', '.join(sort_by)}: {exc}"
            ) from exc
    by = [c for c in value.columns if str(c) in sort_by]
    by.sort(key=lambda c: sort_by.index(str(c)))
    # A default index is renumbered, so it is still written as a range and not as a column.
    plain = type(value.index).__name__ == "RangeIndex" and value.index.name is None
    return value.sort_values(by=by, kind="stable", na_position="last", ignore_index=plain)


def detect_format(value: Any, explicit: str | None = None) -> str:
    """Auto-detect the best serialization format for a value.

    Priority:
      1. Explicit override (if provided)
      2. pandas/polars DataFrame, pyarrow Table, duckdb relation → parquet
      3. JSON-serializable → json
      4. Fallback → pickle
    """
    if explicit is not None:
        return explicit

    # Check for frame types without requiring the imports at module level.
    if dataframe_library(value) is not None:
        return "parquet"

    # Try JSON — must succeed without default=str to be considered safe.
    if _is_json_serializable(value):
        return "json"

    return "pickle"


def resolve_format(value: Any, fmt: str, warn: bool = True) -> str:
    """Downgrade parquet to pickle when the value has no parquet writer.

    Must be called before computing the artifact path so the extension,
    the receipt, and the bytes on disk all agree.
    """
    if fmt != "parquet":
        return fmt
    if dataframe_library(value) is not None or hasattr(value, "to_parquet"):
        return fmt

    if warn:
        import sys

        print(
            f"[barca] warning: parquet format requested but value is "
            f"{type(value).__name__}, falling back to pickle",
            file=sys.stderr,
        )
    return "pickle"


def _is_json_serializable(value: Any) -> bool:
    """Check if a value can be losslessly serialized as JSON."""
    try:
        json.dumps(value)
        return True
    except (TypeError, ValueError, OverflowError):
        return False


def _staging_dir() -> Path:
    """This process's staging directory, ``.barca/staging/{pid}/``.

    One directory per process: workers start and stop throughout a run, and a shared
    directory would let one worker's cleanup remove a file another is still using.
    """
    d = Path(_STAGING_DIR) / str(os.getpid())
    d.mkdir(parents=True, exist_ok=True)
    return d


def batch_staging(art_dir: str, call_id: str) -> Path:
    """Where one batched call's keys are split to before they are installed (RFC-0013):
    ``<artifact dir>/.batch-<pid>-<call id>/``, or under ``.barca/`` when the artifact
    directory is a remote store. Removed when the call ends, whichever way."""
    root = Path(art_dir) if not _storage.is_remote(art_dir) else Path(".barca")
    return root / f".batch-{os.getpid()}-{call_id}"


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except OSError:
        return True  # exists, owned by someone else
    return True


# Loose temp files directly in .barca/staging/ come from versions that shared one directory.
# They have no owner to check, so only ones old enough to be abandoned are removed.
_LEGACY_TEMP_MAX_AGE_SECONDS = 3600


def clean_staging() -> None:
    """Best-effort removal of temp files left by workers that are no longer running.

    Removes the staging directories of dead processes and never touches a live one's: its
    owner may be in the middle of an upload or download.
    """
    root = Path(_STAGING_DIR)
    if not root.is_dir():
        return
    now = time.time()
    for entry in root.iterdir():
        try:
            if entry.is_dir():
                if not entry.name.isdigit() or _pid_alive(int(entry.name)):
                    continue
                # A dataset sink stages a directory per write (`barca._sinks`).
                shutil.rmtree(entry)
            elif entry.suffix == ".tmp":
                if now - entry.stat().st_mtime > _LEGACY_TEMP_MAX_AGE_SECONDS:
                    entry.unlink()
        except OSError:
            pass


# Frame types whose value reads its parquet file when queried, not when it is loaded.
LAZY_FRAME_TYPES = frozenset({"duckdb", "polars_lazy", "pyarrow_dataset"})

# Range-read filesystems registered on barca's duckdb connection, by protocol name.
_duckdb_registered: dict[str, Any] = {}
_duckdb_register_lock = threading.Lock()


def _make_temp(directory: Path, prefix: str = "stage-") -> Path:
    fd, name = _storage.mkstemp_in(directory, prefix)
    os.close(fd)
    return Path(name)


@contextmanager
def _staged_write(dest: "Path | str"):
    """Yield a local temp path to write into; finalize to dest on success.

    Local dest: temp file in the destination directory (guarantees same
    filesystem), atomic os.replace on success. Remote dest: temp file in
    .barca/staging/, chunked upload on success. Either way the temp file is
    removed on failure and the destination is never left partially written.
    """
    if _storage.is_remote(dest):
        tmp = _make_temp(_staging_dir())
        try:
            yield tmp
            _storage.put_file(tmp, str(dest))
        finally:
            tmp.unlink(missing_ok=True)
    else:
        dest = Path(dest)
        tmp = _make_temp(dest.parent, prefix=f".{dest.name}.")
        try:
            yield tmp
            os.replace(tmp, dest)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise


def serialize(value: Any, path: "Path | str", fmt: str) -> int:
    """Write value to path (local or remote URI) in the given format.

    Returns size in bytes. The caller is responsible for having resolved
    the format first (see resolve_format) so path and fmt agree.
    """
    return _serialize(value, path, fmt, want_hash=False)[0]


def serialize_hashed(value: Any, path: "Path | str", fmt: str) -> tuple[int, str]:
    """Like serialize, and also return the SHA-256 (hex) of the bytes written.

    Used for sensors: the coordinator folds the hash of a sensor's output into the run hash of
    every asset that reads it, so a changed output re-runs them.
    """
    size, digest = _serialize(value, path, fmt, want_hash=True)
    assert digest is not None
    return size, digest


def copy_file(source: "str | Path", dest: "Path | str") -> int:
    """Install a copy of the local file `source` at `dest` (local path or remote URI) and
    return its size: what a file sink in its artifact's format writes (#1005).

    Local: copied beside `dest` and renamed over it, so a reader sees the old file or the new
    one, as `serialize` does. Remote: one upload, an atomic put of one object.
    """
    if _storage.is_remote(dest):
        _storage.put_file(source, str(dest))
        return os.path.getsize(source)
    with _staged_write(dest) as tmp:
        shutil.copyfile(source, tmp)
        size = tmp.stat().st_size
    return size


def _pin_file(source: "str | Path", snapshot: Path) -> None:
    """Keep atomically published bytes alive; copy only when linking is unavailable."""
    snapshot.unlink(missing_ok=True)
    try:
        os.link(source, snapshot)
    except OSError:
        # The caller still owns the serializer's staging file. Cross-filesystem
        # artifact layouts cannot hard-link it; copy that stable source instead.
        shutil.copyfile(source, snapshot)


def serialize_for_upload(
    value: Any, path: "Path | str", fmt: str, prefix: str, *, want_hash: bool
) -> tuple[int, str | None, str]:
    """Pin this producer's staged bytes before publishing the reusable artifact path.

    The run coordinator owns the snapshot's lifetime, through confirmed upload,
    cancellation or failure. Its PID staging directory also permits crash cleanup.
    """
    prefix_path = Path(prefix)
    snapshot = _make_temp(prefix_path.parent, prefix=prefix_path.name)
    try:
        size, digest = _serialize(value, path, fmt, want_hash, snapshot=snapshot)
        return size, digest, str(snapshot)
    except BaseException:
        snapshot.unlink(missing_ok=True)
        raise


def _serialize(
    value: Any, path: "Path | str", fmt: str, want_hash: bool, *, snapshot: Path | None = None
) -> tuple[int, str | None]:
    if fmt not in ("json", "pickle", "parquet", "csv"):
        raise ValueError(f"Unknown format: {fmt}")

    size = 0
    digest = None
    with _staged_write(path) as tmp:
        if fmt == "json":
            with open(tmp, "w") as f:
                json.dump(value, f)
        elif fmt == "pickle":
            with open(tmp, "wb") as f:
                pickle.dump(value, f, protocol=5)
        elif fmt == "csv":
            _write_csv(value, tmp)
        else:
            _write_parquet(value, tmp)
        size = tmp.stat().st_size
        if want_hash:
            h = hashlib.sha256()
            with open(tmp, "rb") as f:
                for chunk in iter(lambda: f.read(1 << 20), b""):
                    h.update(chunk)
            digest = h.hexdigest()
        if snapshot is not None:
            _pin_file(tmp, snapshot)
    return size, digest


def publish_file(
    source: "str | Path",
    path: "Path | str",
    *,
    want_hash: bool,
    snapshot_prefix: "str | None" = None,
    known: "tuple[int, str] | None" = None,
) -> tuple[int, str | None, str | None]:
    """Install a file already written (a batched call's per-key parquet, RFC-0013) as the
    artifact at ``path``, as :func:`serialize_hashed` / :func:`serialize_for_upload` would have
    written it: atomically, with its size, its SHA-256 and a pinned upload snapshot.

    ``source`` is the producer's own file, not read by anyone else. On a local store it is
    hashed and pinned where it is and renamed over ``path``: one rename, a reader sees the old
    artifact or the new one (#1192; a temp file beside ``path`` and a second rename cost two
    more filesystem operations per key). ``known`` is the file's (size, SHA-256) when the
    caller already has them (the copies of a call's one empty table): not read again."""
    snapshot = None
    if snapshot_prefix:
        prefix_path = Path(snapshot_prefix)
        snapshot = _make_temp(prefix_path.parent, prefix=prefix_path.name)
    try:
        if known is not None:
            size, digest = known[0], (known[1] if want_hash else None)
        else:
            size = os.stat(source).st_size
            digest = _file_sha256(source) if want_hash else None
        if snapshot is not None:
            _pin_file(source, snapshot)
        if not _storage.is_remote(path):
            dest = Path(path)
            dest.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.replace(source, dest)
                return size, digest, (str(snapshot) if snapshot is not None else None)
            except OSError as exc:
                if exc.errno != errno.EXDEV:
                    raise
                # Staging and the artifact are on different filesystems: copied beside the
                # artifact and renamed, as before.
        with _staged_write(path) as tmp:
            shutil.move(str(source), str(tmp))
    except BaseException:
        if snapshot is not None:
            snapshot.unlink(missing_ok=True)
        raise
    return size, digest, (str(snapshot) if snapshot is not None else None)


def _file_sha256(path: "str | Path") -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def row_count(value: Any, path: "Path | str | None", fmt: str) -> int | None:
    """How many rows a tabular result holds, when that is cheap to know exactly: the length of
    an in-memory frame (a pandas or polars DataFrame, a pyarrow Table) whatever format it was
    written in, or the row count in a written parquet file's footer (a LazyFrame or a DuckDB
    relation, which ran while it was written, and a batched call's per-key file). None for
    anything else, a CSV written from a lazy frame or a relation included: counting it would
    read the whole file. Never raises: a count that cannot be read is unknown, not an error."""
    try:
        kind = dataframe_library(value)
        name = type(value).__name__
        if kind == "pandas" and name == "DataFrame":
            return len(value)
        if kind == "polars" and name == "DataFrame":
            return int(value.height)
        if kind == "pyarrow":
            return int(value.num_rows)
        if fmt == "parquet" and path is not None:
            return _parquet_rows(str(path))
    except Exception:
        return None
    return None


def _parquet_rows(path: str) -> int | None:
    """The row count in a parquet file's footer, read with whichever library is installed:
    only the footer is read, never the data."""
    import importlib.util
    import sys

    if "pyarrow" in sys.modules or importlib.util.find_spec("pyarrow") is not None:
        import pyarrow.parquet as pq

        return int(pq.read_metadata(path).num_rows)
    if "duckdb" in sys.modules or importlib.util.find_spec("duckdb") is not None:
        import duckdb

        con = duckdb.connect()
        try:
            row = con.execute("SELECT num_rows FROM parquet_file_metadata(?)", [path]).fetchone()
        finally:
            con.close()
        return int(row[0]) if row is not None else None
    if "polars" in sys.modules or importlib.util.find_spec("polars") is not None:
        import polars as pl

        return int(pl.scan_parquet(path).select(pl.len()).collect().item())
    return None


def _write_csv(value: Any, path: Path) -> None:
    """Write tabular CSV with a header and no pandas index column."""
    kind = dataframe_library(value)
    if kind == "pandas":
        value.to_csv(str(path), index=False)
    elif kind == "polars":
        if type(value).__name__ == "LazyFrame":
            value = value.collect()
        value.write_csv(str(path))
    elif kind == "pyarrow":
        import pyarrow.csv as pc

        pc.write_csv(value, str(path))
    elif kind == "duckdb":
        value.write_csv(str(path), header=True)
    else:
        raise TypeError(
            f"csv format requires a DataFrame, Arrow table or DuckDB relation, "
            f"got {type(value).__name__}"
        )


def _write_parquet(value: Any, path: Path) -> None:
    """Write a frame to parquet: pandas, polars (incl. LazyFrame), pyarrow Table, duckdb
    relation."""
    type_name = type(value).__name__
    kind = dataframe_library(value)

    if kind == "polars":
        if type_name == "LazyFrame":
            value = value.collect()
        value.write_parquet(str(path))
        return

    if kind == "pyarrow":
        import pyarrow.parquet as pq

        pq.write_table(value, str(path))
        return

    if kind == "duckdb":
        # Materializes the relation (runs its query) straight to the parquet file.
        value.write_parquet(str(path))
        return

    if hasattr(value, "to_parquet"):
        value.to_parquet(str(path))
        return

    raise TypeError(
        f"parquet format requires a DataFrame, got {type_name} "
        "(use resolve_format() to downgrade to pickle first)"
    )


def deserialize(path: "Path | str", fmt: str, *, frame_type: str | None = None) -> Any:
    """Read an artifact from a local path or remote URI using the given format.

    ``frame_type`` selects the tabular reader for parquet and CSV.
    Supported values: ``pandas`` (default), ``polars``, ``polars_lazy``, ``pyarrow``, ``duckdb``.

    A remote parquet artifact read with a lazy type (``duckdb``, ``polars_lazy``) is read in
    place: only the byte ranges the step's query touches are fetched. Any other remote artifact
    is downloaded to a staging file that is removed before returning.
    """
    if ".pack#" in str(path):
        from barca import _packs

        if _packs.parse(path) is not None:
            # A result `barca gc` packed: a range of its pack. Only json and pickle are packed.
            data = _packs.read(path)
            if fmt == "json":
                return json.loads(data)
            if fmt == "pickle":
                import io

                return _ProjectUnpickler(io.BytesIO(data)).load()
            raise ValueError(f"a packed result is json or pickle, not {fmt}: {path}")
    if _storage.is_remote(path):
        if fmt == "parquet" and frame_type == "pyarrow_dataset":
            raise ValueError("Dataset inputs must be fetched to local disk before reading")
        if fmt == "parquet" and frame_type in ("duckdb", "polars_lazy"):
            return _scan_remote_parquet(str(path), frame_type)
        tmp = _make_temp(_staging_dir(), prefix="fetch-")
        try:
            _storage.get_file(str(path), tmp)
            # CSV has no ranged Parquet scanner. Materialize remote lazy reads before
            # removing the download, then expose the requested lazy interface.
            if fmt == "csv" and frame_type == "polars_lazy":
                return _deserialize_csv(tmp, frame_type="polars").lazy()
            if fmt == "csv" and frame_type == "duckdb":
                import duckdb

                con = duckdb.connect(":memory:")
                con.execute(
                    "CREATE TABLE downloaded_csv AS SELECT * FROM read_csv(?, header=true)",
                    [str(tmp)],
                )
                return _duckdb.keep_connection_alive(con.table("downloaded_csv"), con)
            return _deserialize_local(tmp, fmt, frame_type=frame_type)
        finally:
            tmp.unlink(missing_ok=True)
    return _deserialize_local(Path(path), fmt, frame_type=frame_type)


def duckdb_remote_path(uri: str) -> str:
    """Register Barca's range filesystem and return its private URI for DuckDB."""
    from barca import _range_cache

    fs = _range_cache.range_read_fs(uri)
    con = _duckdb.connection()
    name = fs.protocol[0]
    with _duckdb_register_lock:
        if _duckdb_registered.get(name) is not fs:
            if name in _duckdb_registered:
                con.unregister_filesystem(name)
            con.register_filesystem(fs)
            _duckdb_registered[name] = fs
    return _range_cache.range_read_uri(uri)


def _scan_remote_parquet(uri: str, frame_type: str) -> Any:
    """A lazy reader over a remote parquet object, reading byte ranges in place."""
    from barca import _range_cache

    if frame_type == "duckdb":
        return _duckdb.connection().read_parquet(duckdb_remote_path(uri))
    if frame_type != "polars_lazy":
        raise ValueError(f"No remote parquet scanner for {frame_type!r}")
    fs = _range_cache.range_read_fs(uri)

    import polars as pl
    import pyarrow.dataset as ds
    from pyarrow.fs import FSSpecHandler, PyFileSystem

    dataset = ds.dataset(
        fs.inner._strip_protocol(uri), filesystem=PyFileSystem(FSSpecHandler(fs)), format="parquet"
    )
    return pl.scan_pyarrow_dataset(dataset)


class _ProjectUnpickler(pickle.Unpickler):
    def find_class(self, module, name):
        if module.startswith("_barca_"):
            from barca._source_import import legacy_pickle_module

            loaded = legacy_pickle_module(module)
            # Let pickle resolve protocol-specific names (including Outer.Record).
            return super().find_class(loaded.__name__, name)
        return super().find_class(module, name)


def _deserialize_local(path: Path, fmt: str, *, frame_type: str | None = None) -> Any:
    if fmt == "json":
        with open(path) as f:
            return json.load(f)

    if fmt == "pickle":
        with open(path, "rb") as f:
            return _ProjectUnpickler(f).load()

    if fmt == "csv":
        return _deserialize_csv(path, frame_type=frame_type or "pandas")

    if fmt == "parquet":
        return _deserialize_parquet(path, frame_type=frame_type or "pandas")

    raise ValueError(f"Unknown format: {fmt}")


def _deserialize_csv(path: Path, *, frame_type: str = "pandas") -> Any:
    """CSV readers infer types; CSV does not preserve a frame's original schema."""
    if frame_type in ("polars", "polars_lazy"):
        import polars as pl

        return pl.scan_csv(str(path)) if frame_type == "polars_lazy" else pl.read_csv(str(path))
    if frame_type == "pyarrow":
        import pyarrow.csv as pc

        return pc.read_csv(str(path))
    if frame_type == "duckdb":
        import duckdb

        return duckdb.read_csv(str(path), header=True)
    if frame_type == "pandas":
        import pandas as pd

        return pd.read_csv(str(path))
    raise ValueError(
        f"Unknown frame type {frame_type!r} (supported: pandas, polars, polars_lazy, pyarrow, "
        "duckdb)"
    )


def _deserialize_parquet(path: Path, *, frame_type: str = "pandas") -> Any:
    """Read a parquet file with the loader matching the declared frame type."""
    if frame_type == "polars":
        import polars as pl

        return pl.read_parquet(str(path))

    if frame_type == "polars_lazy":
        import polars as pl

        return pl.scan_parquet(str(path))

    if frame_type == "pyarrow":
        import pyarrow.parquet as pq

        return pq.read_table(str(path))

    if frame_type == "duckdb":
        import duckdb

        return duckdb.read_parquet(str(path))

    if frame_type == "pyarrow_dataset":
        import pyarrow.dataset as ds

        return ds.dataset(str(path), format="parquet")

    if frame_type == "pandas":
        import pandas as pd

        return pd.read_parquet(str(path))

    raise ValueError(
        f"Unknown frame type {frame_type!r} (supported: pandas, polars, polars_lazy, pyarrow, "
        "duckdb)"
    )


def safe_node_id(node_id: str) -> str:
    """Sanitize a node_id for use as a filename (no special chars)."""
    # Replace known special characters with safe alternatives.
    s = node_id
    s = s.replace("/", "__")
    s = s.replace(":", "--")
    s = s.replace("[", "_")
    s = s.replace("]", "")
    s = s.replace("=", "_")
    s = s.replace(",", "_")
    s = s.replace(" ", "_")
    # Remove any remaining problematic characters.
    s = re.sub(r"[^\w.\-]", "_", s)
    return s


def artifact_path(
    artifact_dir: "Path | str", node_id: str, fmt: str, run_hash: "str | None" = None
) -> "Path | str":
    """Compute the deterministic artifact path for a node + format.

    With a run_hash the path is ``{dir}/{safe_node_id(asset)}/{run_hash[:2]}/{run_hash}{ext}``
    (``barca_model::artifact_rel_path`` in Rust is the same function). ``asset`` is the node id
    without its partition key: every partition of an asset shares one directory, split in 256
    by the first two characters of the run hash, because the key is part of the run hash. A
    directory per partition cost one more inode per result, which made deleting a cache of
    many partitions twice as slow, and was left behind empty when its result was evicted.

    The run hash names the computation (code and inputs), so the path is the same on every
    machine and cache hits transfer across machines. It does not name the bytes: computing the
    result again (a refresh, a missing artifact) overwrites the file. Without a run_hash (a step
    the coordinator sent none for) the path is ``{dir}/{safe_node_id}{ext}``, one file per node.

    Returns a Path for a local artifact_dir, or a URI string when
    artifact_dir is a remote prefix (e.g. BARCA_ARTIFACT_URI).
    """
    ext = _FORMAT_EXTENSIONS.get(fmt, f".{fmt}")
    if run_hash:
        asset = node_id.split("[", 1)[0]
        subdir = _storage.join(_storage.join(artifact_dir, safe_node_id(asset)), run_hash[:2])
        return _storage.join(subdir, f"{run_hash}{ext}")
    return _storage.join(artifact_dir, f"{safe_node_id(node_id)}{ext}")
