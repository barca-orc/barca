"""Views over contiguous key runs; only partition columns are read into Python."""

from typing import Any, NamedTuple


class Slices(NamedTuple):
    values: dict
    empty: Any
    copied: bool = False


def _slice(value, kind: str, start: int, length: int):
    if kind == "pandas":
        part = value.iloc[start : start + length].copy(deep=False)
        part.index = range(length)
        return part
    return value.slice(start, length)


def split_table(value, kind: str, dims: list[str]) -> Slices | None:
    """Slice existing key runs, grouping only when rows are interleaved.

    String/integer dimensions use the same string matching as batch keys. Other types
    retain the general splitter's conversion and validation. Arrow/Polars use their native
    writers on both layouts, so grouping does not change an artifact's writer or schema.
    """
    if not dims:
        return None
    if kind == "pandas":
        rows = value[dims].itertuples(index=False, name=None)
        count = len(value)
    elif kind == "polars":
        rows = value.select(dims).iter_rows()
        count = value.height
    else:
        rows = zip(*(value.column(dim).to_pylist() for dim in dims), strict=True)
        count = value.num_rows
    ranges = {}
    runs = []
    contiguous = True
    previous = None
    start = 0
    for at, parts in enumerate(rows):
        if any(not isinstance(part, str | int) or isinstance(part, bool) for part in parts):
            return None
        key = str(parts[0]) if len(dims) == 1 else tuple(str(part) for part in parts)
        if key == previous:
            continue
        if key in ranges:
            contiguous = False
        if previous is not None:
            ranges[previous] = (start, at - start)
            runs.append((previous, start, at - start))
        previous, start = key, at
    if previous is not None:
        ranges[previous] = (start, count - start)
        runs.append((previous, start, count - start))
    if not contiguous:
        if kind == "pandas":
            return None
        if kind == "pyarrow" and len(dims) == 1:
            import pyarrow.compute as pc

            # Dictionary codes group a single dimension in native code. Only key buffers
            # are encoded/sorted; the value columns are gathered once.
            encoded = pc.dictionary_encode(value.column(dims[0])).combine_chunks()
            counts = {
                item["values"]: item["counts"]
                for item in pc.value_counts(encoded.indices).to_pylist()
            }
            ranges = {}
            start = 0
            for code, key in enumerate(encoded.dictionary.to_pylist()):
                length = counts[code]
                ranges[str(key)] = (start, length)
                start += length
            value = value.take(pc.sort_indices(encoded.indices))
        else:
            # Reuse discovered runs instead of sorting values or scanning keys again.
            grouped_runs = {}
            for key, start, length in runs:
                grouped_runs.setdefault(key, []).append((start, length))
            indices = []
            ranges = {}
            for key, pieces in grouped_runs.items():
                start = len(indices)
                for offset, length in pieces:
                    indices.extend(range(offset, offset + length))
                ranges[key] = (start, len(indices) - start)
            if kind == "polars":
                value = value[indices]
            else:
                import pyarrow as pa

                value = value.take(pa.array(indices, type=pa.int64()))
    return Slices(
        {key: _slice(value, kind, start, length) for key, (start, length) in ranges.items()},
        _slice(value, kind, 0, 0),
        copied=not contiguous,
    )
