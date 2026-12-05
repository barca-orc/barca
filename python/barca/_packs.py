"""Packed results: reading a result that ``barca gc`` moved into a pack file.

A worker writes one file per result. ``barca gc`` later copies the small results of a
partitioned asset into pack files (``barca_model::packs`` in Rust, the only writer) and repoints
their rows, so a recorded artifact path is either a file or a range of a pack::

    <artifacts>/<asset>/packs/<id>.pack#<offset>+<length><ext>

``<offset>`` and ``<length>`` are the result's own bytes and ``<ext>`` is its format's extension
(``.json``, ``.pkl``), so code that takes a format from a path's extension reads a packed path
as it reads a loose one. A pack is never changed after it is written.

Everything in Python that opens a recorded local artifact goes through this module:
:func:`parse`, :func:`exists`, :func:`size`, :func:`read` and :func:`open_binary` take a path of
either kind where bytes are enough, and :func:`as_file` gives a real file where a reader needs
one (DuckDB and polars read a JSON file by its path).

Nothing here writes a pack. Stdlib only.
"""

from __future__ import annotations

import io
import os
import re

_REF = re.compile(r"^(?P<pack>.+\.pack)#(?P<offset>\d+)\+(?P<length>\d+)(?P<ext>\.[a-z]+)$")

# Where `as_file` writes a packed result out, beside the copies `barca sql` fetches: `barca gc`
# evicts both as leftovers once unused for a few minutes (`sql_cache_leftovers`).
UNPACKED_DIR = os.path.join(".barca", "sql-cache", "unpacked")


def parse(path) -> tuple[str, int, int] | None:
    """``(pack file, offset, length)`` for a packed result's path, else None."""
    text = str(path)
    if ".pack#" not in text or "://" in text:
        return None
    m = _REF.match(text)
    if m is None:
        return None
    return m["pack"], int(m["offset"]), int(m["length"])


def is_packed(path) -> bool:
    return parse(path) is not None


def exists(path) -> bool:
    """Whether every byte of a packed result is in its pack."""
    ref = parse(path)
    if ref is None:
        return False
    pack, offset, length = ref
    try:
        return os.stat(pack).st_size >= offset + length
    except OSError:
        return False


def size(path) -> int:
    """The size of a packed result that is there (``FileNotFoundError`` otherwise)."""
    ref = parse(path)
    if ref is None:
        raise ValueError(f"not a packed result: {path}")
    if not exists(path):
        raise FileNotFoundError(f"packed result not found: {path}")
    return ref[2]


def read(path) -> bytes:
    """The bytes of a packed result."""
    ref = parse(path)
    if ref is None:
        raise ValueError(f"not a packed result: {path}")
    pack, offset, length = ref
    fd = os.open(pack, os.O_RDONLY)
    try:
        chunks = []
        remaining = length
        while remaining:
            chunk = os.pread(fd, remaining, offset + (length - remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
    finally:
        os.close(fd)
    if remaining:
        raise FileNotFoundError(
            f"packed result {path} is cut short: {length - remaining} of {length} bytes"
        )
    return chunks[0] if len(chunks) == 1 else b"".join(chunks)


def read_any(path) -> bytes:
    """The bytes of a local artifact, packed or a file of its own."""
    if parse(path) is not None:
        return read(path)
    with open(path, "rb") as f:
        return f.read()


def open_binary(path):
    """A binary reader over a local artifact, packed or a file of its own."""
    if parse(path) is not None:
        return io.BytesIO(read(path))
    return open(path, "rb")


def as_file(path, root: str = UNPACKED_DIR) -> str:
    """A real file holding the artifact at ``path``: the path itself unless it is packed, else
    a copy written under ``root`` (once: a pack never changes, so a copy of the right size is
    the result). A reuse sets the copy's modification time, so ``barca gc`` evicts it as a
    leftover after a few minutes unused, as it does a ``sql-cache`` copy."""
    ref = parse(path)
    if ref is None:
        return str(path)
    pack, offset, length = ref
    ext = str(path)[str(path).rindex(".") :]
    name = os.path.basename(pack)[: -len(".pack")]
    asset = os.path.basename(os.path.dirname(os.path.dirname(pack)))
    dest = os.path.join(root, asset, name, f"{offset}+{length}{ext}")
    try:
        if os.stat(dest).st_size == length:
            os.utime(dest)
            return dest
    except OSError:
        pass
    data = read(path)
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    tmp = f"{dest}.{os.getpid()}.tmp"
    try:
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, dest)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)
    return dest
