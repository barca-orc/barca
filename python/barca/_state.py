"""Metadata backups in the store, and store checks for ``barca status`` (RFC-0009).

Invoked by the Rust coordinator as ``python -m barca._state <verb> ...`` so the fsspec extras
(and their credential chains) remain the only cloud-auth surface. This module never opens the
ledger database: it moves/lists opaque files and may cache bounded disposable inspection
evidence. Every verb prints one JSON object on stdout; a
failure is one ``error: ...`` line on stderr and exit 1.

  backup <db> <sidecar> <dir> <keep> [<pages> <pages-sidecar>]
      Upload the backup ``<db>`` (named ``<name>.db``) and its ``<sidecar>`` (``<name>.json``)
      into the store directory ``<dir>``, then remove every backup in ``<dir>`` but the
      ``<keep>`` newest and the newest of every other writer (the ``host`` and ``project`` of
      a sidecar) taken in the last week, at most ``<keep>`` of those, with their sidecars, and
      but every backup a kept one is changed pages of, however far back the chain goes. The
      database goes first: a sidecar is never ahead of
      its database. ``others`` lists the backups another writer took after this writer's
      previous one, newest first: two machines backing up to one store.
      With ``<pages>`` (the pages of ``<db>`` that changed since the base its
      ``<pages-sidecar>`` names, #1160), those are uploaded as ``<name>.pages`` with
      ``<pages-sidecar>`` instead, when the store holds that base with the digest the sidecar
      expects; otherwise the whole ``<db>`` is. For a versioned digest, a missing base
      instead returns ``{"form": "needs_full", "bytes": 0, "others": []}`` without writing:
      Rust verifies the whole copy and retries without pages. ``form`` says which,
      ``bytes`` its size.
      -> {"uploaded": name, "form": "db" | "pages", "bytes": n, "removed": [names],
          "others": [{"name", "host", "project"}]}
  list <dir>
      The backups in ``<dir>``, newest first, a backup kept as changed pages under its
      ``<name>.db`` name with ``delta`` true. A directory that does not exist holds none.
      -> {"backups": [{"name", "size_bytes", "delta", "sidecar": {...} | null}]}
  fetch <uri> <local>
      Download ``<uri>`` to ``<local>`` through a temp file renamed into place. -> {}
  stat
      Reads {"paths": [uri, ...]} on stdin. For each: whether the object exists, its size,
      and, for a store that is a plain directory, its SHA-256 (an object store has no content
      checksum this can compare). -> {"objects": [{"exists", "size_bytes", "sha256"}]}

Only names of the backup form (``YYYY-MM-DDTHH-MM-SS.mmmZ-<8 hex>.db``, or 0.26.0's
``YYYY-MM-DDTHH-MM-SSZ.db``), their ``.pages`` and their ``.json`` are ever listed or removed,
newest first; the shared-history object of releases before 0.26.0 (``state/metadata.db``) is
ignored.
"""

import json
import os
import re
import sys
from pathlib import Path

from barca import _helper, _storage

BACKUP_NAME = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}(Z|\.\d{3}Z-[0-9a-f]{8})\.db$")
PAGES_NAME = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}\.\d{3}Z-[0-9a-f]{8}\.pages$")


# How long the newest backup of another writer is kept beyond the `keep` newest.
OTHER_WRITER_DAYS = 7


def _age_days(name: str) -> float:
    """Days since the backup ``name`` was taken, from the UTC time its name starts with."""
    import datetime

    try:
        taken = datetime.datetime.strptime(name[:19], "%Y-%m-%dT%H-%M-%S").replace(
            tzinfo=datetime.UTC
        )
    except ValueError:
        return float("inf")
    now = datetime.datetime.now(datetime.UTC)
    return (now - taken).total_seconds() / 86400


def _order_key(name: str) -> str:
    """What backups sort by, oldest first: a to-the-second name counts as millisecond .000."""
    if len(name) == 23 and name.endswith("Z.db"):
        return name[:19] + ".000Z"
    return name


def _sidecar_name(name: str) -> str:
    return name[: -len(".db")] + ".json"


def _pages_name(name: str) -> str:
    return name[: -len(".db")] + ".pages"


def _backup_of(object_name: str) -> "tuple[str, bool] | None":
    """The backup an object in the store is (its ``.db`` name), and whether it is changed pages."""
    if BACKUP_NAME.match(object_name):
        return object_name, False
    if PAGES_NAME.match(object_name):
        return object_name[: -len(".pages")] + ".db", True
    return None


def _join(base: str, name: str) -> str:
    return str(_storage.join(base, name))


def _names(dir_uri: str) -> "list[tuple[str, int, bool]]":
    """(name, size, changed pages) of every backup in the store directory, newest first.

    A backup is ``<name>.db`` (a whole copy) or ``<name>.pages`` (the pages that changed since
    its base); with both, the whole copy is the one listed.
    """
    local = _storage.local_path_of(dir_uri)
    objects: list[tuple[str, int]] = []
    if local is not None:
        if not local.is_dir():
            return []
        for entry in local.iterdir():
            if _backup_of(entry.name) and entry.is_file():
                objects.append((entry.name, entry.stat().st_size))
    else:
        fs = _storage.get_fs(dir_uri)
        try:
            listed = fs.ls(dir_uri, detail=True)
        except FileNotFoundError:
            return []
        for info in listed:
            name = str(info.get("name", "")).rstrip("/").rsplit("/", 1)[-1]
            if _backup_of(name) and info.get("type", "file") != "directory":
                objects.append((name, int(info.get("size") or 0)))
    by_name: dict[str, tuple[str, int, bool]] = {}
    for object_name, size in objects:
        backup_of = _backup_of(object_name)
        if backup_of is None:
            continue
        name, pages = backup_of
        if name not in by_name or by_name[name][2]:
            by_name[name] = (name, size, pages)
    found = list(by_name.values())
    found.sort(key=lambda f: _order_key(f[0]), reverse=True)
    return found


def _read_sidecar(dir_uri: str, name: str) -> "dict | None":
    uri = _join(dir_uri, _sidecar_name(name))
    local = _storage.local_path_of(uri)
    try:
        if local is not None:
            text = local.read_text()
        else:
            with _storage.get_fs(uri).open(uri, "rb") as f:
                text = f.read().decode()
        parsed = json.loads(text)
        return parsed if isinstance(parsed, dict) else None
    except (FileNotFoundError, ValueError, UnicodeDecodeError):
        return None


def _remove(uri: str) -> None:
    local = _storage.local_path_of(uri)
    try:
        if local is not None:
            local.unlink()
        else:
            _storage.get_fs(uri).rm(uri)
    except FileNotFoundError:
        pass


def _writer(sidecar: "dict | None") -> "tuple[str, str | None] | None":
    """Who took a backup: (host, project), or None for a sidecar from before 0.29."""
    if not sidecar or not isinstance(sidecar.get("host"), str):
        return None
    project = sidecar.get("project")
    return (sidecar["host"], project if isinstance(project, str) else None)


def _exists(uri: str) -> bool:
    local = _storage.local_path_of(uri)
    if local is not None:
        return local.is_file()
    return bool(_storage.get_fs(uri).exists(uri))


def _base_held(dir_uri: str, delta: dict) -> bool:
    """Whether the store holds the base a delta applies to: its object, and a sidecar with the
    digest the delta was taken against."""
    base = delta.get("base")
    if not isinstance(base, str) or not BACKUP_NAME.match(base):
        return False
    side = _read_sidecar(dir_uri, base)
    if not side or side.get("digest") != delta.get("base_digest"):
        return False
    return _exists(_join(dir_uri, base)) or _exists(_join(dir_uri, _pages_name(base)))


def _size(path: str) -> int:
    try:
        return Path(path).stat().st_size
    except OSError:
        return 0


def backup(
    db: str,
    sidecar: str,
    dir_uri: str,
    keep: int,
    pages: "str | None" = None,
    pages_sidecar: "str | None" = None,
) -> dict:
    name = Path(db).name
    if not BACKUP_NAME.match(name):
        raise ValueError(f"not a backup name: {name}")
    delta = None
    if pages and pages_sidecar:
        try:
            delta = json.loads(Path(pages_sidecar).read_text()).get("delta")
        except (OSError, ValueError, AttributeError):
            delta = None
    if pages and pages_sidecar and isinstance(delta, dict) and _base_held(dir_uri, delta):
        form, sent, side = "pages", _size(pages), pages_sidecar
        _storage.put_file(pages, _join(dir_uri, _pages_name(name)))
    else:
        # Rust must independently verify a versioned root before a whole-copy upload.
        # Ask it to retry without pages; publish nothing on this response.
        if pages and pages_sidecar:
            current = json.loads(Path(sidecar).read_text())
            if ":" in str(current.get("digest", "")):
                return {"form": "needs_full", "bytes": 0, "others": []}
        form, sent, side = "db", _size(db), sidecar
        _storage.put_file(db, _join(dir_uri, name))
    _storage.put_file(side, _join(dir_uri, _sidecar_name(name)))
    try:
        ours_sidecar = json.loads(Path(side).read_text())
    except (OSError, ValueError):
        ours_sidecar = None
    ours = _writer(ours_sidecar if isinstance(ours_sidecar, dict) else None)
    names = [n for n, _, _ in _names(dir_uri)]
    # Sidecars are read only as far as needed: one or two on a store only this writer uses,
    # more when kept backups are changed pages whose chain reaches further back.
    sidecars: dict = {name: ours_sidecar if isinstance(ours_sidecar, dict) else None}

    def sidecar_of(n: str):
        if n not in sidecars:
            sidecars[n] = _read_sidecar(dir_uri, n)
        return sidecars[n]

    def writer_of(n: str):
        return _writer(sidecar_of(n))

    # Backups other writers took after this writer's previous one, which ends the scan; none
    # when there is no previous one (a machine taking over) or an older barca's is in the way.
    others = []
    newer = []
    for n in names:
        if n == name:
            continue
        w = writer_of(n)
        if w is None or ours is None:
            break
        if w == ours:
            others = newer
            break
        newer.append({"name": n, "host": w[0], "project": w[1]})
    kept = set(names[:keep])
    extra = 0
    for i in range(keep, len(names)):
        old = names[i]
        w = writer_of(old)
        # The newest backup of another writer stays, so its machine can still restore it: one
        # taken in the last week, and at most `keep` of them (a container whose host name
        # changes at every start is a new writer each time).
        if (
            extra < keep
            and w is not None
            and w != ours
            and _age_days(old) < OTHER_WRITER_DAYS
            and not any(writer_of(n) == w for n in names[:i])
        ):
            extra += 1
            kept.add(old)
    # A kept backup stored as changed pages keeps its base, and the base's base, down to the
    # whole copy: pruning never orphans a delta.
    present = set(names)
    chain = list(kept)
    while chain:
        side = sidecar_of(chain.pop())
        base = side.get("delta", {}).get("base") if isinstance(side, dict) else None
        if isinstance(base, str) and base in present and base not in kept:
            kept.add(base)
            chain.append(base)
    removed = []
    for old in names:
        if old in kept:
            continue
        _remove(_join(dir_uri, old))
        _remove(_join(dir_uri, _pages_name(old)))
        _remove(_join(dir_uri, _sidecar_name(old)))
        removed.append(old)
    return {"uploaded": name, "form": form, "bytes": sent, "removed": removed, "others": others}


def list_backups(dir_uri: str) -> dict:
    return {
        "backups": [
            {
                "name": name,
                "size_bytes": size,
                "delta": pages,
                "sidecar": _read_sidecar(dir_uri, name),
            }
            for name, size, pages in _names(dir_uri)
        ]
    }


def fetch(uri: str, local: str) -> dict:
    dest = Path(local)
    with _storage.staged_beside(dest) as tmp:
        _storage.get_file(uri, tmp)
        os.replace(tmp, dest)
    return {}


def stat(paths: "list[str]") -> dict:
    objects = []
    for uri in paths:
        local = _storage.local_path_of(uri)
        if local is not None:
            if local.is_file():
                objects.append(
                    {
                        "exists": True,
                        "size_bytes": local.stat().st_size,
                        "sha256": _storage.sha256_file(local),
                    }
                )
            else:
                objects.append({"exists": False, "size_bytes": None, "sha256": None})
            continue
        fs = _storage.get_fs(uri)
        try:
            info = fs.info(uri)
        except FileNotFoundError:
            objects.append({"exists": False, "size_bytes": None, "sha256": None})
            continue
        objects.append({"exists": True, "size_bytes": int(info.get("size") or 0), "sha256": None})
    return {"objects": objects}


def inspect_copies(paths: list[str], local_paths: list[str], cache_path: str) -> dict:
    """Advisory status evidence. Ledger publication continues to use strict `stat`."""
    from concurrent.futures import ThreadPoolExecutor

    from barca._inspection_cache import Cache, fingerprint

    cache = Cache(cache_path)

    def inspect(pair):
        uri, local = pair
        remote_local = _storage.local_path_of(uri)

        def observe():
            return stat([uri])["objects"][0]

        here = None
        if Path(local).is_file():
            here = cache.local(
                "digest",
                local,
                None,
                lambda: {
                    "size_bytes": Path(local).stat().st_size,
                    "sha256": _storage.sha256_file(local),
                },
            )
        if remote_local is not None:
            stored = cache.local("store", remote_local, None, observe)
        else:
            # A new/recovered local materialization must not inherit an older cloud size.
            stored = cache.remote("store", uri, [fingerprint(local), here], observe)
        return stored, here

    try:
        with ThreadPoolExecutor(max_workers=8) as pool:
            copies = list(pool.map(inspect, zip(paths, local_paths, strict=True)))
        return {"objects": [stored for stored, _ in copies], "locals": [here for _, here in copies]}
    finally:
        cache.flush()


def _work(argv: "list[str]"):
    """What the verb in `argv` does, as a call that returns its answer; None for no such verb."""
    verb = argv[0] if argv else ""
    if verb == "backup" and len(argv) == 5:
        return lambda: backup(argv[1], argv[2], argv[3], int(argv[4]))
    if verb == "backup" and len(argv) == 7:
        return lambda: backup(argv[1], argv[2], argv[3], int(argv[4]), argv[5], argv[6])
    if verb == "list" and len(argv) == 2:
        return lambda: list_backups(argv[1])
    if verb == "fetch" and len(argv) == 3:
        return lambda: fetch(argv[1], argv[2])
    if verb == "stat" and len(argv) == 1:
        request = _helper.stdin_request()
        if "inspection_cache" in request:
            return lambda: inspect_copies(
                request["paths"], request["locals"], request["inspection_cache"]
            )
        return lambda: stat(request["paths"])
    return None


def main(argv: "list[str] | None" = None) -> int:
    work = _work(sys.argv[1:] if argv is None else argv)
    if work is None:
        print(
            "usage: python -m barca._state backup <db> <sidecar> <dir> <keep> "
            "[<pages> <pages-sidecar>]\n"
            "       python -m barca._state list <dir>\n"
            "       python -m barca._state fetch <uri> <local>\n"
            '       python -m barca._state stat < {"paths": [...]}',
            file=sys.stderr,
        )
        return 2
    # The answer is the only thing on stdout: what a store's driver prints goes to stderr.
    _helper.answer(work, newline=True)
    return 0


def _describe(exc: Exception) -> str:
    """A failure as the `error: ...` line says it: in terms of the store the verb was given."""
    uri = sys.argv[3] if len(sys.argv) > 3 and sys.argv[1] in ("backup",) else ""
    if not uri and len(sys.argv) > 2:
        uri = sys.argv[2]
    return _storage.describe_error(uri, exc)


def _stop(signum, frame) -> None:
    """Asked to stop mid-transfer: unwind, so the temp file being written is removed."""
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    import signal

    # The coordinator starts this helper out of reach of the terminal's Ctrl-C, which is its
    # own to act on, and stops it with SIGTERM (crates/barca-proc/src/helper_proc.rs). Should
    # the coordinator be killed, the lifeline ends this process.
    signal.signal(signal.SIGTERM, _stop)
    _helper.run(main, lifeline=True, describe=_describe)
