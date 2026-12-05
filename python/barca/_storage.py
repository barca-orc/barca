"""Storage backends for Barca artifacts — local filesystem plus remote object stores.

Remote paths are URIs dispatched by scheme to fsspec filesystems:

  abfs:// abfss://   Azure ADLS Gen2 (adlfs)      pip install 'barca[azure]'
  s3:// s3a://       Amazon S3 (s3fs)             pip install 'barca[s3]'
  gs:// gcs://       Google Cloud Storage (gcsfs) pip install 'barca[gcs]'
  memory://          fsspec in-memory fs (tests only)

Local paths (no scheme, or file://) use the stdlib only — fsspec is never
imported unless a remote URI is actually used.

Credentials are never passed explicitly: adlfs falls through to
DefaultAzureCredential, s3fs to the boto env/instance chain, gcsfs to
google.auth defaults. The BARCA_STORAGE_OPTIONS env var (a JSON object keyed
by fsspec protocol, e.g. '{"abfs": {"account_name": "myacct"}}') is splatted
into the filesystem constructor as an escape hatch.
"""

import errno
import hashlib
import json
import os
import re
import shlex
import shutil
import signal
import sys
import tempfile
import threading
from collections.abc import Callable, Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

# scheme -> (fsspec protocol, pip package, barca extra)
_SCHEMES: dict[str, tuple[str, str, str | None]] = {
    "abfs": ("abfs", "adlfs", "azure"),
    "abfss": ("abfs", "adlfs", "azure"),
    "s3": ("s3", "s3fs", "s3"),
    "s3a": ("s3", "s3fs", "s3"),
    "gs": ("gcs", "gcsfs", "gcs"),
    "gcs": ("gcs", "gcsfs", "gcs"),
    "memory": ("memory", "fsspec", None),
}

_fs_cache: dict[str, Any] = {}
# Filesystems are built from worker threads (fan-in reads, the transfer
# helper's pool); construct each protocol's instance exactly once.
_fs_lock = threading.Lock()


def scheme_of(path: "str | Path") -> str | None:
    """Return the URI scheme of path, or None for plain local paths."""
    s = str(path)
    if "://" not in s:
        return None
    return s.split("://", 1)[0].lower()


def protocol_of(path: "str | Path") -> str:
    """The fsspec protocol of the store holding `path`, a URI of a supported remote scheme
    (`s3a://` is `s3`, `gs://` is `gcs`). KeyError for any other path."""
    return _SCHEMES[str(scheme_of(path))][0]


def is_remote(path: "str | Path") -> bool:
    """True iff path is a URI handled by a remote backend (not local/file://)."""
    scheme = scheme_of(path)
    return scheme is not None and scheme != "file"


def local_path_of(uri: "str | Path") -> "Path | None":
    """Path for file:// URIs and plain local paths; None for remote URIs."""
    s = str(uri)
    if s.startswith("file://"):
        return Path(s[len("file://") :])
    if "://" not in s:
        return Path(s)
    return None


def storage_options(protocol: str) -> dict:
    """Per-protocol fsspec options from the BARCA_STORAGE_OPTIONS env var."""
    raw = os.environ.get("BARCA_STORAGE_OPTIONS")
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except ValueError as exc:
        raise ValueError(f"BARCA_STORAGE_OPTIONS is not valid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError("BARCA_STORAGE_OPTIONS must be a JSON object keyed by protocol")
    opts = parsed.get(protocol, {})
    if not isinstance(opts, dict):
        raise ValueError(f"BARCA_STORAGE_OPTIONS[{protocol!r}] must be a JSON object")
    return opts


def safe_error(message: str) -> str:
    """Remove URI passwords/signed queries and configured credentials from diagnostics."""

    def uri(match: re.Match[str]) -> str:
        value = match.group().split("?", 1)[0].split("#", 1)[0]
        return re.sub(r"(://)[^/@\s]*:[^/@\s]*@", r"\1<redacted>@", value)

    message = re.sub(r"[a-zA-Z][a-zA-Z0-9+.-]*://[^\s'\"()]+", uri, message)
    try:
        options = json.loads(os.environ.get("BARCA_STORAGE_OPTIONS", "{}"))
    except ValueError:
        options = {}

    def redact(values: Any) -> None:
        nonlocal message
        if not isinstance(values, dict):
            return
        for key, value in values.items():
            if isinstance(value, dict):
                redact(value)
            elif (
                isinstance(value, str)
                and value
                and any(
                    word in key.lower()
                    for word in (
                        "secret",
                        "password",
                        "token",
                        "key",
                        "credential",
                        "connection_string",
                    )
                )
            ):
                message = message.replace(value, "<redacted>")

    redact(options)
    for name in (
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AZURE_STORAGE_ACCOUNT_KEY",
        "AZURE_CLIENT_SECRET",
        "AZURE_STORAGE_SAS_TOKEN",
    ):
        value = os.environ.get(name)
        if value:
            message = message.replace(value, "<redacted>")
    return message


# How many requests this process may have in flight to S3 at once (`want_connections`).
_connections: "int | None" = None


def want_connections(count: int) -> None:
    """Size the S3 client's connection pool for `count` requests in flight at once, before
    the filesystem is first used. botocore keeps 10 connections unless told otherwise, and a
    request beyond that waits for one: the transfer helper's small uploads went 10 at a time
    however many threads sent them (#1192). A `max_pool_connections` given in
    BARCA_STORAGE_OPTIONS (`config_kwargs`) is kept. gcsfs and adlfs keep 100 connections
    (aiohttp's default), which is left as it is.
    """
    global _connections
    _connections = count


def _with_connections(protocol: str) -> dict:
    options = storage_options(protocol)
    if protocol != "s3" or _connections is None:
        return options
    config = dict(options.get("config_kwargs") or {})
    config.setdefault("max_pool_connections", _connections)
    return {**options, "config_kwargs": config}


def get_fs(path: "str | Path") -> Any:
    """Return the fsspec filesystem for a remote URI (cached per protocol)."""
    scheme = scheme_of(path)
    if scheme is None or scheme == "file":
        raise ValueError(f"get_fs called with a local path: {path}")
    entry = _SCHEMES.get(scheme)
    if entry is None:
        supported = ", ".join(sorted({f"{s}://" for s in _SCHEMES}))
        raise ValueError(
            f"Unsupported storage scheme '{scheme}://' in {path} (supported: {supported})"
        )
    protocol, package, extra = entry

    fs = _fs_cache.get(protocol)
    if fs is not None:
        return fs

    with _fs_lock:
        if protocol in _fs_cache:
            return _fs_cache[protocol]

        try:
            import fsspec
        except ImportError as exc:
            hint = f"pip install 'barca[{extra}]'" if extra else "pip install fsspec"
            raise ImportError(f"{scheme}:// paths require fsspec ({hint})") from exc

        try:
            fs = fsspec.filesystem(protocol, **_with_connections(protocol))
        except ImportError as exc:
            hint = f"pip install 'barca[{extra}]'" if extra else f"pip install {package}"
            raise ImportError(
                f"{scheme}:// paths require the '{package}' package ({hint})"
            ) from exc

        _fs_cache[protocol] = fs
        return fs


# ─── How a file is uploaded (#1007) ───────────────────────────────────────────
#
# Left to s3fs, an S3 upload under about 105 MB goes as one request on one connection, so a
# mid-size file uploads at one connection's speed while a larger one goes in parallel parts.
# Barca sizes the parts itself. The values come from a sweep of 1 to 400 MiB against MinIO and
# Azurite behind a per-connection throttle (#1007).
#
# S3: s3fs puts a file smaller than twice the part size as one PutObject (so a file under
# 10 MiB is still one request), and a larger one as a multipart upload, S3_CONCURRENCY parts
# per round, waiting for each round. Parts are sized to make a file about one round, between
# S3's 5 MiB minimum and s3fs's own 50 MiB (a 16 MiB cap measured slower at 400 MiB). From
# 500 MiB that is exactly what s3fs did before.
MIB = 1 << 20
S3_PART_MIN = 5 * MIB
S3_PART_MAX = 50 * MIB
S3_CONCURRENCY = 10  # s3fs's default
# S3 allows 10,000 parts; a file too big for that many S3_PART_MAX parts gets larger parts.
S3_MAX_PARTS = 10_000
# Azure: blocks of one file in flight at once. adlfs passes fsspec's batch size for one file
# (the open-file limit / 8, tens of thousands), so the SDK read every block of a large file
# into memory at once, and 1 for each file of a multi-file put (a sink). 64 measured as fast as
# the former up to 400 MiB, and holds at most 256 MiB of 4 MiB blocks; 32 was slower.
# Which files go in blocks is left to the SDK (over 64 MiB): 4 MiB measured faster behind the
# throttle and slower against Azurite unthrottled, so it waits for a run against real Azure.
#
# GCS is left as gcsfs does it: its resumable upload sends one chunk after another, and gcsfs
# offers no parallel upload.
AZURE_CONCURRENCY = 64
# The size above which azure-storage-blob uploads in blocks (its default, which barca keeps).
AZURE_SINGLE_PUT_MAX = 64 * MIB


def upload_options(dest: str, size: int = 0, blocked_files: int = 1) -> dict[str, Any]:
    """Keyword arguments for ``fs.put_file`` / ``fs.put`` to `dest`: how many blocks at once
    and, for S3, the part size. `size` is the largest file being uploaded (S3 parts must be
    large enough that it fits in 10,000).

    A multi-file put (a sink) sends its files at the same time: to Azure, the
    `blocked_files` that go in blocks share AZURE_CONCURRENCY between them, so the whole put
    holds no more blocks in memory than one file would.

    A ``max_concurrency`` given in BARCA_STORAGE_OPTIONS is used in place of barca's (for a
    sink's files too, which adlfs would otherwise send one block at a time).
    """
    scheme = scheme_of(dest)
    protocol = _SCHEMES.get(scheme or "", ("", "", None))[0]
    if protocol not in ("abfs", "s3"):
        return {}
    default = AZURE_CONCURRENCY if protocol == "abfs" else S3_CONCURRENCY
    concurrency = storage_options(protocol).get("max_concurrency") or default
    if protocol == "abfs":
        concurrency = max(1, concurrency // max(1, blocked_files))
    options: dict[str, Any] = {"max_concurrency": concurrency}
    if protocol == "s3":
        options["chunksize"] = s3_part_size(size, concurrency)
    return options


def s3_part_size(size: int, concurrency: int = S3_CONCURRENCY) -> int:
    """The multipart part size for an S3 upload of `size` bytes, a whole number of MiB."""

    def mib_up(n: int) -> int:
        return -(-n // MIB) * MIB

    part = min(max(S3_PART_MIN, mib_up(-(-size // max(1, int(concurrency))))), S3_PART_MAX)
    return max(part, mib_up(-(-size // S3_MAX_PARTS)))


# ─── Putting a file in place ──────────────────────────────────────────────────

# Temp files that are being written now. Reentrant: `discard_staged` runs in a signal
# handler, which may interrupt the very thread that holds the lock.
_staged: set[str] = set()
_staged_lock = threading.RLock()
# Set by `discard_staged`: the process is on its way out and stages nothing more.
_leaving = False


@contextmanager
def _defer_staging_sigterm(cleanup_owned: Callable[[], None]) -> Generator[None, None, None]:
    """Delay main-thread termination only until a new stage has an owner."""
    pending = []
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    original = signal.getsignal(signal.SIGTERM)
    if original == signal.SIG_IGN or original is None:
        yield
        return

    def defer(signum: int, frame: Any) -> None:
        if not pending:
            pending.append((signum, frame))

    signal.signal(signal.SIGTERM, defer)
    try:
        yield
    finally:
        default_cleaned = False
        try:
            if pending and original == signal.SIG_DFL:
                # Default termination cannot unwind a Python finalizer.
                cleanup_owned()
                default_cleaned = True
        finally:
            signal.signal(signal.SIGTERM, original)
            # A signal can arrive at restoration entry, after the check above.
            if pending and original == signal.SIG_DFL:
                try:
                    if not default_cleaned:
                        cleanup_owned()
                finally:
                    os.kill(os.getpid(), pending[0][0])
            elif pending and callable(original):
                original(*pending[0])


def mkstemp_in(directory: Path, prefix: str) -> "tuple[int, str]":
    """``tempfile.mkstemp`` in ``directory``, creating it (and its parents) first.

    ``barca gc`` removes a directory of the artifact tree that has been empty for a while
    (``prune_empty_dirs``). If it does so between this creating the directory and the temp file,
    the directory is created again, once.
    """
    for attempt in (0, 1):
        directory.mkdir(parents=True, exist_ok=True)
        try:
            return tempfile.mkstemp(dir=directory, prefix=prefix, suffix=".tmp")
        except FileNotFoundError:
            if attempt:
                raise
    raise AssertionError("unreachable")


@contextmanager
def staged_beside(dest: Path) -> Generator[Path, None, None]:
    """Yield a new temp file in ``dest``'s directory, to be written and renamed over ``dest``.

    The same directory means the same filesystem, so the rename is atomic and ``dest`` is
    never seen half written. The temp file is removed when the block ends without having
    renamed it, and by ``discard_staged`` when the process is told to stop in the middle.

    Creation and registration share the lock used by ``discard_staged``. Main-thread
    SIGTERM is deferred through registration and fd close, then replayed with the original
    handler inside the cleanup scope. A lifeline thread waits for the same lock.
    """
    tmp = None

    def remove_owned() -> None:
        if tmp is not None:
            with _staged_lock:
                # Keep ownership visible to reentrant signal cleanup until removal succeeds.
                Path(tmp).unlink(missing_ok=True)
                _staged.discard(tmp)

    def cleanup_owned() -> None:
        with _defer_staging_sigterm(remove_owned):
            remove_owned()

    try:
        with _defer_staging_sigterm(cleanup_owned), _staged_lock:
            if _leaving:
                raise InterruptedError(f"not staging {dest.name}: the process is exiting")
            fd, tmp = mkstemp_in(dest.parent, f".{dest.name}.")
            _staged.add(tmp)
            os.close(fd)
        yield Path(tmp)
    finally:
        cleanup_owned()


def discard_staged() -> None:
    """Remove every temp file ``staged_beside`` has open, and let it open no more. For a
    process about to exit."""
    global _leaving
    with _staged_lock:
        _leaving = True
        paths = list(_staged)
    for tmp in paths:
        try:
            os.unlink(tmp)
        except OSError:
            pass


# What a directory found at an artifact's path is renamed to (`-2`, `-3`, ... when taken).
MOVED_ASIDE_SUFFIX = ".moved-aside"


class ArtifactPathError(OSError):
    """A directory sits where an artifact file belongs and could not be moved out of the way.

    Not an error of the step that was writing its result: barca's own artifact directory is
    in a state barca cannot repair (the coordinator reports it as an infrastructure failure,
    exit 3). The message names the path, the reason and what to do.
    """


def make_way(dest: "str | Path") -> "Path | None":
    """Clear a directory that sits where barca is about to put the artifact file ``dest``.

    Call this only for paths inside barca's own artifact directory, never for a path the
    user chose (a ``@sink``). An artifact is always one file, so a directory at its path is
    something barca did not make and cannot read. Nothing in it is ever deleted:

    - an empty directory is removed (there is nothing to lose);
    - any other directory is renamed to a sibling, ``<name>.moved-aside`` (``-2``, ``-3``,
      ... if that exists), with everything in it, and a warning on stderr names both paths.

    Only a directory is ever moved. Another process may be installing the same artifact at
    this moment (two runs, or the transfer helper and a worker), so what is at ``dest`` can
    change between looking and acting: both operations used here refuse anything that is not
    a directory at the moment they act (``rmdir``, and a rename of ``dest/``, which the
    kernel resolves only if it is a directory). A regular file, the artifact another process
    just put there, is never renamed.

    A symlink is left alone, whatever it points to: the rename that installs the artifact
    replaces the link itself and never reaches its target. (It is told apart before acting;
    barca's own processes never create one, so only a third party making a symlink there in
    that instant could have it followed.) Returns where a directory was
    moved to, or None. Raises ArtifactPathError when a directory is there and cannot be moved.
    """
    dest = Path(dest)
    if dest.is_symlink() or not dest.is_dir():
        return None
    try:
        dest.rmdir()
        return None
    except (FileNotFoundError, NotADirectoryError):
        return None  # another process cleared it, or put the artifact there, first
    except OSError as exc:
        if exc.errno not in (errno.ENOTEMPTY, errno.EEXIST):
            raise _blocked(dest, exc) from exc
    for n in range(1, 1000):
        aside = dest.with_name(dest.name + MOVED_ASIDE_SUFFIX + ("" if n == 1 else f"-{n}"))
        if os.path.lexists(aside):
            continue
        try:
            # The trailing separator makes this a rename of a directory or nothing.
            os.rename(f"{dest}{os.sep}", aside)
        except (FileNotFoundError, NotADirectoryError):
            return None  # another process moved it, or put the artifact there, first
        except OSError as exc:
            raise _blocked(dest, exc) from exc
        print(
            f"[barca] warning: {dest} is a directory, not an artifact. Moved it, with its "
            f"contents, to {aside}; barca does not use it, delete it if you do not need it.",
            file=sys.stderr,
            flush=True,
        )
        return aside
    raise _blocked(dest, FileExistsError("every .moved-aside name beside it is taken"))


def _blocked(dest: Path, exc: OSError) -> ArtifactPathError:
    return ArtifactPathError(
        f"a directory sits where the artifact {dest} belongs and could not be moved aside "
        f"({type(exc).__name__}: {exc}).\n"
        f"Barca renames such a directory to {dest.name}{MOVED_ASIDE_SUFFIX} and needs write "
        f"permission on {dest.parent} for that. Grant it, or move or remove the directory "
        "yourself, then run the command again. Nothing was deleted."
    )


def sha256_file(path: "str | Path") -> str:
    """The SHA-256 of a local file, hex: what the transfer and state helpers compare copies by."""
    import hashlib

    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _copy_local(src: "str | Path", dst: "str | Path") -> None:
    """Copy into a local store path, creating parents. Atomic at the destination."""
    dst = Path(dst)
    with staged_beside(dst) as tmp:
        shutil.copyfile(src, tmp)
        os.replace(tmp, dst)


def put_file(local_path: "str | Path", dest: str) -> None:
    """Upload a local file to the store at dest (chunked from disk, never in memory).

    dest may be a remote URI or a plain-path / file:// store root (a shared
    local or network directory), which is a stdlib copy.
    """
    local_dest = local_path_of(dest)
    if local_dest is not None:
        _copy_local(local_path, local_dest)
        return
    fs = get_fs(dest)
    parent = dest.rsplit("/", 1)[0]
    bucket = _bucket_of(dest)
    if "://" not in parent:
        parent = dest  # degenerate URI with no path segment; let put_file fail clearly
    elif bucket is None:
        try:
            fs.makedirs(parent, exist_ok=True)
        except Exception:
            # Object stores have no real directories; makedirs is best-effort.
            pass
    elif bucket not in _buckets_made:
        # One thread asks; the uploads that arrive meanwhile wait for its answer instead of
        # each asking (64 at once did, at the start of a run of many small artifacts).
        with _buckets_lock:
            if bucket not in _buckets_made:
                try:
                    fs.makedirs(parent, exist_ok=True)
                except Exception:
                    # Best-effort here too, and not asked again before an upload fails: a
                    # store that refuses the question would be asked once per upload, one
                    # at a time.
                    pass
                _buckets_made.add(bucket)
    try:
        fs.put_file(str(local_path), dest, **upload_options(dest, os.path.getsize(local_path)))
    except BaseException:
        # The bucket may have gone: the next upload to it (a retry) makes sure of it again.
        if bucket is not None:
            _buckets_made.discard(bucket)
        raise


# On S3, GCS and Azure `makedirs` makes or checks the bucket or container and nothing below it
# (object stores have no directories), at the cost of a request: with one per upload, a small
# artifact took two requests, not one (#1192). Each bucket is made sure of once per process,
# and again after an upload to it fails.
_BUCKET_PROTOCOLS = frozenset({"s3", "gcs", "abfs"})
_buckets_made: set[str] = set()
_buckets_lock = threading.Lock()


def _bucket_of(uri: str) -> "str | None":
    """`<protocol>://<bucket>` of an object-store URI whose `makedirs` only concerns the bucket;
    None for any other store."""
    try:
        protocol = protocol_of(uri)
    except KeyError:
        return None
    if protocol not in _BUCKET_PROTOCOLS:
        return None
    bucket = uri.split("://", 1)[1].split("/", 1)[0]
    return f"{protocol}://{bucket}" if bucket else None


def get_file(src: str, local_path: "str | Path") -> None:
    """Download src from the store to a local file (chunked to disk).

    src may be a remote URI or a plain-path / file:// store path.
    """
    local_src = local_path_of(src)
    if local_src is not None:
        shutil.copyfile(local_src, local_path)
        return
    get_fs(src).get_file(src, str(local_path))


# ─── Credential context for error messages ───────────────────────────────────
#
# What the configuration says about who is talking to the store, for the hint in front of an
# authentication error. Never a credential value: at most a fingerprint of one. Which identity
# the provider actually accepted is `_identity.resolve`, which asks the SDK.


def _fingerprint(value: Any) -> str | None:
    return (
        hashlib.sha256(value.encode()).hexdigest()[:16]
        if isinstance(value, str) and value
        else None
    )


def context(uri: str, fs: Any = None) -> dict[str, Any]:
    """Configured target and credential source, available even when authentication failed."""
    scheme = scheme_of(uri)
    protocol = {"s3a": "s3", "abfss": "abfs", "gs": "gcs"}.get(scheme, scheme)
    options = storage_options(protocol) if protocol else {}
    result = {
        "provider": protocol,
        "subject": None,
        "account": None,
        "source": "provider default credential chain",
        "recovery": "Verify the selected store's credentials and list permissions.",
    }
    if protocol == "s3":
        endpoint = (getattr(fs, "client_kwargs", {}) or options.get("client_kwargs", {})).get(
            "endpoint_url", ""
        )
        profile = options.get("profile") or os.environ.get("AWS_PROFILE", "default")
        key = getattr(fs, "key", None) or options.get("key") or os.environ.get("AWS_ACCESS_KEY_ID")
        result["source"] = f"AWS profile {profile}" if not key else "explicit access key"
        if _fingerprint(key):
            result["credential_fingerprint"] = _fingerprint(key)
        result["recovery"] = (
            "Reload the selected S3 access key/session token in storage options or AWS "
            "environment variables; run aws sts get-caller-identity with those same credentials."
            if key
            else f"Run aws sts get-caller-identity using AWS_PROFILE={shlex.quote(profile)}; "
            f"refresh that profile's credentials (for SSO: aws sso login --profile "
            f"{shlex.quote(profile)})."
        )
        hostname = (urlsplit(endpoint).hostname or "").lower()
        if hostname.endswith(".r2.cloudflarestorage.com"):
            result.update(
                provider="r2",
                account=hostname.split(".")[0],
                source="R2 API access key",
                recovery=(
                    "Reload or rotate the bucket-scoped R2 API credentials in the s3 storage "
                    "options."
                ),
            )
        elif endpoint and not (hostname == "amazonaws.com" or hostname.endswith(".amazonaws.com")):
            result.update(
                provider="s3-compatible",
                recovery="Verify the selected endpoint's access key and bucket list permission.",
            )
    elif protocol == "abfs":
        account = (
            getattr(fs, "account_name", None)
            or options.get("account_name")
            or os.environ.get("AZURE_STORAGE_ACCOUNT_NAME")
        )
        if not account and "@" in urlsplit(uri).netloc:
            account = urlsplit(uri).netloc.split("@", 1)[1].split(".")[0]
        tenant = options.get("tenant_id") or os.environ.get("AZURE_TENANT_ID")
        result.update(provider="azure", account=account, configured_tenant=tenant)
        result["source"] = "Azure DefaultAzureCredential chain"
        client = options.get("client_id") or os.environ.get("AZURE_CLIENT_ID")
        if client:
            result.update(source="Azure application credentials", configured_client_id=client)
            result["recovery"] = (
                "Verify AZURE_CLIENT_ID and AZURE_CLIENT_SECRET for the configured tenant, or "
                "clear those overrides to use Azure CLI credentials."
            )
        else:
            tenant_flag = f" --tenant {shlex.quote(tenant)}" if tenant else ""
            result["recovery"] = (
                f"Run az login{tenant_flag}; verify this identity has the required Storage Blob "
                "Data role on the selected account."
            )
        key = (
            getattr(fs, "account_key", None)
            or options.get("account_key")
            or os.environ.get("AZURE_STORAGE_ACCOUNT_KEY")
        )
        sas = getattr(fs, "sas_token", None) or options.get("sas_token")
        if key or sas:
            result.update(
                source="Azure shared key" if key else "Azure SAS",
                credential_fingerprint=_fingerprint(key or sas),
            )
            result["recovery"] = (
                "Reload the selected account's shared key or SAS; verify its read and list "
                "permissions."
            )
    elif protocol == "gcs":
        result.update(
            provider="gcs",
            account=getattr(fs, "project", None),
            source="Google application default or explicit credentials",
            recovery=(
                "Run gcloud auth application-default login, or point "
                "GOOGLE_APPLICATION_CREDENTIALS at the intended identity; verify bucket list "
                "permission."
            ),
        )
    elif protocol == "memory":
        result.update(
            subject="in-process memory filesystem",
            source="no credentials",
            recovery="No cloud identity is required.",
        )
    return result


def error_hint(uri: str, exc: BaseException, fs: Any = None) -> str | None:
    """One safe human line before an authentication/authorization provider error."""
    if not is_remote(uri) or "Identity:" in str(exc):
        return None
    names = {type(exc).__name__, type(exc.__cause__).__name__ if exc.__cause__ else ""}
    credential_errors = {
        "NoCredentialsError",
        "PartialCredentialsError",
        "DefaultCredentialsError",
        "CredentialUnavailableError",
        "ClientAuthenticationError",
        "RefreshError",
        "TokenRefreshError",
        "AuthenticationError",
    }
    if not (
        isinstance(exc, PermissionError)
        or http_status(exc) in (401, 403)
        or names & credential_errors
    ):
        return None
    details = context(uri, fs)
    account = f"; selected account {details['account']}" if details["account"] else ""
    tenant = (
        f"; configured tenant {details['configured_tenant']}"
        if details.get("configured_tenant")
        else ""
    )
    return (
        f"Identity: {details['source']}{account}{tenant}; effective principal unavailable "
        f"after authentication failure. {details['recovery']}"
    )


def describe_error(uri: str, exc: BaseException) -> str:
    """Provider error with configured identity/recovery when authentication failed."""
    message = f"{type(exc).__name__}: {exc}"
    hint = error_hint(uri, exc)
    return safe_error(f"{hint}\n{message}" if hint else message)


def check_store(root: str) -> None:
    """Raise unless the store holding `root` is positively there and can be listed.

    For a directory store that is the root directory itself. For an object store it is the
    bucket or container: a listing of it has to succeed (an empty one is fine). A bucket that
    was deleted, a misspelled name, an endpoint that answers 404 to everything and a store
    that cannot be reached all raise here, which is what tells them apart from one object
    being absent from a store that is otherwise fine.

    The error says which it was: FileNotFoundError when the store answers that the bucket is
    not there, PermissionError (naming the permission to grant) when it refuses the listing.

    Nothing is created: this never makes a bucket, a container or a directory.
    """
    local = local_path_of(root)
    if local is not None:
        with os.scandir(local) as entries:  # raises unless it is a readable directory
            next(entries, None)
        return
    try:
        fs = get_fs(root)
    except Exception as exc:
        hint = error_hint(root, exc)
        if hint:
            raise PermissionError(f"{hint}\n{type(exc).__name__}: {exc}") from exc
        raise
    container = fs._strip_protocol(root).strip("/").split("/", 1)[0]
    if not container:
        raise ValueError(f"no bucket or container in {root}")
    fs.invalidate_cache()
    # The listing comes first: it is what tells "not permitted" from "not there". An
    # existence check answers False for both.
    try:
        fs.ls(container, detail=False)
    except Exception as exc:
        status = http_status(exc)
        hint = error_hint(root, exc, fs)
        if hint:
            raise PermissionError(
                f"{hint}\nlisting {container!r} is not permitted ({type(exc).__name__}: {exc}). "
                f"These credentials may read and write objects but cannot list the "
                f"{_container_word(root)}; barca needs {list_permission(root)} to tell a "
                f"missing artifact from a missing store"
            ) from exc
        if isinstance(exc, FileNotFoundError) or status == 404:
            raise FileNotFoundError(
                f"{_container_word(root)} {container!r} was not found ({type(exc).__name__}: {exc})"
            ) from exc
        raise
    # A listing alone is not proof: some servers answer an unknown bucket with an empty one.
    if not fs.exists(container):
        raise FileNotFoundError(f"{_container_word(root)} {container!r} was not found")


def _container_word(root: str) -> str:
    return "container" if scheme_of(root) in ("abfs", "abfss", "az") else "bucket"


def list_permission(root: str) -> str:
    """The permission that lets these credentials list the store holding `root`."""
    scheme = scheme_of(root)
    if scheme in ("s3", "s3a"):
        return "s3:ListBucket on the bucket"
    if scheme in ("gs", "gcs"):
        return "storage.objects.list (in the Storage Object User role)"
    if scheme in ("abfs", "abfss", "az"):
        return "the Storage Blob Data Reader or Contributor role (list blobs)"
    return "permission to list it"


def http_status(exc: BaseException) -> int | None:
    """The HTTP status a cloud SDK attached to its error, if any.

    azure.core's HttpResponseError carries `status_code`; gcsfs and
    google.api_core errors carry `code`; requests-style errors carry
    `response.status_code`.
    """
    for value in (
        getattr(exc, "status_code", None),
        getattr(exc, "code", None),
        getattr(getattr(exc, "response", None), "status_code", None),
    ):
        if value is None:
            continue
        try:
            status = int(value)
        except (TypeError, ValueError):
            continue
        if 100 <= status <= 599:
            return status
    return None


def first_line(exc: BaseException) -> str:
    """The first line of an exception's message, or "" when it has none: storage errors
    (botocore, azure-core) often carry the whole request on the following lines."""
    lines = str(exc).strip().splitlines()
    return lines[0] if lines else ""


def exists(path: "str | Path") -> bool:
    """Existence check that works for local paths (a file, or a range of a pack: `_packs`) and
    remote URIs."""
    if ".pack#" in str(path):
        from barca import _packs

        if _packs.parse(path) is not None:
            return _packs.exists(path)
    if is_remote(path):
        return get_fs(path).exists(str(path))
    return os.path.exists(str(path))


def size(path: "str | Path") -> int:
    """Size in bytes for a local path (a file, or a range of a pack) or remote URI."""
    if ".pack#" in str(path):
        from barca import _packs

        if _packs.parse(path) is not None:
            return _packs.size(path)
    if is_remote(path):
        return int(get_fs(path).size(str(path)))
    return os.stat(str(path)).st_size


def join(base: "str | Path", name: str) -> "str | Path":
    """Join a filename onto a base dir or URI prefix without mangling the URI."""
    if is_remote(base) or scheme_of(base) == "file":
        return str(base).rstrip("/") + "/" + name
    return Path(base) / name


def suffix(path: "str | Path") -> str:
    """File extension of the last path segment (URI-safe — never pathlib on URIs)."""
    s = str(path)
    if "://" in s:
        s = urlsplit(s).path
    name = s.rstrip("/").rsplit("/", 1)[-1]
    dot = name.rfind(".")
    return name[dot:] if dot > 0 else ""
