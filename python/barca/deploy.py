"""Trusted deployments for a single host. See barca docs server-mode.

Only an operator with filesystem access to the deployment store can activate code.
A bundle is executable code. Review it before applying it, just like a checkout.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import fcntl
import hashlib
import http.client
import json
import os
import re
import shlex
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path, PurePosixPath
from typing import Any

from barca.api import BarcaError, _find_binary

LIMIT = 32 * 1024 * 1024
EMPTY = {"number": 0, "digest": None, "baseline": None}


def _encode(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _digest(value: Any) -> str:
    return hashlib.sha256(_encode(value)).hexdigest()


def _read(path: str) -> dict:
    with contextlib.nullcontext(sys.stdin.buffer) if path == "-" else open(path, "rb") as stream:
        data = stream.read(LIMIT + 1)
    if len(data) > LIMIT:
        raise ValueError("deployment input exceeds 32 MiB")
    obj = json.loads(data)
    if not isinstance(obj, dict):
        raise ValueError("expected a JSON object")
    return obj


def _sources(root: Path) -> dict[str, str]:
    files = {}
    for directory, dirs, names in os.walk(root):
        dirs[:] = [
            d
            for d in dirs
            if not d.startswith(".")
            and d not in {"__pycache__", "node_modules", "venv", "target", "target-local"}
        ]
        for name in names:
            if name.startswith(".") or not name.endswith(".py"):
                continue
            path = Path(directory) / name
            if path.is_symlink() or not path.is_file():
                raise ValueError(f"expected a regular source file at {path}")
            files[path.relative_to(root).as_posix()] = path.read_bytes().decode()
    if not files:
        raise ValueError("no Python source files")
    return files


def _write(root: Path, files: dict[str, str]) -> None:
    if not files or len(files) > 4096:
        raise ValueError("expected 1 to 4096 Python files")
    for name, source in files.items():
        path = PurePosixPath(name)
        if (
            path.is_absolute()
            or str(path) != name
            or path.suffix != ".py"
            or any(part.startswith(".") for part in path.parts)
            or "\\" in name
            or not isinstance(source, str)
        ):
            raise ValueError(f"invalid source path or content {name!r}")
        compile(source, name, "exec")
        dest = root / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        with dest.open("xb") as f:
            f.write(source.encode())


def _environment() -> dict[str, str]:
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith("BARCA_") and k not in {"PYTHONPATH", "PYTHONHOME"}
    }
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    return env


def _run(root: Path, *args: str) -> dict:
    run = subprocess.run(
        [_find_binary(), *args, "--local", "--json"],
        cwd=root,
        env=_environment(),
        capture_output=True,
        text=True,
        timeout=300,
    )
    if run.returncode:
        raise ValueError(run.stderr.strip() or "Barca refused candidate")
    return json.loads(run.stdout)


def _result(root: Path, target: str, mode: str = "off", partition: str | None = None) -> dict:
    """Capture artifact bytes before the temporary build directory goes away."""
    from barca import _packs

    if not target or target.startswith("-"):
        raise ValueError("expected an asset target")
    selection = ["--partition", partition] if partition else []
    run = _run(root, "get", target, "--sinks", mode, *selection)
    output = run["final_output"]
    if not output:
        raise ValueError("no result to publish")
    if any("run_hash" not in step for step in run["steps"]):
        # The execution summary collapses partitioned steps. The run's key
        # ledger includes the exact hashes and packed paths, even for cache hits.
        history = subprocess.run(
            [_find_binary(), "history", run["run_id"], "--keys", "--local", "--json"],
            cwd=root,
            env=_environment(),
            capture_output=True,
            text=True,
            timeout=300,
        )
        if history.returncode:
            raise ValueError(history.stderr.strip())
        versions = {}
        refs = []
        for line in history.stdout.splitlines():
            row = json.loads(line)
            if row["type"] != "key":
                continue
            versions[row["node_id"]] = row["run_hash"]
            if target in (row["node"], row["node"].rsplit(":", 1)[-1]):
                refs.append(
                    (
                        row.get("partition") or None,
                        {
                            "path": row["artifact"],
                            "format": row["format"],
                            "size_bytes": row["size_bytes"],
                        },
                    )
                )
        if not refs:
            raise ValueError(f"no recorded artifacts for {target}")
        refs.sort(key=lambda pair: pair[0] or "")
    else:
        versions = {step["id"]: step["run_hash"] for step in run["steps"]}
        refs = [(None, output["_barca_artifact"])]
    return _capture(
        refs, versions, partition, lambda key, meta: _packs.read_any(root / meta["path"])
    )


def _capture(refs, versions, partition, read) -> dict:
    artifacts = []
    size = 0
    for key, meta in refs:
        size += meta["size_bytes"]
        if size > LIMIT:
            raise ValueError("results exceed 32 MiB. Select fewer keys with --partition")
        raw = read(key, meta)
        if len(raw) != meta["size_bytes"]:
            raise ValueError("artifact size changed during transfer")
        if key is None and meta["format"] == "json":
            value = json.loads(raw)
            return {"inputs_and_definitions": versions, "value": value, "content": _digest(value)}
        artifacts.append(
            {
                "key": key,
                "format": meta["format"],
                "data": base64.b64encode(raw).decode("ascii"),
                "sha256": hashlib.sha256(raw).hexdigest(),
            }
        )
    return {
        "inputs_and_definitions": versions,
        "artifacts": artifacts,
        "partition": partition,
        "content": _digest(artifacts),
    }


def _fetch_input(
    work: Path, server: str, name: str, partition: str | None, trust_pickle: bool
) -> dict:
    """Read bytes and exact versions from one server run, including cached keys."""
    from urllib.parse import quote, urlencode

    from barca.client import _Connection

    if not name or name.startswith("-"):
        raise ValueError("invalid input name")
    env = _environment()
    if "BARCA_SERVER_TOKEN" in os.environ:
        env["BARCA_SERVER_TOKEN"] = os.environ["BARCA_SERVER_TOKEN"]
    connection = _Connection(server, timeout=300)

    def fetch(selection):
        args = ["--partition", selection] if selection else []
        return subprocess.run(
            [_find_binary(), "get", name, "--server", server, "--json", *args],
            cwd=work,
            env=env,
            capture_output=True,
            text=True,
            timeout=300,
        )

    response = fetch(partition)
    if partition and response.returncode == 2 and "Drop --partition." in response.stderr:
        # A scalar input shared by the selected target keys has no selector.
        partition = None
        response = fetch(None)
    if response.returncode:
        raise ValueError(response.stderr.strip())
    run = json.loads(response.stdout)
    output = run["final_output"]
    if not output or "_barca_partitions" in output:
        raise ValueError("input needs listed keys. Select fewer keys with --partition")
    if "_barca_artifact" in output:
        refs = [(None, output["_barca_artifact"])]
    else:
        refs = [(key, ref["_barca_artifact"]) for key, ref in sorted(output.items())]
    endpoint = "/runs/" + quote(run["run_id"], safe="") + "/output"
    if any("run_hash" not in step for step in run["steps"]):
        ledger = json.loads(connection._send("GET", endpoint + "?versions=true"))
        if ledger.get("run_id") != run["run_id"] or not ledger.get("versions"):
            raise ValueError("server did not confirm exact input versions")
        versions = ledger["versions"]
    else:
        versions = {step["id"]: step["run_hash"] for step in run["steps"]}

    def read(key, meta):
        if meta["format"] == "pickle" and not trust_pickle:
            raise ValueError(
                "pickle can execute code. Use --trust-pickle only with a trusted server"
            )
        query = "?" + urlencode({"partition": key}) if key is not None else ""
        return connection._send("GET", endpoint + query, partitioned=key is not None)

    return {**_capture(refs, versions, partition, read), "partition": partition}


def _pin_input(work: Path, name: str, result: dict) -> str:
    """Reproduce the same temporary upload pins in the local build and replay."""
    items: list[dict] = result.get("artifacts") or [{"key": None, "format": "json"}]
    identities = set()
    for item in items:
        fmt = item["format"]
        if fmt not in ("json", "parquet", "csv", "pickle"):
            raise ValueError("unsupported input format")
        key = item["key"]
        target = name if key is None else f"{name}[{key}]"
        with tempfile.NamedTemporaryFile(suffix=f".{fmt}") as f:
            f.write(
                _encode(result["value"])
                if "value" in result
                else base64.b64decode(item["data"], validate=True)
            )
            f.flush()
            pin = _run(work, "pin", target, "--from-file", f.name)
        step = pin["node_id"]
        if step not in result["inputs_and_definitions"]:
            raise ValueError("input does not identify the same server asset key")
        identities.add(step.split("[", 1)[0])
    if len(identities) != 1:
        raise ValueError("expected one input asset")
    return identities.pop()


def _input_versions(node: str, versions: dict) -> dict:
    return {
        step: version
        for step, version in versions.items()
        if step == node or step.startswith(node + "[")
    }


def _import_inputs(
    work: Path, server: str, names: list[str], partition: str | None, trust_pickle: bool
) -> dict:
    imported: dict[str, dict] = {}
    pending: set[str] = set()

    def load(name: str, selection: str | None) -> None:
        if name in imported:
            return
        pending.add(name)
        result = _fetch_input(work, server, name, selection, trust_pickle)
        while True:
            try:
                identity = _pin_input(work, name, result)
                break
            except ValueError as error:
                # The pin command validates runtime membership against a recorded
                # source. Load that source first, then retry the same bytes.
                try:
                    detail = json.loads(str(error))
                except ValueError:
                    raise error from None
                source = re.fullmatch(
                    r"partition keys are unknown: run (\w+) first", detail.get("error", "")
                )
                if not source or detail.get("code") != 2 or source[1] in pending | imported.keys():
                    raise
                load(source[1], None)
        pending.remove(name)
        imported[name] = {
            "id": identity,
            "versions": _input_versions(identity, result["inputs_and_definitions"]),
            "content": result["content"],
            "partition": result["partition"],
            # JSON sorts object keys. Replay needs membership sources first.
            "order": len(imported),
        }

    for name in names:
        load(name, partition)
    return imported


def build(
    root: Path,
    parent: dict,
    targets: list[str],
    *,
    server: str | None = None,
    inputs: list[str] | None = None,
    trust_pickle: bool = False,
    publish_local: Path | None = None,
    partition: str | None = None,
) -> dict:
    """Capture the exact sources before computing, isolated from checkout edits."""
    files = _sources(root)
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        _write(work, files)
        (work / "barca.toml").touch()
        graph = _run(work, "list")["nodes"]
        if not graph:
            raise ValueError("empty graph")
        if inputs and (not server or not targets):
            raise ValueError("--input requires --server and --target")
        imported = (
            _import_inputs(work, server, inputs or [], partition, trust_pickle) if server else {}
        )
        mode = f"local:{publish_local.resolve()}" if publish_local else "off"
        results = {target: _result(work, target, mode, partition) for target in targets}
        for record in imported.values():
            used = {
                step
                for result in results.values()
                for step in _input_versions(record["id"], result["inputs_and_definitions"])
            }
            if not used:
                raise ValueError("the chosen server input is outside the target graph")
            if not used.issubset(record["versions"]):
                raise ValueError("the server did not supply every input key used by the target")
    manifest = {"files": files, "graph": graph}
    bundle = {
        "parent": parent,
        "manifest": manifest,
        "digest": _digest(manifest),
        "results": results,
        "imports": imported,
        "request": uuid.uuid4().hex,
    }
    if len(_encode(bundle)) >= LIMIT:
        raise ValueError("bundle exceeds 32 MiB")
    return bundle


@contextlib.contextmanager
def _database(store: Path):
    store.mkdir(mode=0o700, parents=True, exist_ok=True)
    with contextlib.closing(sqlite3.connect(store / "deployments.db", timeout=30)) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS activations (
            number INTEGER PRIMARY KEY AUTOINCREMENT, request TEXT UNIQUE NOT NULL,
            payload TEXT NOT NULL, receipt TEXT NOT NULL, bundle BLOB NOT NULL,
            activated_at TEXT DEFAULT CURRENT_TIMESTAMP)""")
        yield db


def _head(db: sqlite3.Connection) -> dict:
    row = db.execute("SELECT receipt FROM activations ORDER BY number DESC LIMIT 1").fetchone()
    return json.loads(row[0]) if row else dict(EMPTY)


def current(store: Path) -> dict:
    with _database(store) as db:
        return _head(db)


def _lock(store: Path, name: str = "active.lock"):
    lock = (store / name).open("a+b")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock.close()
        raise ValueError("deployment busy. Drain the active server before promoting") from None
    return lock


@contextlib.contextmanager
def _activation_lock(store: Path, restart: bool):
    # A request lives only as long as this process holds the lock. No PID
    # files, signals to unrelated processes, or network control endpoint.
    if not restart:
        with _lock(store):
            yield
        return
    with _lock(store, "restart.lock"):
        deadline = time.monotonic() + 120
        while True:
            try:
                active = _lock(store)
                break
            except ValueError:
                if time.monotonic() >= deadline:
                    raise ValueError(
                        "managed server did not finish draining in 120 seconds"
                    ) from None
                time.sleep(0.1)
        with active:
            yield


def _ids(graph: list[dict]) -> dict[str, str]:
    return {n["id"]: n["kind"] for n in graph}


def _verify_results(work: Path, bundle: dict) -> None:
    # A supplied input has an upload hash on the laptop. Recreate that
    # exact boundary separately so validation never changes a live operator pin.
    with tempfile.TemporaryDirectory() as tmp:
        replay = Path(tmp)
        if bundle["imports"]:
            _write(replay, bundle["manifest"]["files"])
            (replay / "barca.toml").touch()
        for name, record in sorted(
            bundle["imports"].items(), key=lambda item: item[1].get("order", 0)
        ):
            observed = _result(work, name, partition=record.get("partition"))
            versions = observed["inputs_and_definitions"]
            # Earlier scalar bundles also recorded the input's ancestors.
            if "partition" in record:
                versions = _input_versions(record["id"], versions)
            if (
                observed["content"] != record["content"]
                or versions != record["versions"]
                or _pin_input(replay, name, observed) != record["id"]
            ):
                raise ValueError(f"upstream {name} changed. Pull current and recompute")
        for target, claimed in bundle["results"].items():
            selection = claimed.get("partition")
            observed = _result(work, target, partition=selection)
            checked = (
                _result(replay, target, partition=selection) if bundle["imports"] else observed
            )
            if _encode(checked) != _encode(claimed) or observed["content"] != claimed["content"]:
                raise ValueError(
                    f"result or inputs changed for {target}. Pull current and recompute"
                )


def _active_manifest(db: sqlite3.Connection, store: Path, head: dict) -> dict:
    row = db.execute("SELECT bundle FROM activations WHERE number=?", (head["number"],)).fetchone()
    manifest = json.loads(row[0])["manifest"]
    work = store / head["directory"]
    if (
        _digest(manifest) != head["digest"]
        or _sources(work) != manifest["files"]
        or (work / "barca.toml").read_bytes()
    ):
        raise ValueError("deployment files differ from the activated snapshot")
    return manifest


def promote(store: Path, bundle: dict, kind: str, reason: str, *, restart: bool = False) -> dict:
    """Commit the generation and its result provenance under one compare-and-swap."""
    if kind not in {"release", "patch"} or not reason.strip():
        raise ValueError("expected a release or patch with a reason")
    payload = _digest([kind, reason, bundle])
    with _database(store) as db, db:
        db.execute("BEGIN IMMEDIATE")
        previous = db.execute(
            "SELECT payload, receipt FROM activations WHERE request=?", (bundle["request"],)
        ).fetchone()
        if previous:
            if previous[0] != payload:
                raise ValueError("request ID already used for another payload")
            return json.loads(previous[1])
        head = _head(db)
        if bundle["parent"] != head:
            raise ValueError(
                f"stale parent. Pull version {head['number']} ({head['digest']}) and recompute"
            )
        manifest = bundle["manifest"]
        if _digest(manifest) != bundle["digest"] or len(_encode(bundle)) > LIMIT:
            raise ValueError("bad snapshot digest or size")
        if kind == "patch" and not head["number"]:
            raise ValueError("deploy a repository release first")
        with _activation_lock(store, restart):
            work = Path(tempfile.mkdtemp(prefix="generation-", dir=store))
            try:
                _write(work, manifest["files"])
                (work / "barca.toml").touch()
                graph = _run(work, "list")["nodes"]
                if not graph or graph != manifest["graph"]:
                    raise ValueError("graph does not match source snapshot")
                if head["number"]:
                    old = store / head["directory"]
                    old_graph = _active_manifest(db, store, head)["graph"]
                    if kind == "patch" and _ids(graph) != _ids(old_graph):
                        raise ValueError("a patch must preserve the deployed node IDs and kinds")
                    # A publication row can refer to a relative path in the project.
                    # Carry its bytes with the ledger, keeping code from the new snapshot.
                    shutil.copytree(
                        old,
                        work,
                        dirs_exist_ok=True,
                        symlinks=True,
                        ignore=shutil.ignore_patterns(
                            ".barca", "*.py", "*.pyc", "__pycache__", "barca.toml"
                        ),
                    )
                    if (old / ".barca").exists():
                        shutil.copytree(
                            old / ".barca", work / ".barca", dirs_exist_ok=True, symlinks=True
                        )
                        pins = _run(work, "pin")["pins"]
                        for pin in pins:
                            if _ids(graph).get(pin["node_id"].split("[", 1)[0]) != "asset":
                                raise ValueError("release would remove a pinned asset")
                _verify_results(work, bundle)
                if _sources(work) != manifest["files"] or (work / "barca.toml").read_bytes():
                    raise ValueError("candidate changed its own source or configuration")
                cursor = db.execute(
                    "INSERT INTO activations(request,payload,receipt,bundle) VALUES(?,?,?,?)",
                    (bundle["request"], payload, "{}", _encode(bundle)),
                )
                number = cursor.lastrowid
                receipt = {
                    "number": number,
                    "digest": bundle["digest"],
                    "kind": kind,
                    "baseline": number if kind == "release" else head["baseline"],
                    "reason": reason,
                    "directory": work.name,
                    "parent": head["number"],
                    "results": {k: v["content"] for k, v in bundle["results"].items()},
                }
                db.execute(
                    "UPDATE activations SET receipt=? WHERE number=?", (_encode(receipt), number)
                )
                db.commit()
                return receipt
            except BaseException:
                if db.in_transaction:
                    db.rollback()
                    shutil.rmtree(work, ignore_errors=True)
                raise


def snapshot(store: Path) -> dict:
    with _database(store) as db, db:
        db.execute("BEGIN")
        head = _head(db)
        if not head["number"]:
            raise ValueError("no active deployment")
        return {"head": head, "manifest": _active_manifest(db, store, head)}


def _checkout(snapshot_data: dict, dest: Path) -> dict:
    head = snapshot_data["head"]
    manifest = snapshot_data["manifest"]
    if _digest(manifest) != head["digest"]:
        raise ValueError("snapshot does not match the deployment receipt")
    dest.mkdir()
    try:
        _write(dest, manifest["files"])
    except BaseException:
        shutil.rmtree(dest, ignore_errors=True)
        raise
    return head


def pull(store: Path, dest: Path) -> dict:
    return _checkout(snapshot(store), dest)


def _identity(head: dict, manifest: dict) -> str:
    sources = json.dumps(
        manifest["files"], sort_keys=True, ensure_ascii=False, separators=(",", ":")
    ).encode()
    return f"{head['number']}:{hashlib.sha256(sources).hexdigest()}"


def publish(store: Path, bundle: dict) -> dict:
    """Deliver trusted values to deployed destinations without installing code or pins."""
    deployed = snapshot(store)
    head = deployed["head"]
    if bundle["parent"] != head:
        raise ValueError("stale parent. Pull current and recompute")
    manifest = deployed["manifest"]
    if not bundle["results"]:
        raise ValueError("publish needs a build with at least one target")
    assets = [n for n, k in _ids(manifest["graph"]).items() if k == "asset"]
    versions = {}
    for record in bundle["imports"].values():
        imported = _input_versions(record["id"], record["versions"])
        if not imported:
            raise ValueError("missing server input versions")
        versions.update(imported)
    requests = []
    for target, result in bundle["results"].items():
        matches = [n for n in assets if target in (n, n.rsplit(":", 1)[-1])]
        if len(matches) != 1:
            raise ValueError(f"expected a single deployed asset for {target}")
        node = matches[0]
        if ("value" in result) == ("artifacts" in result):
            raise ValueError(f"expected one result representation for {target}")
        field = "artifacts" if "artifacts" in result else "value"
        if _digest(result[field]) != result["content"]:
            raise ValueError(f"result digest mismatch for {target}")
        keys = [a["key"] for a in result["artifacts"]] if field == "artifacts" else [None]
        for key in keys:
            step = node if key is None else f"{node}[{key}]"
            if step not in result["inputs_and_definitions"]:
                raise ValueError(f"missing computation for {step}")
        requests.append(
            {
                "node_id": node,
                "deployment": _identity(head, manifest),
                field: result[field],
                "imports": versions,
            }
        )
    answers = []
    # Keep the Unix address short even when the store is nested deeply.
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        path = Path(directory) / "server"
        path.symlink_to((store / head["directory"] / ".barca/serve.sock").resolve())
        for request in requests:
            conn = http.client.HTTPConnection("localhost", timeout=300)
            try:
                conn.sock = socket.socket(socket.AF_UNIX)
                conn.sock.settimeout(300)
                conn.sock.connect(str(path))
                conn.request(
                    "POST", "/publish", _encode(request), {"Content-Type": "application/json"}
                )
                response = conn.getresponse()
                answer = json.loads(response.read())
                if response.status != 200:
                    raise ValueError(answer.get("error", "server refused publication"))
                answers.append(answer)
            finally:
                conn.close()
    return {"number": head["number"], "results": answers}


def _remote(args: argparse.Namespace) -> dict:
    """Use the operator's SSH session. The host runs the same activation checks."""
    if not args.store.is_absolute() or not args.host.strip() or args.host.startswith("-"):
        raise ValueError("expected an SSH host and an absolute remote store path")
    action = "snapshot" if args.action == "pull" else args.action
    command = [args.host_python, "-I", "-m", "barca.deploy", action, str(args.store)]
    data = b""
    if action == "publish":
        bundle = _read(args.bundle)
        data = _encode(
            {"parent": bundle["parent"], "results": bundle["results"], "imports": bundle["imports"]}
        )
        command.append("-")
    if action == "patch":
        data = _encode(_read(args.bundle))
        command.extend(["-", f"--reason={args.reason}"])
        if args.restart:
            command.append("--restart")
    # SSH runs its command through a remote shell. Quote every argument and
    # keep the candidate (including source and values) on standard input.
    response = subprocess.run(
        ["ssh", "-T", "-o", "BatchMode=yes", "--", args.host, shlex.join(command)],
        input=data,
        stdout=subprocess.PIPE,
    )
    if response.returncode:
        raise ValueError("remote deployment command failed. Check current before retrying.")
    result = json.loads(response.stdout)
    if not isinstance(result, dict):
        raise ValueError("invalid response from deployment host")
    return _checkout(result, args.directory) if action == "snapshot" else result


def _launch(store: Path, args: list[str], fd: int) -> subprocess.Popen:
    with _database(store) as db:
        head = _head(db)
        if not head["number"]:
            raise ValueError("no active deployment")
        work = store / head["directory"]
        manifest = _active_manifest(db, store, head)
        identity = _identity(head, manifest)
        binary = _find_binary()
        return subprocess.Popen(
            [binary, "serve", *args],
            cwd=work,
            pass_fds=(fd,),
            env=dict(_environment(), BARCA_DEPLOYMENT=identity),
        )


def _restart_requested(store: Path) -> bool:
    try:
        with _lock(store, "restart.lock"):
            return False
    except ValueError:
        return True


def serve(store: Path, args: list[str]) -> None:
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    with _lock(store, "supervisor.lock"):
        while not stopping:
            if _restart_requested(store):
                time.sleep(0.1)
                continue
            with _lock(store) as active:
                child = _launch(store, args, active.fileno())
                try:
                    while not stopping and not _restart_requested(store):
                        status = child.poll()
                        if status is not None:
                            raise SystemExit(status)
                        time.sleep(0.1)
                finally:
                    if child.poll() is None:
                        child.terminate()
                    status = child.wait()
                    if status != 0 and not stopping:
                        raise SystemExit(status)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for name in ["current", "release", "build", "patch", "pull", "snapshot", "serve", "publish"]:
        cmd = commands.add_parser(name)
        if name in {"current", "pull", "patch", "publish"}:
            cmd.add_argument("--host", help="trusted deployment host or SSH alias")
            cmd.add_argument("--host-python", help="remote Python with Barca installed")
        if name != "build":
            cmd.add_argument("store", type=Path)
        if name in {"release", "build", "pull"}:
            cmd.add_argument("directory", type=Path)
        if name in {"release", "patch"}:
            cmd.add_argument("--reason", required=True)
            cmd.add_argument(
                "--restart", action="store_true", help="drain and restart a managed server"
            )
        if name == "build":
            cmd.add_argument("--parent", required=True)
            cmd.add_argument("--target", action="append", default=[])
            cmd.add_argument("--server")
            cmd.add_argument(
                "--trust-pickle",
                action="store_true",
                help="allow executable pickle inputs from this trusted server",
            )
            cmd.add_argument("--input", action="append", default=[])
            cmd.add_argument("--publish-local", type=Path)
            cmd.add_argument("--partition", help="select result keys as in barca get --partition")
        if name in {"patch", "publish"}:
            cmd.add_argument("bundle")
        if name == "serve":
            cmd.add_argument("--port", type=int, default=8274)
            cmd.add_argument("--no-schedule", action="store_true")
    a = parser.parse_args()
    try:
        if getattr(a, "host_python", None) and not a.host:
            raise ValueError("--host-python requires --host")
        if getattr(a, "host", None) is not None:
            a.host_python = a.host_python or "python3"
            result = _remote(a)
        elif a.action == "snapshot":
            result = snapshot(a.store)
        elif a.action == "build":
            result = build(
                a.directory,
                _read(a.parent),
                a.target,
                server=a.server,
                inputs=a.input,
                trust_pickle=a.trust_pickle,
                publish_local=a.publish_local,
                partition=a.partition,
            )
        elif a.action == "release":
            if a.store.resolve().is_relative_to(a.directory.resolve()):
                raise ValueError("keep the deployment store outside the source directory")
            result = promote(
                a.store,
                build(a.directory, current(a.store), []),
                "release",
                a.reason,
                restart=a.restart,
            )
        elif a.action == "publish":
            result = publish(a.store, _read(a.bundle))
        elif a.action == "patch":
            result = promote(a.store, _read(a.bundle), "patch", a.reason, restart=a.restart)
        elif a.action == "pull":
            result = pull(a.store, a.directory)
        elif a.action == "serve":
            serve(a.store, ["--port", str(a.port), *(["--no-schedule"] if a.no_schedule else [])])
            return
        else:
            result = current(a.store)
        print(_encode(result).decode())
    except (
        BarcaError,
        OSError,
        ValueError,
        KeyError,
        TypeError,
        SyntaxError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
    ) as e:
        parser.error(str(e))


if __name__ == "__main__":
    main()
