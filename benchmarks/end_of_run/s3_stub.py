"""A stand-in S3 server with a fixed latency per request, for timing barca's store traffic.

    python benchmarks/end_of_run/s3_stub.py --port 9911 --latency-ms 20 [--mbps 50]
        [--stats stats.json]

Answers what s3fs sends for barca's uploads, fetches, store checks and metadata backups:
PutObject, GetObject (with `Range`), HeadObject, HeadBucket, ListObjectsV2, DeleteObject,
DeleteObjects and multipart uploads. Objects are kept in memory. Every request is answered
`--latency-ms` after its body arrived, without holding anything else up: the server is one
asyncio loop that only sleeps, so it stays far from being the limit (over 10,000 requests a
second on one core) and what a client measures is the client. Any access key is accepted;
signatures are not checked.

`--mbps` adds an uplink: uploaded bodies pass at that many megabytes a second, one after
another (ten parts sent at once take as long as the same bytes in one request), so a large
upload such as a metadata backup takes its size over the rate. Without it a body costs nothing.

`GET /_stats` returns the request counts by method, the number of objects and their bytes, and
the largest number of requests in flight at once; `POST /_reset` forgets every object and count.
With `--stats`, the same JSON is written there on SIGTERM.

Faults, for tests of what barca records when the store misbehaves
(python/tests/test_remote_many_small.py):

- `POST /_fail?key=<text>` answers 403 to every PutObject whose key contains `<text>` (each
  call adds a text);
- `POST /_hold?key=<text>` keeps every PutObject whose key contains `<text>` waiting until
  `POST /_release`;
- `POST /_reset` and `POST /_release` end both.

Not S3: no versions, no ACLs, no pagination beyond `max-keys`/`continuation-token`, no
signature check. It does not replace MinIO for tests of what the S3 client does
(python/tests/test_remote_*_backends.py).
"""

import argparse
import asyncio
import hashlib
import json
import signal
import sys
import urllib.parse
from xml.sax.saxutils import escape

OBJECTS: dict[str, bytes] = {}
UPLOADS: dict[str, dict[int, bytes]] = {}
COUNTS: dict[str, int] = {}
STATE = {
    "in_flight": 0,
    "max_in_flight": 0,
    "latency": 0.0,
    "next_upload": 0,
    "rate": 0.0,
    "link_free_at": 0.0,
}
FAULTS: dict = {"fail": [], "hold": None, "held": 0, "released": None}


def stats() -> dict:
    return {
        "requests": dict(sorted(COUNTS.items())),
        "objects": len(OBJECTS),
        "bytes": sum(len(v) for v in OBJECTS.values()),
        "max_in_flight": STATE["max_in_flight"],
        "held": FAULTS["held"],
    }


def xml(body: str) -> bytes:
    return ('<?xml version="1.0" encoding="UTF-8"?>' + body).encode()


def etag(data: bytes) -> str:
    return '"' + hashlib.md5(data).hexdigest() + '"'


def unchunk(body: bytes) -> bytes:
    """Decode an `aws-chunked` body (`<hex size>[;ext]\\r\\n<data>\\r\\n` ... `0\\r\\n<trailers>`)."""
    out = bytearray()
    at = 0
    while True:
        end = body.index(b"\r\n", at)
        size = int(body[at:end].split(b";", 1)[0], 16)
        if size == 0:
            return bytes(out)
        out += body[end + 2 : end + 2 + size]
        at = end + 2 + size + 2


def listing(bucket: str, q: dict) -> bytes:
    prefix = q.get("prefix", "")
    delimiter = q.get("delimiter", "")
    max_keys = int(q.get("max-keys", "1000"))
    after = q.get("continuation-token") or q.get("start-after") or ""
    base = bucket + "/"
    keys = sorted(
        k[len(base) :] for k in OBJECTS if k.startswith(base) and k[len(base) :].startswith(prefix)
    )
    contents, prefixes, last, truncated = [], [], "", False
    for key in keys:
        if key <= after:
            continue
        rest = key[len(prefix) :]
        if delimiter and delimiter in rest:
            common = prefix + rest.split(delimiter, 1)[0] + delimiter
            if common not in prefixes:
                prefixes.append(common)
            continue
        if len(contents) >= max_keys:
            truncated = True
            break
        data = OBJECTS[base + key]
        contents.append(
            f"<Contents><Key>{escape(key)}</Key><LastModified>2026-01-01T00:00:00.000Z"
            f"</LastModified><ETag>{escape(etag(data))}</ETag><Size>{len(data)}</Size>"
            "<StorageClass>STANDARD</StorageClass></Contents>"
        )
        last = key
    return xml(
        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        f"<Name>{escape(bucket)}</Name><Prefix>{escape(prefix)}</Prefix>"
        f"<KeyCount>{len(contents)}</KeyCount><MaxKeys>{max_keys}</MaxKeys>"
        f"<IsTruncated>{'true' if truncated else 'false'}</IsTruncated>"
        + (f"<NextContinuationToken>{escape(last)}</NextContinuationToken>" if truncated else "")
        + "".join(contents)
        + "".join(
            f"<CommonPrefixes><Prefix>{escape(p)}</Prefix></CommonPrefixes>" for p in prefixes
        )
        + "</ListBucketResult>"
    )


def answer(method: str, target: str, headers: dict, body: bytes) -> tuple[int, dict, bytes]:
    parsed = urllib.parse.urlsplit(target)
    path = urllib.parse.unquote(parsed.path).lstrip("/")
    q = {k: v[0] for k, v in urllib.parse.parse_qs(parsed.query, keep_blank_values=True).items()}
    bucket, _, key = path.partition("/")
    full = f"{bucket}/{key}"
    if path == "_stats":
        return 200, {"Content-Type": "application/json"}, json.dumps(stats()).encode()
    if path in ("_reset", "_release"):
        if path == "_reset":
            OBJECTS.clear()
            UPLOADS.clear()
            COUNTS.clear()
            STATE["max_in_flight"] = 0
        FAULTS.update(fail=[], hold=None)
        FAULTS["released"].set()
        return 200, {}, b""
    if path == "_fail":
        FAULTS["fail"].append(q.get("key", ""))
        return 200, {}, b""
    if path == "_hold":
        FAULTS["hold"] = q.get("key", "")
        FAULTS["released"].clear()
        return 200, {}, b""
    if method == "PUT" and key and any(text in key for text in FAULTS["fail"]):
        return (
            403,
            {"Content-Type": "application/xml"},
            xml("<Error><Code>AccessDenied</Code><Message>refused by the stub</Message></Error>"),
        )
    if "aws-chunked" in headers.get("content-encoding", "") or headers.get(
        "x-amz-content-sha256", ""
    ).startswith("STREAMING-"):
        body = unchunk(body)
    if method == "PUT" and key:
        if "uploadId" in q:
            UPLOADS.setdefault(q["uploadId"], {})[int(q["partNumber"])] = body
            return 200, {"ETag": etag(body)}, b""
        OBJECTS[full] = body
        return 200, {"ETag": etag(body)}, b""
    if method == "PUT":
        return 200, {}, b""  # CreateBucket
    if method == "POST" and "uploads" in q:
        STATE["next_upload"] += 1
        upload = f"u{STATE['next_upload']}"
        UPLOADS[upload] = {}
        return (
            200,
            {},
            xml(
                f"<InitiateMultipartUploadResult><Bucket>{escape(bucket)}</Bucket>"
                f"<Key>{escape(key)}</Key><UploadId>{upload}</UploadId>"
                "</InitiateMultipartUploadResult>"
            ),
        )
    if method == "POST" and "uploadId" in q:
        parts = UPLOADS.pop(q["uploadId"], {})
        data = b"".join(parts[n] for n in sorted(parts))
        OBJECTS[full] = data
        return (
            200,
            {},
            xml(
                f"<CompleteMultipartUploadResult><Bucket>{escape(bucket)}</Bucket>"
                f"<Key>{escape(key)}</Key><ETag>{escape(etag(data))}</ETag>"
                "</CompleteMultipartUploadResult>"
            ),
        )
    if method == "POST" and "delete" in q:
        import re

        for k in re.findall(rb"<Key>(.*?)</Key>", body):
            OBJECTS.pop(f"{bucket}/{k.decode()}", None)
        return 200, {}, xml("<DeleteResult></DeleteResult>")
    if method == "DELETE":
        if "uploadId" in q:
            UPLOADS.pop(q["uploadId"], None)
        else:
            OBJECTS.pop(full, None)
        return 204, {}, b""
    if method in ("GET", "HEAD") and not key:
        if method == "HEAD" or "location" in q:
            return 200, {"x-amz-bucket-region": "us-east-1"}, b""
        return 200, {"Content-Type": "application/xml"}, listing(bucket, q)
    if method in ("GET", "HEAD"):
        data = OBJECTS.get(full)
        if data is None:
            return (
                404,
                {"Content-Type": "application/xml"},
                b"" if method == "HEAD" else xml("<Error><Code>NoSuchKey</Code></Error>"),
            )
        out = {
            "ETag": etag(data),
            "Last-Modified": "Thu, 01 Jan 2026 00:00:00 GMT",
            "Accept-Ranges": "bytes",
            "Content-Type": "binary/octet-stream",
        }
        status = 200
        rng = headers.get("range")
        if rng and rng.startswith("bytes="):
            lo, _, hi = rng[6:].partition("-")
            start = int(lo) if lo else max(0, len(data) - int(hi))
            end = min(int(hi), len(data) - 1) if lo and hi else len(data) - 1
            out["Content-Range"] = f"bytes {start}-{end}/{len(data)}"
            data = data[start : end + 1]
            status = 206
        if method == "HEAD":
            out["Content-Length"] = str(len(data))
            return status, out, b""
        return status, out, data
    return 400, {}, xml("<Error><Code>NotImplemented</Code></Error>")


REASONS = {
    200: "OK",
    204: "No Content",
    206: "Partial Content",
    400: "Bad Request",
    403: "Forbidden",
    404: "Not Found",
}


async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while True:
            try:
                head = await reader.readuntil(b"\r\n\r\n")
            except (asyncio.IncompleteReadError, ConnectionError):
                return
            lines = head.decode("latin-1").split("\r\n")
            method, target, _ = lines[0].split(" ", 2)
            headers = {}
            for line in lines[1:]:
                if line:
                    name, _, value = line.partition(":")
                    headers[name.strip().lower()] = value.strip()
            if headers.get("expect", "").lower() == "100-continue":
                writer.write(b"HTTP/1.1 100 Continue\r\n\r\n")
            if headers.get("transfer-encoding", "").lower() == "chunked":
                body = bytearray()
                while True:
                    size = int((await reader.readline()).split(b";", 1)[0], 16)
                    if size == 0:
                        while (await reader.readline()) not in (b"\r\n", b""):
                            pass
                        break
                    body += await reader.readexactly(size)
                    await reader.readexactly(2)
                body = bytes(body)
            else:
                body = await reader.readexactly(int(headers.get("content-length", "0")))
            internal = target.startswith("/_")
            if not internal:
                COUNTS[method] = COUNTS.get(method, 0) + 1
                STATE["in_flight"] += 1
                STATE["max_in_flight"] = max(STATE["max_in_flight"], STATE["in_flight"])
                if STATE["latency"]:
                    await asyncio.sleep(STATE["latency"])
                if STATE["rate"] and body:
                    # One link: this body starts when the ones before it have passed.
                    now = asyncio.get_running_loop().time()
                    done = max(now, STATE["link_free_at"]) + len(body) / STATE["rate"]
                    STATE["link_free_at"] = done
                    await asyncio.sleep(done - now)
                if method == "PUT" and FAULTS["hold"] is not None and FAULTS["hold"] in target:
                    FAULTS["held"] += 1
                    await FAULTS["released"].wait()
                    FAULTS["held"] -= 1
            try:
                status, out, payload = answer(method, target, headers, body)
            finally:
                if not internal:
                    STATE["in_flight"] -= 1
            out.setdefault("Content-Length", str(len(payload)))
            out.setdefault("x-amz-request-id", "stub")
            writer.write(
                f"HTTP/1.1 {status} {REASONS.get(status, 'OK')}\r\n".encode()
                + "".join(f"{k}: {v}\r\n" for k, v in out.items()).encode()
                + b"\r\n"
                + payload
            )
            await writer.drain()
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        writer.close()


async def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--port", type=int, default=9911)
    p.add_argument("--latency-ms", type=float, default=20.0)
    p.add_argument("--mbps", type=float, default=0.0)
    p.add_argument("--stats")
    a = p.parse_args()
    STATE["latency"] = a.latency_ms / 1000.0
    STATE["rate"] = a.mbps * 1_000_000
    FAULTS["released"] = asyncio.Event()
    FAULTS["released"].set()
    server = await asyncio.start_server(serve, "127.0.0.1", a.port, backlog=1024)
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    asyncio.get_running_loop().add_signal_handler(signal.SIGINT, stop.set)
    print(f"s3 stub on http://127.0.0.1:{a.port} ({a.latency_ms:g} ms per request)", flush=True)
    async with server:
        await stop.wait()
    if a.stats:
        with open(a.stats, "w") as f:
            json.dump(stats(), f)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
