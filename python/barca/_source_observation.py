"""Compare producer-owned JSON snapshots without copying the full source into Rust."""

import hashlib
import json

from barca import _packs
from barca._wire import same


def _membership(keys):
    digest = hashlib.sha256()
    count = 0
    for key in keys:
        count += 1
        raw = key.encode("utf-8")
        digest.update(len(raw).to_bytes(8, "big"))
        digest.update(raw)
    return count, digest.hexdigest()


# Bound protocol metadata independently of the producer's artifact size. An oversized
# delta is optional evidence: omit it and let the normal validation path read the artifact.
_DELTA_BYTES = 256 * 1024


def _remaining_budget(value, remaining):
    pending = [value]
    while pending:
        value = pending.pop()
        if isinstance(value, str):
            if len(value) > remaining:
                return -1
            remaining -= len(json.dumps(value, ensure_ascii=True))
        elif value is None:
            remaining -= 4
        elif isinstance(value, bool):
            remaining -= 5
        elif isinstance(value, int):
            remaining -= len(str(value))
        elif isinstance(value, float):
            remaining -= 32
        elif isinstance(value, dict):
            remaining -= 2 + 6 * len(value)
            if remaining >= 0:
                pending.extend(value.keys())
                pending.extend(value.values())
        elif isinstance(value, list | tuple):
            remaining -= 2 + 2 * len(value)
            if remaining >= 0:
                pending.extend(value)
        else:
            return -1
        if remaining < 0:
            return -1
    return remaining


def observe(value, previous):
    """The previous snapshot is evidence only when its bytes match the recorded digest."""
    keyed = isinstance(value, dict)
    # A key a list repeats is one key, at its first position, as the coordinator reads it.
    keys = value if keyed else dict.fromkeys(str(k) for k in value if type(k) in (str, int, float))
    count, membership_hash = _membership(keys)
    summary = {"count": count, "keyed": keyed, "membership_hash": membership_hash}
    if not keyed or not previous or not previous.get("content_hash"):
        return summary
    try:
        raw = _packs.read_any(previous["path"])
        if hashlib.sha256(raw).hexdigest() != previous["content_hash"]:
            return summary
        old = json.loads(raw)
        del raw
    except (OSError, ValueError, TypeError):
        return summary
    if not isinstance(old, dict):
        return summary
    changed = {}
    order = []
    removed = []
    delta = {
        **summary,
        "previous_hash": previous["content_hash"],
        "changed": changed,
        "changed_order": order,
        "removed": removed,
    }
    remaining = _remaining_budget(delta, _DELTA_BYTES)
    for key, current in value.items():
        if key in old and same(old[key], current):
            continue
        # The key appears in both the changed object and its order array.
        remaining = _remaining_budget(key, remaining - 8)
        remaining = _remaining_budget(key, remaining)
        remaining = _remaining_budget(current, remaining)
        if remaining < 0:
            return summary
        changed[key] = current
        order.append(key)
    for key in old:
        if key not in value:
            remaining = _remaining_budget(key, remaining - 2)
            if remaining < 0:
                return summary
            removed.append(key)
    return delta if remaining >= 0 else summary
