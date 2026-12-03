"""Issue #951 shape, scaled: P partitioned assets over K keys (chains of aligned per-key
steps), U unpartitioned assets collecting / aggregating them, plus `other.py`, a node
unconnected to the rest, which an "unrelated run" rewrites.

usage: generate.py <dir> [P=100] [K=400] [U=300]
"""

import sys
from pathlib import Path

root = Path(sys.argv[1])
P = int(sys.argv[2]) if len(sys.argv) > 2 else 100
K = int(sys.argv[3]) if len(sys.argv) > 3 else 400
U = int(sys.argv[4]) if len(sys.argv) > 4 else 300

lines = [
    "from barca import asset, partitions, collect",
    f"KEYS = [str(i) for i in range({K})]",
    "",
]
# 10 root partitioned assets, the rest in chains of length 10 above them.
for i in range(P):
    if i % 10 == 0:
        lines += [
            "@asset(partitions={'key': partitions(KEYS)}, batch=1000)",
            f"def p{i}(key: list[str]):",
            "    return {k: int(k) for k in key}",
            "",
        ]
    else:
        lines += [
            f"@asset(inputs={{'up': p{i - 1}}}, partitions={{'key': partitions(KEYS)}}, batch=1000)",
            f"def p{i}(key: list[str], up):",
            "    return {k: up[k] + 1 for k in key}",
            "",
        ]
# Fan-ins: one per chain end, then aggregations in layers.
ends = [f"p{i}" for i in range(9, P, 10)]
for j, end in enumerate(ends):
    lines += [
        f"@asset(inputs={{'parts': collect({end})}})",
        f"def agg{j}(parts):",
        "    return sum(parts)",
        "",
    ]
prev = [f"agg{j}" for j in range(len(ends))]
for u in range(U):
    a = prev[u % len(prev)]
    b = prev[(u * 7 + 3) % len(prev)]
    lines += [
        f"@asset(inputs={{'a': {a}, 'b': {b}}})",
        f"def u{u}(a, b):",
        "    return a + b",
        "",
    ]
    if u % 20 == 19:
        prev = [f"u{x}" for x in range(u - 19, u + 1)]
root.mkdir(parents=True, exist_ok=False)
(root / "barca.toml").write_text("")
(root / "pipeline.py").write_text("\n".join(lines))
(root / "other.py").write_text("from barca import asset\n\n@asset\ndef other():\n    return 0\n")
print(f"{P} partitioned x {K} keys = {P * K} steps, {len(ends)} fan-ins, {U} unpartitioned")
