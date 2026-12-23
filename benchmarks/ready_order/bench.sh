#!/usr/bin/env bash
# Ready order and backfill against first in, first out (#1152 item 4).
#
#   benchmarks/ready_order/bench.sh           # the simulated comparison, then the check below
#   BARCA=/path/to/barca benchmarks/ready_order/bench.sh
#
# The comparison is a simulation (sim.py): barca has one ready order. The check runs the
# `real` workload (40 steps, about 16 s) with `barca get` and compares when each step started
# with the simulation of first in, first out, so the model the table rests on is measured.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
BARCA="${BARCA:-$SCRIPT_DIR/../../.venv/bin/barca}"
PYTHON="${PYTHON:-python3}"

"$PYTHON" "$SCRIPT_DIR/sim.py"

if [[ ! -x "$BARCA" ]]; then
    echo "no barca at $BARCA (set BARCA): skipped the check against a real run" >&2
    exit 0
fi
WORK="$(mktemp -d)"
trap 'rm -r "$WORK"' EXIT
"$PYTHON" "$SCRIPT_DIR/sim.py" --emit "$WORK"
echo ""
echo "### check: the real workload under barca $("$BARCA" --version | awk '{print $2}')"
echo ""
(cd "$WORK" && BARCA_REMOTE=off BARCA_CAPACITY=16 BARCA_POOL_SIZE=16 "$BARCA" get total pipeline.py >/dev/null 2>&1)
"$PYTHON" "$SCRIPT_DIR/sim.py" --check "$WORK/spans.txt"
