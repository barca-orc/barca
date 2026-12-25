#!/usr/bin/env bash
# File chain: `barca list` over generated projects in which each pipeline file's asset takes its
# input from the asset of the file before it (issue #1346). Load time should grow with the
# number of files. Barca only; nothing executes.
#
#   benchmarks/file_chain/bench.sh [runs]     # BARCA=/path/to/barca, SIZES="50 100 200 500",
#                                             # LAYOUT=flat|packages|dirs (see generate.py)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
BARCA="${BARCA:-barca}"
SCRATCH="$(mktemp -d)"
trap 'rm -rf "$SCRATCH"' EXIT

commands=()
for files in ${SIZES:-50 100 200 500}; do
    python3 "$SCRIPT_DIR/generate.py" "$SCRATCH/chain_$files" "$files" "${LAYOUT:-flat}"
    commands+=(--command-name "barca list ($files files)" "cd $SCRATCH/chain_$files && $BARCA list --json --all")
done

echo "  BENCHMARK: file chain (each file's asset reads the previous file's), layout ${LAYOUT:-flat}"
hyperfine \
    --warmup 2 \
    --runs "${1:-10}" \
    --export-markdown "$SCRIPT_DIR/results.md" \
    "${commands[@]}"
