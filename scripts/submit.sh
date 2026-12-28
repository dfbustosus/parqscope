#!/bin/sh
# One-command helper to run a reproducible benchmark and verify submission JSON.
set -eu
cd "$(dirname "$0")/.."

OUT="${1:-benchmarks/submissions/local-demo.json}"
echo "Running parqscope demo (1,048,576 rows)..."
cargo run --release -- demo --rows 1048576 --row-group-rows 32768 --json "$OUT"
echo "Saved raw traces to $OUT — wrap into a submission entry and open a PR!"
