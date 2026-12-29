#!/bin/sh
# One-command contributor gate: mirrors CI checks locally.
# Usage: scripts/check.sh [--fast]
set -eu
cd "$(dirname "$0")/.."

cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo clippy --locked --lib --no-default-features -- -D warnings
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-targets --all-features
cargo test --locked --lib --no-default-features

if [ "${1:-}" = "--fast" ]; then
    echo "check.sh: fast mode - skipping doc, schema, and contract checks"
    exit 0
fi

cargo test --locked --doc --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --locked --all-features --no-deps
cargo check --locked --examples
cargo run --locked --quiet -- --schema | diff -u docs/schema.json -
cargo bench --locked --no-run
cargo build --locked --all-features

if [ -f python/tests/test_sdk.py ]; then
    python3 -m unittest python/tests/test_sdk.py -v
fi

if [ -f tests/contracts.py ]; then
    python3 tests/contracts.py
fi

if [ -f scripts/verify_submission.py ]; then
    python3 scripts/verify_submission.py benchmarks/submissions/*.json
fi

if [ -f tests/test_leaderboard_submission.py ]; then
    python3 -m unittest tests/test_leaderboard_submission.py -v
fi

echo "check.sh: all checks passed"
