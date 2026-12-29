# Contributing to `parqscope`

Thank you for helping make Parquet HTTP I/O visible and predictable across the data engineering ecosystem!

Please read and follow our [Code of Conduct](CODE_OF_CONDUCT.md). Questions and ideas belong in [GitHub Discussions](https://github.com/dfbustosus/parqscope/discussions); scoped starter tasks are listed in [Good First Issues](docs/contributing/good-first-issues.md) and on the [issue tracker](https://github.com/dfbustosus/parqscope/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22).

## Development Setup

Requirements:
- Rust toolchain `>= 1.88` (with `rustfmt` and `clippy`)
- Python 3.10+ (for contract tests and leaderboard verification)
- Optional: Node.js 20+ (only when modifying `web/` for the embedded Web Studio)

### Run the full contributor check gate

Before opening a pull request, run:

```bash
./scripts/check.sh
```

This runs the exact checks enforced in CI:
1. `cargo fmt --all -- --check`
2. `cargo clippy --all-targets -- -D warnings` (default, `--no-default-features`, and `--all-features`)
3. `cargo test --all-features` and `cargo test --doc`
4. `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features`
5. Schema snapshot verification (`parqscope --schema` matches `docs/schema.json`)
6. Benchmark compilation (`cargo bench --no-run`)
7. Python leaderboard verifier tests & end-to-end CLI/MCP/SDK contract tests

### Updating the embedded Web Studio (`web/`)

```bash
cd web
npm ci
npx tsc --noEmit
npm run build
```

This rebuilds both `src/ui/assets/` (embedded into the Rust binary) and `docs/site/studio/` (GitHub Pages Playground).

### Updating the Canonical Trace JSON Schema

If you modify `src/trace/schema.rs` or any serialized trace field, regenerate `docs/schema.json`:

```bash
cargo run --quiet -- --schema > docs/schema.json
```

## Coding Standards

- `#![forbid(unsafe_code)]` is enforced crate-wide.
- Keep modules focused (~300–500 lines max) with clean boundaries (`parquet_map`, `server`, `trace`, `analyze`, `engines`, `report`, `tui`, `ui`, `gates`, `proxy`, `mcp`).
- Never panic on untrusted network input, Range headers, or malformed Parquet files.
- Always conserve bytes in sweep-line attribution (`sum(region_bytes) == total_delivered_bytes`).

## Submitting to the Open Engine I/O Leaderboard

1. Run a canonical benchmark suite using `./scripts/submit.sh` or `parqscope run`.
2. Add your submission JSON under `benchmarks/submissions/<suite>-<engine>.json`.
3. Verify it locally:
   ```bash
   python3 scripts/verify_submission.py benchmarks/submissions/<your-file>.json
   ```
4. Open a pull request — `.github/workflows/leaderboard-verify.yml` validates schema, pruning math, byte conservation, and cross-run `result_sha256` parity automatically.

## Good First Issues

See [`docs/contributing/good-first-issues.md`](docs/contributing/good-first-issues.md) for curated starter ideas (new engine adapters, diagnostic rules, and benchmark suites).
