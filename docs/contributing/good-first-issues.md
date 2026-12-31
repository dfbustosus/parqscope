# Good First Issues

Welcome! These scoped, self-contained tasks are great ways to make your first contribution to `parqscope`. Before opening a PR, run `./scripts/check.sh` to verify formatting, clippy across feature matrices, tests, rustdoc, schema diff, and end-to-end contracts.

## 1. Engine Adapters (`src/engines/`)

> Spark (`spark-sql` / `pyspark`), Trino CLI adapters, ClickHouse `read` / `threadpool` presets, Spark S3A Hive/proxy reads, and directory-dataset reads for DuckDB, Polars, DataFusion, PyArrow, ClickHouse, and the built-in probe are implemented.

- **Velox / Presto adapter:** Add a first-class `--engine velox` or `--engine presto` runner with `doctor` detection.

## 2. New Diagnostic Lint Rules (`src/analyze/diagnostics.rs`)

> Note: 22 rules are implemented, including `SELECT_STAR_WIDE_SCAN`, `DICTIONARY_FALLBACK_BLOAT`, `DELTA_UNIFORM_MIXED_METADATA`, and `LIQUID_CLUSTERING_WHERE_MISMATCH`.

## 3. Lakehouse & Optimizer Enhancements (`src/analyze/lakehouse.rs`, `src/optimize.rs`)

> Iceberg Puffin / v3 deletion-vector attribution, ZSTD codec support, and Delta UniForm / Liquid Clustering diagnostics are implemented.

- **Hilbert curve candidates:** Add a Hilbert row order next to Z-order in `src/workload.rs` (`sort_record_batch_zorder` in `src/optimize.rs` is the model to follow).

## 4. Benchmark Suites (`benchmarks/submissions/`)

> Seeded suites now include `sorted-vs-shuffled-1m`, `point-lookup-bloom`, `wide-projection`, `limit-early-stop`, `nested-struct`, and `multi-file-partition`. Additional engine versions and layouts are welcome as new JSON submissions.

## 5. Reporting, TUI & Ergonomics (`src/report/`, `src/tui/`)

> CSV / JSONL summary export (`--format csv` / `--format jsonl`) is implemented on `run`, `view`, and `compare`. TUI `s` / `S` exports the current SVG card, and `H` exports a standalone HTML report.

- **Proxy disk cache:** Add an optional local disk cache mode to `parqscope proxy` so repeated range reads can be served without a second upstream fetch.
