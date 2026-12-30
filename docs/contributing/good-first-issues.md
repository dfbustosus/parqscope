# Good First Issues

Welcome! These scoped, self-contained tasks are great ways to make your first contribution to `parqscope`. Before opening a PR, run `./scripts/check.sh` to verify formatting, clippy across feature matrices, tests, rustdoc, schema diff, and end-to-end contracts.

## 1. Engine Adapters (`src/engines/`)

> Spark (`spark-sql` / `pyspark`) and Trino CLI adapters are implemented. Remaining engine work:

- **ClickHouse native HTTP tuning presets:** Capture ClickHouse `SETTINGS remote_filesystem_read_method='read'` vs `'threadpool'` variants and expose comparison notes in reports.
- **Spark S3A loopback hardening:** Verify Spark Hadoop HTTP/`s3a` reads against Hive-partitioned directories and `parqscope proxy`.

## 2. New Diagnostic Lint Rules (`src/analyze/diagnostics.rs`)

> Note: 17 rules are implemented, including `SKEWED_ROW_GROUP_SIZES`, `BLOOM_FILTER_NOT_UTILIZED`, and `COLD_METADATA_AMPLIFICATION`. Additional ideas:

- **`DICTIONARY_FALLBACK_BLOAT` detector:** Warn when a projected column writes dictionary pages that are larger than the corresponding data pages, which often means dictionary encoding fell back poorly.
- **`SELECT_STAR_WIDE_SCAN` detector:** Flag `SELECT *` traces on files with `>= 32` columns where projected-looking I/O still downloads `>= 90%` of column bytes.

## 3. Lakehouse & Optimizer Enhancements (`src/analyze/lakehouse.rs`, `src/optimize.rs`)

> Iceberg Puffin / v3 deletion-vector attribution and ZSTD codec support are implemented.

- **Delta UniForm / Liquid Clustering diagnostics:** Detect mixed Iceberg+Delta UniForm layouts and flag clustering-key mismatch against the traced SQL `WHERE` columns.

## 4. Benchmark Suites (`benchmarks/submissions/`)

> Seeded suites now include `sorted-vs-shuffled-1m`, `point-lookup-bloom`, `wide-projection`, and `limit-early-stop`.

Run and submit verified multi-engine traces (validated automatically by `scripts/verify_submission.py`):

- **`nested-struct`:** Trace a nested/list Parquet schema and compare projection pruning across engines.
- **`multi-file-partition`:** Trace a Hive-partitioned directory and measure file-level pruning.

## 5. Reporting, TUI & Ergonomics (`src/report/`, `src/tui/`)

> CSV / JSONL summary export (`--format csv` / `--format jsonl`) is implemented on `run`, `view`, and `compare`. TUI `s` / `S` now exports the current SVG card.

- **TUI HTML export shortcut:** Add an `H` keybinding in `src/tui/` to write a standalone HTML report for the currently inspected trace(s).
