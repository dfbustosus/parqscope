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

Run and submit verified multi-engine traces (validated automatically by `scripts/verify_submission.py`):

- **`point-lookup-bloom`:** High-cardinality equality filter (`WHERE order_id = ...`) with vs. without Bloom filters (`parqscope synth --layout with-bloom`).
- **`wide-projection`:** `SELECT order_id, event_date, amount FROM data` on a 64-column wide Parquet file (`parqscope synth --layout wide`) comparing column projection and coalescing gap waste.
- **`limit-early-stop`:** `SELECT * FROM data LIMIT 100` measuring early HTTP stream aborts (`aborted_request_count`) and delivered-byte savings across DuckDB, Polars, and DataFusion.

## 5. Reporting, TUI & Ergonomics (`src/report/`, `src/tui/`)

> CSV / JSONL summary export (`--format csv` / `--format jsonl`) is implemented on `run`, `view`, and `compare`. TUI `s` / `S` now exports the current SVG card.

- **TUI HTML export shortcut:** Add an `H` keybinding in `src/tui/` to write a standalone HTML report for the currently inspected trace(s).
