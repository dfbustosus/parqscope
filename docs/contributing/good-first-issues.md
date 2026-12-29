# Good First Issues

Welcome! These scoped, self-contained tasks are great ways to make your first contribution to `parqscope`. Before opening a PR, run `./scripts/check.sh` to verify formatting, clippy across feature matrices, tests, rustdoc, schema diff, and end-to-end contracts.

## 1. Engine Adapters (`src/engines/`)

- **Apache Spark (`pyspark` / `spark-sql`) adapter:** Add detection in `src/engines/detect.rs` and an execution wrapper in `src/engines/runners.rs` reading the loopback HTTP/S3A URL with result-parity capture.
- **Trino CLI adapter:** Support tracing Trino external HTTP/S3 queries via `parqscope serve` / `parqscope proxy` and surface version detection in `parqscope doctor`.
- **ClickHouse native HTTP tuning presets:** Capture ClickHouse `SETTINGS remote_filesystem_read_method='read'` vs `'threadpool'` variants and expose comparison notes in reports.

## 2. New Diagnostic Lint Rules (`src/analyze/diagnostics.rs`)

> Note: `WIDE_COALESCING_GAP`, `UNCOMPRESSED_LARGE_COLUMN`, `TINY_ROW_GROUPS`, `EXCESSIVE_FOOTER_RATIO`, `EXCESSIVE_METADATA_IO`, and `ICEBERG_DELETE_AMPLIFICATION` are already implemented (14 rules total). Great next rules to add:

- **`SKEWED_ROW_GROUP_SIZES` detector:** Warn when `max(row_group.total_compressed_bytes) / median(row_group.total_compressed_bytes) >= 4.0` across files with `>= 8` row groups, which causes straggler HTTP Range waves and uneven worker skew.
- **`BLOOM_FILTER_NOT_UTILIZED` detector:** Flag traces where a file contains `BloomFilter` regions on a filtered column (`has_bloom_filter = true`) yet `bloom_filter_bytes == 0` while `>= 80%` of row groups were still scanned.
- **`COLD_METADATA_AMPLIFICATION` detector:** Flag queries where `category_breakdown.metadata_bytes()` exceeds 50% of `total_bytes_downloaded` on files larger than 1 MiB, guiding users to cache footers or compact small files.

## 3. Lakehouse & Optimizer Enhancements (`src/analyze/lakehouse.rs`, `src/optimize.rs`)

- **Apache Iceberg Puffin & Deletion Vector attribution:** Classify `*.puffin` statistics blobs and Iceberg v3 deletion vector files in `classify_request_path()` so table-level I/O reports distinguish stats fetches from data and delete reads.
- **ZSTD compression codec option in `parqscope optimize`:** Add optional ZSTD support (gated cleanly or pure-Rust) to `CodecChoice` alongside `snappy`, `lz4`, `gzip`, `brotli`, and `uncompressed`.

## 4. Benchmark Suites (`benchmarks/submissions/`)

Run and submit verified multi-engine traces (validated automatically by `scripts/verify_submission.py`):

- **`point-lookup-bloom`:** High-cardinality equality filter (`WHERE order_id = ...`) with vs. without Bloom filters (`parqscope synth --layout with-bloom`).
- **`wide-projection`:** `SELECT order_id, event_date, amount FROM data` on a 64-column wide Parquet file (`parqscope synth --layout wide`) comparing column projection and coalescing gap waste.
- **`limit-early-stop`:** `SELECT * FROM data LIMIT 100` measuring early HTTP stream aborts (`aborted_request_count`) and delivered-byte savings across DuckDB, Polars, and DataFusion.

## 5. Reporting, TUI & Ergonomics (`src/report/`, `src/tui/`)

- **CSV / JSONL summary exporter (`--format csv`):** Add a compact tabular summary exporter in `src/report/` for spreadsheets and longitudinal CI tracking.
- **TUI quick-export shortcut:** Add an `s` keybinding in `src/tui/` to export the currently inspected trace(s) directly to a dark or light SVG card on disk.
