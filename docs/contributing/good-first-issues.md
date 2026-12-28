# Good First Issues

Welcome! These scoped, self-contained tasks are great ways to make your first contribution to `parqscope`.

## 1. Engine Adapters (`src/engines/`)
- **Apache Spark (`pyspark` / `spark-sql`) adapter:** Add detection in `src/engines/detect.rs` and an execution wrapper in `src/engines/runners.rs` using `spark.read.parquet(url)` or `spark-sql`.
- **Trino CLI adapter:** Support tracing Trino external HTTP/S3 queries via `parqscope serve` / `parqscope proxy`.
- **ClickHouse native HTTP tuning:** Capture ClickHouse `SETTINGS remote_filesystem_read_method='read'` vs `'threadpool'` variants and expose comparison notes.

## 2. Diagnostic Lint Rules (`src/analyze/diagnostics.rs`)
- **`WIDE_COALESCING_GAP` detector:** Flag single HTTP Range requests that span across 2+ unrequested columns between two requested columns (coalescing gap waste > 25% of request bytes).
- **`UNCOMPRESSED_LARGE_COLUMN` detector:** Highlight `UNCOMPRESSED` columns larger than 1 MiB where `ZSTD` or `SNAPPY` would cut egress dramatically.
- **`TINY_ROW_GROUPS` detector:** Warn when average row-group size is under 1 MiB (causes excessive metadata overhead and request amplification over S3).

## 3. Benchmark Suites (`benchmarks/submissions/`)
- Run and submit verified traces for:
  - `point-lookup-bloom`: High-cardinality equality filter with vs. without Bloom filters (`parqscope synth --layout with-bloom`).
  - `wide-projection`: `SELECT c0, c1 FROM data` on a 64-column wide Parquet file (`parqscope synth --layout wide`).
  - `limit-early-stop`: `SELECT * FROM data LIMIT 100` measuring early HTTP stream aborts across DuckDB, Polars, and DataFusion.

## 4. Reporting & UX
- Add `--format csv` summary table export in `src/report/`.
- Add a keyboard shortcut in `src/tui/` to export the currently inspected trace to an SVG card on disk.
