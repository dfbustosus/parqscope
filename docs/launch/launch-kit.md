# parqscope Launch Kit

Ready-to-use launch narratives, reproducible demo commands, and visuals for announcing `parqscope` across Hacker News (Show HN), Reddit (`r/dataengineering`, `r/rust`), DuckDB/Polars/DataFusion communities, and Data Engineering Weekly.

---

## 1. Show HN Draft

**Title:** Show HN: Parqscope – Visualize and CI-gate what DuckDB/Polars download from Parquet over HTTP

**Body:**
Hi HN! I built `parqscope` (single static safe-Rust binary, Apache-2.0) to answer a question I kept running into when debugging slow S3 Parquet queries: *which exact bytes of this Parquet file did my query engine actually download?*

When you run `parqscope run file.parquet --query "SELECT ..." --engine duckdb --engine polars`, it:
1. Decodes the entire Parquet byte layout (`RowGroup`s, `ColumnChunk`s, `Dictionary`/`Data` pages via `OffsetIndex`, `ColumnIndex` stats, Bloom filters, Footer).
2. Serves the file through an ephemeral loopback HTTP/1.1 Range server (with optional S3/WAN RTT + bandwidth simulation) and records every `HEAD`/`GET`/`Range` request, delivered bytes, connection reuse, and early aborts.
3. Maps every downloaded byte back to its Parquet region via a sweep-line analyzer and flags issues like full-file scans, tail over-reads, duplicate ranges, poor row-group pruning, and missing Page Indexes.

Try it in 10 seconds with zero query engines required:
- Live Playground (no install): https://dfbustosus.github.io/parqscope/studio/
- Local: `uvx parqscope demo --ui` or `cargo install parqscope && parqscope demo`

The killer use case beyond debugging file layouts (seeing the 28x–32x sorted-vs-shuffled difference as a block heatmap) is CI regression gating for query-engine and data-pipeline PRs (`--baseline`, `--slo`, JUnit, SARIF 2.1.0, sticky PR comments) so nobody accidentally ships a PR that turns 33 HTTP Range requests into 1,697.

Would love feedback on the diagnostics, engine adapters, and benchmark suites!

---

## 2. Reproducible Benchmark Commands for Blog Post / Deep-Dive

```bash
# Step 1: Generate deterministic 1M-row sorted & shuffled Parquet files
parqscope synth sorted.parquet   --layout sorted   --rows 1048576 --row-group-rows 32768
parqscope synth shuffled.parquet --layout shuffled --rows 1048576 --row-group-rows 32768

# Step 2: Trace DuckDB + Polars + DataFusion with result parity verification & S3 latency
QUERY="SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115"
parqscope run sorted.parquet   --query "$QUERY" --engine duckdb --engine polars --engine datafusion --verify-results --net-profile s3-same-region --json sorted.json --card sorted.svg
parqscope run shuffled.parquet --query "$QUERY" --engine duckdb --engine polars --engine datafusion --verify-results --net-profile s3-same-region --json shuffled.json --card shuffled.svg

# Step 3: Export a side-by-side comparison card for GitHub issues / release notes
parqscope compare sorted.json shuffled.json --card sorted-vs-shuffled.svg
```

---

## 3. Upstream Bug-Report One-Liner (for Engine Maintainers)

Drop a self-contained SVG + `#share=v1.` permalink directly into DuckDB / Polars / DataFusion / Arrow GitHub issues:

```bash
parqscope run repro.parquet --query repro.sql --engine duckdb --card issue-repro.svg --json issue-repro.json
```
