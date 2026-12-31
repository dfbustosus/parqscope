# Methodology, Mathematical Invariants & Schema

This guide documents the exact measurement methodology, algorithms, diagnostic thresholds, repeatability controls, and canonical JSON Schema behind `parqscope`.

---

## 1. Mathematical Invariants

### Exact Byte Conservation

Every decoded Parquet file of length `F` is normalized (`normalize_partition`) into a contiguous, non-overlapping sequence of half-open intervals `[start, end)` spanning `[0, F)`. Every byte belongs to exactly one `RegionKind`:

- `MagicHeader` (`[0, 4)`)
- `DictionaryPage`
- `DataPage` (per-page via `OffsetIndex` + `ColumnIndex`, or chunk-wide fallback when Page Indexes are absent)
- `BloomFilter`
- `ColumnIndex`, `OffsetIndex`
- `FooterMetadata`, `FooterLengthAndMagic`
- `UnmappedPadding`

For every trace, the sweep-line overlap analyzer (`analyze_overlaps`) and binary-search region attributor (`attribute_to_regions`) satisfy:

```text
Σ_{k ∈ categories} bytes(k) ≡ total_bytes_downloaded
unique_bytes_downloaded + overlap_bytes ≡ total_bytes_downloaded
overlap_pct = (overlap_bytes / total_bytes_downloaded) × 100
```

### Abort-Safe Delivered-Byte Accounting

Every streaming response (single-range `206`, `multipart/byteranges`, full `200`, and live `parqscope proxy`) wraps its 64 KiB chunk stream in a drop-safe `InFlightTracker`:

- `delivered_bytes` increments only as payload chunks are yielded to the socket.
- If a client cancels or closes TCP mid-stream (e.g., `LIMIT 100`), `Drop` commits exact `delivered_bytes` with `aborted = true`.
- `effective_delivered_ranges()` clips requested byte intervals sequentially to `delivered_bytes` before attribution.

### Causal Serial RTT Waves (`O(N log N)`)

Cloud object-store wall-clock latency is governed by sequential dependency rounds rather than raw HTTP request counts. Each recorded request occupies a half-open wall-clock interval `[t_start_us, t_start_us + max(duration_us, 1))`.

By Dilworth's / Mirsky's theorem on interval orders, the minimum number of sequential rounds equals the maximum number of mutually non-overlapping intervals. `causal_serial_waves()` computes this exact value via greedy earliest-finish-time scheduling:

1. Sort intervals by `(end_us, start_us)`.
2. Select an interval whenever `start_us >= last_end`, updating `last_end = end_us`.
3. Project baseline same-region S3 RTT as `projected_s3_rtt_ms = serial_waves × 20` ms.

Why this matters: 3 serial metadata probes (`HEAD` → trailer → footer) plus 16 concurrent column-chunk `GET`s have `max_concurrency = 16`, `N = 19`, and exact `serial_waves = 4` (whereas naive `⌈19 / 16⌉ = 2` under-reports RTT by 2×).

### Zero-False-Positive Coalescing Gap Attribution

`compute_coalescing_gap_bytes()` isolates bytes wasted when an engine coalesces distant byte ranges into a single `GET 206` span, excluding speculative footer tail reads (`r.end >= file_size - 8`, which are tracked separately under `tail_overread_bytes`):

1. Any non-data region (`UnmappedPadding`, `BloomFilter`, `ColumnIndex`, `OffsetIndex`) strictly between the first and last touched column-data regions of a `GET 206` range is counted.
2. Any interior column-data region of a multi-column `GET 206` range is counted **only** when (a) at least 2 row groups were touched by non-tail data reads, (b) the column is neither the range's start nor end column, and (c) that column has `0` non-tail bytes downloaded in at least one other touched row group (proving the query does not project it).

Thus `SELECT *` and contiguous multi-column projections always report `0` false-positive gap bytes.

---

## 2. Complete 22-Rule Diagnostic Catalog

| # | Rule Code | Severity | Exact Trigger Condition |
| :-: | :--- | :--- | :--- |
| 1 | `FULL_FILE_SCAN` | Critical | `full_get_count > 0` (unranged HTTP `200` scan). |
| 2 | `REQUEST_AMPLIFICATION` | Warn / Crit | `http_request_count >= 64` and `median_bytes < 64 KiB` (Critical at `>= 256` reqs). |
| 3 | `DUPLICATE_RANGE_FETCH` | Warn / Crit | `overlap_pct >= 5.0%` or `duplicate_range_count > 0` (Critical at `>= 20.0%`). |
| 4 | `POOR_ROW_GROUP_PRUNING` | Warning | `total_row_groups >= 4`, `>= 80%` of row groups touched, and `total_bytes_downloaded >= 256 KiB`. Names the `WHERE` columns the file is not sorted by, or up to 3 unsorted columns when none match. |
| 5 | `MISSING_PAGE_INDEX` | Info | `!has_page_index` on a file with `>= 2` row groups. |
| 6 | `TAIL_OVERREAD` | Info | `tail_overread_bytes >= 64 KiB`, or `>= 16 KiB` and `>= 15%` of total I/O. |
| 7 | `NO_KEEPALIVE_REUSE` | Warning | `http_request_count >= 10`, `unique_connections >= 0.5 × http_request_count`, and `unique_connections > 2 × max_concurrency`. |
| 8 | `EARLY_STREAM_ABORT` | Info | `aborted_request_count > 0`. |
| 9 | `WIDE_COALESCING_GAP` | Warning | `coalescing_gap_bytes >= 32 KiB` and `>= 10%` of total downloaded bytes. |
| 10 | `UNCOMPRESSED_LARGE_COLUMN` | Warning | Any column with `>= 256 KiB` downloaded (beyond a speculative tail read) and stored with codec `UNCOMPRESSED`. |
| 11 | `TINY_ROW_GROUPS` | Warning | `num_row_groups >= 16`, `file_size >= 512 KiB`, and average compressed row-group size `< 512 KiB`. |
| 12 | `EXCESSIVE_FOOTER_RATIO` | Info / Warn | `footer_len >= 64 KiB` and `footer_len / file_size >= 10%` (Warning at `>= 25%`). |
| 13 | `EXCESSIVE_METADATA_IO` | Info / Warn | `metadata_request_count >= 3` and `metadata_request_pct >= 25%` (Warning at `>= 50%`). |
| 14 | `ICEBERG_DELETE_AMPLIFICATION` | Warning | `delete_file_request_count > 0` and `delete_file_bytes_downloaded >= 20%` of total query bytes. |
| 15 | `SKEWED_ROW_GROUP_SIZES` | Warning | `num_row_groups >= 8` and `max(compressed RG bytes) / median >= 4.0`. |
| 16 | `BLOOM_FILTER_NOT_UTILIZED` | Warning | File has Bloom filters, `bloom_filter_bytes == 0`, and `>= 80%` of row groups scanned. |
| 17 | `COLD_METADATA_AMPLIFICATION` | Warning | File `> 1 MiB` and metadata bytes (`header + bloom + page index + footer`) `> 50%` of downloaded I/O. |
| 18 | `SELECT_STAR_WIDE_SCAN` | Warning | Query projects `*`, file has `>= 32` columns, and unique column bytes downloaded are `>= 90%` of compressed column bytes. |
| 19 | `DICTIONARY_FALLBACK_BLOAT` | Warning | A projected column has dictionary pages `>= 4 KiB` that are larger than its data pages. |
| 20 | `DELTA_UNIFORM_MIXED_METADATA` | Warning | Trace contains both Delta `_delta_log`/checkpoint requests and Iceberg metadata/manifest requests. |
| 21 | `LIQUID_CLUSTERING_WHERE_MISMATCH` | Warning | Delta table with `>= 2` data files, `< 25%` file pruning, and a SQL `WHERE` clause. |
| 22 | `MISSING_STATISTICS` | Warning | File with `>= 2` row groups where no column chunk has min/max statistics, or where a `WHERE` column has none. |

A column counts as *projected* (rule 19) when the SQL names it. If the SQL is unknown or uses `*`, every downloaded column counts except those whose bytes are explained by a speculative footer tail read of the last row group.

**Sort order.** A column is `ASCENDING` or `DESCENDING` only if its min/max ranges do not overlap from one row group to the next (a shared boundary value is allowed) and its `ColumnIndex` pages, when present, agree. Page order alone is not enough: a chunk with a single page is always "ascending", even in a shuffled file.

---

## 3. Cold-Run Repeatability, `--repeat` Dispersion & Result Parity

### Cold Execution Controls

To ensure fair cross-engine and cross-commit measurements:

- Every iteration binds a fresh ephemeral loopback `ParquetServer` (`127.0.0.1:<port>`) and spawns a fresh engine subprocess.
- DuckDB runs explicitly set `enable_object_cache=false` and `enable_http_metadata_cache=false`.
- The built-in `probe` engine decodes Thrift `FileMetaData` strictly from HTTP wire bytes without peeking at local disk.

### `--repeat N` Dispersion Statistics

When `--repeat N` (`N > 1`, clamped to `1..=20`) is passed to `parqscope run`:

1. `parqscope` executes `N` independent cold runs per engine.
2. Runs are ordered by `total_bytes_downloaded`, selecting the **median** run as the canonical exported `TraceReport`.
3. Dispersion summary (`min`, `median`, `max`, plus spread / request counts) is emitted to stderr so non-deterministic prefetch jitter or async scheduler variance is immediately visible in CI logs.

### Cross-Engine Result Parity (`--verify-results`)

When `--verify-results` is enabled, normalized CSV output rows from each engine are canonicalized and hashed with SHA-256 (`engine.result_sha256`). If two engines in a multi-engine run — or a candidate vs. `--baseline` trace — produce different hashes, `parqscope` fails with exit code `2` so an invalid query rewrite or truncated scan can never pass as an "I/O speedup."

---

## 4. Canonical `TraceReport` v1 JSON Schema

The formal Draft 2020-12 JSON Schema lives at [`docs/schema.json`](../schema.json) and can be printed at any time with:

```bash
parqscope --schema
```

Top-level fields (`schema_version = "1"`):

- `schema_version`, `trace_id` (deterministic 16-hex digest), `label`, `query`, `query_sha256`
- `environment` (`os`, `arch`, `cpu_count`, `parqscope_version`, `timestamp_utc_secs`)
- `network_profile` (`name`, `latency_ms`, `bandwidth_mbps`)
- `engine` (`name`, `version`, `command`, `result_rows`, `result_sha256`, `exit_code`, `wall_time_ms`)
- `files[]` (`ParquetFileMap`: schema columns, `boundary_order`, row groups, chunks, exact `regions[]`)
- `requests[]` (`HttpRequestEvent`: `seq`, `connection_id`, `method`, `path`, `status`, `ranges`, `requested_bytes`, `delivered_bytes`, `aborted`, `t_start_us`, `ttfb_us`, `duration_us`)
- `analysis` (`TraceAnalysis`: byte totals, overlaps, `serial_waves`, `projected_s3_rtt_ms`, `coalescing_gap_bytes`, `category_breakdown`, `files[]`, optional `lakehouse`, `diagnostics[]`)

Schema evolution rule: additive optional fields stay inside `schema_version: "1"`; any breaking change increments `schema_version`.

### Submitting Verified Leaderboard Benchmarks

Submit reproducible engine comparisons via PR to `benchmarks/submissions/`. Every submission is verified automatically by `python3 scripts/verify_submission.py benchmarks/submissions/*.json`, checking schema conformance, exact byte conservation, and cross-engine `result_sha256` parity.
