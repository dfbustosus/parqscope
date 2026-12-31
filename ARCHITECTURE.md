# parqscope Systems Architecture

`parqscope` is a safe-Rust (`#![forbid(unsafe_code)]`) Parquet HTTP Range instrumentation engine, analyzer, counterfactual layout optimizer, live S3/R2/GCS reverse proxy, and CI regression gate.

Instead of relying on engine-private `EXPLAIN` counters or coarse S3 server access logs, `parqscope` sits on the HTTP wire, records exact delivered byte intervals down to mid-stream TCP aborts, and joins those byte intervals against an exact partition of each Parquet file's internal physical structure.

---

## 1. End-to-End Data Flow

```mermaid
flowchart LR
    subgraph Input["Input Sources"]
        F1[Local .parquet / Hive Dir]
        F2[Live S3 / R2 / GCS / HTTPS]
    end

    subgraph Wire["HTTP Wire Layer (O(1) RAM)"]
        S1["ParquetServer (src/server/)<br/>RFC 9110 Range · S3 ListObjectsV2 · Throttle"]
        S2["ReverseProxy (src/proxy.rs)<br/>SigV4 Passthrough · Bounded Passive Tail Capture"]
        T["InFlightTracker + TraceRecorder<br/>Drop-Safe Delivered-Byte Truth"]
    end

    subgraph Engines["Query Engines"]
        E["DuckDB · Polars · DataFusion<br/>PyArrow · ClickHouse · Spark · Trino · --cmd · BuiltinProbe"]
    end

    subgraph Decode["Structural Decoder (src/parquet_map/)"]
        D1["decode_parquet_file / decode_parquet_bytes"]
        D2["decode_parquet_from_segments<br/>SparseChunkReader (zero extra egress)"]
        D3["normalize_partition -> exact [0, file_size) ByteRegions"]
    end

    subgraph Analyze["Analyzer & Linter (src/analyze/)"]
        A1["Sweep-Line Union & Overlap Detector"]
        A2["Region Attribution (O((R + M) log M))"]
        A3["Causal Serial Waves (O(N log N))"]
        A4["Zero-FP Coalescing Gap Detector"]
        A5["Lakehouse Attribution (Iceberg / Delta / Hive)"]
        A6["21 Deterministic Diagnostic Rules"]
    end

    subgraph Surfaces["Consumers & Gates"]
        G["gates.rs (SLO + Baseline Diff)"]
        O["optimize.rs (Counterfactual Layout Grid + Cloud Cost)"]
        R["Terminal · TUI · Embedded Web Studio<br/>SVG/PNG · HTML · JUnit · SARIF 2.1.0 · MCP · Python SDK"]
    end

    F1 --> D1 --> D3
    F1 --> S1 --> T
    F2 --> S2 --> T
    S2 --> D2 --> D3
    E -->|HTTP HEAD / GET Range| S1
    E -->|AWS_ENDPOINT_URL| S2
    T --> A1 & A2 & A3 & A4 & A5
    D3 --> A2 & A4 & A5
    A1 & A2 & A3 & A4 & A5 --> A6
    A6 --> G & O & R
```

### Crate Module Map (`src/`)

| Module | Responsibility |
| :--- | :--- |
| `src/parquet_map/` | Decodes Parquet Thrift `FileMetaData`, `OffsetIndex`, `ColumnIndex`, Bloom filter offsets, and normalizes `[0, file_size)` into a contiguous non-overlapping `Vec<ByteRegion>`. Includes `SparseChunkReader` for zero-extra-egress proxy decoding. |
| `src/server/` | Ephemeral loopback RFC 9110 HTTP/1.1 Range server (`tokio` + `hyper`) supporting `HEAD`, closed/open/suffix/multi-range `206` (`multipart/byteranges`), `416`, `ETag`, keep-alive `connection_id`, S3 `ListObjectsV2` XML, simulated RTT/bandwidth pacing, and drop-safe `InFlightTracker`. |
| `src/proxy.rs` | Live HTTPS/S3-compatible reverse proxy (`parqscope proxy`) forwarding signed auth headers (`Authorization`, `x-amz-*`, `x-goog-*`) transparently while passively capturing bounded tail windows for Parquet footer & Page Index decoding. |
| `src/remote.rs` | Remote targets (`https://`, `s3://`, `gs://`, `hf://`): decodes the layout from footer and Page Index Range reads only, then traces engines through a single-object proxy (`ReverseProxy::bind_object`) that keeps presigned query strings out of engines and reports. |
| `src/analyze/` | Sweep-line interval union and overlap analysis (`intervals.rs`), structural byte attribution and coalescing gap computation (`metrics.rs`), Iceberg/Delta/Hive classification (`lakehouse.rs`), 22-rule diagnostic linter (`diagnostics.rs`), and baseline diffing (`diff.rs`). |
| `src/engines/` | Host engine discovery (`detect.rs`) and cold-execution adapters (`runners.rs`) for DuckDB, Polars, Apache DataFusion, PyArrow, ClickHouse, Spark, Trino, arbitrary `--cmd`, and the zero-dependency wire-only `BuiltinProbe`. |
| `src/optimize.rs` | Counterfactual Parquet physical layout optimizer (`parqscope optimize` / `advise`): SQL `WHERE` sort-key inference, pure-Rust Arrow sorting, codec/row-group/Bloom candidate materialization, re-tracing with SHA-256 parity verification, and S3/R2/GCS USD cost modeling. |
| `src/workload.rs` | Multi-query layout optimizer (`optimize --workload`): parses weighted SQL files, compares sort and Z-order row orders across all queries, tunes the best one, and reports per-query regressions. |
| `src/gates.rs` | Declarative multi-metric `SloPolicy` parser, baseline regression gate evaluator (`evaluate_gate`), and `assert_gate_passes` helper for `cargo test`. |
| `src/config.rs` | Zero-dependency `parqscope.toml` parser with `[defaults]` and named `[profiles.<name>]` inheritance (`ParqscopeConfig`). |
| `src/report/` | Deterministic exporters: terminal block heatmaps, dark/light SVG cards, offline HTML, Markdown, sticky GitHub PR comments (`<!-- parqscope-ci-gate -->`), JUnit XML, and SARIF 2.1.0. |
| `src/tui/`, `src/ui/` | Keyboard-driven 5-tab Ratatui TUI (`--tui`) and loopback-only zero-CDN embedded Web Studio (`--ui`) with `#share=v1.` compressed permalink encoding. |
| `src/mcp/` | Cancel-safe newline-delimited JSON-RPC 2.0 stdio Model Context Protocol server (`--mcp`) exposing 7 tools. |

---

## 2. Five Mathematical & Systems Invariants

Every trace produced by `parqscope` enforces five invariants continuously verified by unit tests, property/fuzz targets, and end-to-end contract tests.

### Invariant 1: Exact Byte-Partition Conservation

For any valid Parquet file of size `F >= 12` bytes, `decode_parquet_file` (or `decode_parquet_from_segments`) builds a sorted, half-open partition `R = { [s_i, e_i) }` such that:

- `s_0 = 0`, `e_{m-1} = F`
- `e_i = s_{i+1}` for all `0 <= i < m - 1` (zero gaps, zero overlaps)
- Every interval carries exactly one `RegionKind` in `{ MagicHeader, DictionaryPage, DataPage, BloomFilter, ColumnIndex, OffsetIndex, FooterMetadata, FooterLengthAndMagic, UnmappedPadding }`.

Because `R` is an exact partition of `[0, F)`, attributing any multiset of delivered byte intervals `I` clipped to `[0, F)` guarantees two conservation identities:

```text
Σ_{k ∈ categories} bytes(k) ≡ total_bytes_downloaded
unique_bytes + overlap_bytes ≡ total_bytes_downloaded
```

Here `categories` includes `header_bytes`, `dictionary_bytes`, `data_page_bytes`, `bloom_filter_bytes`, `page_index_bytes`, `footer_bytes`, `padding_bytes`, and `out_of_bounds_bytes` (0 for all valid in-bounds reads).

### Invariant 2: Delivered-Byte Truth (Abort-Safe Streaming)

Query engines executing `LIMIT` queries or speculative prefetching frequently close a TCP socket mid-response after receiving the first few pages. Counting HTTP `Content-Length` or `Range` header spans would over-report actual network transfer.

Both `src/server/handler.rs` (single-range and `multipart/byteranges`) and `src/proxy.rs` stream responses in 64 KiB chunks (`STREAM_CHUNK_BYTES = 65_536`) and attach an `InFlightTracker` directly to the Hyper `StreamBody` state machine:

1. Each emitted chunk calls `tracker.add_delivered(n)`, latching `ttfb_us` on the first delivered chunk.
2. Normal stream EOF calls `tracker.finish()` (`aborted = delivered_bytes < requested_bytes`).
3. If Hyper drops the response body future early because the client reset/closed the socket, `impl Drop for InFlightTracker` automatically commits the exact `delivered_bytes` actually yielded to the transport with `aborted = true`.
4. During analysis, `effective_delivered_ranges(event)` clips the request's `ByteRange` list sequentially against `event.delivered_bytes`, so region attribution, overlap detection, and `EARLY_STREAM_ABORT` diagnostics reflect actual wire delivery.

### Invariant 3: Exact Causal S3 RTT Wave Decomposition

Cloud object stores (AWS S3, Cloudflare R2, GCS) impose a per-round-trip latency floor (~15–25 ms same-region, ~75 ms cross-region). A naive estimate such as `⌈N / C_max⌉` (total requests divided by peak concurrency) severely under-counts queries that issue several **serial** metadata probes (`HEAD` → trailer/footer `GET` → Page Index `GET`) followed by a wide **parallel** data wave (`16` concurrent column-chunk `GET`s):

- Naive `⌈19 / 16⌉ = 2` waves (wrong: misses 2 serial round trips!)
- Actual critical path = `4` waves (3 serial metadata probes + 1 parallel data wave).

`parqscope` models the recorded requests as a strict interval order on half-open wall-clock intervals `[t_start_us, t_start_us + max(duration_us, 1))`. By **Dilworth's / Mirsky's theorem** on interval orders, the minimum number of sequential rounds needed to schedule the observed causal dependencies equals the size of the maximum independent set of mutually non-overlapping intervals (the longest causal chain).

`causal_serial_waves()` computes this exact optimum in `O(N log N)` using greedy earliest-finish-time scheduling:

1. Sort all request intervals by `(end_us, start_us)`.
2. Maintain `last_end`; whenever `waves == 0 || start_us >= last_end`, increment `waves` and set `last_end = end_us`.
3. Project cloud RTT overhead as `projected_s3_rtt_ms = serial_waves × 20` ms (using 20 ms as the canonical same-region S3 baseline; the Web Studio What-If slider lets users sweep arbitrary RTT values interactively).

### Invariant 4: Zero-False-Positive Coalescing Gap Attribution

Modern Parquet readers (DuckDB, Polars, DataFusion's `object_store` coalescer) merge nearby byte ranges into a single `GET 206` to reduce S3 request counts. Over-aggressive coalescing sweeps unwanted bytes across the wire, but a naïve gap detector would falsely flag `SELECT *` or adjacent projected columns.

`compute_coalescing_gap_bytes()` enforces a strict **zero-false-positive** proof over non-tail `GET 206` ranges (excluding speculative footer tail reads reaching `file_size - 8`, which are attributed separately to `tail_overread_bytes`):

1. **Non-data interior regions:** Any `UnmappedPadding`, `BloomFilter`, `ColumnIndex`, or `OffsetIndex` region sandwiched strictly between the first and last touched column-data region inside a single `GET 206` span is always counted as gap waste.
2. **Provably unprojected bystander columns:** Collect `data_rgs`, the set of row groups touched by non-tail data reads. When `|data_rgs| >= 2`, a column `c` enters `proven_unprojected_cols` **if and only if** there exists at least one touched row group `rg ∈ data_rgs` where `non_tail_col_rg[c][rg] == 0` (proving the query does not project `c`). An interior column-data region inside a multi-column `GET 206` span is counted as coalescing gap waste **only** if its column is neither the range's start column (`lo_col`) nor end column (`hi_col`) AND belongs to `proven_unprojected_cols`.

Consequently:
- `SELECT *` produces `proven_unprojected_cols = ∅` → `0` false-positive gap bytes.
- Contiguous multi-column projections produce `0` false-positive gap bytes.
- Speculative footer tail reads never pollute `non_tail_col_rg`.

### Invariant 5: Memory Safety, `O(1)` Streaming & Hardened Boundaries

- **Crate-wide safety lints:** `#![forbid(unsafe_code)]`, `#![deny(missing_docs)]`, and `#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]`.
- **`O(1)` streaming wire memory:** Both `ParquetServer` and `ReverseProxy` stream 64 KiB chunks without materializing whole Parquet files in RAM.
- **Bounded passive proxy capture:** `TailCaptureStore` caps passive memory at `MAX_TAIL_WINDOW_BYTES = 4 MiB` per object (`MAX_CAPTURED_BYTES_PER_OBJECT = 4 MiB`) across at most `MAX_TRACKED_OBJECTS = 64` objects (worst-case hard ceiling 256 MiB even on multi-terabyte bucket scans). When an object's `file_size` or `ETag` changes, its tail buffer resets automatically.
- **Hardened Local Web Studio (`--ui`):** Binds strictly to `127.0.0.1`, sets `Content-Security-Policy: default-src 'self'; ...; frame-ancestors 'none'`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, and `Cache-Control: no-store`, validates a per-session 32-hex CSRF token (`X-Parqscope-Token`) using constant-time XOR comparison on every `POST /api/*` route, and caps API request bodies at 64 KiB.
- **Permalink decompression bound:** `decode_share_token` caps zlib inflation at 32 MiB to prevent zip-bomb DoS.

---

## 3. Exact Byte-Partition Decoding (`src/parquet_map/`)

`build_file_map()` constructs the structural layout without reading row data:

1. Validates leading `PAR1` (bytes `[0, 4)`), trailing `[footer_len: u32 LE][PAR1]` (last 8 bytes), and `footer_len + 8 <= file_size - 4`.
2. Parses Thrift `FileMetaData` plus optional `OffsetIndex` and `ColumnIndex` via `ParquetMetaDataReader::with_page_index_policy(PageIndexPolicy::Optional)`.
3. Emits typed `ByteRegion` spans for:
   - `MagicHeader`: `[0, 4)`
   - Per row group & column chunk:
     - `DictionaryPage` (when `dictionary_page_offset < data_page_offset`)
     - Individual `DataPage` regions from `OffsetIndex::page_locations()` enriched with per-page `row_count`, `min_value`, `max_value`, `null_count`, and `is_null_page` from `ColumnIndex`, or a single chunk-wide `DataPage` fallback when Page Indexes are absent
     - Auxiliary `BloomFilter`, `ColumnIndex`, and `OffsetIndex` spans
   - `FooterMetadata`: `[footer_offset, file_size - 8)`
   - `FooterLengthAndMagic`: `[file_size - 8, file_size)`
4. Aggregates per-column `BoundaryOrder` across row groups (`ASCENDING`, `DESCENDING`, or `UNORDERED` when any row group disagrees or is unordered).
5. Runs `normalize_partition()` to sort by `(start, end)`, defensively clamp malformed overlapping offsets, and fill every uncovered gap with `UnmappedPadding` so `[0, file_size)` is partitioned cleanly.

---

## 4. Sparse Passive Proxy Footer Decoding (`src/proxy.rs` + `SparseChunkReader`)

When tracing live AWS S3, Cloudflare R2, or GCS queries through `parqscope proxy`, re-downloading remote footers out-of-band would incur extra cloud egress and could fail on short-lived pre-signed URLs or IAM session credentials.

Instead, `ReverseProxy` performs **zero-extra-egress passive X-Ray decoding**:

1. **Header passthrough without secret logging:** Forwards `Range`, `Authorization`, `If-*`, `User-Agent`, `Accept`, `x-amz-*`, and `x-goog-*` verbatim to upstream, while `HttpRequestEvent` records only method, path, status, ranges, timings, and `User-Agent` (never auth headers).
2. **Identity-encoded binary filtering:** Ignores non-identity `Content-Encoding` and text/JSON/XML control-plane responses (e.g., S3 `ListObjectsV2`, Iceberg `metadata.json`, Delta `_delta_log`), activating `StreamTailCapture` only on HTTP `206` responses with a total object size in `Content-Range: bytes start-end/total` or HTTP `200` responses with `Content-Length >= 12`.
3. **Tail-window slicing during streaming:** As each chunk flows from `reqwest::Response::bytes_stream()` to Hyper, `StreamTailCapture::observe_chunk` retains only bytes intersecting `[file_size - 4 MiB, file_size)` and commits them on EOF or drop.
4. **Coalesced `SparseChunkReader`:** On shutdown (`Ctrl+C`), `decode_parquet_from_segments()` sorts and merges overlapping or adjacent captured `(offset, Bytes)` segments into a read-only `parquet::file::reader::ChunkReader`:
   - Works identically for **1-read speculative tail engines** (Polars, DataFusion) and **2-part footer engines** (DuckDB, PyArrow: `bytes=(N-8)-(N-1)` followed by `bytes=footer_off-(N-9)`).
   - Attempts `PageIndexPolicy::Optional` first (unlocking per-page X-Ray attribution when Page Index bytes were intercepted) and falls back cleanly to `PageIndexPolicy::Skip` when only the Thrift footer was read.
   - Derives a deterministic SHA-256 fingerprint from `(file_size, etag, footer_and_trailer)`.

---

## 5. Counterfactual Physical Layout Optimizer (`src/optimize.rs`)

Static heuristics ("sort by your filter column") cannot predict how a specific engine's coalescer, page-index reader, or decompression pipeline reacts to a new physical layout. `parqscope optimize` evaluates layouts **counterfactually**:

1. **SQL sort-key inference (`infer_sort_columns_from_sql`):** Tokenizes the `WHERE` clause (skipping single-quoted string literals and stopping at `GROUP BY` / `ORDER BY` / `HAVING` / `LIMIT`), matches identifiers case-insensitively against the Parquet schema, and orders equality (`=`, `IN`) columns ahead of range (`<`, `<=`, `>`, `>=`, `BETWEEN`) columns. Explicit `--sort-by` overrides inference.
2. **Baseline measurement:** Traces the unmodified input file on the exact requested engine and query with `verify_results = true`.
3. **Pure-Rust Arrow materialization:** Loads Arrow `RecordBatch`es once, sorts in ascending nulls-last order across typed primitive/decimal/timestamp/UTF-8/binary arrays via `arrow_select::take::take`, and writes candidate Parquet files across the configured matrix of codecs (`snappy`, `lz4`, `gzip`, `brotli`, `zstd`, `uncompressed`), row-group sizes (auto-tuned or explicit), Page Indexes (`EnabledStatistics::Page` + `OffsetIndex`), and optional split-block Bloom filters on sort keys.
4. **Counterfactual re-tracing & parity ranking:** Traces every candidate through the same loopback Range server and engine, verifies `result_sha256` parity against baseline, and ranks parity-verified layouts by `(bytes_downloaded, serial_waves, http_requests, file_size_bytes)`.
5. **Cloud cost projection:** Applies published object-store pricing across 5 standard profiles (`s3-same-region`, `s3-cross-region`, `s3-internet`, `r2`, `gcs`):

```text
cost_per_query_usd = (bytes_per_query / 2^30) × usd_per_gib_egress
                   + (requests_per_query / 1000) × usd_per_1k_get
monthly_usd        = cost_per_query_usd × queries_per_day × 30
```

---

## 6. Multi-File & Lakehouse Attribution (`src/analyze/lakehouse.rs`)

When a trace touches multiple Parquet files, S3 `ListObjectsV2` listings, or lakehouse control-plane objects, `analyze_lakehouse()` classifies every HTTP event via `classify_request_path()` into 9 deterministic categories:

- **Apache Iceberg:** `IcebergMetadataJson` (`*.metadata.json`, `version-hint.text`, `metadata/*.json`), `IcebergManifestList` (`snap-*.avro`, `*manifest-list*.avro`), `IcebergManifest` (`*.avro`), `IcebergDeleteFile` (`*-deletes*.parquet`, `*pos-delete*`, `*eq-delete*`, `/deletes/`).
- **Delta Lake:** `DeltaLogJson` (`_delta_log/*.json`, `_last_checkpoint`, `*.crc`), `DeltaCheckpoint` (`_delta_log/*.checkpoint*.parquet`).
- **Parquet / S3:** `ParquetData`, `ListObjects` (`list-type=1` / `list-type=2`), `Other`.

For each category, `parqscope` computes request count, delivered bytes, and isolated `causal_serial_waves`, surfacing file-level pruning (`file_pruning_pct`), control-plane overhead (`metadata_request_pct`, `metadata_waves`), and diagnostic rules #13 (`EXCESSIVE_METADATA_IO`) and #14 (`ICEBERG_DELETE_AMPLIFICATION`). Plain single-file traces omit `analysis.lakehouse` (`None`) for minimal backward-compatible JSON.

---

## 7. Schema Stability, Testing & Verification

- **Canonical Schema:** `TraceReport` v1 (`schema_version = "1"`) is formally specified in `docs/schema.json` (Draft 2020-12) and verified on every CI run via `parqscope --schema | diff -u docs/schema.json -`. Additive fields preserve compatibility; breaking changes increment `schema_version`.
- **Deterministic Identity:** `trace_id` hashes engine metadata, input file SHA-256 digests, normalized `query_sha256`, request count, and delivered byte total.
- **Verification Matrix (`./scripts/check.sh`):** Formatting, `clippy -D warnings` across `--all-targets`, `--lib --no-default-features`, and `--all-features`, unit & doc tests, `RUSTDOCFLAGS="-D warnings" cargo doc`, Criterion benchmarks (`benches/intervals.rs`, `benches/range_server.rs`), `cargo-fuzz` targets (`fuzz/`), Python SDK unit tests (`python/tests/test_sdk.py`), and end-to-end CLI/MCP/SDK contracts (`tests/contracts.py`).
