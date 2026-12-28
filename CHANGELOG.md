# Changelog

All notable changes to `parqscope` are documented in this file.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- **Exact Causal S3 RTT Waves (`serial_waves`):** Replaced naive `ceil(N / max_concurrency)` with $O(N \log N)$ earliest-finish-time interval-graph chain decomposition (Dilworth/Mirsky theorem) across analyzer, terminal reports, TUI, Web Studio, SVG cards, Markdown/PR comments, HTML reports, JSON Schema v1, and Python SDK.
- **Zero-False-Positive Coalescing Gap Attribution (`coalescing_gap_bytes`):** Isolates inter-chunk padding/index gaps and proven unprojected bystander column chunks swept inside coalesced `GET 206` ranges.
- **Expanded 12-Rule Diagnostic Linter:** Added `WIDE_COALESCING_GAP`, `UNCOMPRESSED_LARGE_COLUMN`, `TINY_ROW_GROUPS`, and `EXCESSIVE_FOOTER_RATIO`; enriched `POOR_ROW_GROUP_PRUNING` with `UNORDERED` `ColumnIndex` column detection.
- **Parquet `ColumnIndex` Sort-Order Proof (`boundary_order`):** Decodes `ASCENDING`/`DESCENDING`/`UNORDERED` boundary orders and `is_null_page` flags into `ParquetFileMap`, `parqscope inspect`, and the TUI chunk inspector.
- **CLI Productivity Upgrades:** Repeatable/comma-separated `--engine` comparisons with cross-engine `--verify-results` parity checks, `--repeat N` cold median reporting, `--fail-on-overlap` across all compared runs, `parqscope doctor --json`, `parqscope demo --share`, `parqscope view --card/--html`, `parqscope compare --html/--markdown`, `parqscope manpage`, and automatic browser launch on `--ui` (with `--no-open`).
- **MCP Server & Python SDK Enhancements:** Compact agent-friendly JSON by default (`include_raw_regions: true` opt-in), `slo` evaluation in `parqscope_trace`, zero-setup `parqscope_demo` MCP tool, and `doctor()`, `compare()`, `serial_waves`, `projected_s3_rtt_ms`, `coalescing_gap_bytes`, `diagnostics`, `fail_on_overlap`, and `repeat` in `python/parqscope`.
- **GitHub Action Outputs & Security Policy:** Added structured outputs (`bytes-downloaded`, `http-requests`, `serial-waves`, `pruning-pct`, `overlap-pct`), `fail-on-overlap`, `repeat`, and `SECURITY.md`.

### Fixed
- Fixed integer-underflow panic on Parquet files smaller than 64 KiB in `builtin-probe`, upgraded `builtin-probe` to strictly HTTP-wire `ParquetMetaData` decoding + compound SQL predicate evaluation, and upgraded PyArrow adapter to persistent HTTP/1.1 keep-alive range reading with column projection and row-group filters.
- Refactored `stream_multi_range` (`multipart/byteranges`) and `ReverseProxy` (`parqscope proxy`) to true constant $O(1)$-memory 64 KiB chunk streaming; recorded S3 `ListObjectsV2` events.
- Fixed `Float`/`Double` statistics truncation, ClickHouse `FROM data` word-boundary rewriting, DuckDB cold HTTP metadata caching (`enable_http_metadata_cache=false`), SARIF 2.1.0 duplicate rule IDs, `parqscope init-ci` action reference (`dfbustosus/parqscope@v...`), `action.yml` `version` input & env-based shell safety, and Leaderboard XSS escaping.

## [0.1.0] - 2026-12-28

### Added
- **Parquet Byte-Map Decoder (`parquet_map`):** Complete `[0, file_size)` structural partitioning covering `MagicHeader`, `DictionaryPage`, per-page `DataPage` (`OffsetIndex` + `ColumnIndex` stats), `BloomFilter`, `PageIndex`, `FooterMetadata`, `FooterLengthAndMagic`, and `UnmappedPadding`.
- **Streaming Loopback HTTP Range Server (`server`):** Ephemeral `127.0.0.1:0` RFC 9110 server supporting `HEAD`, full `GET`, single/open/suffix/multi-range `206`, `416`, `ETag`, keep-alive tracking, S3 `ListObjectsV2` XML, simulated S3/WAN latency/bandwidth profiles, and drop-safe delivered-byte / early-abort tracking.
- **Sweep-Line Interval Analyzer & Linter (`analyze`):** Exact byte-conserving attribution, overlap/duplicate detection, per-column row-group heatmaps, trace diffing, and 8 automated diagnostic rules.
- **Engine Adapters & Synthetic Generator (`engines`, `synth`, `doctor`):** Zero-config discovery and runners for DuckDB, Polars, DataFusion, PyArrow, ClickHouse, custom `--cmd`, and `builtin-probe`, plus 6 deterministic synthetic Parquet layouts (`sorted`, `shuffled`, `clustered`, `no-page-index`, `with-bloom`, `wide`).
- **Reporting & CI Regression Gates (`report`, `gates`):** Terminal Unicode block-heatmap, dark/light SVG cards, Markdown & sticky PR comments, offline HTML, JUnit XML, SARIF 2.1.0, `--baseline` & `--slo` enforcement, `init-ci`, and reusable GitHub Action (`action.yml`).
- **Interactive Workbenches (`tui`, `ui`, `web/`):** 5-tab Ratatui TUI and zero-CDN embedded React 19 + TypeScript Web Studio with 2D X-Ray heatmap, byte-offset map, waterfall, S3 RTT simulator, Diff view, 2× Retina PNG/SVG card exporter, and `#share=v1.` permalinks.
- **Cloud Proxy, MCP & Python SDK (`proxy`, `mcp`, `python/`):** Live HTTPS/S3 reverse proxy (`parqscope proxy`), JSON-RPC 2.0 stdio MCP server (`parqscope --mcp`), and typed Python SDK / `uvx` wrapper.
- **Distribution, Hardening & Leaderboard:** Criterion benchmarks, `cargo-fuzz` targets, multi-channel release workflows (crates.io, Homebrew, PyPI, Docker, Nix, Scoop, shell/PowerShell installers), GitHub Pages Playground, and Verified Open Engine I/O Leaderboard.
