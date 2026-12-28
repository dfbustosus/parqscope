# Changelog

All notable changes to `parqscope` are documented in this file.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
