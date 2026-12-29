# parqscope Roadmap

This roadmap tracks the evolution of `parqscope` from v0.1 MVP through v1.0 and beyond.

## v0.1 — Core Tracer, Runners, and Shareable Cards (Delivered)
- Exact `[0, file_size)` Parquet structural byte-map decoder (`MagicHeader`, `RowGroup`, `ColumnChunk`, `DictionaryPage`, `DataPage` via `OffsetIndex`, `ColumnIndex` stats, `BloomFilter`, `Footer`).
- Streaming `tokio` + `hyper` RFC 9110 loopback Range server (`HEAD`, single/open/suffix/multi-range `206`, `416`, `ETag`, keep-alive tracking, S3 `ListObjectsV2` XML, early-abort delivered-byte tracking).
- Sweep-line interval analyzer, overlap/duplicate detector, and 8 rule-based I/O diagnostics.
- External engine adapters (`duckdb`, `polars`, `datafusion`, `pyarrow`, `clickhouse`, `--cmd`, plus `builtin-probe`) with `--verify-results` parity checks.
- Pure-Rust synthetic Parquet generator (`sorted`, `shuffled`, `clustered`, `no-page-index`, `with-bloom`, `wide`) and `parqscope demo`.
- Terminal block-heatmap, canonical Trace JSON v1 + Draft 2020-12 JSON Schema, and dark/light SVG cards.

## v0.3–v0.5 — Interactive Workbench & Diffing (Delivered)
- 5-tab Ratatui TUI (`Heatmap`, `ByteMap`, `Waterfall`, `Diagnostics`, `Diff`) with S3 RTT projection.
- Zero-CDN embedded Web Studio (`--ui`) with 2D X-Ray heatmap, byte-offset map, waterfall, What-If S3 RTT slider, side-by-side Diff, 2x Retina PNG/SVG card exporter, and `#share=v1.` permalinks.
- `parqscope compare` CLI diffing and `--net-profile` (`local`, `s3-same-region`, `s3-cross-region`, `wan`) latency/bandwidth simulation.

## v0.6–v0.8 — CI Regression Gate, Cloud Proxy, MCP & Python SDK (Delivered)
- `--baseline` + declarative `--slo` CI regression gates (exit code `2`), JUnit XML, SARIF 2.1.0, sticky Markdown `--pr-comment`, `parqscope init-ci`, and reusable GitHub Action (`action.yml`).
- Live HTTPS/S3 reverse proxy (`parqscope proxy`) with SigV4 header passthrough.
- Cancel-safe JSON-RPC 2.0 stdio MCP server (`parqscope --mcp`) + `server.json`.
- Typed Python SDK & `uvx` wrapper (`python/parqscope`).

## v0.9–v1.0 — Distribution, Hardening & Community Flywheel (Delivered)
- Multi-channel release pipelines: crates.io, `cargo-binstall`, Homebrew, PyPI (`uvx`), multi-arch Docker (`Dockerfile` + `Dockerfile.scratch`), Nix flake, Scoop, `install.sh` / `install.ps1`.
- `cargo-fuzz` targets, Criterion benchmarks, `cargo-semver-checks`, and Codecov configuration.
- GitHub Pages Playground (`/studio/`) + Verified Open Engine I/O Leaderboard (`/leaderboard/`).

## v0.2 — Live Proxy X-Ray, Counterfactual Optimizer & Lakehouse Profiling (Delivered)
- Real 4-engine 1M-row verified benchmarks (`DuckDB 2.0.1`, `Polars 2.2.0`, `Apache DataFusion 56.0.0`, `PyArrow 27.0.0`) + automated weekly Leaderboard CI workflow.
- Passive zero-extra-egress Parquet footer & Page Index decoding inside `parqscope proxy` (`--card`, `--html`, `--tui`, `--ui`, `--json` full `TraceReport`).
- Counterfactual physical layout optimizer & cloud egress cost calculator (`parqscope optimize` / `advise` + `parqscope_optimize` MCP tool) with AWS S3, Cloudflare R2, and GCS USD projections.
- Multi-file dataset profiling in TUI (`[`/`]`), Web Studio, and SVG cards + Apache Iceberg (`metadata.json`, manifests, delete files) & Delta Lake (`_delta_log`, checkpoints) HTTP I/O attribution and 14 diagnostic rules.

## Post-v1.0 Ideas (Community Driven)
- First-class adapters for Spark, Trino, Velox, and Apache Arrow C++/Go readers.
- Live S3 reverse-proxy local disk cache and cross-bucket cost dashboards.
- Engine version timeline charts on the Open Engine I/O Leaderboard.
