# Changelog

All notable changes to `parqscope` are documented in this file.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.0] - 2027-01-01

### Added
- **Repeated measurements in `parqscope optimize`:** The input file and every layout that could win are measured 3 times, and layouts are ranked by their worst run, so a lucky run can no longer win. Layouts whose downloads vary are marked `varies`. Change the count with `--repeat`, or `repeat` in the Python SDK and MCP.
- **MCP Registry:** Each release is now listed in the MCP Registry automatically.

### Changed
- **Library API:** `OptimizeOptions` and `WorkloadOptions` have a new required field, `repeat`. Reports have new fields for the number of runs and the lowest and highest bytes.

### Fixed
- **`optimize --query` when nothing helps:** A layout that downloads as much as the input file, or more, is no longer recommended or written to `--out`. `recommended_index` is then `null`, as with `--workload`.

## [0.3.2] - 2026-12-31

### Added
- **Folders in `parqscope optimize`:** The input may be a folder of Parquet files with the same columns. Each tested layout combines them into one file. Works with `--query`, `--workload`, the Python SDK, and MCP. Partitioned folders and Delta or Iceberg tables are refused, because combining their files directly would lose or corrupt data.

### Fixed
- **Release order:** PyPI is published after the native binaries, so `uvx parqscope` no longer fails for the first minutes of a new release.

## [0.3.1] - 2026-12-31

### Added
- **MCP:** `parqscope_inspect` and `parqscope_trace` accept URLs, and `parqscope_inspect` returns layout problems. The new `parqscope_optimize_workload` tool finds one layout for many weighted queries.

### Changed
- **`run_workload`** rejects duplicate query names, non-positive weights, empty SQL, and more than 50 queries, as `parse_workload` already did.

### Fixed
- **`uvx parqscope` and `pip install parqscope`:** The command started itself without end instead of running the native binary, in every PyPI release since 0.2.0. It now ignores its own launcher, uses a `PATH` install only when the version matches, and otherwise downloads the verified binary.
- **MCP Registry:** `server.json`, the PyPI README, and the Docker image now meet the registry's publishing requirements.

## [0.3.0] - 2026-12-31

### Added
- **Remote files:** `parqscope inspect` and `parqscope run` accept the URL of a Parquet file (`https://`, including presigned URLs, plus public `s3://`, `gs://`, and `hf://datasets/...`). Inspecting reads only the footer and Page Index. Query strings never reach engines, reports, or share links.
- **`parqscope <file-or-url>`** is shorthand for `parqscope inspect <file-or-url>`.
- **Layout findings:** `inspect` now lists layout problems and suggests a query to run next.
- **`MISSING_STATISTICS` diagnostic (22 rules total):** Flags files, or `WHERE` columns, without min/max statistics to prune row groups with.
- **`parqscope optimize --workload queries.sql`:** Finds one layout for many weighted queries. Tries each query's sort key, combined keys, and Z-order, verifies results, and names any query that gets worse. Also `parqscope::workload` in Rust and `optimize_workload()` in Python.
- **Library:** `parqscope::remote` (`RemoteParquet`, `fetch_remote_map`, `trace_remote_query`) and `ReverseProxy::bind_object`.

### Changed
- **Multi-engine runs keep going:** When one engine fails, `run` still reports the others, then exits with code `1`.
- **`POOR_ROW_GROUP_PRUNING`** names the query's own filter columns when the file is not sorted by them.

### Fixed
- **`optimize` with changed results:** A layout whose query results differ from the input's is no longer recommended or written to `--out`.
- **Sort order in `inspect`:** Shuffled files with one page per column chunk were reported as `ASC`. Order now also compares min/max ranges across row groups, and works for files without a Page Index.
- **False positives:** `DICTIONARY_FALLBACK_BLOAT` and `UNCOMPRESSED_LARGE_COLUMN` no longer blame columns that only a speculative footer read touched, and the former ignores columns the query does not name.

## [0.2.5] - 2026-12-31

### Added
- **Two new I/O diagnostics (19 rules total):** `SELECT_STAR_WIDE_SCAN` flags wide `SELECT *` traces that download `>= 90%` of column bytes; `DICTIONARY_FALLBACK_BLOAT` flags projected columns whose dictionary pages exceed their data pages.
- **Spark S3A Hive and proxy reads:** `--engine spark` now reads directory datasets from the S3A bucket root, matches `hadoop-aws` to the local Spark Hadoop client, and works through `parqscope proxy`. The loopback S3 server emits `Last-Modified` on HEAD/GET and ListObjects responses.
- **Delta lakehouse diagnostics (21 rules total):** `DELTA_UNIFORM_MIXED_METADATA` flags traces that fetch both Delta and Iceberg metadata; `LIQUID_CLUSTERING_WHERE_MISMATCH` flags Delta tables that prune `< 25%` of files for a `WHERE` query.
- **TUI HTML export:** Press `H` in the Ratatui inspector to write a standalone HTML report for the current trace (or Diff pair).
- **Nested and Hive synth layouts:** `parqscope synth --layout nested` writes struct/list columns; `--layout hive` writes a date-aligned `year=2025/month=MM` directory.
- **Directory dataset reads:** DuckDB, Polars, DataFusion, PyArrow, ClickHouse, and the built-in probe now list and read every Parquet object when `run`/`trace` is pointed at a directory.
- **Leaderboard suites:** Verified 1M-row submissions for `nested-struct` and `multi-file-partition`.

## [0.2.4] - 2026-12-30

### Added
- **Leaderboard suites:** Verified 1M-row submissions for `point-lookup-bloom`, `wide-projection`, and `limit-early-stop` across DuckDB, Polars, DataFusion, and PyArrow.
- **ClickHouse read-method presets:** `--engine clickhouse-read` and `--engine clickhouse-threadpool` (or `--clickhouse-read-method`) inject `SETTINGS remote_filesystem_read_method` and stamp the chosen method onto traces and comparison notes.

### Fixed
- **PyArrow result capture:** Non-aggregate queries now emit row values (and honor `LIMIT`) so `--verify-results` can compare PyArrow against SQL engines.

## [0.2.3] - 2026-12-30

### Added
- **Guided first-run and summary export:** `parqscope` with no subcommand now prints a start-here screen plus `doctor` status; CLI errors include a next-step hint; `run`, `view`, and `compare` accept `--format csv` / `--format jsonl` for spreadsheet and CI history.
- **TUI SVG export:** Press `s` / `S` in the Ratatui inspector to write a dark or light SVG card for the current trace (or Diff pair).
- **ZSTD codec:** `parqscope synth --compression zstd` and `parqscope optimize --codecs zstd` now support ZSTD alongside Snappy, LZ4, Gzip, and Brotli.
- **Iceberg Puffin and v3 deletion vectors:** Lakehouse attribution classifies `*.puffin` statistics files and deletion-vector sidecars separately from data and positional/equality delete files.

### Fixed
- **Windows CLI stack:** Run the binary on an 8 MiB stack so debug `clap` parsing no longer overflows the default 1 MiB Windows main thread.

## [0.2.2] - 2026-12-30

### Added
- **Community onboarding:** Contributor Covenant (`CODE_OF_CONDUCT.md`), GitHub Discussions, landing-page animated demos, a 1200×630 social preview image, and `parqscope doctor` next-step hints that point new users at `parqscope demo --ui`.
- **Spark and Trino engine adapters:** `parqscope doctor` detects `spark-sql` / `pyspark` and the Trino CLI; `parqscope run --engine spark` traces loopback HTTP Parquet reads with result capture; `--engine trino` executes against `PARQSCOPE_TRINO_SERVER` (default `http://127.0.0.1:8080`) with optional catalog/schema/table overrides.
- **Three new I/O diagnostics (17 rules total):** `SKEWED_ROW_GROUP_SIZES`, `BLOOM_FILTER_NOT_UTILIZED`, and `COLD_METADATA_AMPLIFICATION`.

### Fixed
- **CI macOS runner:** Run the macOS test matrix on `macos-15-intel` so jobs are not cancelled while waiting for scarce `macos-latest` arm64 runners.
- **Release macOS ARM runner:** Cross-compile `aarch64-apple-darwin` on `macos-15-intel` so GitHub Release builds are not cancelled by arm64 runner starvation.

## [0.2.1] - 2026-12-29

### Added
- **Production Rust Core Hardening & DoS Bounds:** Enabled `#![deny(missing_docs)]` and `#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]` across the crate; added `parqscope::prelude`, `assert_gate_passes`, `max_serial_waves` & `max_coalescing_gap_pct` SLO predicates, and bounded payloads/connections across MCP stdio (4 MiB line cap), trace JSON loading (64 MiB), event recording (100k events with drop counter), loopback server/proxy (128 concurrent connections, 32-level directory depth), and Web Studio (64 connections, 32 traces).
- **Project Configuration Profiles (`parqscope.toml`) & Statistical `--repeat` Dispersion:** Added zero-dependency `parqscope.toml` auto-discovery (`[defaults]` + `[profiles.<name>]`, `--config` / `--profile`) and statistical dispersion reporting (`min / median / p95 / max / IQR / CV%` + `STABLE / MODERATE / NOISY` verdict) for `--repeat N`.
- **Counterfactual Optimizer & Live Proxy Upgrades:** Upgraded `parqscope optimize` SQL sort-key inference (`t.col`, reversed `val = col`, `IN`, `BETWEEN`, `ORDER BY` fallback), added multi-row-group candidate search & S3 RTT delta projections, and hardened `parqscope proxy` with explicit upstream timeouts, `Content-Range: bytes start-end/*` + client `Range` fallback, S3 listing query preservation, and canonical path normalization.
- **Catppuccin Mocha TUI, Flagship Web Studio & Real Animated Demos:** Upgraded the Ratatui TUI with a Catppuccin Mocha truecolor palette, clamped scrolling, dynamic `b`/`c` diff pair cycling, and multi-engine leaderboard strip; upgraded Web Studio with per-column Row-Group X-Ray comparison cards, an interactive 5-tier Cloud Egress Cost & Savings Simulator, file-scoped Byte-Map/Waterfall pagination, and full keyboard shortcuts; recorded real `docs/studio-demo.gif` and `docs/demo-tui.gif` (`docs/demo-tui.tape`).
- **Python SDK Parity, Runnable Examples & Documentation Suite:** Added `optimize()`, `demo()`, `assert_gate_passes()`, and 12 unit tests in `python/parqscope`; added `examples/` (`parqscope.example.toml`, `cargo_test_gate.rs`, `pytest_gate.py`, `mcp-demo.sh`), `.pre-commit-hooks.yaml`, `ARCHITECTURE.md`, and 6 guides in `docs/guide/`.

### Fixed
- Fixed GitHub KaTeX math rendering errors in `README.md` and `CHANGELOG.md` by replacing all LaTeX math syntax with plain Unicode/code notation, fixed stale diagnostic/MCP counts and anchor links, and split macOS release builds into parallel `aarch64-apple-darwin` and `x86_64-apple-darwin` jobs with `.sha256` checksums to prevent 15-minute CI timeouts.

## [0.2.0] - 2026-12-28

### Added
- **Live Passive Parquet X-Ray in `parqscope proxy`:** Passively captures a bounded 4 MiB tail window per intercepted S3/R2/GCS/HTTPS object with zero extra upstream egress, decodes full `[0, file_size)` `ParquetFileMap`s (supporting both single-read speculative tail engines like Polars/DataFusion and two-part footer + Page Index engines like DuckDB/PyArrow), and produces complete `TraceReport` heatmaps, diagnostics, `--card`, `--html`, `--markdown`, `--tui`, and `--ui` on shutdown.
- **Counterfactual Physical Layout Optimizer & Cloud Egress Cost Calculator (`parqscope optimize` / alias `advise`):** Automatically infers SQL `WHERE` predicate sort keys (or accepts `--sort-by`), materializes candidate Parquet layouts (sorted, Page Index, `snappy`/`lz4`/`gzip`/`brotli`, tuned row-group rows, optional split-block Bloom filters) in pure safe Rust, re-traces the exact same engine & query, verifies `result_sha256` parity, writes the winning file via `--out`, computes monthly/annual USD savings across AWS S3 (same-region, cross-region, internet), Cloudflare R2, and GCS, and exposes `parqscope_optimize` via MCP.
- **Multi-File Dataset Profiling & Apache Iceberg / Delta Lake Attribution:** Added table-level HTTP I/O classification (`LakehouseSummary` in TraceReport v1 + `docs/schema.json`) for Iceberg `metadata.json`, Avro manifest lists/manifests, Merge-on-Read delete files, Delta `_delta_log/*.json` & checkpoints, and S3 `ListObjectsV2`; extended `ParquetServer` to serve local Iceberg/Delta metadata files; added diagnostic rules #13 (`EXCESSIVE_METADATA_IO`) and #14 (`ICEBERG_DELETE_AMPLIFICATION`); upgraded TUI (`[`/`]` file switcher), Web Studio (multi-file partition pruning switcher + Iceberg/Delta control-plane banner), terminal, and SVG cards.
- **Real 4-Engine 1M-Row Benchmarks & Automated Leaderboard Workflow:** Measured real `DuckDB 2.0.1`, `Polars 2.2.0`, `Apache DataFusion 56.0.0`, and `PyArrow 27.0.0` (exact parity `446023b0de00`, `0.0%` overlap, `33.0×` I/O spread) across README SVG cards, Live Playground traces, verified Leaderboard submissions, and a weekly `.github/workflows/benchmark-leaderboard.yml` CI workflow.
- **Exact Causal S3 RTT Waves (`serial_waves`):** Replaced naive `ceil(N / max_concurrency)` with `O(N log N)` earliest-finish-time interval-graph chain decomposition (Dilworth/Mirsky theorem) across analyzer, terminal reports, TUI, Web Studio, SVG cards, Markdown/PR comments, HTML reports, JSON Schema v1, and Python SDK.
- **Zero-False-Positive Coalescing Gap Attribution (`coalescing_gap_bytes`):** Isolates inter-chunk padding/index gaps and proven unprojected bystander column chunks swept inside coalesced `GET 206` ranges.
- **Expanded 14-Rule Diagnostic Linter:** Added `WIDE_COALESCING_GAP`, `UNCOMPRESSED_LARGE_COLUMN`, `TINY_ROW_GROUPS`, `EXCESSIVE_FOOTER_RATIO`, `EXCESSIVE_METADATA_IO`, and `ICEBERG_DELETE_AMPLIFICATION`; enriched `POOR_ROW_GROUP_PRUNING` with `UNORDERED` `ColumnIndex` column detection.
- **Parquet `ColumnIndex` Sort-Order Proof (`boundary_order`):** Decodes `ASCENDING`/`DESCENDING`/`UNORDERED` boundary orders and `is_null_page` flags into `ParquetFileMap`, `parqscope inspect`, and the TUI chunk inspector.
- **CLI Productivity Upgrades:** Repeatable/comma-separated `--engine` comparisons with cross-engine `--verify-results` parity checks, `--repeat N` cold median reporting, `--fail-on-overlap` across all compared runs, `parqscope doctor --json`, `parqscope demo --share`, `parqscope view --card/--html`, `parqscope compare --html/--markdown`, `parqscope manpage`, and automatic browser launch on `--ui` (with `--no-open`).
- **MCP Server & Python SDK Enhancements:** Compact agent-friendly JSON by default (`include_raw_regions: true` opt-in), `slo` evaluation in `parqscope_trace`, `parqscope_demo`, `parqscope_optimize` (6 MCP tools total), and `doctor()`, `compare()`, `serial_waves`, `projected_s3_rtt_ms`, `coalescing_gap_bytes`, `diagnostics`, `fail_on_overlap`, and `repeat` in `python/parqscope`.
- **GitHub Action Outputs & Security Policy:** Added structured outputs (`bytes-downloaded`, `http-requests`, `serial-waves`, `pruning-pct`, `overlap-pct`), `fail-on-overlap`, `repeat`, and `SECURITY.md`.

### Fixed
- Fixed live engine adapters verified against real `DuckDB 2.0.1` (`CREATE VIEW` SQL literal + `httpfs` load), `Apache DataFusion 56.0.0` (loopback `AmazonS3` object store with `allow_http=True`), and `PyArrow 27.0.0` (eliminated 20% duplicate footer fetch via single `ParquetFile` open + `read_row_groups` + `pyarrow.compute` aggregation).
- Fixed `canonical_result_hash` float ULP noise normalization across parallel engine summations, false `NO_KEEPALIVE_REUSE` on parallel HTTP/1.1 connection pools, and false `WIDE_COALESCING_GAP` attribution from speculative footer tail overreads.
- Fixed integer-underflow panic on Parquet files smaller than 64 KiB in `builtin-probe`, upgraded `builtin-probe` to strictly HTTP-wire `ParquetMetaData` decoding + compound SQL predicate evaluation.
- Refactored `stream_multi_range` (`multipart/byteranges`) and `ReverseProxy` (`parqscope proxy`) to true constant `O(1)`-memory 64 KiB chunk streaming; recorded S3 `ListObjectsV2` events.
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
