# parqscope Roadmap

This roadmap tracks the evolution of `parqscope` chronologically across released and upcoming milestones.

## v0.1 — Core Tracer, Studio, CI Gates & Distribution (Delivered)

- **Structural Parquet Byte-Map Decoder:** Exact contiguous `[0, file_size)` partitioning into `MagicHeader`, `DictionaryPage`, `DataPage` (via `OffsetIndex` + `ColumnIndex`), `BloomFilter`, `ColumnIndex`, `OffsetIndex`, `FooterMetadata`, `FooterLengthAndMagic`, and `UnmappedPadding`.
- **Streaming RFC 9110 HTTP Range Server:** `tokio` + `hyper` loopback server with `HEAD`, closed/open/suffix/multi-range `206`, `416`, `ETag`, keep-alive connection IDs, S3 `ListObjectsV2` XML, simulated `--net-profile` RTT/bandwidth pacing, and drop-safe `InFlightTracker` delivered-byte truth on mid-stream aborts.
- **Exact Analyzer & Diagnostics:** `O(N log N)` sweep-line interval union and overlap/duplicate detector, causal S3 RTT wave decomposition (Dilworth/Mirsky earliest-finish-time interval-graph chains), zero-false-positive coalescing gap attribution, and initial automated I/O diagnostic rules.
- **Multi-Engine Adapters & Synthetic Benchmarks:** Zero-config discovery and execution for DuckDB, Polars, Apache DataFusion, PyArrow, ClickHouse, arbitrary `--cmd`, and built-in zero-dependency HTTP Range probe, with `--verify-results` SHA-256 parity and `parqscope synth` (`sorted`, `shuffled`, `clustered`, `no-page-index`, `with-bloom`, `wide`).
- **Interactive Workbench & Exporters:** 5-tab Ratatui TUI (`--tui`), zero-CDN embedded Web Studio (`--ui`) with `#share=v1.` permalinks, dark/light SVG cards, offline HTML, Markdown, sticky PR comments, JUnit XML, SARIF 2.1.0, and canonical Draft 2020-12 JSON Schema (`docs/schema.json`).
- **CI Gates, MCP & Multi-Channel Packaging:** `--baseline`, `--slo`, `parqscope init-ci`, reusable GitHub Action (`action.yml`), JSON-RPC 2.0 stdio MCP server (`--mcp`), typed Python SDK & `uvx` wrapper, crates.io, `cargo-binstall`, Homebrew, PyPI, Docker (GHCR), Nix flake, Scoop, `install.sh`, `install.ps1`, fuzzing, Criterion benchmarks, and GitHub Pages Playground (`/studio/`) + Open Leaderboard (`/leaderboard/`).

## v0.2 — Live Proxy X-Ray, Counterfactual Optimizer, Lakehouse Profiling & Config Profiles (Delivered)

- **Verified 4-Engine 1M-Row Benchmarks (`33.0×` I/O Spread):** Real cross-engine benchmarks (`DuckDB 2.0.1`, `PyArrow 27.0.0`, `Polars 2.2.0`, `Apache DataFusion 56.0.0`) with verified SHA-256 output parity and automated weekly Leaderboard CI.
- **Zero-Extra-Egress Live Proxy X-Ray (`parqscope proxy`):** Passive bounded tail capture + `SparseChunkReader` decoding of Parquet footers and Page Indexes directly from intercepted S3/R2/GCS HTTP `206` traffic (supporting both 1-read speculative tail engines and 2-part footer engines), producing full `TraceReport`s, heatmaps, SVG/HTML reports, TUI, and Web Studio.
- **Counterfactual Physical Layout Optimizer & Cloud Cost Calculator (`parqscope optimize` / `advise`):** Auto-infers sort keys from SQL `WHERE`, tests codecs, row-group sizing, Page Indexes, and Bloom filters, re-traces the exact engine & query with SHA-256 parity verification, projects AWS S3 / Cloudflare R2 / GCS USD savings, and exposes `parqscope_optimize` via MCP and `parqscope.optimize()` in Python.
- **Lakehouse & Multi-File Attribution (14 Diagnostics):** Multi-file dataset switching in TUI (`[`/`]`), Web Studio, and SVG cards; Apache Iceberg (`metadata.json`, manifest lists, manifests, Merge-on-Read delete files) and Delta Lake (`_delta_log`, checkpoints) HTTP I/O attribution; plus 14 diagnostic rules (including `WIDE_COALESCING_GAP`, `UNCOMPRESSED_LARGE_COLUMN`, `TINY_ROW_GROUPS`, `EXCESSIVE_FOOTER_RATIO`, `EXCESSIVE_METADATA_IO`, and `ICEBERG_DELETE_AMPLIFICATION`).
- **Config Profiles, Expanded Gates & Full SDK Parity:** `parqscope.toml` profiles, `max_serial_waves` and `max_coalescing_gap_pct` SLO keys, `--repeat` dispersion statistics, `.pre-commit-hooks.yaml`, `pytest` & `cargo test` gate helpers, and parallelized macOS release builds.

## v0.4.0 — Repeatable optimizer results (Delivered)

- **Repeated measurements:** `optimize` measures every layout that could win 3 times and ranks by the worst run.

## v0.3.0 — Remote files, workload optimization & layout findings (Delivered)

- **Remote files:** `parqscope <url>` and `run <url>` for `https://`, public `s3://`, `gs://`, and `hf://` objects.
- **Workload optimization:** `optimize --workload queries.sql` with Z-order candidates and per-query regressions.
- **Diagnostics:** `MISSING_STATISTICS`, layout findings in `inspect`, and file-wide sort order detection.

## v0.2.5 — 21-rule linter, directory datasets, nested/Hive suites & TUI HTML export (Delivered)

- **Diagnostics:** Added `SELECT_STAR_WIDE_SCAN`, `DICTIONARY_FALLBACK_BLOAT`, `DELTA_UNIFORM_MIXED_METADATA`, and `LIQUID_CLUSTERING_WHERE_MISMATCH`.
- **Directory datasets:** Spark S3A Hive/proxy reads, plus directory tracing for DuckDB, Polars, DataFusion, PyArrow, ClickHouse, and the built-in probe.
- **Leaderboard / synth / TUI:** `nested` and `hive` layouts, verified `nested-struct` and `multi-file-partition` suites, and TUI `H` HTML export.

## v0.2.4 — Leaderboard suites, ClickHouse read-method presets & PyArrow parity (Delivered)

- **Leaderboard:** Seeded `point-lookup-bloom`, `wide-projection`, and `limit-early-stop` with verified 1M-row traces.
- **ClickHouse / PyArrow:** `read` vs `threadpool` comparison presets, and PyArrow `--verify-results` now captures projection and `LIMIT` rows.

## v0.2.3 — First-run UX, CSV/JSONL export, ZSTD, TUI cards & Iceberg v3 attribution (Delivered)

- **Guided CLI:** Start-here screen, error hints, and `--format csv` / `--format jsonl` summaries.
- **TUI / optimizer / lakehouse:** `s`/`S` SVG export, ZSTD codec support, and Iceberg Puffin plus v3 deletion-vector attribution.

## v0.2.2 — Spark/Trino adapters, 17-rule linter & community onboarding (Delivered)

- **17 Diagnostic Rules:** Added `SKEWED_ROW_GROUP_SIZES`, `BLOOM_FILTER_NOT_UTILIZED`, and `COLD_METADATA_AMPLIFICATION`.
- **Spark and Trino adapters:** First-class `--engine spark` / `--engine trino` support.
- **Community onboarding:** Contributor Covenant, GitHub Discussions, landing-page demos, social preview image, and `parqscope doctor` first-run hints.

## Next — Deeper Lakehouse, Distributed Engines & Historical Trends (Planned)

- **Expanded Engine Adapters:** First-class auto-detected adapters for Apache Spark (`pyspark` / `spark-sql`) and Trino CLI (delivered in Unreleased); remaining: Velox/Presto native adapters and Apache Arrow C++/Go readers.
- **Iceberg v3 & Delta Deletion Vectors:** Fine-grained Puffin stats, Iceberg v3 Deletion Vector (DV) bitmap attribution (delivered in Unreleased), and Delta UniForm / Liquid Clustering layout diagnostics (delivered in Unreleased).
- **Proxy Recording Enhancements:** Optional local disk caching mode, HTTP/2 multiplexing telemetry in `parqscope proxy`, and multi-bucket S3/R2/GCS cost rollups.
- **Leaderboard & Studio Evolution:** Engine version-over-version regression timelines on the Open Engine I/O Leaderboard, Z-order for single-query `parqscope optimize` (delivered for `--workload` in v0.3.0), Hilbert curve candidates, and CSV / JSONL summary exporters.

## v1.0 — Long-Term Schema & Library Stability (Planned)

- Formal `TraceReport` v1 stability guarantee backed by `cargo-semver-checks` across the Rust library (`default-features = false`), Python SDK, MCP tool contracts, and GitHub Action inputs/outputs.
- Multi-query workload optimization (`parqscope optimize --workload queries.sql`): delivered in v0.3.0. MCP support delivered in v0.3.1; folders as input delivered in v0.3.2.
