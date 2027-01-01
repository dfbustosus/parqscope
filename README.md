<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/dfbustosus/parqscope/main/docs/assets/banner-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/dfbustosus/parqscope/main/docs/assets/banner-light.svg">
  <img alt="parqscope — See every byte SQL and dataframe engines download from Parquet over HTTP" src="https://raw.githubusercontent.com/dfbustosus/parqscope/main/docs/assets/banner-dark.svg" width="100%">
</picture>

<br/><br/>

[![CI](https://img.shields.io/github/actions/workflow/status/dfbustosus/parqscope/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/dfbustosus/parqscope/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/parqscope?style=flat-square&logo=rust&color=orange)](https://crates.io/crates/parqscope)
[![Crates.io Downloads](https://img.shields.io/crates/d/parqscope?style=flat-square&label=crates%20downloads)](https://crates.io/crates/parqscope)
[![PyPI](https://img.shields.io/pypi/v/parqscope?style=flat-square&logo=pypi&logoColor=white&color=blue)](https://pypi.org/project/parqscope/)
[![Codecov](https://img.shields.io/codecov/c/github/dfbustosus/parqscope?style=flat-square&logo=codecov)](https://codecov.io/gh/dfbustosus/parqscope)
[![MSRV](https://img.shields.io/badge/MSRV-1.88+-informational?style=flat-square&logo=rust)](Cargo.toml)
[![Safe Rust](https://img.shields.io/badge/unsafe-forbidden-brightgreen?style=flat-square&logo=rust)](src/lib.rs)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue?style=flat-square)](LICENSE)

[![Install MCP in Cursor](https://img.shields.io/badge/Cursor-Install_MCP-0f172a?style=flat-square&logo=cursor&logoColor=white)](https://cursor.com/en/install-mcp?name=parqscope&config=eyJjb21tYW5kIjoidXZ4IiwiYXJncyI6WyJwYXJxc2NvcGUiLCItLW1jcCJdfQ%3D%3D)
[![Install MCP in VS Code](https://img.shields.io/badge/VS_Code-Install_MCP-007ACC?style=flat-square&logo=visualstudiocode&logoColor=white)](https://vscode.dev/redirect/mcp/install?name=parqscope&config=%7B%22command%22%3A%22uvx%22%2C%22args%22%3A%5B%22parqscope%22%2C%22--mcp%22%5D%7D)
[![Install MCP in VS Code Insiders](https://img.shields.io/badge/VS_Code_Insiders-Install_MCP-24bfa5?style=flat-square&logo=visualstudiocode&logoColor=white)](https://insiders.vscode.dev/redirect/mcp/install?name=parqscope&config=%7B%22command%22%3A%22uvx%22%2C%22args%22%3A%5B%22parqscope%22%2C%22--mcp%22%5D%7D)
[![MCP Registry](https://img.shields.io/badge/MCP_Registry-io.github.dfbustosus%2Fparqscope-6366f1?style=flat-square)](https://registry.modelcontextprotocol.io/?q=io.github.dfbustosus%2Fparqscope)

<p>
  <a href="https://dfbustosus.github.io/parqscope/studio/"><strong>Live Playground (No Install)</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="https://dfbustosus.github.io/parqscope/leaderboard/"><strong>Open Leaderboard</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="#install"><strong>Install</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="#quick-start"><strong>Quick Start</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="#22-automated-io-diagnostics"><strong>22 Diagnostics</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="#ci-egress-regression-gate"><strong>CI Gate</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="#mcp-python-sdk--rust-library"><strong>MCP &amp; SDKs</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="#documentation--guides"><strong>Docs</strong></a>
</p>

</div>

---

**See exactly which bytes your SQL engine downloads from a Parquet file, and why.** Slow or expensive queries on S3 usually come from the file's layout: unsorted data, missing statistics, tiny row groups. `parqscope` shows you the problem, tells you the fix, and stops it from coming back in CI.

Point it at any Parquet file, local or remote. Nothing to configure, and a remote file is never downloaded in full:

```bash
uvx parqscope https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
```

```text
Read 64.00 KiB of 47.647 MiB in 1 HTTP request(s); no column data was downloaded.

Layout findings:
  [WARN] MISSING_STATISTICS: No min/max statistics to prune row groups with
         yellow_tripdata_2024-01.parquet stores no min/max statistics for any column, so a WHERE
         clause cannot use them to skip any of its 3 row groups.
         Fix: Rewrite the file with column statistics enabled (the default in current DuckDB, ...
```

Then trace a real query, and compare engines side by side:

```bash
parqscope run https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet \
  --query "SELECT COUNT(*), MAX(passenger_count) FROM data WHERE passenger_count = 3" \
  --engine duckdb,polars,datafusion,pyarrow --verify-results
```

```text
  Run                    Downloaded    Reqs   Overlap    Pruned
  -------------------------------------------------------------
  duckdb (2.0.1)         582.67 KiB       6      0.0%      0.0%
  polars (2.2.0)         763.71 KiB       4      0.0%      0.0%
  datafusion (56.0.0)   1019.71 KiB       6      0.0%      0.0%
  pyarrow (27.0.0)       571.71 KiB       5      0.0%      0.0%
```

| I want to... | Run |
| :--- | :--- |
| Audit a file's layout | `parqscope data.parquet` |
| See what a query downloads | `parqscope run data.parquet --query "SELECT ..."` |
| Find a cheaper layout for a query | `parqscope optimize data.parquet --query "SELECT ..."` |
| Find one layout for all your queries | `parqscope optimize data.parquet --workload queries.sql` |
| Combine a folder of small files | `parqscope optimize folder/ --workload queries.sql --out combined.parquet` |
| Watch live S3 / R2 / GCS traffic | `parqscope proxy https://s3.us-east-1.amazonaws.com` |
| Fail a PR that increases egress | `parqscope init-ci` |
| Explore visually | add `--ui` (browser) or `--tui` (terminal) |

Works with **DuckDB, Polars, Apache DataFusion, PyArrow, ClickHouse, Spark, Trino, or any reader** you can start from a command line. Every delivered byte is mapped to its row group, column chunk, page, index, or footer.

<div align="center">
  <a href="https://dfbustosus.github.io/parqscope/studio/">
    <img src="docs/studio-demo.gif" alt="parqscope Web Studio — 2D Parquet X-Ray, Byte-Offset Map, HTTP Waterfall, Diagnostics, Side-by-Side Diff with Per-Column Bitmaps & Cloud Egress Savings Simulator, and Dark/Light Share Cards" width="100%" />
  </a>
  <p><em><strong>Embedded Web Studio (<code>parqscope --ui</code>)</strong> — click above to open the zero-install <a href="https://dfbustosus.github.io/parqscope/studio/">Live Playground</a>: 2D Row-Group &times; Column X-Ray, Byte-Offset Map, HTTP Waterfall, Diagnostics, Side-by-Side Diff + AWS S3 / R2 / GCS Savings Simulator, and 2&times; Retina Share Card Designer.</em></p>
</div>

<div align="center">
  <img src="docs/demo-tui.gif" alt="parqscope Catppuccin Mocha Terminal TUI and Counterfactual Layout Optimizer" width="100%" />
  <p><em><strong>Terminal TUI &amp; Counterfactual Optimizer</strong> (recorded from <a href="docs/demo-tui.tape"><code>docs/demo-tui.tape</code></a>) — <code>parqscope demo</code>, keyboard-driven Ratatui inspector with live S3 RTT simulator, and <code>parqscope optimize</code> cutting egress by <strong>95.3% (21.2&times;)</strong> with verified SHA-256 parity.</em></p>
</div>

<details>
<summary><strong>Real verified 4-engine benchmark on 1,048,576 rows (32 row groups · 33.0&times; I/O spread · exact SHA-256 parity)</strong></summary>

```text
# Sorted layout (34.518 MiB) — DuckDB 2.0.1 vs PyArrow 27.0.0 vs Polars 2.2.0 vs DataFusion 56.0.0
  Run                    Downloaded    Reqs   Waves   Overlap    Pruned
  ---------------------------------------------------------------------
  sorted (duckdb)        246.09 KiB       5      4w      0.0%     93.8%   ....▓...........................
  sorted (pyarrow)       253.32 KiB       4      4w      0.0%     93.8%   ....█...........................
  sorted (polars)        458.12 KiB       2      2w      0.0%     93.8%   ....█...........................
  sorted (datafusion)    714.12 KiB       4      4w      0.0%     93.8%   ....█...........................

# Shuffled layout (36.894 MiB) — same SQL query, same exact answer (sha256=446023b0de00)
  shuffled (pyarrow)      6.860 MiB      66     66w      0.0%      0.0%   ████████████████████████████████
  shuffled (duckdb)       7.112 MiB      67      8w      0.0%      0.0%   ████████████████████████████████
  shuffled (polars)       7.687 MiB      33      4w      0.0%      0.0%   ████████████████████████████████
  shuffled (datafusion)   7.937 MiB      35      8w      0.0%      0.0%   ████████████████████████████████

Result parity verified across all 8 runs (sha256=446023b0de00) · 33.0x total I/O spread (246.09 KiB vs 7.937 MiB).
```

<div align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/dfbustosus/parqscope/main/docs/assets/sample-card-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/dfbustosus/parqscope/main/docs/assets/sample-card-light.svg">
  <img alt="parqscope 1M-row sorted vs shuffled Parquet HTTP Range comparison card" src="https://raw.githubusercontent.com/dfbustosus/parqscope/main/docs/assets/sample-card-dark.svg" width="96%">
</picture>
</div>

</details>

---

## Install

```bash
# Homebrew (macOS / Linux)
brew install dfbustosus/tap/parqscope

# uvx / PyPI (zero-install CLI + Python SDK)
uvx parqscope demo
pip install parqscope

# Cargo / Binstall (Rust 1.88+)
cargo binstall parqscope
cargo install parqscope

# mise (polyglot tool manager)
mise use -g ubi:dfbustosus/parqscope

# Shell (macOS / Linux) — verifies SHA-256 checksum
curl -fsSL https://raw.githubusercontent.com/dfbustosus/parqscope/main/install.sh | sh

# Scoop / PowerShell (Windows)
scoop install https://raw.githubusercontent.com/dfbustosus/parqscope/main/packaging/scoop/parqscope.json
irm https://raw.githubusercontent.com/dfbustosus/parqscope/main/install.ps1 | iex

# Docker (GHCR) & Nix Flake
docker run --rm ghcr.io/dfbustosus/parqscope:latest demo
nix run github:dfbustosus/parqscope -- demo
```

Verify available local query engines and binary versions (pass `--json` for CI):

```bash
parqscope doctor
```

---

## Quick Start

### 1. Reproduce the 33.0&times; sorted-vs-shuffled experiment in 2 seconds

```bash
# Works with zero external engines installed (auto-uses DuckDB/Polars/DataFusion/PyArrow if present)
parqscope demo --rows 1048576 --row-group-rows 32768 --ui
```

### 2. Trace, compare & statistically benchmark engines (`--repeat`)

```bash
# Compare DuckDB and Polars over 5 cold runs with IQR / p95 / CV% dispersion & SHA-256 parity
parqscope run sales.parquet \
  --query "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115" \
  --engine duckdb,polars \
  --repeat 5 \
  --verify-results \
  --fail-on-overlap \
  --net-profile s3-same-region \
  --card diff.svg \
  --ui
```

- `--engine` is repeatable or comma-separated (`duckdb,polars,datafusion,pyarrow,clickhouse,clickhouse-read,clickhouse-threadpool,spark,trino,builtin`).
- `--repeat N` executes `N` cold runs per engine (HTTP/object metadata caches disabled) and reports `min / median / p95 / max / IQR / CV%` plus a `STABLE / MODERATE / NOISY` determinism verdict.
- `--verify-results` hashes normalized output rows (`result_sha256`) and exits with code `2` if engines disagree.
- `--cmd "..."` traces **any** external reader (Spark, Trino, ClickHouse, custom Rust/C++ binary) via `$PARQSCOPE_URL` or `{{url}}`.
- `--format csv` / `--format jsonl` writes a compact summary row for spreadsheets and longitudinal CI dashboards.

### 3. Share team defaults & CI SLOs in `parqscope.toml`

`parqscope` auto-discovers `parqscope.toml` in the working directory (or pass `--config` / `--profile`):

```toml
[defaults]
engine = "duckdb"
net_profile = "s3-same-region"
verify_results = true

[profiles.ci]
repeat = 3
fail_on_overlap = true
slo = "max_bytes_mib=1.0,max_http_requests=12,max_serial_waves=6,max_overlap_pct=0,min_pruning_pct=85"
max_bytes_regression = 15.0
```

```bash
parqscope run sales.parquet --query query.sql --profile ci
```

See the full annotated template in [`examples/parqscope.example.toml`](examples/parqscope.example.toml).

### 4. Counterfactually optimize Parquet layouts & project USD savings (`optimize` / `advise`)

```bash
# Infers sort keys from SQL WHERE / IN / BETWEEN / ORDER BY, tests multi-RG sizes, codecs & Bloom filters,
# re-traces the exact engine & query, verifies SHA-256 parity, and projects S3/R2/GCS savings + RTT delta
parqscope optimize shuffled.parquet \
  --query "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115" \
  --engine duckdb --codecs snappy,lz4,gzip --bloom \
  --queries-per-day 10000 --out optimized.parquet --card before-after.svg
```

**Many queries, one file.** Sorting for one query can make another slower. `--workload` measures every query on every candidate layout, including Z-order, and tells you if any query gets worse. On the NYC taxi file, for "pickups at one location" and "trips in one hour" with DuckDB:

```text
$ parqscope optimize yellow_tripdata_2024-01.parquet --workload queries.sql --engine duckdb

  LAYOUT                                                    AVG / QUERY    DELTA   WORSE
    original                                                 10.331 MiB
  ★ zorder(PULocationID,tpep_pickup_datetime)+zstd+rg46322    2.054 MiB   -80.1%     0/2
    sorted(tpep_pickup_datetime)+zstd+rg92644                 3.963 MiB   -61.6%     1/2
    sorted(PULocationID)+zstd+rg92644                         9.758 MiB    -5.5%     1/2
```

DuckDB adapts its reads to timing, so one lucky run can make a poor layout look good. `optimize` measures every layout that could win 3 times (`--repeat`) and ranks by the worst run. This winner measured the same each time; layouts that could not win are approximate.

### 5. Passive live S3, Cloudflare R2, GCS & Lakehouse X-Ray (`parqscope proxy`)

```bash
# Zero-extra-egress passive Parquet footer + Page Index decoder with full SigV4 passthrough
parqscope proxy https://s3.us-east-1.amazonaws.com --port 9000 \
  --json s3-trace.json --card s3-xray.svg --ui

# Point any S3 client at the proxy with zero query rewrites
AWS_ENDPOINT_URL=http://127.0.0.1:9000 duckdb -c \
  "SELECT COUNT(*) FROM read_parquet('s3://my-bucket/events/*.parquet') WHERE event_date = 20250115"
```

On `Ctrl+C`, `parqscope proxy` decodes every intercepted Parquet file's footer (both 1-read speculative tail engines like Polars/DataFusion and 2-part footer engines like DuckDB/PyArrow), classifies Iceberg/Delta metadata and S3 `ListObjectsV2` calls, and renders the full X-Ray heatmap, 22 diagnostics, SVG card, HTML report, TUI, or Web Studio.

### 6. Static layout inspection, Web Studio, Terminal TUI & synthetic benchmarks

```bash
# Audit byte layout, compression ratios, sort order, statistics & indexes, with layout findings
parqscope sales.parquet                      # shorthand for `parqscope inspect sales.parquet`
parqscope s3://bucket/key.parquet            # public objects: https://, s3://, gs://, hf://datasets/...
parqscope inspect sales.parquet --json

# Open saved traces in embedded Web Studio (--ui), Catppuccin Mocha TUI (--tui), SVG card, or offline HTML
parqscope view trace-a.json trace-b.json --ui
parqscope view trace-a.json trace-b.json --tui
parqscope view trace-a.json trace-b.json --card diff.svg --html report.html

# Generate deterministic benchmark layouts: sorted | shuffled | clustered | no-page-index | with-bloom | wide | nested | hive
parqscope synth out.parquet --layout sorted --rows 1048576 --row-group-rows 32768 --compression snappy

# Shell completions & Unix man page
parqscope completions zsh > _parqscope
parqscope manpage > parqscope.1
```

Every trace also generates a zero-backend compressed `#share=v1.` URL (`--share`) that opens directly in the [Live Playground](https://dfbustosus.github.io/parqscope/studio/) with 2&times; retina PNG/SVG export.

---

## How `parqscope` Compares

| Capability | `parqscope` | `EXPLAIN ANALYZE` | `parquet-tools` | S3 Logs / `tcpdump` |
| :--- | :---: | :---: | :---: | :---: |
| Exact delivered HTTP Range bytes (including mid-stream `LIMIT` aborts) | **Yes** | Engine-specific | No | Partial |
| Maps byte offsets to Row Groups, Pages (`OffsetIndex`), Dict, Bloom & Footer | **Yes** | No | Static only | No |
| Engine-agnostic side-by-side comparison + `result_sha256` parity check | **Yes** | Single engine | No | Manual |
| Exact overlap, duplicate range & coalescing gap waste detection | **Yes** | No | No | Manual |
| Causal sequential round-trip wave S3 RTT projection (Dilworth chain) | **Yes** | No | No | No |
| Automated 22-rule I/O linter (incl. Iceberg/Delta) + CI gates (JUnit, SARIF 2.1.0, PR comments) | **Yes** | No | No | No |
| Counterfactual layout optimizer (`optimize`) + live S3/R2/GCS passive X-Ray (`proxy`) | **Yes** | No | No | No |
| Embedded multi-file X-Ray Web Studio + TUI + shareable SVG/PNG cards | **Yes** | No | No | No |

---

## 22 Automated I/O Diagnostics

`parqscope` runs 22 deterministic, evidence-backed Parquet & Lakehouse HTTP pathology checks on every trace and emits actionable remediations in terminal, Markdown, HTML, Web Studio, TUI, and GitHub Code Scanning (SARIF 2.1.0):

| Rule Code | Severity | What It Catches |
| :--- | :--- | :--- |
| `FULL_FILE_SCAN` | **Critical** | Unranged `GET 200` downloading the entire Parquet object instead of byte ranges. |
| `REQUEST_AMPLIFICATION` | **Warn / Crit** | High HTTP request counts (`>= 64`) with tiny median payloads (`< 64 KiB`), blowing up S3 RTT. |
| `DUPLICATE_RANGE_FETCH` | **Warn / Crit** | Overlapping byte ranges (`>= 5%` overlap) or identical `(start, end)` intervals fetched repeatedly. |
| `POOR_ROW_GROUP_PRUNING` | **Warning** | `>= 80%` of row groups scanned (and `>= 256 KiB` downloaded); names the filter columns the file is not sorted by. |
| `WIDE_COALESCING_GAP` | **Warning** | Coalesced `GET 206` spans sweeping `>= 10%` of I/O across padding, indexes, or unprojected bystander columns. |
| `UNCOMPRESSED_LARGE_COLUMN` | **Warning** | Large (`>= 256 KiB`) downloaded column chunks stored `UNCOMPRESSED` (2&times;–6&times; avoidable egress). |
| `TINY_ROW_GROUPS` | **Warning** | Fragmented files (`>= 16` RGs averaging `< 512 KiB` compressed each) causing footer bloat & tiny reads. |
| `NO_KEEPALIVE_REUSE` | **Warning** | Excessive distinct TCP connections per HTTP request (missing HTTP/1.1 keep-alive / HTTP/2 pooling). |
| `EXCESSIVE_METADATA_IO` | **Info / Warn** | Apache Iceberg manifests / Delta `_delta_log` / S3 listings consuming `>= 25%` of HTTP requests. |
| `ICEBERG_DELETE_AMPLIFICATION` | **Warning** | Iceberg Merge-on-Read positional/equality delete files inflating downloaded bytes (`>= 20%`). |
| `EXCESSIVE_FOOTER_RATIO` | **Info / Warn** | Thrift `FileMetaData` footer consuming `>= 10%` of file size (`>= 64 KiB`), inflating cold metadata RTT. |
| `MISSING_PAGE_INDEX` | **Info** | Missing Parquet `ColumnIndex` / `OffsetIndex`, disabling sub-row-group page skipping. |
| `TAIL_OVERREAD` | **Info** | Speculative footer tail read spilling into preceding column data pages. |
| `EARLY_STREAM_ABORT` | **Info** | Client closed an HTTP Range stream before EOF (typical of `LIMIT` early-stop or cancelled prefetch). |
| `SKEWED_ROW_GROUP_SIZES` | **Warning** | `>= 8` row groups whose largest compressed size is `>= 4×` the median, causing straggler Range waves. |
| `BLOOM_FILTER_NOT_UTILIZED` | **Warning** | File has Bloom filters, but the engine fetched `0` Bloom bytes while scanning `>= 80%` of row groups. |
| `COLD_METADATA_AMPLIFICATION` | **Warning** | Files `> 1 MiB` where header/Bloom/PageIndex/footer bytes exceed `50%` of downloaded I/O. |
| `SELECT_STAR_WIDE_SCAN` | **Warning** | `SELECT *` on files with `>= 32` columns that uniquely fetch `>= 90%` of compressed column bytes. |
| `DICTIONARY_FALLBACK_BLOAT` | **Warning** | A projected column whose dictionary pages are `>= 4 KiB` and larger than its data pages. |
| `DELTA_UNIFORM_MIXED_METADATA` | **Warning** | A trace fetched both Delta `_delta_log` objects and Iceberg metadata/manifests for the same table. |
| `LIQUID_CLUSTERING_WHERE_MISMATCH` | **Warning** | A Delta table pruned `< 25%` of files while the query `WHERE` named selective columns. |
| `MISSING_STATISTICS` | **Warning** | No min/max statistics in the file, or none for a column in the query `WHERE`, so row groups cannot be pruned with them. |

---

## CI Egress Regression Gate

Catch silent Parquet layout regressions (like a Spark/dbt job dropping `ORDER BY` or shrinking row groups) **before they hit S3 egress bills**.

Scaffold a workflow in one command:

```bash
parqscope init-ci --file data/sales.parquet \
  --query "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115"
```

Or drop the GitHub Action into `.github/workflows/parqscope-gate.yml`:

```yaml
- uses: dfbustosus/parqscope@v0.4.0
  with:
    file: data/sales.parquet
    query: "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115"
    engine: auto
    slo: "max_bytes_mib=1.0,max_http_requests=15,max_serial_waves=6,max_overlap_pct=0,min_pruning_pct=85,max_full_scans=0"
    baseline: baseline/parqscope-trace.json
    max-bytes-regression: "15"
    max-requests-regression: "25"
    post-comment: "true"
```

Or add the [`pre-commit`](.pre-commit-hooks.yaml) hook for local Parquet hygiene, or invoke gates from any CI system (GitLab, Buildkite, Jenkins):

```bash
parqscope run data/sales.parquet \
  --query query.sql \
  --profile ci \
  --baseline baseline/trace.json \
  --junit report.xml \
  --sarif report.sarif \
  --pr-comment comment.md
```

**Deterministic exit codes:** `0` = passed · `1` = runtime / config / engine error · `2` = SLO, baseline regression, overlap, or result-parity gate failed.

<details>
<summary><strong>Preview: sticky GitHub PR comment emitted by <code>--pr-comment</code> / <code>post-comment: "true"</code></strong></summary>

```markdown
### parqscope I/O Egress Gate — FAIL (bytes regression +2,790%)

| Metric | Baseline (sorted) | PR Candidate (shuffled) | Delta |
| :--- | ---: | ---: | ---: |
| Bytes Downloaded | 246.09 KiB | 7.112 MiB | **+2,790% (28.9×)** |
| HTTP Requests | 5 | 67 | +62 |
| Causal S3 Waves | 4 (~80 ms) | 8 (~160 ms) | +4 (+80 ms) |
| Row-Group Pruning | 93.8% | 0.0% | -93.8 pp |
| Overlap / Redundancy | 0.00% | 0.00% | 0.00 pp |
| Result Parity (`sha256`) | `446023b0de00` | `446023b0de00` | IDENTICAL |

> **Diagnostic `POOR_ROW_GROUP_PRUNING`:** 32/32 row groups scanned (`event_date` is `UNORDERED`).
> Run `parqscope optimize data/sales.parquet --query query.sql --out fixed.parquet` to recover **95.3%** egress.
```

</details>

---

## Architecture & Mathematical Invariants

```mermaid
flowchart LR
    A[Parquet File / Hive Dir / Iceberg / Delta] --> B[Byte-Map Decoder<br/>PAR1 · Dict · Pages · Indexes · Bloom · Footer]
    A --> C["Streaming Loopback Range Server<br/>or Live S3/R2/GCS Proxy · O(1) RAM"]
    E[DuckDB · Polars · DataFusion<br/>PyArrow · ClickHouse · --cmd] -->|HTTP HEAD & Range 206| C
    C -->|Delivered-Byte Event Stream| D[Sweep-Line Analyzer<br/>Overlaps · Causal Waves · 22 Diagnostics]
    B --> D
    D --> F[Terminal · TUI · Embedded Web Studio<br/>SVG/PNG Card · JSON v1 · JUnit · SARIF · MCP]
```

Every trace enforces five strict invariants tested across feature matrices on every commit (see [`ARCHITECTURE.md`](ARCHITECTURE.md) and [`docs/guide/methodology.md`](docs/guide/methodology.md)):

1. **Exact Byte Conservation:** Every Parquet file is partitioned into a contiguous, non-overlapping set of typed regions covering `[0, file_size)`. For every trace:
   - `Σ bytes(k) ≡ total_bytes_downloaded` across all byte categories `k`
   - `unique_bytes + overlap_bytes ≡ total_bytes_downloaded`
2. **Delivered-Byte Truth (Abort-Safe):** Streaming responses wrap every 64 KiB chunk (including RFC 9110 `multipart/byteranges` and live `parqscope proxy` streams) in a drop-safe `InFlightTracker`, recording exact delivered bytes even when an engine closes a TCP socket mid-stream (`LIMIT`).
3. **Exact Causal S3 RTT Wave Decomposition:** Instead of naive `ceil(N / C_max)` (which miscounts serial metadata probes followed by a wide parallel wave), `parqscope` computes the exact minimum sequential round-trip wave count (`serial_waves`) via earliest-finish-time interval-graph chain decomposition (Dilworth/Mirsky theorem) in `O(N log N)` and projects cloud RTT as `serial_waves × 20 ms`.
4. **Zero-False-Positive Coalescing Gap Attribution:** Inter-chunk padding/index regions swept inside a single `GET 206` range — plus interior column chunks proven unprojected in at least one other touched row group — are isolated as `coalescing_gap_bytes` without ever misclassifying contiguous projections or `SELECT *`.
5. **Hardened Pure Safe Rust:** `#![forbid(unsafe_code)]`, `#![deny(missing_docs)]`, `#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]`, bounded concurrency & payload caps across HTTP/proxy/MCP/Studio, constant `O(1)` streaming memory, zero telemetry, and strict `127.0.0.1` binding with per-session CSRF tokens in Local Web Studio.

---

## MCP, Python SDK & Rust Library

### Model Context Protocol (`--mcp`)

Click any one-click install badge at the top of this README, or add to `.cursor/mcp.json` / Claude Desktop:

```json
{
  "mcpServers": {
    "parqscope": {
      "command": "uvx",
      "args": ["parqscope", "--mcp"]
    }
  }
}
```

Exposes **7** cancel-safe JSON-RPC 2.0 stdio tools (compact agent-friendly JSON by default; pass `include_raw_regions: true` for full per-page byte maps; try [`examples/mcp-demo.sh`](examples/mcp-demo.sh)):

| Tool | Purpose |
| :--- | :--- |
| `parqscope_trace` | Trace a SQL query against a local file, directory, or URL, with optional declarative `slo` evaluation. |
| `parqscope_compare` | Diff two saved `TraceReport` JSON files against SLO and regression thresholds. |
| `parqscope_inspect` | Inspect the layout of a file or URL: layout problems, `ColumnIndex` sort order, Page Index, and Bloom filters. |
| `parqscope_optimize` | Counterfactually rewrite & re-trace candidate layouts with SHA-256 parity and USD savings. |
| `parqscope_optimize_workload` | Find one layout for many weighted queries, and name any query it makes worse. |
| `parqscope_demo` | Run the built-in sorted-vs-shuffled experiment with zero local files required. |
| `parqscope_doctor` | Discover installed local query engines and versions. |

### Python SDK (`pip install parqscope`)

Full pytest gate example in [`examples/pytest_gate.py`](examples/pytest_gate.py):

```python
import parqscope as ps

env = ps.doctor()
meta = ps.inspect("sales.parquet")

trace = ps.trace(
    "sales.parquet",
    "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115",
    engine="duckdb",
    net_profile="s3-same-region",
    repeat=3,
    fail_on_overlap=True,
)
verdict = ps.compare(
    baseline_trace,
    trace,
    slo="max_bytes_mib=1.0,max_serial_waves=6,max_overlap_pct=0,min_pruning_pct=85",
    max_bytes_regression=15.0,
    fail_on_overlap=True,
)
ps.assert_gate_passes(verdict)

opt = ps.optimize(
    "sales.parquet",
    "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115",
    engine="duckdb",
    codecs="snappy,lz4",
    queries_per_day=10_000,
)
best = opt["candidates"][0]
print(f"Best layout: {best['spec']['name']} (-{best['bytes_reduction_pct']:.1f}%, {best['speedup_factor']:.1f}x)")
```

### Rust Library (`default-features = false` omits CLI/TUI crates)

Full `cargo test` gate example in [`examples/cargo_test_gate.rs`](examples/cargo_test_gate.rs):

```toml
[dependencies]
parqscope = { version = "0.4", default-features = false }
```

```rust
use parqscope::prelude::*;

let map = decode_parquet_file("sales.parquet".as_ref())?;
let report = trace_query(&TraceRunOptions {
    path: "sales.parquet".into(),
    query: "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115".into(),
    engine: EngineKind::DuckDb,
    custom_cmd: None,
    label: Some("duckdb-cold".into()),
    net_profile: NetworkProfile::from_preset("s3-same-region")?,
    verify_results: true,
}).await?;

let policy = SloPolicy::parse(
    "max_bytes_mib=1.0,max_serial_waves=6,max_overlap_pct=0,min_pruning_pct=85",
)?;
let verdict = evaluate_gate(&report, None, &policy);
assert_gate_passes(&verdict)?;
assert_eq!(report.analysis.category_breakdown.total(), report.analysis.total_bytes_downloaded);
```

---

## Documentation & Guides

| Document | Covers |
| :--- | :--- |
| [`docs/guide/getting-started.md`](docs/guide/getting-started.md) | 5-minute tour: `demo`, `inspect`, `run`, `--ui`, `--tui`, and `parqscope.toml` |
| [`docs/guide/ci-gates.md`](docs/guide/ci-gates.md) | Declarative SLOs, baseline diffing, GitHub Action, JUnit, SARIF 2.1.0, pre-commit |
| [`docs/guide/proxy-and-lakehouse.md`](docs/guide/proxy-and-lakehouse.md) | Live S3/R2/GCS SigV4 passive X-Ray, Apache Iceberg & Delta Lake attribution |
| [`docs/guide/optimize-and-cost.md`](docs/guide/optimize-and-cost.md) | Counterfactual layout optimization, SQL sort-key inference & 5-tier cloud USD calculator |
| [`docs/guide/mcp-and-sdks.md`](docs/guide/mcp-and-sdks.md) | Cursor / VS Code / Claude MCP integration, Python SDK & Rust crate cookbook |
| [`docs/guide/methodology.md`](docs/guide/methodology.md) | Byte conservation proofs, Dilworth causal RTT waves, coalescing gap & `--repeat` statistics |
| [`ARCHITECTURE.md`](ARCHITECTURE.md) | Module layout, thread/concurrency model, DoS bounds, and extension guide |

---

## Community, Leaderboard & Stability

- **Open Benchmark Leaderboard:** Submit reproducible engine comparisons via PR to [`benchmarks/submissions/`](benchmarks/submissions/) (auto-verified by `scripts/verify_submission.py`) and browse live results at [dfbustosus.github.io/parqscope/leaderboard/](https://dfbustosus.github.io/parqscope/leaderboard/). Seeded suites: `sorted-vs-shuffled-1m`, `point-lookup-bloom`, `wide-projection`, `limit-early-stop`, `nested-struct`, and `multi-file-partition`.
- **Canonical JSON Schema:** Inspect [`docs/schema.json`](docs/schema.json) or run `parqscope --schema`. Additive fields inside `schema_version: "1"` preserve backward compatibility; breaking changes bump `schema_version`.
- **Discussions & starter tasks:** Ask questions in [GitHub Discussions](https://github.com/dfbustosus/parqscope/discussions) and pick up a scoped task from [Good First Issues](docs/contributing/good-first-issues.md).
- **Contributing:** Run `./scripts/check.sh` locally to execute formatting, strict clippy across feature matrices, full Rust & Python SDK tests, `cargo doc -D warnings`, example compilation, JSON Schema diff verification, Criterion bench compilation, and end-to-end CLI/MCP/Python contract tests. See [`CONTRIBUTING.md`](CONTRIBUTING.md), [`CODE_OF_CONDUCT.md`](CODE_OF_CONDUCT.md), [`ROADMAP.md`](ROADMAP.md), and [`SECURITY.md`](SECURITY.md).

---

<div align="center">
  Licensed under <a href="LICENSE">Apache-2.0</a> &middot; Built by <a href="https://github.com/dfbustosus">@dfbustosus</a>
</div>
