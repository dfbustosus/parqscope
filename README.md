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

[![Install MCP in Cursor](https://img.shields.io/badge/Cursor-Install_MCP-0f172a?style=flat-square&logo=cursor&logoColor=white)](https://cursor.com/en/install-mcp?name=parqscope&config=eyJjb21tYW5kIjoicGFycXNjb3BlIiwiYXJncyI6WyItLW1jcCJdfQ%3D%3D)
[![Install MCP in VS Code](https://img.shields.io/badge/VS_Code-Install_MCP-007ACC?style=flat-square&logo=visualstudiocode&logoColor=white)](vscode:mcp/install?%7B%22name%22%3A%22parqscope%22%2C%22command%22%3A%22parqscope%22%2C%22args%22%3A%5B%22--mcp%22%5D%7D)

<p>
  <a href="https://dfbustosus.github.io/parqscope/studio/"><strong>Live Playground (No Install)</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="https://dfbustosus.github.io/parqscope/leaderboard/"><strong>Open Leaderboard</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="#install"><strong>Install</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="#quick-start"><strong>Quick Start</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="#12-automated-io-diagnostics"><strong>12 Diagnostics</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="#ci-egress-regression-gate"><strong>CI Gate</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="#mcp-python-sdk--rust-library"><strong>MCP &amp; SDKs</strong></a>
</p>

</div>

---

**`parqscope`** is `strace` + an interactive Parquet X-Ray Studio + a CI egress regression gate for **DuckDB, Polars, Apache DataFusion, PyArrow, ClickHouse, or any custom reader**.

Point any engine at a local Parquet file (or live S3/R2/GCS bucket via `parqscope proxy`) and `parqscope` intercepts every HTTP `HEAD` and RFC 9110 `Range` request, maps every delivered byte back to exact **Row Groups, Column Chunks, Dictionary Pages, Data Pages (`OffsetIndex`), Page Indexes (`ColumnIndex`), Bloom Filters, and Thrift Footers**, computes exact overlap & causal S3 RTT waves, runs 12 I/O diagnostics, and fails CI if a PR regresses cloud egress.

<div align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/dfbustosus/parqscope/main/docs/assets/sample-card-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/dfbustosus/parqscope/main/docs/assets/sample-card-light.svg">
  <img alt="parqscope 1M-row sorted vs shuffled Parquet HTTP Range comparison card" src="https://raw.githubusercontent.com/dfbustosus/parqscope/main/docs/assets/sample-card-dark.svg" width="96%">
</picture>
</div>

<details open>
<summary><strong>Real verified 4-engine output on 1,048,576 rows (32 row groups, exact cross-engine SHA-256 parity)</strong></summary>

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

</details>

---

## Install

<table>
<tr>
<th>Channel</th>
<th>Command</th>
</tr>
<tr>
<td><strong>Homebrew</strong> (macOS / Linux)</td>
<td><code>brew install dfbustosus/tap/parqscope</code></td>
</tr>
<tr>
<td><strong>uvx / PyPI</strong> (zero-install CLI + Python SDK)</td>
<td><code>uvx parqscope demo</code> &nbsp;or&nbsp; <code>pip install parqscope</code></td>
</tr>
<tr>
<td><strong>Cargo / Binstall</strong> (Rust 1.88+)</td>
<td><code>cargo binstall parqscope</code> &nbsp;or&nbsp; <code>cargo install parqscope</code></td>
</tr>
<tr>
<td><strong>Prebuilt Shell / PowerShell</strong></td>
<td><code>curl -fsSL https://raw.githubusercontent.com/dfbustosus/parqscope/main/install.sh | sh</code></td>
</tr>
<tr>
<td><strong>Docker (GHCR)</strong></td>
<td><code>docker run --rm ghcr.io/dfbustosus/parqscope:latest demo</code></td>
</tr>
<tr>
<td><strong>Nix Flake</strong></td>
<td><code>nix run github:dfbustosus/parqscope -- demo</code></td>
</tr>
</table>

Check which SQL/dataframe engines are available on your machine (or pass `--json` for CI scripts):

```bash
parqscope doctor
```

---

## Quick Start

### 1. Reproduce the 27.7× sorted-vs-shuffled experiment in 2 seconds

```bash
# Works with zero external engines installed (auto-uses DuckDB/Polars/DataFusion if present)
parqscope demo --rows 1048576 --row-group-rows 32768 --card comparison.svg
```

### 2. Trace and compare multiple engines side by side

```bash
# Compare DuckDB and Polars on the same Parquet file (or Hive-partitioned directory)
parqscope run sales.parquet \
  --query "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115" \
  --engine duckdb --engine polars \
  --repeat 3 \
  --verify-results \
  --fail-on-overlap \
  --net-profile s3-same-region \
  --card diff.svg \
  --ui
```

- `--engine` is repeatable (or comma-separated: `--engine duckdb,polars,datafusion,pyarrow`).
- `--repeat N` executes `N` cold iterations per engine (disabling object & HTTP metadata caches) and reports min / median / max stability.
- `--verify-results` hashes normalized query output rows (`result_sha256`) and fails if two engines disagree.
- `--cmd "..."` traces **any** custom reader (Spark, Trino, ClickHouse, custom Rust/C++ binary) via `$PARQSCOPE_URL` or `{{url}}`.

### 3. Inspect static Parquet byte layout & physical sort order

```bash
parqscope inspect sales.parquet
```

```text
Parquet Layout Inspection: sales.parquet
========================================================================
  Size          : 34.518 MiB (36194392 bytes)
  Rows / Groups : 1048576 rows across 32 row groups (6 leaf columns)
  Footer        : offset 36169693 (24.11 KiB)
  Indexes       : PageIndex=yes | BloomFilters=no | Format v1

Columns:
  [ 0] order_id    INT64      comp  5.841 MiB  uncomp  9.787 MiB (1.68x)  order=ASC   page_idx=y bloom=n
  [ 1] event_date  INT32      comp   4.22 KiB  uncomp   3.91 KiB (0.93x)  order=ASC   page_idx=y bloom=n
  [ 4] amount      DOUBLE     comp  5.904 MiB  uncomp  8.609 MiB (1.46x)  order=UNORD page_idx=y bloom=n
  [ 5] payload     BYTE_ARRAY comp 22.308 MiB  uncomp 41.336 MiB (1.85x)  order=UNORD page_idx=y bloom=n
```

### 4. Interactive Local Web Studio (`--ui`) & Terminal TUI (`--tui`)

```bash
# Embedded single-binary React Studio on 127.0.0.1 (auto-opens browser; --no-open to disable)
parqscope view trace-a.json trace-b.json --ui

# Keyboard-driven Ratatui terminal inspector (Heatmap, ByteMap, Waterfall, Diagnostics, Diff)
parqscope view trace-a.json --tui

# Re-render saved traces straight to publication-ready SVG cards or offline HTML
parqscope view trace-a.json trace-b.json --card diff.svg --html report.html

# Shell completions & Unix man page
parqscope completions zsh > _parqscope
parqscope manpage > parqscope.1
```

Every trace also generates a zero-backend compressed `#share=v1.` URL (`--share`) that opens directly in the [Live Playground](https://dfbustosus.github.io/parqscope/studio/) with 2× retina PNG/SVG export.

### 5. Trace live S3, Cloudflare R2, GCS, or HTTPS buckets with passive Parquet X-Ray (`parqscope proxy`)

```bash
# Zero-extra-egress passive Parquet footer + Page Index decoder with SigV4 passthrough
parqscope proxy https://s3.us-east-1.amazonaws.com --port 9000 \
  --json s3-trace.json --card s3-xray.svg --ui

# Point any S3 client at the proxy with zero query rewrites
AWS_ENDPOINT_URL=http://127.0.0.1:9000 duckdb -c \
  "SELECT COUNT(*) FROM read_parquet('s3://my-bucket/events/*.parquet') WHERE event_date = 20250115"
```

On `Ctrl+C`, `parqscope proxy` decodes every intercepted Parquet file's footer (supporting both 1-read speculative tail engines like Polars/DataFusion and 2-part footer engines like DuckDB/PyArrow) and renders the full terminal X-Ray heatmap, 14 diagnostics, SVG card, HTML report, TUI, or Web Studio.

### 6. Counterfactually optimize Parquet layouts & project cloud egress savings (`parqscope optimize` / `advise`)

```bash
# Auto-infers sort keys from SQL WHERE, tests codecs & Bloom filters, re-traces the
# exact engine & query, verifies SHA-256 result parity, and projects S3/R2/GCS USD savings
parqscope optimize shuffled.parquet \
  --query "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115" \
  --engine duckdb --codecs snappy,lz4,gzip --bloom \
  --queries-per-day 10000 --out optimized.parquet --card before-after.svg
```

### 7. Generate deterministic Parquet benchmark layouts (`parqscope synth`)

```bash
parqscope synth out.parquet --layout sorted --rows 1048576 --row-group-rows 32768 --compression snappy
```

Supported layout presets: `sorted` · `shuffled` · `clustered` · `no-page-index` · `with-bloom` · `wide` (64 columns).

---

## How `parqscope` Compares

| Capability | `parqscope` | `EXPLAIN ANALYZE` | `parquet-tools` | S3 Logs / `tcpdump` |
| :--- | :---: | :---: | :---: | :---: |
| Exact delivered HTTP Range bytes (including mid-stream `LIMIT` aborts) | **Yes** | Engine-specific | No | Partial |
| Maps byte offsets to Row Groups, Pages (`OffsetIndex`), Dict, Bloom & Footer | **Yes** | No | Static only | No |
| Engine-agnostic side-by-side comparison + `result_sha256` parity check | **Yes** | Single engine | No | Manual |
| Exact overlap, duplicate range & coalescing gap waste detection | **Yes** | No | No | Manual |
| Causal sequential round-trip wave S3 RTT projection (`Dilworth` chain) | **Yes** | No | No | No |
| Automated 14-rule I/O linter (incl. Iceberg/Delta) + CI gates (JUnit, SARIF 2.1.0, PR comments) | **Yes** | No | No | No |
| Counterfactual layout optimizer (`optimize`) + live S3/R2/GCS passive X-Ray (`proxy`) | **Yes** | No | No | No |
| Embedded interactive multi-file X-Ray Web Studio + TUI + shareable SVG/PNG cards | **Yes** | No | No | No |

---

## 14 Automated I/O Diagnostics

`parqscope` runs 14 deterministic, evidence-backed Parquet & Lakehouse HTTP pathology checks on every trace and emits actionable fixes in terminal, Markdown, HTML, Web Studio, and GitHub Code Scanning (SARIF 2.1.0):

| Rule Code | Severity | What It Catches |
| :--- | :--- | :--- |
| `FULL_FILE_SCAN` | **Critical** | Unranged `GET 200` downloading the entire Parquet object instead of byte ranges. |
| `REQUEST_AMPLIFICATION` | **Warn / Crit** | High HTTP request counts (`>= 64`) with tiny median payloads (`< 64 KiB`), blowing up S3 RTT. |
| `DUPLICATE_RANGE_FETCH` | **Warn / Crit** | Overlapping byte ranges (`>= 5%` overlap) or identical `(start, end)` intervals fetched repeatedly. |
| `POOR_ROW_GROUP_PRUNING` | **Warning** | `>= 80%` of row groups scanned; reports `UNORDERED` `ColumnIndex` columns directly. |
| `WIDE_COALESCING_GAP` | **Warning** | Coalesced `GET 206` spans sweeping `>= 10%` of I/O across padding, indexes, or unprojected bystander columns. |
| `UNCOMPRESSED_LARGE_COLUMN` | **Warning** | Large (`>= 256 KiB`) downloaded column chunks stored `UNCOMPRESSED` (2×–6× avoidable egress). |
| `TINY_ROW_GROUPS` | **Warning** | Fragmented files (`>= 16` RGs averaging `< 512 KiB` compressed each) causing footer bloat & tiny reads. |
| `NO_KEEPALIVE_REUSE` | **Warning** | Excessive distinct TCP connections per HTTP request (missing HTTP/1.1 keep-alive / HTTP/2 pooling). |
| `EXCESSIVE_METADATA_IO` | **Info / Warn** | Apache Iceberg manifests / Delta `_delta_log` / S3 listings consuming `>= 25%` of HTTP requests. |
| `ICEBERG_DELETE_AMPLIFICATION` | **Warning** | Iceberg Merge-on-Read positional/equality delete files inflating downloaded bytes (`>= 20%`). |
| `EXCESSIVE_FOOTER_RATIO` | **Info / Warn** | Thrift `FileMetaData` footer consuming `>= 10%` of file size (`>= 64 KiB`), inflating cold metadata RTT. |
| `MISSING_PAGE_INDEX` | **Info** | Missing Parquet `ColumnIndex` / `OffsetIndex`, disabling sub-row-group page skipping. |
| `TAIL_OVERREAD` | **Info** | Speculative footer tail read spilling into preceding column data pages. |
| `EARLY_STREAM_ABORT` | **Info** | Client closed an HTTP Range stream before EOF (typical of `LIMIT` early-stop or cancelled prefetch). |

---

## CI Egress Regression Gate

Catch silent Parquet layout regressions (like a Spark/dbt job dropping `ORDER BY` or shrinking row groups) **before they hit S3 egress bills**.

Scaffold a ready-to-commit workflow in one command:

```bash
parqscope init-ci --file data/sales.parquet \
  --query "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115"
```

Or drop the GitHub Action straight into `.github/workflows/parqscope-gate.yml`:

```yaml
- uses: dfbustosus/parqscope@v0.2.0
  with:
    file: data/sales.parquet
    query: "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115"
    engine: auto
    slo: "max_bytes_mib=1.0,max_http_requests=15,max_overlap_pct=0,min_pruning_pct=85,max_full_scans=0"
    baseline: baseline/parqscope-trace.json
    max-bytes-regression: "15"
    max-requests-regression: "25"
    post-comment: "true"
```

Or invoke gates directly from any CI system (GitHub Actions, GitLab, Buildkite, Jenkins):

```bash
parqscope run data/sales.parquet \
  --query query.sql \
  --baseline baseline/trace.json \
  --slo "max_bytes_mib=2,max_overlap_pct=0,min_pruning_pct=80,max_full_scans=0" \
  --max-bytes-regression 15 \
  --fail-on-overlap \
  --junit report.xml \
  --sarif report.sarif \
  --pr-comment comment.md
```

**Deterministic exit codes:** `0` = passed · `1` = runtime / config / engine error · `2` = SLO, baseline regression, overlap, or result-parity gate failed.

---

## Architecture & Mathematical Invariants

```mermaid
flowchart LR
    A[Parquet File / Hive Dir] --> B[Byte-Map Decoder<br/>PAR1 · Dict · Pages · Indexes · Bloom · Footer]
    A --> C[Streaming Loopback Range Server<br/>or Live S3/HTTPS Proxy · O 1 RAM]
    E[DuckDB · Polars · DataFusion<br/>PyArrow · ClickHouse · --cmd] -->|HTTP HEAD & Range 206| C
    C -->|Delivered-Byte Event Stream| D[Sweep-Line Analyzer<br/>Overlaps · Causal Waves · 12 Diagnostics]
    B --> D
    D --> F[Terminal · TUI · Embedded Web Studio<br/>SVG/PNG Card · JSON v1 · JUnit · SARIF · MCP]
```

Every trace enforces five strict invariants tested on every commit:

1. **Exact Byte Conservation:** Every Parquet file is partitioned into a contiguous, non-overlapping set of typed regions covering `[0, file_size)`. For every trace:
   $$\sum_{k \in \text{categories}} \text{bytes}(k) \equiv \text{total\_bytes\_downloaded} \quad \text{and} \quad \text{unique\_bytes} + \text{overlap\_bytes} \equiv \text{total\_bytes\_downloaded}$$
2. **Delivered-Byte Truth (Abort-Safe):** Streaming responses wrap every 64 KiB chunk (including RFC 9110 `multipart/byteranges` and live `parqscope proxy` streams) in a drop-safe `InFlightTracker`, recording exact delivered bytes even when an engine closes a TCP socket mid-stream (`LIMIT`).
3. **Exact Causal S3 RTT Wave Decomposition:** Instead of naive $\lceil N / C_{\max} \rceil$ (which miscounts serial metadata probes followed by a wide parallel wave), `parqscope` computes the exact minimum sequential round-trip wave count (`serial_waves`) via earliest-finish-time interval-graph chain decomposition in $O(N \log N)$ and projects cloud RTT as `serial_waves × 20 ms`.
4. **Zero-False-Positive Coalescing Gap Attribution:** Inter-chunk padding/index regions swept inside a single `GET 206` range — plus interior column chunks proven unprojected in at least one other touched row group — are isolated as `coalescing_gap_bytes` without ever misclassifying contiguous projections or `SELECT *`.
5. **Memory Safety & Pure Rust:** `#![forbid(unsafe_code)]`, constant $O(1)$ streaming server/proxy memory, zero telemetry, and strict `127.0.0.1` binding with per-session CSRF tokens in Local Web Studio.

---

## MCP, Python SDK & Rust Library

### Model Context Protocol (`--mcp`)

Click the **Cursor** or **VS Code** install badge at the top of this README, or add manually to `.cursor/mcp.json` / Claude Desktop:

```json
{
  "mcpServers": {
    "parqscope": {
      "command": "parqscope",
      "args": ["--mcp"]
    }
  }
}
```

Exposes 5 cancel-safe JSON-RPC 2.0 stdio tools (compact agent-friendly JSON by default; pass `include_raw_regions: true` for full per-page byte maps):

- `parqscope_trace` — Trace a SQL query over HTTP Range requests with optional declarative `slo` evaluation.
- `parqscope_compare` — Diff two saved `TraceReport` JSON files against SLO / regression thresholds.
- `parqscope_inspect` — Inspect static Parquet layout, `ColumnIndex` sort order, Page Index, and Bloom filters.
- `parqscope_demo` — Run the built-in sorted-vs-shuffled experiment with zero local files required.
- `parqscope_doctor` — Discover installed local query engines and versions.

### Python SDK (`pip install parqscope`)

```python
import parqscope as ps

env = ps.doctor()
meta = ps.inspect("sales.parquet")
trace = ps.trace(
    "sales.parquet",
    "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115",
    engine="duckdb",
    net_profile="s3-same-region",
    fail_on_overlap=True,
)
print(
    f"{trace.total_bytes_downloaded:,} B in {trace.http_request_count} reqs "
    f"({trace.serial_waves} causal waves, ~{trace.projected_s3_rtt_ms} ms S3 RTT, "
    f"{trace.row_group_pruning_pct:.1f}% pruned)"
)
verdict = ps.compare(trace, trace, max_bytes_regression=10.0, fail_on_overlap=True)
assert verdict["passed"]
```

### Rust Library (`default-features = false` omits CLI/TUI crates)

```toml
[dependencies]
parqscope = { version = "0.1", default-features = false }
```

```rust
use parqscope::parquet_map::decode_parquet_file;
use parqscope::runner::{trace_query, TraceRunOptions};
use parqscope::engines::EngineKind;
use parqscope::trace::NetworkProfile;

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
assert_eq!(report.analysis.category_breakdown.total(), report.analysis.total_bytes_downloaded);
```

---

## Community, Leaderboard & Stability

- **Open Benchmark Leaderboard:** Submit reproducible engine comparisons via PR to [`benchmarks/submissions/`](benchmarks/submissions/) (auto-verified by `scripts/verify_submission.py`) and browse live results at [dfbustosus.github.io/parqscope/leaderboard/](https://dfbustosus.github.io/parqscope/leaderboard/).
- **Canonical JSON Schema:** Inspect [`docs/schema.json`](docs/schema.json) or run `parqscope --schema`. Additive fields inside `schema_version: "1"` preserve backward compatibility; breaking changes bump `schema_version`.
- **Contributing:** Run `./scripts/check.sh` locally to execute formatting, clippy across feature matrices, full tests, rustdoc `-D warnings`, JSON Schema diff verification, Criterion bench compile check, and end-to-end CLI/MCP/Python contract tests. See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).

---

<div align="center">
  Licensed under <a href="LICENSE">Apache-2.0</a> &middot; Built by <a href="https://github.com/dfbustosus">@dfbustosus</a>
</div>
