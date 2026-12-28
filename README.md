<div align="center">

# parqscope

**Visualize, compare, and CI-gate what SQL and dataframe engines actually download from Parquet files over HTTP.**

[![CI](https://github.com/dfbustosus/parqscope/actions/workflows/ci.yml/badge.svg)](https://github.com/dfbustosus/parqscope/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/parqscope.svg)](https://crates.io/crates/parqscope)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![MSRV: 1.88](https://img.shields.io/badge/MSRV-1.88-orange.svg)](Cargo.toml)
[![Safe Rust](https://img.shields.io/badge/unsafe-forbidden-brightgreen.svg)](src/lib.rs)

[Live Playground (No Install)](https://dfbustosus.github.io/parqscope/studio/) · [Open Engine I/O Leaderboard](https://dfbustosus.github.io/parqscope/leaderboard/) · [Roadmap](ROADMAP.md) · [Contributing](CONTRIBUTING.md)

</div>

---

![parqscope sorted vs shuffled Parquet HTTP Range trace](docs/sample-card.svg)

`parqscope` puts a transparent, streaming HTTP Range server (or live HTTPS/S3 reverse proxy) in front of your Parquet files, decodes every byte of the Parquet layout (RowGroups, ColumnChunks, Dictionary/Data pages via `OffsetIndex`, `ColumnIndex` min/max stats, Bloom filters, and Footer), and shows **exactly which bytes your query engine downloaded** — in the terminal, in an interactive Ratatui TUI, in an offline zero-CDN Web Studio, or as a deterministic CI regression gate.

## Why `parqscope`?

When querying Parquet over S3, R2, GCS, or HTTP:
- **Layout mistakes quietly multiply your egress bill by 28x–32x** (sorting vs. shuffling a 1M-row table turns `0.5 MiB` into `16 MiB` for the exact same SQL result).
- **Engine upgrades silently regress HTTP I/O** (e.g., an upstream reader regression turning 33 range requests into 1,697 round-trips).
- **Standard profilers only tell you wall time**, not whether your query suffered from tail over-reads, duplicate overlapping ranges, missing Page Indexes, wide coalescing gaps, or missing HTTP keep-alive reuse.

`parqscope` ships as a **single static, 100% safe-Rust binary** (`#![forbid(unsafe_code)]`, zero telemetry) with external adapters for **DuckDB**, **Polars**, **DataFusion**, **PyArrow**, **ClickHouse**, or any custom command (`--cmd`).

---

## 10-Second Tryout

Run the built-in sorted-vs-shuffled demo right away — even with zero query engines installed:

```bash
# 1. Generate 1M-row sorted + shuffled Parquet files, trace HTTP Range reads, and export an SVG card
parqscope demo --card demo.svg

# 2. Launch the zero-CDN local Web Studio (2D X-Ray heatmap, byte map, waterfall, S3 RTT simulator)
parqscope demo --ui

# 3. Inspect a trace interactively inside your terminal (Ratatui TUI)
parqscope demo --tui
```

Example terminal output:

```text
Column `event_date` across 32 row groups (sorted vs shuffled):
  probe-sorted      0.563 MiB  (4 reqs,  96.9% RG pruned)  ...█............................
  probe-shuffled   15.814 MiB  (35 reqs,  3.1% RG pruned)  ███████████████████████.████████
```

---

## Installation

| Channel | Command |
| :--- | :--- |
| **uvx (Python / zero-install)** | `uvx parqscope demo --ui` |
| **Homebrew (macOS / Linux)** | `brew install dfbustosus/tap/parqscope` |
| **Cargo / crates.io** | `cargo install parqscope` |
| **cargo-binstall** | `cargo binstall parqscope` |
| **Shell installer (macOS / Linux)** | `curl -fsSL https://raw.githubusercontent.com/dfbustosus/parqscope/main/install.sh \| sh` |
| **PowerShell (Windows)** | `irm https://raw.githubusercontent.com/dfbustosus/parqscope/main/install.ps1 \| iex` |
| **Docker (distroless / scratch)** | `docker run --rm ghcr.io/dfbustosus/parqscope:latest demo` |
| **Nix** | `nix run github:dfbustosus/parqscope -- demo` |

---

## Core Workflows

### 1. Trace any SQL query across engines

Use `FROM data` (or `{{url}}`) once and run identically across DuckDB, Polars, DataFusion, PyArrow, ClickHouse, or any custom command:

```bash
# Auto-detect installed engines
parqscope doctor

# Trace DuckDB and Polars on the same Parquet file and verify identical results
parqscope run events.parquet \
  --query "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115" \
  --engine duckdb --engine polars \
  --verify-results \
  --net-profile s3-same-region \
  --json trace.json \
  --card trace.svg

# Bring your own binary or notebook via $PARQSCOPE_URL
parqscope run events.parquet --cmd 'python my_reader.py "$PARQSCOPE_URL"'
```

### 2. Inspect static Parquet layout & Page Index coverage

```bash
parqscope inspect events.parquet
```

Prints row-group count, compression codecs, `ColumnIndex` / `OffsetIndex` presence, Bloom filters, footer byte size, and per-column byte distribution.

### 3. Compare layouts, engines, or engine versions

```bash
parqscope compare sorted.json shuffled.json --card diff.svg --pr-comment pr-diff.md
```

### 4. CI Regression Gate (GitHub Actions, JUnit, SARIF, PR Comments)

Fail a pull request automatically (exit code `2`) if downloaded bytes or HTTP requests regress beyond threshold, or if declarative SLOs are violated:

```bash
# Scaffold a ready-to-run GitHub Actions workflow
parqscope init-ci --output .github/workflows/parqscope-gate.yml

# Enforce baseline + SLO gate directly
parqscope run dataset.parquet \
  --query "SELECT COUNT(*) FROM data WHERE event_date = 20250115" \
  --engine duckdb \
  --baseline .parqscope/baseline.json \
  --max-bytes-regression 10 \
  --max-requests-regression 15 \
  --fail-on-overlap \
  --slo "max_bytes_mib=1.5,max_http_requests=8,min_pruning_pct=90" \
  --junit report.xml \
  --sarif report.sarif \
  --pr-comment pr-comment.md
```

Or use the reusable composite GitHub Action directly:

```yaml
- uses: dfbustosus/parqscope-action@v1
  with:
    file: fixtures/events.parquet
    query: "SELECT COUNT(*) FROM data WHERE event_date = 20250115"
    engine: duckdb
    baseline: .parqscope/baseline.json
    max-bytes-regression: "10"
    slo: "max_http_requests=8,min_pruning_pct=90"
    post-comment: "true"
```

### 5. Live S3 / HTTPS Reverse Proxy (`parqscope proxy`)

Trace real remote S3, R2, GCS, or HTTPS Parquet files (including SigV4 authorization passthrough) without rewriting your queries:

```bash
parqscope proxy --upstream https://my-bucket.s3.amazonaws.com --port 9000
# Point DuckDB / Polars / AWS SDK at http://127.0.0.1:9000 via AWS_ENDPOINT_URL
```

### 6. Embedded Web Studio (`--ui`) & Terminal TUI (`--tui`)

- **Zero-CDN Web Studio (`parqscope --ui` / `parqscope view trace.json --ui`):** Serves strictly on `127.0.0.1` with a `'self'` CSP and CSRF token protection. Includes a 2D Column × RowGroup X-Ray heatmap, zoomable byte-offset ruler, HTTP request waterfall, interactive What-If S3 RTT latency slider, side-by-side trace diff, 2× Retina PNG/SVG card exporter, and zero-backend `#share=v1.` permalinks.
- **Ratatui TUI (`parqscope view trace.json`):** 5 keyboard-driven tabs (`Heatmap`, `ByteMap`, `Waterfall`, `Diagnostics`, `Diff`) with live `+`/`-` S3 RTT projection.

### 7. Python SDK & MCP Server

**Python SDK** (`pip install parqscope`):

```python
import parqscope

meta = parqscope.inspect("events.parquet")
trace = parqscope.trace(
    "events.parquet",
    "SELECT COUNT(*) FROM data WHERE event_date = 20250115",
    engine="duckdb",
)
print(trace.total_bytes_downloaded, trace.http_requests, trace.row_group_pruning_pct)
```

**MCP Server** (`parqscope --mcp` over stdio JSON-RPC 2.0):

Exposes `parqscope_inspect`, `parqscope_trace`, `parqscope_compare`, and `parqscope_doctor` for AI coding agents (see [`server.json`](server.json)).

---

## Automated I/O Diagnostics

`parqscope` runs a sweep-line interval analyzer over every HTTP Range response (`O((R + M) log(R + M))` with strict byte conservation) and automatically flags:

| Diagnostic Code | What It Detects |
| :--- | :--- |
| `FULL_FILE_SCAN` | Engine issued a plain `GET` without a `Range` header, downloading the entire object. |
| `REQUEST_AMPLIFICATION` | Excessive tiny HTTP round-trips (`> 64` requests or tiny average payload) amplifying S3/WAN RTT. |
| `DUPLICATE_RANGE_FETCH` | Byte intervals downloaded more than once across overlapping or identical range requests. |
| `POOR_ROW_GROUP_PRUNING` | Less than 20% of row groups pruned on a multi-row-group file (usually unsorted partition keys). |
| `MISSING_PAGE_INDEX` | File lacks Parquet `ColumnIndex` / `OffsetIndex`, disabling page-level skipping. |
| `TAIL_OVERREAD` | Speculative footer tail fetch downloaded far more bytes than needed before footer metadata. |
| `NO_KEEPALIVE_REUSE` | Engine opened many separate TCP connections instead of reusing HTTP/1.1 keep-alive sockets. |
| `EARLY_STREAM_ABORT` | Client closed the TCP stream before reading the full HTTP Range response (e.g., `LIMIT` cancel). |

---

## Library Usage (Rust)

Embed `parqscope` without CLI or UI dependencies:

```toml
[dependencies]
parqscope = { version = "0.1", default-features = false }
```

- `parqscope::parquet_map::decode_parquet_file` — exact `[0, file_size)` structural byte partition.
- `parqscope::server::RangeServer` — streaming RFC 9110 loopback Range server + recorder.
- `parqscope::analyze::analyze_trace` — sweep-line attribution, overlap detection, and diagnostic linter.
- `parqscope::gates::evaluate_gate` — baseline & declarative SLO evaluation.

---

## Stability & Versioning Policy

- **Trace JSON Schema (`docs/schema.json`):** Versioned via `schema_version = "1"`. Additive fields are minor bumps; breaking field changes increment `schema_version`. Verified in CI on every PR via `parqscope --schema`.
- **Rust API:** Checked automatically with `cargo-semver-checks` on every release.
- **MSRV:** Rust `1.88` (verified in `.github/workflows/msrv.yml`).
- **Safety:** `#![forbid(unsafe_code)]` crate-wide. Fuzz targets cover RFC 9110 Range parsing, Parquet metadata mapping, and `#share=v1.` token decoding.

---

## Contributing & Community Leaderboard

We welcome engine adapters, diagnostic rules, bug fixes, and verified engine benchmark submissions!

- Read [CONTRIBUTING.md](CONTRIBUTING.md) and browse [Good First Issues](docs/contributing/good-first-issues.md).
- Run `./scripts/check.sh` locally to execute the exact contributor CI suite.
- Submit reproducible engine benchmark traces to the [Open Engine I/O Leaderboard](https://dfbustosus.github.io/parqscope/leaderboard/) using `./scripts/submit.sh`.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
