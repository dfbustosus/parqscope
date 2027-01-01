# MCP Server, Python SDK & Rust Library

`parqscope` is built to integrate directly into AI coding agents (via Model Context Protocol), Python data engineering test suites (`pytest`), and Rust data platforms (`cargo test` / embedded services).

---

## 1. Model Context Protocol (`parqscope --mcp`)

`parqscope --mcp` runs a cancel-safe, newline-delimited JSON-RPC 2.0 stdio MCP server (`protocolVersion: 2025-03-26`). All tool responses return compact, agent-friendly JSON by default so context windows stay lean (pass `"include_raw_regions": true` on `parqscope_inspect` or `parqscope_trace` when low-level per-page byte maps are needed).

### Zero-Install Setup (`uvx parqscope --mcp`)

**Cursor** (`.cursor/mcp.json`):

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

**VS Code** (`.vscode/mcp.json`):

```json
{
  "servers": {
    "parqscope": {
      "type": "stdio",
      "command": "uvx",
      "args": ["parqscope", "--mcp"]
    }
  }
}
```

**Claude Code / Claude Desktop** (`claude_desktop_config.json` or `claude mcp add`):

```bash
claude mcp add parqscope -- uvx parqscope --mcp
```

> If `parqscope` is already installed natively via Homebrew or Cargo, replace `"command": "uvx", "args": ["parqscope", "--mcp"]` with `"command": "parqscope", "args": ["--mcp"]`. A container transport is also published in `server.json` (`ghcr.io/dfbustosus/parqscope:v0.4.0 --mcp`).

### All 7 Exposed MCP Tools

| Tool Name | Required Args | Optional Args | Purpose |
| :--- | :--- | :--- | :--- |
| `parqscope_doctor` | *(none)* | — | Discover locally installed query engines (DuckDB, Polars, DataFusion, PyArrow, ClickHouse, Spark, Trino) and versions. |
| `parqscope_inspect` | `path` | `include_raw_regions` | Decode the byte layout of a file or URL: layout problems, compression ratios, `ColumnIndex` sort order, Page Index, and Bloom filters. |
| `parqscope_trace` | `path`, `query` | `engine`, `net_profile`, `slo`, `include_raw_regions` | Trace HTTP Range bytes, overlap %, causal S3 RTT waves, pruning %, 22 diagnostics, and optional SLO verdict. |
| `parqscope_compare` | `baseline`, `candidate` | `slo` | Diff two saved `TraceReport` JSON files and evaluate declarative SLO / regression thresholds. |
| `parqscope_demo` | *(none)* | `rows`, `row_group_rows`, `engine` | Run the built-in sorted-vs-shuffled experiment with zero local Parquet files required. |
| `parqscope_optimize` | `path`, `query` | `engine`, `sort_by`, `codecs`, `row_group_rows`, `bloom`, `queries_per_day`, `repeat`, `out` | Counterfactually test Parquet physical layouts, verify SHA-256 parity, and return S3/R2/GCS USD savings. |
| `parqscope_optimize_workload` | `path`, `queries` | `engine`, `sort_by`, `codecs`, `row_group_rows`, `bloom`, `queries_per_day`, `repeat`, `out` | Find one layout for many queries. `queries` is an array of `{ "sql", "name", "weight" }`; only `sql` is required. |

`path` in `parqscope_inspect` and `parqscope_trace` may be a URL (`https://`, including presigned, plus public `s3://`, `gs://`, and `hf://datasets/...`). Omit `net_profile` for a URL: it is traced over the real network. The two `optimize` tools need a local file or folder.

Test the JSON-RPC handshake directly from your terminal using [`examples/mcp-demo.sh`](../../examples/mcp-demo.sh):

```bash
./examples/mcp-demo.sh
```

---

## 2. Typed Python SDK & `pytest` Gate (`pip install parqscope`)

The Python package (`python/parqscope`) includes full PEP 561 type markers (`py.typed`) and locates `parqscope` via `PARQSCOPE_BIN`, a bundled binary, `PATH`, or an automatic SHA-256-verified download from GitHub Releases.

### Public API Surface

- `doctor(*, binary=None) -> dict`
- `inspect(path, *, binary=None) -> dict` (`path` may be a URL string for `inspect` and `trace`; do not wrap URLs in `pathlib.Path`)
- `trace(path, query, *, engine="auto", net_profile="local", label=None, slo=None, fail_on_overlap=False, repeat=1, verify_results=True, binary=None) -> TraceResult`
- `compare(baseline, candidate, *, slo=None, max_bytes_regression=None, max_requests_regression=None, fail_on_overlap=False, binary=None) -> dict`
- `optimize(path, query, *, engine="auto", cmd=None, sort_by=None, codecs=None, row_group_rows=None, bloom=False, queries_per_day=10000, repeat=None, net_profile="s3-same-region", out=None, binary=None) -> dict`
- `optimize_workload(path, workload, *, engine="auto", sort_by=None, codecs=None, row_group_rows=None, bloom=False, queries_per_day=10000, repeat=None, out=None, binary=None) -> dict` (`workload` is a `.sql` file; see [Optimizing for Many Queries](./optimize-and-cost.md#optimizing-for-many-queries---workload))
- `demo(*, rows=65536, row_group_rows=4096, engine="auto", binary=None) -> dict`
- `assert_gate_passes(verdict) -> None` — raises `AssertionError` with a crisp bulleted list of failed checks when `verdict["passed"]` is `False`.

### `pytest` Egress Regression Test

See the runnable example at [`examples/pytest_gate.py`](../../examples/pytest_gate.py):

```python
import parqscope as ps

def test_sales_parquet_egress_slo():
    res = ps.trace(
        "data/sales.parquet",
        "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115",
        engine="duckdb",
        net_profile="s3-same-region",
        repeat=2,
        fail_on_overlap=True,
    )
    verdict = ps.compare(
        "baseline/sales-trace.json",
        res,
        slo="max_bytes_mib=1.0,max_overlap_pct=0,min_pruning_pct=85,max_full_scans=0,max_serial_waves=6",
        max_bytes_regression=15.0,
    )
    ps.assert_gate_passes(verdict)
```

---

## 3. Rust Library & `cargo test` Gate

Embed `parqscope` without CLI or TUI dependencies (`clap`, `ratatui`, `crossterm`) by disabling default features:

```toml
[dependencies]
parqscope = { version = "0.3", default-features = false }
```

Use `parqscope::prelude::*` inside integration tests or benchmarks (full runnable example in [`examples/cargo_test_gate.rs`](../../examples/cargo_test_gate.rs)):

```rust
use parqscope::prelude::*;

#[tokio::test]
async fn sales_parquet_meets_egress_slo() -> Result<()> {
    let report = trace_query(&TraceRunOptions {
        path: "data/sales.parquet".into(),
        query: "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115".into(),
        engine: EngineKind::DuckDb,
        custom_cmd: None,
        label: Some("ci-candidate".into()),
        net_profile: NetworkProfile::from_preset("s3-same-region")?,
        verify_results: true,
    })
    .await?;

    // Invariant check: exact byte conservation
    assert_eq!(
        report.analysis.category_breakdown.total(),
        report.analysis.total_bytes_downloaded
    );

    let policy = SloPolicy::parse(
        "max_bytes_mib=1.0,max_overlap_pct=0,min_pruning_pct=85,max_full_scans=0,max_serial_waves=6",
    )?;
    let verdict = evaluate_gate(&report, None, &policy);
    assert_gate_passes(&verdict)?;
    Ok(())
}
```
