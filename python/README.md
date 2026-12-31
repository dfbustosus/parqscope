# parqscope (Python SDK & `uvx` CLI)

<!-- mcp-name: io.github.dfbustosus/parqscope -->

Visualize, compare, optimize, and CI-gate every byte **DuckDB, Polars, Apache DataFusion, PyArrow, ClickHouse, Spark, and Trino** actually download from Parquet files over HTTP.

![parqscope 1M-row sorted vs shuffled Parquet HTTP comparison](https://raw.githubusercontent.com/dfbustosus/parqscope/main/docs/assets/sample-card-dark.svg)

## Install

```bash
# Zero-install CLI via uvx
uvx parqscope demo --ui

# Or install the typed Python SDK (auto-downloads SHA-256 verified binary)
pip install parqscope
```

## Quick Start: `trace`, `compare`, and `assert_gate_passes` (`pytest`)

```python
import parqscope as ps

env = ps.doctor()
meta = ps.inspect("sales.parquet")

res = ps.trace(
    "sales.parquet",
    "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115",
    engine="duckdb",
    net_profile="s3-same-region",
    repeat=3,
    fail_on_overlap=True,
)
print(
    f"{res.total_bytes_downloaded:,} B in {res.http_request_count} reqs "
    f"({res.serial_waves} causal waves, ~{res.projected_s3_rtt_ms} ms S3 RTT, "
    f"{res.row_group_pruning_pct:.1f}% pruned)"
)
for diag in res.diagnostics:
    print(diag["code"], "->", diag["remediation"])

# Compare against a checked-in baseline and assert inside pytest
verdict = ps.compare(
    "baseline/sales-trace.json",
    res,
    slo="max_bytes_mib=1.0,max_overlap_pct=0,min_pruning_pct=85,max_full_scans=0",
    max_bytes_regression=15.0,
    fail_on_overlap=True,
)
ps.assert_gate_passes(verdict)
```

## Counterfactual Physical Layout Optimization (`optimize`)

```python
import parqscope as ps

opt = ps.optimize(
    "shuffled.parquet",
    "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115",
    engine="duckdb",
    codecs=["snappy", "lz4", "gzip"],
    bloom=True,
    queries_per_day=10_000,
    net_profile="s3-same-region",
    out="optimized.parquet",
)
winner = opt["candidates"][opt["recommended_index"]]
print(
    f"Winner: {winner['spec']['name']} "
    f"(-{winner['bytes_reduction_pct']:.1f}%, {winner['speedup_factor']:.1f}x less egress)"
)
```

To find one layout for many queries, put them in a `;`-separated SQL file and call `optimize_workload`:

```python
report = ps.optimize_workload("sales.parquet", "queries.sql", engine="duckdb", out="optimized.parquet")
if report["recommended_index"] is not None:
    best = report["candidates"][report["recommended_index"]]
    print(f"{best['bytes_reduction_pct']:.1f}% less per query, worse for: {best['regressed_queries']}")
```

## Zero-Install Demo (`demo`)

```python
import parqscope as ps

demo_report = ps.demo(rows=65_536, row_group_rows=4_096, engine="auto")
for run in demo_report["runs"]:
    a = run["analysis"]
    print(run.get("label"), a["total_bytes_downloaded"], "B", a["serial_waves"], "waves")
```

## Model Context Protocol (`uvx parqscope --mcp`)

Expose all 7 `parqscope` MCP tools (`parqscope_doctor`, `parqscope_inspect`, `parqscope_trace`, `parqscope_compare`, `parqscope_demo`, `parqscope_optimize`, `parqscope_optimize_workload`) to Cursor, VS Code, or Claude Code without a separate binary install:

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

## Links

- **Live Zero-Install Playground:** https://dfbustosus.github.io/parqscope/studio/
- **Open Engine I/O Leaderboard:** https://dfbustosus.github.io/parqscope/leaderboard/
- **Source & Full Docs:** https://github.com/dfbustosus/parqscope
