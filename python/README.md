# parqscope (Python SDK & `uvx` CLI)

Visualize, compare, and CI-gate every byte **DuckDB, Polars, Apache DataFusion, PyArrow, and ClickHouse** actually download from Parquet files over HTTP.

![parqscope 1M-row sorted vs shuffled Parquet HTTP comparison](https://raw.githubusercontent.com/dfbustosus/parqscope/main/docs/assets/sample-card-dark.svg)

## Quick Start

```bash
# Zero-install CLI via uvx
uvx parqscope demo --ui

# Or install the typed Python SDK
pip install parqscope
```

```python
import parqscope as ps

env = ps.doctor()
meta = ps.inspect("sales.parquet")

res = ps.trace(
    "sales.parquet",
    "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115",
    engine="duckdb",
    net_profile="s3-same-region",
    fail_on_overlap=True,
)
print(
    f"{res.total_bytes_downloaded:,} B in {res.http_request_count} reqs "
    f"({res.serial_waves} causal waves, ~{res.projected_s3_rtt_ms} ms S3 RTT, "
    f"{res.row_group_pruning_pct:.1f}% pruned)"
)
for diag in res.diagnostics:
    print(diag["code"], "->", diag["remediation"])

# Compare two traces against an SLO / regression gate
verdict = ps.compare(res, res, max_bytes_regression=10.0, fail_on_overlap=True)
assert verdict["passed"]
```

## Links

- **Live Zero-Install Playground:** https://dfbustosus.github.io/parqscope/studio/
- **Open Engine I/O Leaderboard:** https://dfbustosus.github.io/parqscope/leaderboard/
- **Source & Full Docs:** https://github.com/dfbustosus/parqscope
