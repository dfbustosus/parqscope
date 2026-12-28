# parqscope (Python SDK & `uvx` CLI)

Visualize, compare, and CI-gate what SQL and dataframe engines actually download from Parquet files over HTTP.

## Quick Start

```bash
# Zero-install CLI via uvx
uvx parqscope demo --ui

# Or install the typed Python SDK
pip install parqscope
```

```python
import parqscope

meta = parqscope.inspect("events.parquet")
res = parqscope.trace(
    "events.parquet",
    "SELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115",
    engine="duckdb",
)
print(res.total_bytes_downloaded, res.http_request_count, res.row_group_pruning_pct)
```

Full documentation, live zero-install Playground, and Open Engine I/O Leaderboard:
- Website: https://dfbustosus.github.io/parqscope/
- Source: https://github.com/dfbustosus/parqscope
