//! JSON Schema descriptors for `parqscope --mcp` stdio tools.

use serde_json::{json, Value};

/// Returns the MCP `tools/list` tool definitions exposed by `parqscope --mcp`.
pub fn tool_definitions() -> Value {
    json!([
        {
            "name": "parqscope_inspect",
            "description": "Inspect static Parquet file byte layout, row groups, compression ratios, ColumnIndex sort order (ASCENDING/DESCENDING/UNORDERED), Page Index, and Bloom filters.",
            "inputSchema": {
                "type": "object",
                "required": ["path"],
                "properties": {
                    "path": { "type": "string", "description": "Path to a local .parquet file." },
                    "include_raw_regions": { "type": "boolean", "default": false, "description": "Include every low-level byte region and chunk entry (can be large on wide files)." }
                }
            }
        },
        {
            "name": "parqscope_trace",
            "description": "Trace what a SQL query downloads from a local Parquet file or directory over HTTP Range requests, returning exact byte attribution, overlap %, causal S3 RTT waves, pruning %, optional SLO verdict, and 19 remediation diagnostics.",
            "inputSchema": {
                "type": "object",
                "required": ["path", "query"],
                "properties": {
                    "path": { "type": "string", "description": "Path to a local .parquet file or directory." },
                    "query": { "type": "string", "description": "SQL query referencing table `data` (or `{{url}}`)." },
                    "engine": { "type": "string", "default": "auto", "description": "Engine adapter: auto, duckdb, polars, datafusion, pyarrow, clickhouse, clickhouse-read, clickhouse-threadpool, spark, trino, or probe." },
                    "net_profile": { "type": "string", "default": "local", "description": "Network profile: local, s3-same-region, s3-cross-region, or wan." },
                    "slo": { "type": "string", "description": "Optional comma-separated SLO expression evaluated against this trace (e.g. max_bytes_mib=1,max_overlap_pct=0,min_pruning_pct=85)." },
                    "include_raw_regions": { "type": "boolean", "default": false, "description": "Include full per-page byte regions and complete request log (defaults to compact agent-friendly summary)." }
                }
            }
        },
        {
            "name": "parqscope_compare",
            "description": "Compare two saved parqscope TraceReport JSON files and optionally evaluate declarative SLO thresholds.",
            "inputSchema": {
                "type": "object",
                "required": ["baseline", "candidate"],
                "properties": {
                    "baseline": { "type": "string", "description": "Path to baseline TraceReport JSON." },
                    "candidate": { "type": "string", "description": "Path to candidate TraceReport JSON." },
                    "slo": { "type": "string", "description": "Optional comma-separated SLO expression (e.g. max_bytes_regression_pct=15,max_overlap_pct=5)." }
                }
            }
        },
        {
            "name": "parqscope_demo",
            "description": "Run the built-in sorted-vs-shuffled synthetic Parquet HTTP Range experiment with zero external files required and return side-by-side I/O metrics and diagnostics.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "rows": { "type": "integer", "default": 131072, "description": "Logical rows per synthetic Parquet file (clamped to 1024..1048576)." },
                    "row_group_rows": { "type": "integer", "default": 4096, "description": "Rows per Parquet row group." },
                    "engine": { "type": "string", "default": "auto", "description": "Engine adapter (`auto`, `duckdb`, `polars`, `datafusion`, `pyarrow`, `clickhouse`, `spark`, `trino`, `probe`)." }
                }
            }
        },
        {
            "name": "parqscope_optimize",
            "description": "Counterfactually test Parquet physical layout candidates (sort key inferred from SQL WHERE or explicit sort_by, compression codecs, row-group sizing, Page Index, optional Bloom filters), re-trace the exact same query & engine, verify result SHA-256 parity, and return measured byte/wave savings and monthly S3/R2/GCS USD cost projections.",
            "inputSchema": {
                "type": "object",
                "required": ["path", "query"],
                "properties": {
                    "path": { "type": "string", "description": "Path to a local .parquet file." },
                    "query": { "type": "string", "description": "SQL query to optimize physical layout for." },
                    "engine": { "type": "string", "default": "auto", "description": "Engine adapter (`auto`, `duckdb`, `polars`, `datafusion`, `pyarrow`, `clickhouse`, `spark`, `trino`, `probe`)." },
                    "sort_by": { "type": "array", "items": { "type": "string" }, "description": "Optional explicit sort columns (auto-inferred from SQL WHERE when omitted)." },
                    "codecs": { "type": "array", "items": { "type": "string" }, "description": "Compression codecs to benchmark (default: [\"snappy\", \"gzip\"])." },
                    "row_group_rows": { "type": "integer", "description": "Optional target rows per row group (auto-tuned when omitted)." },
                    "bloom": { "type": "boolean", "default": false, "description": "Also benchmark split-block Bloom filters on sort-key columns." },
                    "queries_per_day": { "type": "integer", "default": 10000, "description": "Daily query volume used for monthly/annual S3/R2/GCS cost projections." },
                    "out": { "type": "string", "description": "Optional output file path to write the winning optimized Parquet file." }
                }
            }
        },
        {
            "name": "parqscope_doctor",
            "description": "Discover installed local query engines (DuckDB, Polars, DataFusion, PyArrow, ClickHouse, Spark, Trino) and versions.",
            "inputSchema": {
                "type": "object",
                "properties": {}
            }
        }
    ])
}
