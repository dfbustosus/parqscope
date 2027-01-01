//! JSON Schema descriptors for `parqscope --mcp` stdio tools.

use serde_json::{json, Value};

use crate::optimize::DEFAULT_REPEAT;
use crate::workload::MAX_WORKLOAD_QUERIES;

/// Returns the MCP `tools/list` tool definitions exposed by `parqscope --mcp`.
pub fn tool_definitions() -> Value {
    json!([
        {
            "name": "parqscope_inspect",
            "description": "Inspect static Parquet file byte layout, row groups, compression ratios, ColumnIndex sort order (ASCENDING/DESCENDING/UNORDERED), Page Index, Bloom filters, and layout problems. For a URL, only the footer and Page Index are downloaded.",
            "inputSchema": {
                "type": "object",
                "required": ["path"],
                "properties": {
                    "path": { "type": "string", "description": "Path to a local .parquet file, or the URL of one (https://, including presigned; public s3://, gs://, hf://datasets/...)." },
                    "include_raw_regions": { "type": "boolean", "default": false, "description": "Include every low-level byte region and chunk entry (can be large on wide files)." }
                }
            }
        },
        {
            "name": "parqscope_trace",
            "description": "Trace what a SQL query downloads from a Parquet file (local or URL) or a local directory over HTTP Range requests, returning exact byte attribution, overlap %, causal S3 RTT waves, pruning %, optional SLO verdict, and 22 remediation diagnostics.",
            "inputSchema": {
                "type": "object",
                "required": ["path", "query"],
                "properties": {
                    "path": { "type": "string", "description": "Path to a local .parquet file or directory, or the URL of one file (https://, including presigned; public s3://, gs://, hf://datasets/...)." },
                    "query": { "type": "string", "description": "SQL query referencing table `data` (or `{{url}}`)." },
                    "engine": { "type": "string", "default": "auto", "description": "Engine adapter: auto, duckdb, polars, datafusion, pyarrow, clickhouse, clickhouse-read, clickhouse-threadpool, spark, trino, or probe." },
                    "net_profile": { "type": "string", "default": "local", "description": "Simulated network for local files: local, s3-same-region, s3-cross-region, or wan. Omit for a URL, which is traced over the real network." },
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
                    "path": { "type": "string", "description": "Path to a local .parquet file, or a folder of files with the same columns to combine into one." },
                    "query": { "type": "string", "description": "SQL query to optimize physical layout for." },
                    "engine": { "type": "string", "default": "auto", "description": "Engine adapter (`auto`, `duckdb`, `polars`, `datafusion`, `pyarrow`, `clickhouse`, `spark`, `trino`, `probe`)." },
                    "sort_by": { "type": "array", "items": { "type": "string" }, "description": "Optional explicit sort columns (auto-inferred from SQL WHERE when omitted)." },
                    "codecs": { "type": "array", "items": { "type": "string" }, "description": "Compression codecs to benchmark (default: [\"snappy\", \"gzip\"])." },
                    "row_group_rows": { "type": "integer", "description": "Optional target rows per row group (auto-tuned when omitted)." },
                    "bloom": { "type": "boolean", "default": false, "description": "Also benchmark split-block Bloom filters on sort-key columns." },
                    "queries_per_day": { "type": "integer", "default": 10000, "description": "Daily query volume used for monthly/annual S3/R2/GCS cost projections." },
                    "repeat": { "type": "integer", "minimum": 1, "maximum": 100, "default": DEFAULT_REPEAT, "description": "Times to measure the input and every layout that could win. Engines can read more or less each run, so layouts are ranked by their worst run." },
                    "out": { "type": "string", "description": "Optional path to write the winning file to. Nothing is written when no layout beats the input." }
                }
            }
        },
        {
            "name": "parqscope_optimize_workload",
            "description": "Find one Parquet layout for many weighted SQL queries at once. Traces every query against candidate row orders (each query's sort key, combined keys, Z-order), then tunes codec, row-group size, and optional Bloom filters. Verifies results and names any query that gets worse. Prefer this over parqscope_optimize when a file serves more than one query. Run time grows with layouts x queries.",
            "inputSchema": {
                "type": "object",
                "required": ["path", "queries"],
                "properties": {
                    "path": { "type": "string", "description": "Path to a local .parquet file, or a folder of files with the same columns to combine into one." },
                    "queries": {
                        "type": "array",
                        "minItems": 1,
                        "maxItems": MAX_WORKLOAD_QUERIES,
                        "description": "Queries the file serves.",
                        "items": {
                            "type": "object",
                            "required": ["sql"],
                            "properties": {
                                "sql": { "type": "string", "description": "One SQL query referencing table `data`." },
                                "name": { "type": "string", "description": "Unique name used in the result (default: q1, q2, ...)." },
                                "weight": { "type": "number", "exclusiveMinimum": 0, "default": 1, "description": "Relative frequency." }
                            }
                        }
                    },
                    "engine": { "type": "string", "default": "auto", "description": "Engine adapter (`auto`, `duckdb`, `polars`, `datafusion`, `pyarrow`, `clickhouse`, `spark`, `trino`, `probe`)." },
                    "sort_by": { "type": "array", "items": { "type": "string" }, "description": "Only try row orders over these columns (inferred from the queries when omitted)." },
                    "codecs": { "type": "array", "items": { "type": "string" }, "description": "Compression codecs to try (default: the input file's codec, zstd, and gzip)." },
                    "row_group_rows": { "type": "integer", "description": "Optional rows per row group (auto-tuned when omitted)." },
                    "bloom": { "type": "boolean", "default": false, "description": "Also try Bloom filters on the best order's columns." },
                    "queries_per_day": { "type": "integer", "default": 10000, "description": "Total daily queries across the workload, for cost projections." },
                    "repeat": { "type": "integer", "minimum": 1, "maximum": 100, "default": DEFAULT_REPEAT, "description": "Times to measure the input and every layout that could win. Engines can read more or less each run, so layouts are ranked by their worst run." },
                    "out": { "type": "string", "description": "Optional path to write the recommended file to. Nothing is written when no layout beats the input." }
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
