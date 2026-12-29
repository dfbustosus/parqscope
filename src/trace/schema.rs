//! Canonical versioned `TraceReport` v1 schema and Draft 2020-12 JSON Schema export.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::analyze::{analyze_trace, TraceAnalysis};
use crate::parquet_map::ParquetFileMap;
use crate::trace::events::{EngineMetadata, HttpRequestEvent, NetworkProfile, RunEnvironment};
use crate::trace::identity::{compute_trace_id, sha256_str};

/// Current canonical JSON trace schema version.
pub const TRACE_SCHEMA_VERSION: &str = "1";

/// Self-contained canonical Parquet HTTP I/O trace report.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TraceReport {
    /// Schema version string (`"1"`).
    pub schema_version: String,
    /// Deterministic 16-hex-char trace identifier.
    pub trace_id: String,
    /// Optional human-readable label (e.g. `"DuckDB sorted"`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// SQL or query text executed, if known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,
    /// Lowercase hex SHA-256 of the normalized query text.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query_sha256: Option<String>,
    /// Host OS, CPU, and `parqscope` version metadata.
    pub environment: RunEnvironment,
    /// Network profile active during the trace.
    pub network_profile: NetworkProfile,
    /// Executed query engine metadata.
    pub engine: EngineMetadata,
    /// Structural byte-layout maps of all traced Parquet files.
    pub files: Vec<ParquetFileMap>,
    /// Ordered list of recorded HTTP requests.
    pub requests: Vec<HttpRequestEvent>,
    /// Computed byte-attribution, overlap, pruning, and diagnostic analysis.
    pub analysis: TraceAnalysis,
}

impl TraceReport {
    /// Builds and analyzes a canonical [`TraceReport`] from decoded file maps and raw HTTP events.
    pub fn build(
        label: Option<String>,
        query: Option<String>,
        network_profile: NetworkProfile,
        engine: EngineMetadata,
        files: Vec<ParquetFileMap>,
        requests: Vec<HttpRequestEvent>,
    ) -> Self {
        let query_sha256 = query.as_deref().map(|q| sha256_str(q.trim()));
        let analysis = analyze_trace(&files, &requests);
        let file_shas: Vec<&str> = files.iter().map(|f| f.sha256.as_str()).collect();
        let trace_id = compute_trace_id(
            &engine.name,
            engine.version.as_deref(),
            &file_shas,
            query_sha256.as_deref(),
            requests.len(),
            analysis.total_bytes_downloaded,
        );

        Self {
            schema_version: TRACE_SCHEMA_VERSION.to_string(),
            trace_id,
            label,
            query,
            query_sha256,
            environment: RunEnvironment::current(),
            network_profile,
            engine,
            files,
            requests,
            analysis,
        }
    }

    /// Display label falling back to engine name (+ version).
    pub fn display_label(&self) -> String {
        if let Some(lbl) = &self.label {
            return lbl.clone();
        }
        match &self.engine.version {
            Some(v) => format!("{} ({v})", self.engine.name),
            None => self.engine.name.clone(),
        }
    }
}

/// Emits the formal Draft 2020-12 JSON Schema describing [`TraceReport`] v1.
pub fn trace_report_json_schema() -> Value {
    let lakehouse_schema = json!({
        "type": "object",
        "description": "Optional multi-file, Apache Iceberg, or Delta Lake control-plane HTTP I/O attribution.",
        "required": [
            "format",
            "data_files_total",
            "data_files_touched",
            "file_pruning_pct",
            "metadata_request_count",
            "metadata_bytes_downloaded",
            "metadata_waves",
            "metadata_request_pct",
            "metadata_bytes_pct",
            "delete_file_request_count",
            "delete_file_bytes_downloaded",
            "categories"
        ],
        "properties": {
            "format": {
                "type": "string",
                "enum": ["iceberg", "delta", "hive_partitioned", "parquet_dataset"]
            },
            "data_files_total": { "type": "integer", "minimum": 0 },
            "data_files_touched": { "type": "integer", "minimum": 0 },
            "file_pruning_pct": { "type": "number" },
            "metadata_request_count": { "type": "integer", "minimum": 0 },
            "metadata_bytes_downloaded": { "type": "integer", "minimum": 0 },
            "metadata_waves": { "type": "integer", "minimum": 0 },
            "metadata_request_pct": { "type": "number" },
            "metadata_bytes_pct": { "type": "number" },
            "delete_file_request_count": { "type": "integer", "minimum": 0 },
            "delete_file_bytes_downloaded": { "type": "integer", "minimum": 0 },
            "categories": { "type": "array" }
        }
    });

    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://dfbustosus.github.io/parqscope/schema/v1/trace-report.json",
        "title": "parqscope TraceReport v1",
        "description": "Canonical JSON schema for parqscope Parquet HTTP Range trace reports.",
        "type": "object",
        "required": [
            "schema_version",
            "trace_id",
            "environment",
            "network_profile",
            "engine",
            "files",
            "requests",
            "analysis"
        ],
        "properties": {
            "schema_version": { "type": "string", "const": "1" },
            "trace_id": { "type": "string", "minLength": 8 },
            "label": { "type": "string" },
            "query": { "type": "string" },
            "query_sha256": { "type": "string", "pattern": "^[0-9a-f]{64}$" },
            "environment": {
                "type": "object",
                "required": ["os", "arch", "cpu_count", "parqscope_version", "timestamp_utc_secs"],
                "properties": {
                    "os": { "type": "string" },
                    "arch": { "type": "string" },
                    "cpu_count": { "type": "integer", "minimum": 1 },
                    "parqscope_version": { "type": "string" },
                    "timestamp_utc_secs": { "type": "integer", "minimum": 0 }
                }
            },
            "network_profile": {
                "type": "object",
                "required": ["name", "latency_ms"],
                "properties": {
                    "name": { "type": "string" },
                    "latency_ms": { "type": "integer", "minimum": 0 },
                    "bandwidth_mbps": { "type": "number", "exclusiveMinimum": 0 }
                }
            },
            "engine": {
                "type": "object",
                "required": ["name", "exit_code", "wall_time_ms"],
                "properties": {
                    "name": { "type": "string" },
                    "version": { "type": "string" },
                    "command": { "type": "string" },
                    "result_rows": { "type": "integer", "minimum": 0 },
                    "result_sha256": { "type": "string", "pattern": "^[0-9a-f]{64}$" },
                    "exit_code": { "type": "integer" },
                    "wall_time_ms": { "type": "integer", "minimum": 0 }
                }
            },
            "files": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": [
                        "file_name",
                        "file_size",
                        "sha256",
                        "num_rows",
                        "num_row_groups",
                        "num_columns",
                        "format_version",
                        "footer_offset",
                        "footer_len",
                        "has_page_index",
                        "has_bloom_filters",
                        "columns",
                        "row_groups",
                        "chunks",
                        "regions"
                    ]
                }
            },
            "requests": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": [
                        "seq",
                        "connection_id",
                        "method",
                        "path",
                        "status",
                        "ranges",
                        "requested_bytes",
                        "delivered_bytes",
                        "aborted",
                        "t_start_us",
                        "ttfb_us",
                        "duration_us"
                    ]
                }
            },
            "analysis": {
                "type": "object",
                "required": [
                    "total_file_bytes",
                    "total_bytes_downloaded",
                    "unique_bytes_downloaded",
                    "overlap_bytes",
                    "overlap_pct",
                    "dataset_coverage_pct",
                    "http_request_count",
                    "full_get_count",
                    "aborted_request_count",
                    "row_groups_touched",
                    "total_row_groups",
                    "row_group_pruning_pct",
                    "category_breakdown",
                    "projected_s3_rtt_ms",
                    "files",
                    "diagnostics"
                ],
                "properties": {
                    "serial_waves": { "type": "integer", "minimum": 0 },
                    "coalescing_gap_bytes": { "type": "integer", "minimum": 0 },
                    "projected_s3_rtt_ms": { "type": "integer", "minimum": 0 },
                    "lakehouse": lakehouse_schema
                }
            }
        }
    })
}
