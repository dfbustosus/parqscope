//! Canonical versioned `TraceReport` v1 schema and Draft 2020-12 JSON Schema export.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::analyze::{analyze_trace_with_query, TraceAnalysis};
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
        let analysis = analyze_trace_with_query(&files, &requests, query.as_deref());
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

const TRACE_REPORT_JSON_SCHEMA_STR: &str = r#"{
  "$id": "https://dfbustosus.github.io/parqscope/schema/v1/trace-report.json",
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "description": "Canonical JSON schema for parqscope Parquet HTTP Range trace reports.",
  "properties": {
    "analysis": {
      "properties": {
        "coalescing_gap_bytes": {
          "minimum": 0,
          "type": "integer"
        },
        "lakehouse": {
          "description": "Optional multi-file, Apache Iceberg, or Delta Lake control-plane HTTP I/O attribution.",
          "properties": {
            "categories": {
              "type": "array"
            },
            "data_files_total": {
              "minimum": 0,
              "type": "integer"
            },
            "data_files_touched": {
              "minimum": 0,
              "type": "integer"
            },
            "delete_file_bytes_downloaded": {
              "minimum": 0,
              "type": "integer"
            },
            "delete_file_request_count": {
              "minimum": 0,
              "type": "integer"
            },
            "file_pruning_pct": {
              "type": "number"
            },
            "format": {
              "enum": [
                "iceberg",
                "delta",
                "hive_partitioned",
                "parquet_dataset"
              ],
              "type": "string"
            },
            "metadata_bytes_downloaded": {
              "minimum": 0,
              "type": "integer"
            },
            "metadata_bytes_pct": {
              "type": "number"
            },
            "metadata_request_count": {
              "minimum": 0,
              "type": "integer"
            },
            "metadata_request_pct": {
              "type": "number"
            },
            "metadata_waves": {
              "minimum": 0,
              "type": "integer"
            }
          },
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
          "type": "object"
        },
        "projected_s3_rtt_ms": {
          "minimum": 0,
          "type": "integer"
        },
        "serial_waves": {
          "minimum": 0,
          "type": "integer"
        }
      },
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
      "type": "object"
    },
    "engine": {
      "properties": {
        "command": {
          "type": "string"
        },
        "exit_code": {
          "type": "integer"
        },
        "name": {
          "type": "string"
        },
        "result_rows": {
          "minimum": 0,
          "type": "integer"
        },
        "result_sha256": {
          "pattern": "^[0-9a-f]{64}$",
          "type": "string"
        },
        "version": {
          "type": "string"
        },
        "wall_time_ms": {
          "minimum": 0,
          "type": "integer"
        }
      },
      "required": [
        "name",
        "exit_code",
        "wall_time_ms"
      ],
      "type": "object"
    },
    "environment": {
      "properties": {
        "arch": {
          "type": "string"
        },
        "cpu_count": {
          "minimum": 1,
          "type": "integer"
        },
        "os": {
          "type": "string"
        },
        "parqscope_version": {
          "type": "string"
        },
        "timestamp_utc_secs": {
          "minimum": 0,
          "type": "integer"
        }
      },
      "required": [
        "os",
        "arch",
        "cpu_count",
        "parqscope_version",
        "timestamp_utc_secs"
      ],
      "type": "object"
    },
    "files": {
      "items": {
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
        ],
        "type": "object"
      },
      "type": "array"
    },
    "label": {
      "type": "string"
    },
    "network_profile": {
      "properties": {
        "bandwidth_mbps": {
          "exclusiveMinimum": 0,
          "type": "number"
        },
        "latency_ms": {
          "minimum": 0,
          "type": "integer"
        },
        "name": {
          "type": "string"
        }
      },
      "required": [
        "name",
        "latency_ms"
      ],
      "type": "object"
    },
    "query": {
      "type": "string"
    },
    "query_sha256": {
      "pattern": "^[0-9a-f]{64}$",
      "type": "string"
    },
    "requests": {
      "items": {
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
        ],
        "type": "object"
      },
      "type": "array"
    },
    "schema_version": {
      "const": "1",
      "type": "string"
    },
    "trace_id": {
      "minLength": 8,
      "type": "string"
    }
  },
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
  "title": "parqscope TraceReport v1",
  "type": "object"
}"#;

/// Emits the formal Draft 2020-12 JSON Schema describing [`TraceReport`] v1.
pub fn trace_report_json_schema() -> Value {
    serde_json::from_str(TRACE_REPORT_JSON_SCHEMA_STR).unwrap_or_else(|_| serde_json::json!({}))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    #[test]
    fn trace_report_schema_parses_and_matches_docs_schema() {
        let schema = trace_report_json_schema();
        assert!(schema.is_object());
        assert_eq!(
            schema.get("$schema").and_then(Value::as_str),
            Some("https://json-schema.org/draft/2020-12/schema")
        );

        let docs_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/schema.json");
        let docs_text = std::fs::read_to_string(&docs_path).unwrap();
        let docs_schema: Value = serde_json::from_str(&docs_text).unwrap();
        assert_eq!(schema, docs_schema);
    }
}
