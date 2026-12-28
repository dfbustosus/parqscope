//! Automated rule-based I/O diagnostic linter with actionable remediation advice.

use serde::{Deserialize, Serialize};

use crate::analyze::metrics::FileTraceAnalysis;
use crate::parquet_map::ParquetFileMap;

/// Severity level for an automated Parquet I/O diagnostic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosticSeverity {
    /// Informational observation.
    Info,
    /// Actionable performance inefficiency.
    Warning,
    /// Severe I/O pathology (full scan, extreme request amplification, heavy duplication).
    Critical,
}

/// Automated finding explaining an observed Parquet HTTP access inefficiency.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Diagnostic {
    /// Stable machine-readable rule identifier (e.g. `FULL_FILE_SCAN`, `REQUEST_AMPLIFICATION`).
    pub code: String,
    /// Severity level.
    pub severity: DiagnosticSeverity,
    /// Concise human-readable title.
    pub title: String,
    /// Specific measured detail from the trace.
    pub detail: String,
    /// Concrete remediation hint for data engineers or engine developers.
    pub remediation: String,
    /// Affected file name, if scoped to a single file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_name: Option<String>,
}

/// Evaluates all diagnostic rules across the analyzed files in a trace.
pub fn evaluate_diagnostics(
    maps: &[ParquetFileMap],
    analyses: &[FileTraceAnalysis],
) -> Vec<Diagnostic> {
    let mut out = Vec::new();

    for (map, fa) in maps.iter().zip(analyses.iter()) {
        let fname = Some(fa.file_name.clone());

        if fa.full_get_count > 0 {
            out.push(Diagnostic {
                code: "FULL_FILE_SCAN".into(),
                severity: DiagnosticSeverity::Critical,
                title: "Unranged full-file HTTP GET detected".into(),
                detail: format!(
                    "{} issued {} unranged GET (HTTP 200) request(s), downloading the full {} bytes instead of ranged byte slices.",
                    fa.file_name, fa.full_get_count, fa.file_size
                ),
                remediation: "Verify the engine's HTTP Range reader is enabled and not falling back to full-object downloads.".into(),
                file_name: fname.clone(),
            });
        }

        if fa.http_request_count >= 64 && fa.request_sizes.median_bytes < 64 * 1024 {
            let sev = if fa.http_request_count >= 256 {
                DiagnosticSeverity::Critical
            } else {
                DiagnosticSeverity::Warning
            };
            out.push(Diagnostic {
                code: "REQUEST_AMPLIFICATION".into(),
                severity: sev,
                title: "High HTTP request amplification with tiny reads".into(),
                detail: format!(
                    "{} HTTP requests issued with median size {} B — on 20 ms S3 RTT this amplifies tail latency.",
                    fa.http_request_count, fa.request_sizes.median_bytes
                ),
                remediation: "Enable engine read coalescing / prefetching or increase Parquet row-group / page sizes to reduce HTTP round trips.".into(),
                file_name: fname.clone(),
            });
        }

        if fa.overlap_pct >= 5.0 || fa.duplicate_range_count > 0 {
            let sev = if fa.overlap_pct >= 20.0 {
                DiagnosticSeverity::Critical
            } else {
                DiagnosticSeverity::Warning
            };
            out.push(Diagnostic {
                code: "DUPLICATE_RANGE_FETCH".into(),
                severity: sev,
                title: "Overlapping or repeated byte-range downloads".into(),
                detail: format!(
                    "{} redundant bytes ({:.2}% overlap, {} exact duplicate range(s)) were downloaded more than once.",
                    fa.overlap_bytes, fa.overlap_pct, fa.duplicate_range_count
                ),
                remediation: "Check for duplicate subqueries, disabled footer/page caching, or overlapping async prefetch windows.".into(),
                file_name: fname.clone(),
            });
        }

        if fa.total_row_groups >= 4
            && fa.row_groups_touched * 10 >= fa.total_row_groups * 8
            && fa.total_bytes_downloaded >= 256 * 1024
        {
            out.push(Diagnostic {
                code: "POOR_ROW_GROUP_PRUNING".into(),
                severity: DiagnosticSeverity::Warning,
                title: "Low row-group pruning efficiency".into(),
                detail: format!(
                    "Engine read {}/{} row groups ({:.1}% pruned) — min/max statistics could not eliminate most row groups.",
                    fa.row_groups_touched, fa.total_row_groups, fa.row_group_pruning_pct
                ),
                remediation: "Sort or Z-order the Parquet file by the primary filter column (e.g. event_date or tenant_id) and tune row-group size.".into(),
                file_name: fname.clone(),
            });
        }

        if !map.has_page_index && fa.total_row_groups >= 2 {
            out.push(Diagnostic {
                code: "MISSING_PAGE_INDEX".into(),
                severity: DiagnosticSeverity::Info,
                title: "Parquet file lacks ColumnIndex / OffsetIndex".into(),
                detail: format!(
                    "{} has no Page Index metadata, preventing sub-row-group page skipping.",
                    fa.file_name
                ),
                remediation: "Write files with page-level statistics enabled (Parquet PageIndex v2) so engines can prune individual data pages.".into(),
                file_name: fname.clone(),
            });
        }

        if fa.tail_overread_bytes >= 64 * 1024 {
            out.push(Diagnostic {
                code: "TAIL_OVERREAD".into(),
                severity: DiagnosticSeverity::Info,
                title: "Speculative footer tail read swept column data".into(),
                detail: format!(
                    "Initial footer tail read fetched {} B of column data ahead of the Parquet footer.",
                    fa.tail_overread_bytes
                ),
                remediation: "Expected for engines using large speculative footer reads (e.g. 64 KiB-1 MiB); watch for wasted bytes on small selective queries.".into(),
                file_name: fname.clone(),
            });
        }

        if fa.http_request_count >= 10 && fa.unique_connections * 2 >= fa.http_request_count {
            out.push(Diagnostic {
                code: "NO_KEEPALIVE_REUSE".into(),
                severity: DiagnosticSeverity::Warning,
                title: "Poor HTTP keep-alive connection reuse".into(),
                detail: format!(
                    "{} HTTP requests opened {} distinct TCP connections (avg {:.1} reqs/conn).",
                    fa.http_request_count,
                    fa.unique_connections,
                    fa.http_request_count as f64 / fa.unique_connections.max(1) as f64
                ),
                remediation: "Enable HTTP/1.1 keep-alive pooling or HTTP/2 multiplexing in the client/engine to avoid repeated TLS handshakes.".into(),
                file_name: fname.clone(),
            });
        }

        if fa.aborted_request_count > 0 {
            out.push(Diagnostic {
                code: "EARLY_STREAM_ABORT".into(),
                severity: DiagnosticSeverity::Info,
                title: "Client aborted Range stream(s) before EOF".into(),
                detail: format!(
                    "{} request(s) closed before receiving all requested bytes (typical of LIMIT early-stop or cancelled prefetch).",
                    fa.aborted_request_count
                ),
                remediation: "Inspect whether speculative read-ahead is requesting larger byte ranges than necessary for LIMIT queries.".into(),
                file_name: fname,
            });
        }
    }

    out.sort_by(|a, b| {
        b.severity
            .cmp(&a.severity)
            .then_with(|| a.code.cmp(&b.code))
    });
    out
}
