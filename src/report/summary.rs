//! Compact CSV / JSONL summary exporters for spreadsheets and longitudinal CI tracking.

use crate::trace::TraceReport;

const CSV_HEADER: &str = "trace_id,label,engine,engine_version,query,file_count,total_file_bytes,total_bytes_downloaded,unique_bytes_downloaded,overlap_pct,http_request_count,serial_waves,row_group_pruning_pct,full_get_count,aborted_request_count,coalescing_gap_bytes,diagnostic_count,result_sha256,wall_time_ms";

/// Renders one CSV row per [`TraceReport`], including a header line.
pub fn render_summary_csv(reports: &[TraceReport]) -> String {
    let mut out = String::from(CSV_HEADER);
    out.push('\n');
    for report in reports {
        out.push_str(&csv_row(report));
        out.push('\n');
    }
    out
}

/// Renders one JSON object per [`TraceReport`], one object per line.
pub fn render_summary_jsonl(reports: &[TraceReport]) -> String {
    let mut out = String::new();
    for report in reports {
        let row = serde_json::json!({
            "trace_id": report.trace_id,
            "label": report.display_label(),
            "engine": report.engine.name,
            "engine_version": report.engine.version,
            "query": report.query,
            "file_count": report.files.len(),
            "total_file_bytes": report.analysis.total_file_bytes,
            "total_bytes_downloaded": report.analysis.total_bytes_downloaded,
            "unique_bytes_downloaded": report.analysis.unique_bytes_downloaded,
            "overlap_pct": report.analysis.overlap_pct,
            "http_request_count": report.analysis.http_request_count,
            "serial_waves": report.analysis.serial_waves,
            "row_group_pruning_pct": report.analysis.row_group_pruning_pct,
            "full_get_count": report.analysis.full_get_count,
            "aborted_request_count": report.analysis.aborted_request_count,
            "coalescing_gap_bytes": report.analysis.coalescing_gap_bytes,
            "diagnostic_count": report.analysis.diagnostics.len(),
            "result_sha256": report.engine.result_sha256,
            "wall_time_ms": report.engine.wall_time_ms,
        });
        out.push_str(&row.to_string());
        out.push('\n');
    }
    out
}

fn csv_row(report: &TraceReport) -> String {
    [
        csv_escape(&report.trace_id),
        csv_escape(&report.display_label()),
        csv_escape(&report.engine.name),
        csv_escape(report.engine.version.as_deref().unwrap_or("")),
        csv_escape(report.query.as_deref().unwrap_or("")),
        report.files.len().to_string(),
        report.analysis.total_file_bytes.to_string(),
        report.analysis.total_bytes_downloaded.to_string(),
        report.analysis.unique_bytes_downloaded.to_string(),
        format!("{:.4}", report.analysis.overlap_pct),
        report.analysis.http_request_count.to_string(),
        report.analysis.serial_waves.to_string(),
        format!("{:.4}", report.analysis.row_group_pruning_pct),
        report.analysis.full_get_count.to_string(),
        report.analysis.aborted_request_count.to_string(),
        report.analysis.coalescing_gap_bytes.to_string(),
        report.analysis.diagnostics.len().to_string(),
        csv_escape(report.engine.result_sha256.as_deref().unwrap_or("")),
        report.engine.wall_time_ms.to_string(),
    ]
    .join(",")
}

fn csv_escape(value: &str) -> String {
    if value.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", value.replace('"', "\"\""))
    } else {
        value.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analyze::metrics::TraceAnalysis;
    use crate::trace::events::{EngineMetadata, NetworkProfile, RunEnvironment};

    fn sample_report() -> TraceReport {
        TraceReport {
            schema_version: "1".into(),
            trace_id: "abc123".into(),
            label: Some("duckdb,sorted".into()),
            query: Some("SELECT 1 FROM data".into()),
            query_sha256: None,
            environment: RunEnvironment {
                os: "macos".into(),
                arch: "aarch64".into(),
                cpu_count: 8,
                parqscope_version: "0.2.2".into(),
                timestamp_utc_secs: 0,
            },
            network_profile: NetworkProfile {
                name: "local".into(),
                latency_ms: 0,
                bandwidth_mbps: None,
            },
            engine: EngineMetadata {
                name: "duckdb".into(),
                version: Some("1.0".into()),
                command: None,
                result_rows: Some(1),
                result_sha256: Some("deadbeef".into()),
                exit_code: 0,
                wall_time_ms: 12,
            },
            files: Vec::new(),
            requests: Vec::new(),
            analysis: TraceAnalysis {
                total_file_bytes: 1000,
                total_bytes_downloaded: 200,
                unique_bytes_downloaded: 200,
                overlap_bytes: 0,
                overlap_pct: 0.0,
                dataset_coverage_pct: 20.0,
                http_request_count: 4,
                full_get_count: 0,
                aborted_request_count: 0,
                row_groups_touched: 1,
                total_row_groups: 8,
                row_group_pruning_pct: 87.5,
                category_breakdown: Default::default(),
                serial_waves: 4,
                coalescing_gap_bytes: 0,
                projected_s3_rtt_ms: 80,
                files: Vec::new(),
                lakehouse: None,
                diagnostics: Vec::new(),
            },
        }
    }

    #[test]
    fn csv_escapes_commas_and_emits_header() {
        let csv = render_summary_csv(&[sample_report()]);
        assert!(csv.starts_with("trace_id,label,engine,"));
        assert!(csv.contains("\"duckdb,sorted\""));
        assert!(csv.contains("abc123"));
    }

    #[test]
    fn jsonl_emits_one_object_per_report() {
        let jsonl = render_summary_jsonl(&[sample_report()]);
        let parsed: serde_json::Value =
            serde_json::from_str(jsonl.trim()).expect("jsonl sample parses");
        assert_eq!(parsed["trace_id"], "abc123");
        assert_eq!(parsed["http_request_count"], 4);
    }
}
