//! Markdown report and sticky GitHub PR comment renderer (`--pr-comment`).

use crate::analyze::{DiagnosticSeverity, TraceDiff};
use crate::gates::GateVerdict;
use crate::report::terminal::{format_bytes, render_block_bar};
use crate::trace::TraceReport;

/// Sticky marker comment allowing GitHub Actions to update a single PR comment in place.
pub const PR_COMMENT_MARKER: &str = "<!-- parqscope-ci-gate -->";

/// Renders a Markdown report for one or more traces.
pub fn render_markdown_report(reports: &[TraceReport], verdict: Option<&GateVerdict>) -> String {
    let mut out = String::new();
    out.push_str("# parqscope Trace Report\n\n");
    if let Some(v) = verdict {
        let badge = if v.passed { "PASSED" } else { "FAILED" };
        out.push_str(&format!("**CI Gate Status:** `{badge}`\n\n"));
    }

    out.push_str(
        "| Run | Downloaded | Unique | Overlap | HTTP Reqs | Waves | S3 RTT | RG Pruned | Wall Time |\n",
    );
    out.push_str("|---|---:|---:|---:|---:|---:|---:|---:|---:|\n");
    for r in reports {
        let a = &r.analysis;
        out.push_str(&format!(
            "| `{}` | {} | {} | {:.2}% | {} | {} | ~{} ms | {:.1}% | {} ms |\n",
            r.display_label(),
            format_bytes(a.total_bytes_downloaded),
            format_bytes(a.unique_bytes_downloaded),
            a.overlap_pct,
            a.http_request_count,
            a.serial_waves,
            a.projected_s3_rtt_ms,
            a.row_group_pruning_pct,
            r.engine.wall_time_ms
        ));
    }
    out.push('\n');

    if let Some(first) = reports.first() {
        if let Some(fa) = first.analysis.files.first() {
            out.push_str("## Column Access Map\n\n```text\n");
            for col in &fa.columns {
                out.push_str(&format!(
                    "{:<20} {}  {:>10} ({}/{} RGs)\n",
                    col.column_name,
                    render_block_bar(&col.row_group_coverage, 32),
                    format_bytes(col.bytes_downloaded),
                    col.row_groups_touched,
                    col.total_row_groups
                ));
            }
            out.push_str("```\n");
        }
        if !first.analysis.diagnostics.is_empty() {
            out.push_str("\n## Automated I/O Diagnostics\n\n");
            for d in &first.analysis.diagnostics {
                let sev = severity_tag(d.severity);
                out.push_str(&format!(
                    "- `{sev}` **`{}`** — {}: {} *Fix:* {}\n",
                    d.code, d.title, d.detail, d.remediation
                ));
            }
        }
    }

    out
}

/// Renders a compact, high-signal sticky GitHub PR comment (`--pr-comment`).
pub fn render_pr_comment(
    candidate: &TraceReport,
    diff: Option<&TraceDiff>,
    verdict: Option<&GateVerdict>,
) -> String {
    let mut out = String::new();
    out.push_str(PR_COMMENT_MARKER);
    out.push('\n');
    let status = match verdict {
        Some(v) if v.passed => "Passed",
        Some(_) => "Failed",
        None => "Summary",
    };
    out.push_str(&format!("### parqscope CI Gate — {status}\n\n"));

    let a = &candidate.analysis;
    out.push_str("| Metric | Current | Delta vs Baseline |\n");
    out.push_str("|---|---:|---:|\n");
    let bytes_delta = diff
        .map(|d| format!("{:+.2}% ({:.2}x)", d.bytes_change_pct, d.bytes_ratio))
        .unwrap_or_else(|| "-".into());
    let reqs_delta = diff
        .map(|d| format!("{:+} ({:+.2}%)", d.requests_delta, d.requests_change_pct))
        .unwrap_or_else(|| "-".into());
    let prune_delta = diff
        .map(|d| format!("{:+.1} pp", d.pruning_pct_delta))
        .unwrap_or_else(|| "-".into());

    out.push_str(&format!(
        "| Bytes Downloaded | **{}** | {} |\n",
        format_bytes(a.total_bytes_downloaded),
        bytes_delta
    ));
    out.push_str(&format!(
        "| HTTP Requests | **{}** ({} causal waves) | {} |\n",
        a.http_request_count, a.serial_waves, reqs_delta
    ));
    out.push_str(&format!(
        "| Projected S3 RTT | **~{} ms** (20 ms/wave) | - |\n",
        a.projected_s3_rtt_ms
    ));
    out.push_str(&format!(
        "| Row-Group Pruning | **{:.1}%** ({}/{}) | {} |\n",
        a.row_group_pruning_pct, a.row_groups_touched, a.total_row_groups, prune_delta
    ));
    out.push_str(&format!(
        "| Overlap / Redundancy | **{:.2}%** ({}) | - |\n",
        a.overlap_pct,
        format_bytes(a.overlap_bytes)
    ));
    if a.coalescing_gap_bytes > 0 {
        out.push_str(&format!(
            "| Coalescing Gap Waste | **{}** | - |\n",
            format_bytes(a.coalescing_gap_bytes)
        ));
    }
    out.push('\n');

    if let Some(fa) = a.files.first() {
        out.push_str("```text\n");
        for col in fa.columns.iter().take(6) {
            out.push_str(&format!(
                "{:<16} {}  {:>10}\n",
                col.column_name,
                render_block_bar(&col.row_group_coverage, 32),
                format_bytes(col.bytes_downloaded)
            ));
        }
        out.push_str("```\n\n");
    }

    if !a.diagnostics.is_empty() {
        out.push_str("#### Automated I/O Diagnostics\n");
        for d in a.diagnostics.iter().take(5) {
            let sev = severity_tag(d.severity);
            out.push_str(&format!(
                "- `{sev}` **`{}`**: {} — *{}*\n",
                d.code, d.detail, d.remediation
            ));
        }
        out.push('\n');
    }

    if let Some(v) = verdict {
        if !v.checks.is_empty() {
            out.push_str("#### Gate Checks\n");
            for c in &v.checks {
                let mark = if c.passed { "PASS" } else { "FAIL" };
                out.push_str(&format!("- `{mark}` **{}**: {}\n", c.rule, c.message));
            }
        }
    }

    out
}

fn severity_tag(sev: DiagnosticSeverity) -> &'static str {
    match sev {
        DiagnosticSeverity::Critical => "CRITICAL",
        DiagnosticSeverity::Warning => "WARN",
        DiagnosticSeverity::Info => "INFO",
    }
}
