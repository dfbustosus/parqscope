//! Self-contained single-file HTML report generator (`--html`, zero external CDNs).

use crate::analyze::DiagnosticSeverity;
use crate::report::svg::{render_svg_card, CardTheme};
use crate::report::terminal::format_bytes;
use crate::trace::TraceReport;

/// Generates a standalone offline HTML report embedding the SVG heatmap card,
/// multi-trace comparison metrics, automated diagnostics, and HTTP Range logs.
pub fn render_html_report(reports: &[TraceReport]) -> String {
    let svg = render_svg_card(reports, CardTheme::Dark);

    let mut summary_rows = String::new();
    let mut diagnostics_html = String::new();
    let mut request_sections = String::new();

    for (idx, rep) in reports.iter().enumerate() {
        let a = &rep.analysis;
        let label = escape_html(&rep.display_label());
        summary_rows.push_str(&format!(
            "<tr><td><strong>{label}</strong></td><td>{}</td><td>{}</td><td>{:.2}%</td><td>{} ({}w)</td><td>~{} ms</td><td>{:.1}%</td><td>{} ms</td></tr>\n",
            format_bytes(a.total_bytes_downloaded),
            format_bytes(a.unique_bytes_downloaded),
            a.overlap_pct,
            a.http_request_count,
            a.serial_waves,
            a.projected_s3_rtt_ms,
            a.row_group_pruning_pct,
            rep.engine.wall_time_ms,
        ));

        for d in &a.diagnostics {
            let (cls, tag) = match d.severity {
                DiagnosticSeverity::Critical => ("sev-crit", "CRITICAL"),
                DiagnosticSeverity::Warning => ("sev-warn", "WARNING"),
                DiagnosticSeverity::Info => ("sev-info", "INFO"),
            };
            diagnostics_html.push_str(&format!(
                "<div class=\"diag\"><span class=\"pill {cls}\">{tag}</span> <code>{}</code> <strong>{}</strong> <span class=\"muted\">({label})</span><div class=\"diag-detail\">{}</div><div class=\"diag-fix\">Fix: {}</div></div>\n",
                escape_html(&d.code),
                escape_html(&d.title),
                escape_html(&d.detail),
                escape_html(&d.remediation),
            ));
        }

        let mut rows_html = String::new();
        for req in rep.requests.iter().take(200) {
            let rng = req.range_header.as_deref().unwrap_or("full");
            rows_html.push_str(&format!(
                "<tr><td>{}</td><td>{}</td><td>{}</td><td><code>{}</code></td><td>{}</td><td>{}</td><td>{:.2} ms</td></tr>\n",
                req.seq,
                escape_html(&req.method),
                req.status,
                escape_html(rng),
                format_bytes(req.delivered_bytes),
                req.connection_id,
                req.duration_us as f64 / 1000.0
            ));
        }
        let open_attr = if idx == 0 { " open" } else { "" };
        request_sections.push_str(&format!(
            "<details{open_attr}><summary><strong>{label}</strong> — {} HTTP request(s), {} delivered</summary>\
             <div class=\"table-wrap\"><table><thead><tr><th>#</th><th>Method</th><th>Status</th><th>Range</th><th>Delivered</th><th>Conn</th><th>Duration</th></tr></thead>\
             <tbody>{rows_html}</tbody></table></div></details>\n",
            rep.requests.len(),
            format_bytes(a.total_bytes_downloaded)
        ));
    }

    if diagnostics_html.is_empty() {
        diagnostics_html.push_str(
            "<div class=\"diag diag-ok\">No I/O pathologies detected across traced runs.</div>",
        );
    }

    format!(
        r##"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>parqscope Trace Report</title>
<style>
  body {{ margin: 0; padding: 28px; background: #070c18; color: #e2e8f0; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; line-height: 1.5; }}
  .wrap {{ max-width: 1000px; margin: 0 auto; }}
  svg {{ width: 100%; height: auto; display: block; }}
  h2 {{ font-size: 16px; margin: 28px 0 12px; color: #38bdf8; }}
  .table-wrap {{ overflow-x: auto; }}
  table {{ width: 100%; border-collapse: collapse; background: #0f172a; border: 1px solid #1e293b; border-radius: 8px; overflow: hidden; font-size: 13px; }}
  th, td {{ padding: 8px 10px; border-bottom: 1px solid #1e293b; text-align: left; white-space: nowrap; }}
  th {{ color: #94a3b8; font-weight: 600; background: #111c33; }}
  code {{ font-family: ui-monospace, SFMono-Regular, Menlo, monospace; color: #7dd3fc; }}
  .muted {{ color: #94a3b8; font-size: 12px; }}
  .diag {{ background: #0f172a; border: 1px solid #1e293b; border-radius: 8px; padding: 12px 14px; margin-bottom: 10px; font-size: 13px; }}
  .diag-ok {{ border-color: #14532d; color: #34d399; }}
  .diag-detail {{ margin-top: 6px; color: #cbd5e1; }}
  .diag-fix {{ margin-top: 4px; color: #34d399; }}
  .pill {{ display: inline-block; padding: 2px 7px; border-radius: 999px; font-size: 11px; font-weight: 700; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }}
  .sev-crit {{ background: #450a0a; color: #f87171; border: 1px solid #dc2626; }}
  .sev-warn {{ background: #451a03; color: #fbbf24; border: 1px solid #d97706; }}
  .sev-info {{ background: #0c4a6e; color: #38bdf8; border: 1px solid #0284c7; }}
  details {{ background: #0f172a; border: 1px solid #1e293b; border-radius: 8px; padding: 10px 14px; margin-bottom: 12px; }}
  summary {{ cursor: pointer; font-size: 14px; color: #e2e8f0; margin-bottom: 8px; }}
</style>
</head>
<body>
<div class="wrap">
  {svg}
  <h2>Run Summary</h2>
  <div class="table-wrap">
    <table>
      <thead>
        <tr><th>Run</th><th>Downloaded</th><th>Unique</th><th>Overlap</th><th>HTTP Reqs</th><th>Causal S3 RTT</th><th>RG Pruned</th><th>Wall</th></tr>
      </thead>
      <tbody>
        {summary_rows}
      </tbody>
    </table>
  </div>
  <h2>Automated I/O Diagnostics</h2>
  {diagnostics_html}
  <h2>HTTP Range Request Logs</h2>
  {request_sections}
</div>
</body>
</html>
"##
    )
}

fn escape_html(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}
