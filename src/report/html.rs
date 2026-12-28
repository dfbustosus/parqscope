//! Self-contained single-file HTML report generator (`--html`, zero external CDNs).

use crate::report::svg::{render_svg_card, CardTheme};
use crate::report::terminal::format_bytes;
use crate::trace::TraceReport;

/// Generates a standalone offline HTML report embedding the SVG heatmap card
/// and interactive request waterfall table.
pub fn render_html_report(reports: &[TraceReport]) -> String {
    let svg = render_svg_card(reports, CardTheme::Dark);
    let mut rows_html = String::new();
    if let Some(first) = reports.first() {
        for req in first.requests.iter().take(200) {
            let rng = req.range_header.as_deref().unwrap_or("full");
            rows_html.push_str(&format!(
                "<tr><td>{}</td><td>{}</td><td>{}</td><td><code>{}</code></td><td>{}</td><td>{}</td><td>{:.2} ms</td></tr>\n",
                req.seq,
                req.method,
                req.status,
                escape_html(rng),
                format_bytes(req.delivered_bytes),
                req.connection_id,
                req.duration_us as f64 / 1000.0
            ));
        }
    }

    format!(
        r##"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>parqscope Trace Report</title>
<style>
  body {{ margin: 0; padding: 28px; background: #070c18; color: #e2e8f0; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; }}
  .wrap {{ max-width: 960px; margin: 0 auto; }}
  h2 {{ font-size: 16px; margin: 28px 0 12px; color: #38bdf8; }}
  table {{ width: 100%; border-collapse: collapse; background: #0f172a; border: 1px solid #1e293b; border-radius: 8px; overflow: hidden; font-size: 13px; }}
  th, td {{ padding: 8px 10px; border-bottom: 1px solid #1e293b; text-align: left; }}
  th {{ color: #94a3b8; font-weight: 600; background: #111c33; }}
  code {{ font-family: ui-monospace, SFMono-Regular, Menlo, monospace; color: #7dd3fc; }}
</style>
</head>
<body>
<div class="wrap">
  {svg}
  <h2>HTTP Range Request Log</h2>
  <table>
    <thead>
      <tr><th>#</th><th>Method</th><th>Status</th><th>Range</th><th>Delivered</th><th>Conn</th><th>Duration</th></tr>
    </thead>
    <tbody>
      {rows_html}
    </tbody>
  </table>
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
