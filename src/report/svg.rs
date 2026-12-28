//! Publication-grade, zero-external-font shareable SVG benchmark cards (`--card`).

use crate::report::terminal::format_bytes;
use crate::trace::TraceReport;

/// Color theme for generated SVG cards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CardTheme {
    /// High-contrast dark slate theme (default).
    Dark,
    /// Crisp light documentation theme.
    Light,
}

impl CardTheme {
    /// Parses `dark` or `light`.
    pub fn parse(s: &str) -> crate::Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "dark" => Ok(Self::Dark),
            "light" => Ok(Self::Light),
            other => Err(crate::Error::Config(format!(
                "unknown card theme `{other}` (expected: dark, light)"
            ))),
        }
    }
}

struct Palette {
    bg: &'static str,
    panel: &'static str,
    border: &'static str,
    text: &'static str,
    muted: &'static str,
    accent: &'static str,
    good: &'static str,
    warn: &'static str,
    bad: &'static str,
    cell_empty: &'static str,
    cell_low: &'static str,
    cell_mid: &'static str,
    cell_high: &'static str,
}

fn palette(theme: CardTheme) -> Palette {
    match theme {
        CardTheme::Dark => Palette {
            bg: "#0b1120",
            panel: "#111a2e",
            border: "#1f2e4d",
            text: "#f1f5f9",
            muted: "#94a3b8",
            accent: "#38bdf8",
            good: "#34d399",
            warn: "#fbbf24",
            bad: "#f87171",
            cell_empty: "#1e293b",
            cell_low: "#0c4a6e",
            cell_mid: "#0284c7",
            cell_high: "#38bdf8",
        },
        CardTheme::Light => Palette {
            bg: "#ffffff",
            panel: "#f8fafc",
            border: "#cbd5e1",
            text: "#0f172a",
            muted: "#475569",
            accent: "#0284c7",
            good: "#059669",
            warn: "#d97706",
            bad: "#dc2626",
            cell_empty: "#e2e8f0",
            cell_low: "#bae6fd",
            cell_mid: "#38bdf8",
            cell_high: "#0369a1",
        },
    }
}

/// Renders a shareable SVG card for one or multiple traces (comparison mode when `reports.len() > 1`).
pub fn render_svg_card(reports: &[TraceReport], theme: CardTheme) -> String {
    if reports.is_empty() {
        return String::new();
    }
    let p = palette(theme);
    let width = 920_usize;

    // Choose focus column for multi-trace comparison, or list top 6 columns for single-trace card.
    let is_compare = reports.len() > 1;
    let rows_count = if is_compare {
        reports.len()
    } else {
        reports[0]
            .analysis
            .files
            .first()
            .map(|f| f.columns.len().min(8))
            .unwrap_or(1)
            .max(1)
    };

    let row_h = 34_usize;
    let header_h = 132_usize;
    let heatmap_h = 56 + rows_count * row_h;
    let footer_h = 64_usize;
    let height = header_h + heatmap_h + footer_h + 24;

    let mut svg = String::with_capacity(8192);
    svg.push_str(&format!(
        r##"<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" role="img" aria-label="parqscope Parquet HTTP I/O visualization">
<defs>
  <style>
    .font-sans {{ font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif; }}
    .font-mono {{ font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; }}
  </style>
</defs>
<rect width="{width}" height="{height}" rx="14" fill="{bg}" stroke="{border}" stroke-width="1.5"/>
"##,
        bg = p.bg,
        border = p.border
    ));

    // Title + Hero Badge
    let query_preview = reports
        .iter()
        .find_map(|r| r.query.as_deref())
        .unwrap_or("Parquet HTTP Range Access Trace");
    let query_short = truncate_str(query_preview, 84);

    svg.push_str(&format!(
        r##"<text x="28" y="38" class="font-sans" font-size="20" font-weight="700" fill="{text}">parqscope</text>
<text x="140" y="38" class="font-sans" font-size="13" fill="{muted}">See exactly what your query downloaded over HTTP</text>
<text x="28" y="62" class="font-mono" font-size="12" fill="{accent}">{query}</text>
"##,
        text = p.text,
        muted = p.muted,
        accent = p.accent,
        query = escape_xml(&query_short),
    ));

    // Hero KPI strip
    let kpi_y = 78;
    if is_compare {
        let best = reports
            .iter()
            .min_by_key(|r| r.analysis.total_bytes_downloaded)
            .unwrap();
        let worst = reports
            .iter()
            .max_by_key(|r| r.analysis.total_bytes_downloaded)
            .unwrap();
        let ratio = if best.analysis.total_bytes_downloaded > 0 {
            worst.analysis.total_bytes_downloaded as f64
                / best.analysis.total_bytes_downloaded as f64
        } else {
            1.0
        };
        let total_rgs = best.analysis.total_row_groups;
        let dataset_sz = format_bytes(best.analysis.total_file_bytes);

        draw_kpi(
            &mut svg,
            &p,
            KpiBox {
                x: 28,
                y: kpi_y,
                w: 200,
                label: "Best Download",
                value: &format_bytes(best.analysis.total_bytes_downloaded),
                color: p.good,
            },
        );
        draw_kpi(
            &mut svg,
            &p,
            KpiBox {
                x: 244,
                y: kpi_y,
                w: 200,
                label: "Worst Download",
                value: &format_bytes(worst.analysis.total_bytes_downloaded),
                color: p.bad,
            },
        );
        draw_kpi(
            &mut svg,
            &p,
            KpiBox {
                x: 460,
                y: kpi_y,
                w: 200,
                label: "I/O Multiplier",
                value: &format!("{ratio:.1}x difference"),
                color: p.accent,
            },
        );
        draw_kpi(
            &mut svg,
            &p,
            KpiBox {
                x: 676,
                y: kpi_y,
                w: 216,
                label: "Dataset",
                value: &format!("{dataset_sz} ({total_rgs} RGs)"),
                color: p.text,
            },
        );
    } else {
        let r = &reports[0];
        let a = &r.analysis;
        let ov_color = if a.overlap_pct > 5.0 { p.warn } else { p.good };
        draw_kpi(
            &mut svg,
            &p,
            KpiBox {
                x: 28,
                y: kpi_y,
                w: 200,
                label: "Downloaded",
                value: &format_bytes(a.total_bytes_downloaded),
                color: p.accent,
            },
        );
        draw_kpi(
            &mut svg,
            &p,
            KpiBox {
                x: 244,
                y: kpi_y,
                w: 200,
                label: "HTTP Requests",
                value: &format!("{} reqs", a.http_request_count),
                color: p.text,
            },
        );
        draw_kpi(
            &mut svg,
            &p,
            KpiBox {
                x: 460,
                y: kpi_y,
                w: 200,
                label: "RG Pruning",
                value: &format!(
                    "{:.1}% ({}/{})",
                    a.row_group_pruning_pct, a.row_groups_touched, a.total_row_groups
                ),
                color: p.good,
            },
        );
        draw_kpi(
            &mut svg,
            &p,
            KpiBox {
                x: 676,
                y: kpi_y,
                w: 216,
                label: "Overlap / Waste",
                value: &format!("{:.2}% ({})", a.overlap_pct, format_bytes(a.overlap_bytes)),
                color: ov_color,
            },
        );
    }

    // Heatmap panel
    let panel_y = header_h + 10;
    let panel_w = width - 56;
    svg.push_str(&format!(
        r##"<rect x="28" y="{panel_y}" width="{panel_w}" height="{heatmap_h}" rx="10" fill="{panel}" stroke="{border}" stroke-width="1"/>
"##,
        panel = p.panel,
        border = p.border
    ));

    let bar_x = 246_usize;
    let bar_w = 430_usize;

    if is_compare {
        let focus_col = reports
            .iter()
            .filter_map(|r| r.analysis.files.first())
            .flat_map(|f| f.columns.iter())
            .max_by_key(|c| c.bytes_downloaded)
            .map(|c| c.column_name.clone())
            .unwrap_or_else(|| "event_date".into());

        svg.push_str(&format!(
            r##"<text x="44" y="{y}" class="font-sans" font-size="13" font-weight="600" fill="{text}">Row-Group Access Map — Column: <tspan class="font-mono" fill="{accent}">{col}</tspan></text>
<text x="{mx}" y="{y}" class="font-sans" font-size="11" fill="{muted}" text-anchor="end">Downloaded / Requests</text>
"##,
            y = panel_y + 28,
            mx = width - 44,
            text = p.text,
            accent = p.accent,
            muted = p.muted,
            col = escape_xml(&focus_col)
        ));

        for (idx, r) in reports.iter().enumerate() {
            let ry = panel_y + 48 + idx * row_h;
            let cov = r
                .analysis
                .files
                .first()
                .and_then(|f| f.columns.iter().find(|c| c.column_name == focus_col))
                .map(|c| c.row_group_coverage.as_slice())
                .unwrap_or(&[]);

            svg.push_str(&format!(
                r##"<text x="44" y="{ty}" class="font-mono" font-size="12" fill="{text}">{lbl}</text>"##,
                ty = ry + 15,
                text = p.text,
                lbl = escape_xml(&truncate_str(&r.display_label(), 24))
            ));
            draw_heatmap_cells(&mut svg, &p, bar_x, ry, bar_w, 20, cov);
            svg.push_str(&format!(
                r##"<text x="{mx}" y="{ty}" class="font-mono" font-size="12" fill="{muted}" text-anchor="end">{sz} · {reqs} reqs</text>"##,
                mx = width - 44,
                ty = ry + 15,
                muted = p.muted,
                sz = format_bytes(r.analysis.total_bytes_downloaded),
                reqs = r.analysis.http_request_count
            ));
        }
    } else {
        let r = &reports[0];
        let fname = r
            .files
            .first()
            .map(|f| f.file_name.as_str())
            .unwrap_or("file.parquet");
        svg.push_str(&format!(
            r##"<text x="44" y="{y}" class="font-sans" font-size="13" font-weight="600" fill="{text}">Column × Row-Group Access Heatmap — <tspan class="font-mono" fill="{accent}">{fname}</tspan></text>
<text x="{mx}" y="{y}" class="font-sans" font-size="11" fill="{muted}" text-anchor="end">Bytes / Coverage</text>
"##,
            y = panel_y + 28,
            mx = width - 44,
            text = p.text,
            accent = p.accent,
            muted = p.muted,
            fname = escape_xml(fname)
        ));

        if let Some(fa) = r.analysis.files.first() {
            for (idx, col) in fa.columns.iter().take(8).enumerate() {
                let ry = panel_y + 48 + idx * row_h;
                svg.push_str(&format!(
                    r##"<text x="44" y="{ty}" class="font-mono" font-size="12" fill="{text}">{lbl}</text>"##,
                    ty = ry + 15,
                    text = p.text,
                    lbl = escape_xml(&truncate_str(&col.column_name, 24))
                ));
                draw_heatmap_cells(&mut svg, &p, bar_x, ry, bar_w, 20, &col.row_group_coverage);
                svg.push_str(&format!(
                    r##"<text x="{mx}" y="{ty}" class="font-mono" font-size="12" fill="{muted}" text-anchor="end">{sz} ({pct:.0}%)</text>"##,
                    mx = width - 44,
                    ty = ry + 15,
                    muted = p.muted,
                    sz = format_bytes(col.bytes_downloaded),
                    pct = col.coverage_pct
                ));
            }
        }
    }

    // Footer stamp + legend
    let fy = height - 24;
    let first = &reports[0];
    svg.push_str(&format!(
        r##"<rect x="28" y="{ly}" width="10" height="10" rx="2" fill="{c0}"/>
<text x="44" y="{fy}" class="font-sans" font-size="11" fill="{muted}">0%</text>
<rect x="74" y="{ly}" width="10" height="10" rx="2" fill="{c1}"/>
<text x="90" y="{fy}" class="font-sans" font-size="11" fill="{muted}">1-35%</text>
<rect x="136" y="{ly}" width="10" height="10" rx="2" fill="{c2}"/>
<text x="152" y="{fy}" class="font-sans" font-size="11" fill="{muted}">36-75%</text>
<rect x="206" y="{ly}" width="10" height="10" rx="2" fill="{c3}"/>
<text x="222" y="{fy}" class="font-sans" font-size="11" fill="{muted}">76-100%</text>
<text x="{mx}" y="{fy}" class="font-mono" font-size="11" fill="{muted}" text-anchor="end">parqscope v{ver} · {os}/{arch} · trace {tid}</text>
</svg>
"##,
        ly = fy - 9,
        c0 = p.cell_empty,
        c1 = p.cell_low,
        c2 = p.cell_mid,
        c3 = p.cell_high,
        muted = p.muted,
        mx = width - 28,
        ver = env!("CARGO_PKG_VERSION"),
        os = first.environment.os,
        arch = first.environment.arch,
        tid = first.trace_id
    ));

    svg
}

struct KpiBox<'a> {
    x: usize,
    y: usize,
    w: usize,
    label: &'a str,
    value: &'a str,
    color: &'a str,
}

fn draw_kpi(svg: &mut String, p: &Palette, kpi: KpiBox<'_>) {
    svg.push_str(&format!(
        r##"<rect x="{x}" y="{y}" width="{w}" height="48" rx="8" fill="{panel}" stroke="{border}" stroke-width="1"/>
<text x="{tx}" y="{ly}" class="font-sans" font-size="11" fill="{muted}">{label}</text>
<text x="{tx}" y="{vy}" class="font-mono" font-size="15" font-weight="700" fill="{val_color}">{value}</text>
"##,
        x = kpi.x,
        y = kpi.y,
        w = kpi.w,
        panel = p.panel,
        border = p.border,
        muted = p.muted,
        tx = kpi.x + 12,
        ly = kpi.y + 17,
        vy = kpi.y + 38,
        val_color = kpi.color,
        label = escape_xml(kpi.label),
        value = escape_xml(kpi.value),
    ));
}

fn draw_heatmap_cells(
    svg: &mut String,
    p: &Palette,
    x: usize,
    y: usize,
    total_w: usize,
    h: usize,
    coverage: &[u8],
) {
    let n = coverage.len().clamp(1, 64);
    let gap = 2_usize;
    let cell_w = ((total_w.saturating_sub(gap * (n.saturating_sub(1)))) / n).max(3);

    for i in 0..n {
        let pct = if coverage.is_empty() {
            0
        } else if coverage.len() <= n {
            coverage[i]
        } else {
            let start = (i * coverage.len()) / n;
            let end = (((i + 1) * coverage.len()) / n).max(start + 1);
            coverage[start..end.min(coverage.len())]
                .iter()
                .copied()
                .max()
                .unwrap_or(0)
        };
        let fill = match pct {
            0 => p.cell_empty,
            1..=35 => p.cell_low,
            36..=75 => p.cell_mid,
            _ => p.cell_high,
        };
        let cx = x + i * (cell_w + gap);
        svg.push_str(&format!(
            r##"<rect x="{cx}" y="{y}" width="{cell_w}" height="{h}" rx="2" fill="{fill}"/>"##
        ));
    }
    svg.push('\n');
}

fn escape_xml(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn truncate_str(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    let cut: String = s.chars().take(max_chars.saturating_sub(1)).collect();
    format!("{cut}…")
}
