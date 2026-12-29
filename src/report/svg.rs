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
    bg_grad_end: &'static str,
    panel: &'static str,
    panel_alt: &'static str,
    border: &'static str,
    text: &'static str,
    muted: &'static str,
    accent: &'static str,
    good: &'static str,
    good_bg: &'static str,
    warn: &'static str,
    bad: &'static str,
    cell_empty: &'static str,
    cell_low: &'static str,
    cell_mid: &'static str,
    cell_high: &'static str,
    cat_data: &'static str,
    cat_dict: &'static str,
    cat_index: &'static str,
    cat_footer: &'static str,
    cat_other: &'static str,
}

fn palette(theme: CardTheme) -> Palette {
    match theme {
        CardTheme::Dark => Palette {
            bg: "#090e1a",
            bg_grad_end: "#0f172a",
            panel: "#11192c",
            panel_alt: "#152036",
            border: "#1e2d4a",
            text: "#f8fafc",
            muted: "#94a3b8",
            accent: "#38bdf8",
            good: "#34d399",
            good_bg: "#063326",
            warn: "#fbbf24",
            bad: "#f87171",
            cell_empty: "#1b263d",
            cell_low: "#0c4a6e",
            cell_mid: "#0284c7",
            cell_high: "#38bdf8",
            cat_data: "#38bdf8",
            cat_dict: "#818cf8",
            cat_index: "#fbbf24",
            cat_footer: "#34d399",
            cat_other: "#64748b",
        },
        CardTheme::Light => Palette {
            bg: "#ffffff",
            bg_grad_end: "#f8fafc",
            panel: "#f8fafc",
            panel_alt: "#f1f5f9",
            border: "#cbd5e1",
            text: "#0f172a",
            muted: "#475569",
            accent: "#0284c7",
            good: "#059669",
            good_bg: "#d1fae5",
            warn: "#d97706",
            bad: "#dc2626",
            cell_empty: "#e2e8f0",
            cell_low: "#bae6fd",
            cell_mid: "#38bdf8",
            cell_high: "#0369a1",
            cat_data: "#0284c7",
            cat_dict: "#6366f1",
            cat_index: "#d97706",
            cat_footer: "#059669",
            cat_other: "#94a3b8",
        },
    }
}

/// Renders a shareable SVG card for one or multiple traces (comparison mode when `reports.len() > 1`).
pub fn render_svg_card(reports: &[TraceReport], theme: CardTheme) -> String {
    if reports.is_empty() {
        return String::new();
    }
    let p = palette(theme);
    let width = 960_usize;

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

    let row_h = 36_usize;
    let header_h = 148_usize;
    let heatmap_h = 74 + rows_count * row_h;
    let breakdown_h = 62_usize;
    let footer_h = 46_usize;
    let height = header_h + heatmap_h + breakdown_h + footer_h + 24;

    let mut svg = String::with_capacity(12_288);
    svg.push_str(&format!(
        r##"<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" role="img" aria-label="parqscope Parquet HTTP I/O visualization">
<defs>
  <linearGradient id="bgGrad" x1="0" y1="0" x2="0" y2="1">
    <stop offset="0%" stop-color="{bg}"/>
    <stop offset="100%" stop-color="{bg_end}"/>
  </linearGradient>
  <linearGradient id="accentBar" x1="0" y1="0" x2="1" y2="0">
    <stop offset="0%" stop-color="{accent}"/>
    <stop offset="100%" stop-color="{good}"/>
  </linearGradient>
  <style>
    .sans {{ font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif; }}
    .mono {{ font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; }}
  </style>
</defs>
<rect width="{width}" height="{height}" rx="14" fill="url(#bgGrad)" stroke="{border}" stroke-width="1.5"/>
<rect x="0" y="0" width="{width}" height="4" rx="2" fill="url(#accentBar)"/>
"##,
        bg = p.bg,
        bg_end = p.bg_grad_end,
        accent = p.accent,
        good = p.good,
        border = p.border
    ));

    // Header brand + query + highlight pill
    let query_preview = reports
        .iter()
        .find_map(|r| r.query.as_deref())
        .unwrap_or("Parquet HTTP Range Access Trace");
    let query_short = truncate_str(query_preview, 114);

    // Compact geometric logo mark (3 Parquet stripe bars)
    svg.push_str(&format!(
        r##"<rect x="28" y="24" width="6" height="22" rx="2" fill="{accent}"/>
<rect x="37" y="29" width="6" height="17" rx="2" fill="{good}"/>
<rect x="46" y="24" width="6" height="22" rx="2" fill="{cell_low}"/>
<text x="62" y="42" class="sans" font-size="21" font-weight="800" letter-spacing="-0.4" fill="{text}">parqscope</text>
<text x="176" y="41" class="sans" font-size="13" fill="{muted}">Parquet HTTP Range X-Ray</text>
"##,
        accent = p.accent,
        good = p.good,
        cell_low = p.cell_mid,
        text = p.text,
        muted = p.muted,
    ));

    // Right-aligned hero badge pill
    let pill_text = if is_compare {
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
        format!("{ratio:.1}x less HTTP I/O")
    } else {
        format!(
            "{:.1}% RG pruned",
            reports[0].analysis.row_group_pruning_pct
        )
    };
    let pill_w = (pill_text.len() * 8 + 26).max(136);
    let pill_x = width - 28 - pill_w;
    svg.push_str(&format!(
        r##"<rect x="{pill_x}" y="22" width="{pill_w}" height="26" rx="13" fill="{good_bg}" stroke="{good}" stroke-width="1"/>
<text x="{px}" y="39" class="mono" font-size="12" font-weight="700" fill="{good}" text-anchor="middle">{pill}</text>
<rect x="28" y="56" width="{qw}" height="26" rx="6" fill="{panel_alt}" stroke="{border}" stroke-width="1"/>
<text x="38" y="73" class="mono" font-size="11.5" fill="{accent}">{query}</text>
"##,
        px = pill_x + pill_w / 2,
        good_bg = p.good_bg,
        good = p.good,
        pill = escape_xml(&pill_text),
        qw = width - 56,
        panel_alt = p.panel_alt,
        border = p.border,
        accent = p.accent,
        query = escape_xml(&query_short),
    ));

    // Hero KPI strip
    let kpi_y = 92_usize;
    let kpi_w = 216_usize;
    let kpi_gap = 13_usize;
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
                w: kpi_w,
                label: "BEST DOWNLOAD",
                value: &format_bytes(best.analysis.total_bytes_downloaded),
                sub: &format!(
                    "{} reqs · {:.1}% pruned",
                    best.analysis.http_request_count, best.analysis.row_group_pruning_pct
                ),
                color: p.good,
            },
        );
        draw_kpi(
            &mut svg,
            &p,
            KpiBox {
                x: 28 + (kpi_w + kpi_gap),
                y: kpi_y,
                w: kpi_w,
                label: "WORST DOWNLOAD",
                value: &format_bytes(worst.analysis.total_bytes_downloaded),
                sub: &format!(
                    "{} reqs · {:.1}% pruned",
                    worst.analysis.http_request_count, worst.analysis.row_group_pruning_pct
                ),
                color: p.bad,
            },
        );
        draw_kpi(
            &mut svg,
            &p,
            KpiBox {
                x: 28 + 2 * (kpi_w + kpi_gap),
                y: kpi_y,
                w: kpi_w,
                label: "EGRESS SPREAD",
                value: &format!("{ratio:.1}x"),
                sub: &format!(
                    "~{} ms vs ~{} ms S3 RTT",
                    best.analysis.projected_s3_rtt_ms, worst.analysis.projected_s3_rtt_ms
                ),
                color: p.accent,
            },
        );
        let total_rows: u64 = best.files.iter().map(|f| f.num_rows).sum();
        let file_note = if best.files.len() > 1 {
            format!(" · {} files", best.files.len())
        } else {
            String::new()
        };
        draw_kpi(
            &mut svg,
            &p,
            KpiBox {
                x: 28 + 3 * (kpi_w + kpi_gap),
                y: kpi_y,
                w: kpi_w,
                label: "DATASET LAYOUT",
                value: &dataset_sz,
                sub: &format!(
                    "{total_rgs} RGs · {} rows{file_note}",
                    format_thousands(total_rows)
                ),
                color: p.text,
            },
        );
    } else {
        let r = &reports[0];
        let a = &r.analysis;
        let ov_color = if a.overlap_pct > 5.0 { p.warn } else { p.good };
        let sub_dl = if let Some(lh) = &a.lakehouse {
            if lh.metadata_request_count > 0 {
                format!(
                    "{:.2}% · {} ({} meta reqs)",
                    a.dataset_coverage_pct,
                    lh.format.label(),
                    lh.metadata_request_count
                )
            } else {
                format!(
                    "{:.2}% · {}/{} files touched",
                    a.dataset_coverage_pct, lh.data_files_touched, lh.data_files_total
                )
            }
        } else {
            format!(
                "{:.2}% of {}",
                a.dataset_coverage_pct,
                format_bytes(a.total_file_bytes)
            )
        };
        draw_kpi(
            &mut svg,
            &p,
            KpiBox {
                x: 28,
                y: kpi_y,
                w: kpi_w,
                label: "DOWNLOADED",
                value: &format_bytes(a.total_bytes_downloaded),
                sub: &sub_dl,
                color: p.accent,
            },
        );
        draw_kpi(
            &mut svg,
            &p,
            KpiBox {
                x: 28 + (kpi_w + kpi_gap),
                y: kpi_y,
                w: kpi_w,
                label: "HTTP REQUESTS",
                value: &format!("{} reqs", a.http_request_count),
                sub: &format!(
                    "{} causal waves · ~{} ms S3",
                    a.serial_waves, a.projected_s3_rtt_ms
                ),
                color: p.text,
            },
        );
        draw_kpi(
            &mut svg,
            &p,
            KpiBox {
                x: 28 + 2 * (kpi_w + kpi_gap),
                y: kpi_y,
                w: kpi_w,
                label: "ROW-GROUP PRUNING",
                value: &format!("{:.1}%", a.row_group_pruning_pct),
                sub: &format!(
                    "{}/{} row groups touched",
                    a.row_groups_touched, a.total_row_groups
                ),
                color: p.good,
            },
        );
        draw_kpi(
            &mut svg,
            &p,
            KpiBox {
                x: 28 + 3 * (kpi_w + kpi_gap),
                y: kpi_y,
                w: kpi_w,
                label: "OVERLAP / WASTE",
                value: &format!("{:.2}%", a.overlap_pct),
                sub: &format!("{} redundant bytes", format_bytes(a.overlap_bytes)),
                color: ov_color,
            },
        );
    }

    // Heatmap panel
    let panel_y = header_h + 12;
    let panel_w = width - 56;
    svg.push_str(&format!(
        r##"<rect x="28" y="{panel_y}" width="{panel_w}" height="{heatmap_h}" rx="10" fill="{panel}" stroke="{border}" stroke-width="1"/>
"##,
        panel = p.panel,
        border = p.border
    ));

    let bar_x = 250_usize;
    let bar_w = 456_usize;
    let total_rgs = reports[0].analysis.total_row_groups;

    if is_compare {
        let focus_col = crate::report::terminal::pick_focus_column(reports)
            .unwrap_or_else(|| "event_date".into());

        svg.push_str(&format!(
            r##"<text x="44" y="{y}" class="sans" font-size="13" font-weight="700" fill="{text}">Row-Group Access Map — Column <tspan class="mono" fill="{accent}">{col}</tspan></text>
<text x="{mx}" y="{y}" class="sans" font-size="11" fill="{muted}" text-anchor="end">Downloaded · Reqs · Pruned</text>
"##,
            y = panel_y + 27,
            mx = width - 44,
            text = p.text,
            accent = p.accent,
            muted = p.muted,
            col = escape_xml(&focus_col)
        ));

        draw_rg_axis(&mut svg, &p, bar_x, panel_y + 46, bar_w, total_rgs);

        for (idx, r) in reports.iter().enumerate() {
            let ry = panel_y + 58 + idx * row_h;
            let cov = r
                .analysis
                .files
                .first()
                .and_then(|f| f.columns.iter().find(|c| c.column_name == focus_col))
                .map(|c| c.row_group_coverage.as_slice())
                .unwrap_or(&[]);

            if idx % 2 == 1 {
                svg.push_str(&format!(
                    r##"<rect x="36" y="{bg_y}" width="{bg_w}" height="{row_h}" rx="6" fill="{alt}" opacity="0.55"/>"##,
                    bg_y = ry - 6,
                    bg_w = panel_w - 16,
                    alt = p.panel_alt,
                ));
            }
            svg.push_str(&format!(
                r##"<text x="44" y="{ty}" class="mono" font-size="12" font-weight="600" fill="{text}">{lbl}</text>"##,
                ty = ry + 15,
                text = p.text,
                lbl = escape_xml(&truncate_str(&r.display_label(), 24))
            ));
            draw_heatmap_cells(&mut svg, &p, bar_x, ry, bar_w, 22, cov);
            svg.push_str(&format!(
                r##"<text x="{mx}" y="{ty}" class="mono" font-size="11.5" fill="{muted}" text-anchor="end">{sz} · {reqs} req · {pr:.0}%</text>"##,
                mx = width - 44,
                ty = ry + 15,
                muted = p.muted,
                sz = format_bytes(r.analysis.total_bytes_downloaded),
                reqs = r.analysis.http_request_count,
                pr = r.analysis.row_group_pruning_pct,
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
            r##"<text x="44" y="{y}" class="sans" font-size="13" font-weight="700" fill="{text}">Column × Row-Group Access Heatmap — <tspan class="mono" fill="{accent}">{fname}</tspan></text>
<text x="{mx}" y="{y}" class="sans" font-size="11" fill="{muted}" text-anchor="end">Downloaded · Coverage</text>
"##,
            y = panel_y + 27,
            mx = width - 44,
            text = p.text,
            accent = p.accent,
            muted = p.muted,
            fname = escape_xml(fname)
        ));

        draw_rg_axis(&mut svg, &p, bar_x, panel_y + 46, bar_w, total_rgs);

        if let Some(fa) = r.analysis.files.first() {
            for (idx, col) in fa.columns.iter().take(8).enumerate() {
                let ry = panel_y + 58 + idx * row_h;
                if idx % 2 == 1 {
                    svg.push_str(&format!(
                        r##"<rect x="36" y="{bg_y}" width="{bg_w}" height="{row_h}" rx="6" fill="{alt}" opacity="0.55"/>"##,
                        bg_y = ry - 6,
                        bg_w = panel_w - 16,
                        alt = p.panel_alt,
                    ));
                }
                svg.push_str(&format!(
                    r##"<text x="44" y="{ty}" class="mono" font-size="12" font-weight="600" fill="{text}">{lbl}</text>"##,
                    ty = ry + 15,
                    text = p.text,
                    lbl = escape_xml(&truncate_str(&col.column_name, 24))
                ));
                draw_heatmap_cells(&mut svg, &p, bar_x, ry, bar_w, 22, &col.row_group_coverage);
                svg.push_str(&format!(
                    r##"<text x="{mx}" y="{ty}" class="mono" font-size="11.5" fill="{muted}" text-anchor="end">{sz} ({pct:.0}%)</text>"##,
                    mx = width - 44,
                    ty = ry + 15,
                    muted = p.muted,
                    sz = format_bytes(col.bytes_downloaded),
                    pct = col.coverage_pct
                ));
            }
        }
    }

    // Structural Byte Breakdown panel (best/primary run)
    let bd_y = panel_y + heatmap_h + 10;
    let bd_report = if is_compare {
        reports
            .iter()
            .min_by_key(|r| r.analysis.total_bytes_downloaded)
            .unwrap()
    } else {
        &reports[0]
    };
    draw_category_breakdown(&mut svg, &p, 28, bd_y, panel_w, bd_report);

    // Footer legend + provenance stamp
    let fy = height - 18;
    let first = &reports[0];
    svg.push_str(&format!(
        r##"<rect x="28" y="{ly}" width="10" height="10" rx="2" fill="{c0}"/>
<text x="43" y="{fy}" class="sans" font-size="11" fill="{muted}">0%</text>
<rect x="72" y="{ly}" width="10" height="10" rx="2" fill="{c1}"/>
<text x="87" y="{fy}" class="sans" font-size="11" fill="{muted}">1–35%</text>
<rect x="134" y="{ly}" width="10" height="10" rx="2" fill="{c2}"/>
<text x="149" y="{fy}" class="sans" font-size="11" fill="{muted}">36–75%</text>
<rect x="204" y="{ly}" width="10" height="10" rx="2" fill="{c3}"/>
<text x="219" y="{fy}" class="sans" font-size="11" fill="{muted}">76–100%</text>
<text x="{mx}" y="{fy}" class="mono" font-size="11" fill="{muted}" text-anchor="end">parqscope v{ver} · {os}/{arch} · trace {tid}</text>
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
    sub: &'a str,
    color: &'a str,
}

fn draw_kpi(svg: &mut String, p: &Palette, kpi: KpiBox<'_>) {
    svg.push_str(&format!(
        r##"<rect x="{x}" y="{y}" width="{w}" height="56" rx="8" fill="{panel}" stroke="{border}" stroke-width="1"/>
<rect x="{x}" y="{y}" width="3" height="56" rx="1.5" fill="{val_color}"/>
<text x="{tx}" y="{ly}" class="sans" font-size="9.5" font-weight="700" letter-spacing="0.6" fill="{muted}">{label}</text>
<text x="{tx}" y="{vy}" class="mono" font-size="15.5" font-weight="700" fill="{val_color}">{value}</text>
<text x="{tx}" y="{sy}" class="mono" font-size="10" fill="{muted}">{sub}</text>
"##,
        x = kpi.x,
        y = kpi.y,
        w = kpi.w,
        panel = p.panel,
        border = p.border,
        muted = p.muted,
        tx = kpi.x + 12,
        ly = kpi.y + 15,
        vy = kpi.y + 34,
        sy = kpi.y + 49,
        val_color = kpi.color,
        label = escape_xml(kpi.label),
        value = escape_xml(kpi.value),
        sub = escape_xml(kpi.sub),
    ));
}

fn draw_rg_axis(svg: &mut String, p: &Palette, x: usize, y: usize, w: usize, total_rgs: usize) {
    if total_rgs == 0 {
        return;
    }
    let n = total_rgs.clamp(1, 64);
    let gap = 2_usize;
    let cell_w = ((w.saturating_sub(gap * (n.saturating_sub(1)))) / n).max(3);
    let actual_w = n * cell_w + gap * n.saturating_sub(1);
    let last = total_rgs.saturating_sub(1);
    let mid = last / 2;
    svg.push_str(&format!(
        r##"<text x="{x}" y="{y}" class="mono" font-size="9.5" fill="{muted}">RG 0</text>
<text x="{mx}" y="{y}" class="mono" font-size="9.5" fill="{muted}" text-anchor="middle">RG {mid}</text>
<text x="{ex}" y="{y}" class="mono" font-size="9.5" fill="{muted}" text-anchor="end">RG {last}</text>
"##,
        mx = x + actual_w / 2,
        ex = x + actual_w,
        muted = p.muted
    ));
}

fn draw_category_breakdown(
    svg: &mut String,
    p: &Palette,
    x: usize,
    y: usize,
    w: usize,
    report: &TraceReport,
) {
    let b = &report.analysis.category_breakdown;
    let total = b.total().max(1);
    let other = b.header_bytes + b.bloom_filter_bytes + b.padding_bytes + b.out_of_bounds_bytes;
    let segs: [(&str, u64, &str); 5] = [
        ("Data", b.data_page_bytes, p.cat_data),
        ("Dict", b.dictionary_bytes, p.cat_dict),
        ("PageIdx", b.page_index_bytes, p.cat_index),
        ("Footer", b.footer_bytes, p.cat_footer),
        ("Other", other, p.cat_other),
    ];

    svg.push_str(&format!(
        r##"<rect x="{x}" y="{y}" width="{w}" height="52" rx="10" fill="{panel}" stroke="{border}" stroke-width="1"/>
<text x="{tx}" y="{ty}" class="sans" font-size="11.5" font-weight="600" fill="{text}">Byte Conservation Breakdown — <tspan class="mono" fill="{accent}">{lbl}</tspan></text>
"##,
        panel = p.panel,
        border = p.border,
        tx = x + 16,
        ty = y + 20,
        text = p.text,
        accent = p.accent,
        lbl = escape_xml(&truncate_str(&report.display_label(), 28)),
    ));

    // Inline summary legend on top right
    let legend_str = format!(
        "Data {} · Dict {} · PageIdx {} · Footer {}",
        format_bytes(b.data_page_bytes),
        format_bytes(b.dictionary_bytes),
        format_bytes(b.page_index_bytes),
        format_bytes(b.footer_bytes),
    );
    svg.push_str(&format!(
        r##"<text x="{lx}" y="{ty}" class="mono" font-size="10.5" fill="{muted}" text-anchor="end">{legend}</text>
"##,
        lx = x + w - 16,
        ty = y + 20,
        muted = p.muted,
        legend = escape_xml(&legend_str),
    ));

    // Stacked bar
    let bx = x + 16;
    let by = y + 30;
    let bw = w - 32;
    svg.push_str(&format!(
        r##"<rect x="{bx}" y="{by}" width="{bw}" height="10" rx="5" fill="{empty}"/>"##,
        empty = p.cell_empty
    ));
    let mut cursor = bx;
    for (_, bytes, color) in segs {
        if bytes == 0 {
            continue;
        }
        let seg_w = (((bytes as f64 / total as f64) * bw as f64).round() as usize)
            .max(3)
            .min((bx + bw).saturating_sub(cursor));
        if seg_w == 0 {
            continue;
        }
        svg.push_str(&format!(
            r##"<rect x="{cursor}" y="{by}" width="{seg_w}" height="10" rx="2" fill="{color}"/>"##
        ));
        cursor += seg_w;
    }
    svg.push('\n');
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
            r##"<rect x="{cx}" y="{y}" width="{cell_w}" height="{h}" rx="3" fill="{fill}"/>"##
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

fn format_thousands(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, ch) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            out.push(',');
        }
        out.push(ch);
    }
    out.chars().rev().collect()
}
