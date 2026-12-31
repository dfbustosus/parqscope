//! Ratatui frame rendering for Heatmap, ByteMap, Waterfall, Diagnostics, and Diff views.

use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Borders, Cell, Paragraph, Row, Table, Tabs, Wrap};
use ratatui::Frame;

use crate::analyze::DiagnosticSeverity;
use crate::parquet_map::RegionKind;
use crate::report::format_bytes;
use crate::trace::TraceReport;
use crate::tui::palette::{self, coverage_color};
use crate::tui::state::{s3_internet_monthly_usd, TuiState, TuiTab};

const DEFAULT_QPD: f64 = 10_000.0;

/// Renders the entire TUI screen for `state`.
pub fn draw(frame: &mut Frame<'_>, state: &TuiState) {
    let area = frame.area();
    frame.render_widget(
        Block::default().style(Style::default().bg(palette::BG).fg(palette::TEXT)),
        area,
    );

    let outer = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(4),
            Constraint::Length(3),
            Constraint::Min(8),
            Constraint::Length(2),
        ])
        .split(area);

    draw_header(frame, outer[0], state);
    draw_tabs(frame, outer[1], state);

    match state.tab {
        TuiTab::Heatmap => draw_heatmap(frame, outer[2], state),
        TuiTab::ByteMap => draw_byte_map(frame, outer[2], state),
        TuiTab::Waterfall => draw_waterfall(frame, outer[2], state),
        TuiTab::Diagnostics => draw_diagnostics(frame, outer[2], state),
        TuiTab::Diff => draw_diff(frame, outer[2], state),
    }

    draw_footer(frame, outer[3], state);
}

fn styled_block(title: impl Into<String>) -> Block<'static> {
    Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(Style::default().fg(palette::BORDER))
        .style(Style::default().bg(palette::BG).fg(palette::TEXT))
        .title(Span::styled(
            title.into(),
            Style::default()
                .fg(palette::ACCENT)
                .add_modifier(Modifier::BOLD),
        ))
}

fn causal_waves(report: &TraceReport) -> u64 {
    let a = &report.analysis;
    if a.serial_waves > 0 {
        a.serial_waves as u64
    } else if a.http_request_count == 0 {
        0
    } else {
        let max_conc = a.files.first().map_or(1, |f| f.max_concurrency).max(1);
        (a.http_request_count as f64 / max_conc as f64).ceil() as u64
    }
}

fn draw_header(frame: &mut Frame<'_>, area: Rect, state: &TuiState) {
    let report = state.current();
    let a = &report.analysis;
    let sim_waves = causal_waves(report);
    let sim_rtt_total = sim_waves.saturating_mul(state.sim_rtt_ms);
    let compact = area.width < 104;

    let label_max = if compact { 20 } else { 32 };
    let trace_badge = if state.reports.len() > 1 {
        format!(
            " [{}/{} {}]",
            state.active_trace + 1,
            state.reports.len(),
            truncate(&report.display_label(), label_max)
        )
    } else {
        format!(" [{}]", truncate(&report.display_label(), label_max))
    };

    let file_badge = if report.analysis.files.len() > 1 {
        let idx = state
            .active_file
            .min(report.analysis.files.len().saturating_sub(1));
        let fname = report
            .analysis
            .files
            .get(idx)
            .map_or("", |f| f.file_name.as_str());
        format!(
            "  File {}/{}: {}",
            idx + 1,
            report.analysis.files.len(),
            truncate(fname, if compact { 18 } else { 30 })
        )
    } else {
        String::new()
    };

    let lh_badge = a
        .lakehouse
        .as_ref()
        .map(|lh| {
            if lh.metadata_request_count > 0 {
                format!(
                    "  │  {} ({} meta, {}w)",
                    lh.format.label(),
                    lh.metadata_request_count,
                    lh.metadata_waves
                )
            } else {
                format!(
                    "  │  {} ({}/{} files)",
                    lh.format.label(),
                    lh.data_files_touched,
                    lh.data_files_total
                )
            }
        })
        .unwrap_or_default();

    let line1 = Line::from(vec![
        Span::styled("▌", Style::default().fg(palette::ACCENT)),
        Span::styled("▌", Style::default().fg(palette::GREEN)),
        Span::styled("▌ ", Style::default().fg(palette::TEAL)),
        Span::styled(
            "parqscope",
            Style::default()
                .fg(palette::ACCENT)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled(trace_badge, Style::default().fg(palette::TEXT)),
        Span::styled(file_badge, Style::default().fg(palette::TEAL)),
        Span::styled(lh_badge, Style::default().fg(palette::MAUVE)),
    ]);

    let ov_style = if a.overlap_pct > 5.0 {
        Style::default().fg(palette::YELLOW)
    } else {
        Style::default().fg(palette::GREEN)
    };
    let prune_style = if a.row_group_pruning_pct >= 50.0 {
        Style::default().fg(palette::GREEN)
    } else if a.row_group_pruning_pct >= 15.0 {
        Style::default().fg(palette::YELLOW)
    } else {
        Style::default().fg(palette::RED)
    };

    let sep = if compact { " │ " } else { "  │  " };
    let line2 = if compact {
        Line::from(vec![
            Span::styled("DL: ", Style::default().fg(palette::MUTED)),
            Span::styled(
                format_bytes(a.total_bytes_downloaded),
                Style::default()
                    .fg(palette::ACCENT)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(sep, Style::default().fg(palette::BORDER)),
            Span::styled("Reqs: ", Style::default().fg(palette::MUTED)),
            Span::styled(
                a.http_request_count.to_string(),
                Style::default().fg(palette::TEXT),
            ),
            Span::styled(sep, Style::default().fg(palette::BORDER)),
            Span::styled("Prune: ", Style::default().fg(palette::MUTED)),
            Span::styled(format!("{:.1}%", a.row_group_pruning_pct), prune_style),
            Span::styled(sep, Style::default().fg(palette::BORDER)),
            Span::styled("Ov: ", Style::default().fg(palette::MUTED)),
            Span::styled(format!("{:.1}%", a.overlap_pct), ov_style),
            Span::styled(sep, Style::default().fg(palette::BORDER)),
            Span::styled(
                format!("~{sim_rtt_total}ms ({sim_waves}w)"),
                Style::default().fg(palette::YELLOW),
            ),
        ])
    } else {
        Line::from(vec![
            Span::styled("Downloaded: ", Style::default().fg(palette::MUTED)),
            Span::styled(
                format_bytes(a.total_bytes_downloaded),
                Style::default()
                    .fg(palette::ACCENT)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(sep, Style::default().fg(palette::BORDER)),
            Span::styled("Reqs: ", Style::default().fg(palette::MUTED)),
            Span::styled(
                a.http_request_count.to_string(),
                Style::default().fg(palette::TEXT),
            ),
            Span::styled(sep, Style::default().fg(palette::BORDER)),
            Span::styled("Pruned: ", Style::default().fg(palette::MUTED)),
            Span::styled(
                format!(
                    "{:.1}% ({}/{})",
                    a.row_group_pruning_pct, a.row_groups_touched, a.total_row_groups
                ),
                prune_style,
            ),
            Span::styled(sep, Style::default().fg(palette::BORDER)),
            Span::styled("Overlap: ", Style::default().fg(palette::MUTED)),
            Span::styled(format!("{:.2}%", a.overlap_pct), ov_style),
            Span::styled(sep, Style::default().fg(palette::BORDER)),
            Span::styled(
                format!("Sim {}ms RTT: ", state.sim_rtt_ms),
                Style::default().fg(palette::MUTED),
            ),
            Span::styled(
                format!("~{sim_rtt_total} ms ({sim_waves}w)"),
                Style::default().fg(palette::YELLOW),
            ),
        ])
    };

    let para = Paragraph::new(vec![line1, line2])
        .block(styled_block(" Trace Summary "))
        .wrap(Wrap { trim: true });
    frame.render_widget(para, area);
}

fn draw_tabs(frame: &mut Frame<'_>, area: Rect, state: &TuiState) {
    let titles: Vec<Line<'_>> = TuiTab::ALL
        .iter()
        .map(|t| {
            let is_active = *t == state.tab;
            let style = if is_active {
                Style::default()
                    .fg(palette::ACCENT)
                    .bg(palette::SURFACE)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(palette::MUTED)
            };
            Line::from(Span::styled(format!(" {} ", t.title()), style))
        })
        .collect();

    let tabs = Tabs::new(titles)
        .select(state.tab.index())
        .divider(Span::styled("│", Style::default().fg(palette::BORDER)))
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_type(BorderType::Rounded)
                .border_style(Style::default().fg(palette::BORDER))
                .style(Style::default().bg(palette::BG)),
        )
        .highlight_style(
            Style::default()
                .fg(palette::ACCENT)
                .bg(palette::SURFACE)
                .add_modifier(Modifier::BOLD),
        );
    frame.render_widget(tabs, area);
}

fn draw_heatmap(frame: &mut Frame<'_>, area: Rect, state: &TuiState) {
    let inspector_h = if area.height < 16 { 5 } else { 6 };
    let split = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(6), Constraint::Length(inspector_h)])
        .split(area);

    let Some(fa) = state.current_file_analysis() else {
        let empty = Paragraph::new("No files recorded in trace.")
            .block(styled_block(" Column × Row-Group Heatmap "))
            .wrap(Wrap { trim: true });
        frame.render_widget(empty, area);
        return;
    };

    let inner_w = split[0].width.saturating_sub(2) as usize;
    let compact = inner_w < 92;
    let col_w = if compact { 12 } else { 18 };
    let stats_w = if compact { 20 } else { 30 };
    let max_cells = inner_w.saturating_sub(col_w + stats_w + 4).clamp(8, 48);

    let mut lines: Vec<Line<'_>> = Vec::with_capacity(fa.columns.len() + 2);
    lines.push(Line::from(vec![
        Span::styled("File: ", Style::default().fg(palette::MUTED)),
        Span::styled(
            truncate(&fa.file_name, if compact { 24 } else { 40 }),
            Style::default().fg(palette::TEAL),
        ),
        Span::styled(
            format!(
                " ({}, {} RGs) │ cell (col={}, rg={})",
                format_bytes(fa.file_size),
                fa.total_row_groups,
                state.selected_col,
                state.selected_rg
            ),
            Style::default().fg(palette::MUTED),
        ),
    ]));

    for (c_idx, col) in fa.columns.iter().enumerate() {
        let is_row = c_idx == state.selected_col;
        let marker = if is_row { "▸ " } else { "  " };
        let mut spans = vec![Span::styled(
            format!(
                "{marker}{:<width$} ",
                truncate(&col.column_name, col_w),
                width = col_w
            ),
            if is_row {
                Style::default()
                    .fg(palette::ACCENT)
                    .bg(palette::SURFACE)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(palette::TEXT)
            },
        )];

        let total_rgs = col.row_group_coverage.len();
        let display_cells = total_rgs.min(max_cells);
        for cell_idx in 0..display_cells {
            let (pct, contains_selected) = if total_rgs <= max_cells {
                let p = col.row_group_coverage.get(cell_idx).copied().unwrap_or(0);
                (p, cell_idx == state.selected_rg)
            } else {
                let start = (cell_idx * total_rgs) / max_cells;
                let end = (((cell_idx + 1) * total_rgs) / max_cells).max(start + 1);
                let peak = col
                    .row_group_coverage
                    .get(start..end.min(total_rgs))
                    .and_then(|s| s.iter().copied().max())
                    .unwrap_or(0);
                (peak, state.selected_rg >= start && state.selected_rg < end)
            };

            let ch = coverage_glyph(pct);
            let mut st = Style::default().fg(coverage_color(pct));
            if is_row && contains_selected {
                st = st
                    .bg(palette::SURFACE)
                    .add_modifier(Modifier::REVERSED | Modifier::BOLD);
            }
            spans.push(Span::styled(ch, st));
        }

        let stats_str = if compact {
            format!(
                "  {:>9} ({:>4.0}%)",
                format_bytes(col.bytes_downloaded),
                col.coverage_pct
            )
        } else {
            format!(
                "  {:>10} ({}/{} RGs, {:>5.1}%)",
                format_bytes(col.bytes_downloaded),
                col.row_groups_touched,
                col.total_row_groups,
                col.coverage_pct
            )
        };
        spans.push(Span::styled(stats_str, Style::default().fg(palette::MUTED)));
        lines.push(Line::from(spans));
    }

    let matrix = Paragraph::new(lines)
        .block(styled_block(" Column × Row-Group Heatmap "))
        .wrap(Wrap { trim: false });
    frame.render_widget(matrix, split[0]);

    let detail_lines = if let Some(file_map) = state.current_file_map() {
        if let Some(chunk) = file_map
            .chunks
            .iter()
            .find(|c| c.column_index == state.selected_col && c.row_group == state.selected_rg)
        {
            let cov = fa
                .columns
                .get(state.selected_col)
                .and_then(|c| c.row_group_coverage.get(state.selected_rg))
                .copied()
                .unwrap_or(0);
            vec![
                Line::from(vec![
                    Span::styled("Chunk: ", Style::default().fg(palette::MUTED)),
                    Span::styled(
                        &chunk.column_name,
                        Style::default()
                            .fg(palette::ACCENT)
                            .add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(
                        format!(" (RG {})  │  Coverage: ", chunk.row_group),
                        Style::default().fg(palette::MUTED),
                    ),
                    Span::styled(
                        format!("{cov}%"),
                        Style::default()
                            .fg(coverage_color(cov))
                            .add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(
                        format!(
                            "  │  [{}..{}) ({}, {}, {}p)",
                            chunk.start_offset,
                            chunk.end_offset,
                            format_bytes(chunk.compressed_bytes),
                            chunk.compression,
                            chunk.page_count
                        ),
                        Style::default().fg(palette::TEXT),
                    ),
                ]),
                Line::from(vec![
                    Span::styled("Stats: ", Style::default().fg(palette::MUTED)),
                    Span::styled(
                        format!(
                            "min={} │ max={} │ nulls={} │ order={} │ dict={} │ page_idx={} │ bloom={}",
                            chunk.min_value.as_deref().unwrap_or("-"),
                            chunk.max_value.as_deref().unwrap_or("-"),
                            chunk
                                .null_count
                                .map_or_else(|| "-".to_string(), |v| v.to_string()),
                            chunk.boundary_order.as_deref().unwrap_or("-"),
                            chunk.has_dictionary,
                            chunk.has_page_index,
                            chunk.has_bloom_filter
                        ),
                        Style::default().fg(palette::TEAL),
                    ),
                ]),
            ]
        } else {
            vec![Line::from(Span::styled(
                "Select a valid (column, row-group) cell with Arrows / hjkl.",
                Style::default().fg(palette::MUTED),
            ))]
        }
    } else {
        vec![Line::from(Span::styled(
            "No file metadata available.",
            Style::default().fg(palette::MUTED),
        ))]
    };

    let inspector = Paragraph::new(detail_lines)
        .block(styled_block(" Selected Chunk Inspector "))
        .wrap(Wrap { trim: true });
    frame.render_widget(inspector, split[1]);
}

fn draw_byte_map(frame: &mut Frame<'_>, area: Rect, state: &TuiState) {
    let report = state.current();
    let b = &report.analysis.category_breakdown;
    let inner_w = area.width.saturating_sub(2) as usize;
    let mut lines = vec![
        Line::from(vec![
            Span::styled("Data=", Style::default().fg(palette::MUTED)),
            Span::styled(
                format_bytes(b.data_page_bytes),
                Style::default().fg(palette::ACCENT),
            ),
            Span::styled(" │ Dict=", Style::default().fg(palette::MUTED)),
            Span::styled(
                format_bytes(b.dictionary_bytes),
                Style::default().fg(palette::MAUVE),
            ),
            Span::styled(" │ Footer=", Style::default().fg(palette::MUTED)),
            Span::styled(
                format_bytes(b.footer_bytes),
                Style::default().fg(palette::YELLOW),
            ),
            Span::styled(" │ PageIdx=", Style::default().fg(palette::MUTED)),
            Span::styled(
                format_bytes(b.page_index_bytes),
                Style::default().fg(palette::TEAL),
            ),
            Span::styled(" │ Bloom=", Style::default().fg(palette::MUTED)),
            Span::styled(
                format_bytes(b.bloom_filter_bytes),
                Style::default().fg(palette::GREEN),
            ),
            Span::styled(" │ GapWaste=", Style::default().fg(palette::MUTED)),
            Span::styled(
                format_bytes(report.analysis.coalescing_gap_bytes),
                Style::default().fg(palette::RED),
            ),
        ]),
        Line::from(""),
    ];

    if let Some(map) = state.current_file_map() {
        let buckets = inner_w.saturating_sub(22).clamp(16, 64);
        let mut ruler = vec![Span::styled(
            "File Ruler [0..EOF]: ",
            Style::default().fg(palette::MUTED),
        )];
        for i in 0..buckets {
            let off = ((i as u128) * (map.file_size as u128) / (buckets as u128)) as u64;
            let reg = map.regions.iter().find(|r| off >= r.start && off < r.end);
            let (ch, color) = match reg.map(|r| r.kind) {
                Some(RegionKind::FooterMetadata | RegionKind::FooterLengthAndMagic) => {
                    ("F", palette::YELLOW)
                }
                Some(RegionKind::ColumnIndex | RegionKind::OffsetIndex) => ("I", palette::TEAL),
                Some(RegionKind::BloomFilter) => ("B", palette::GREEN),
                Some(RegionKind::DictionaryPage) => ("D", palette::MAUVE),
                Some(RegionKind::DataPage) => ("#", palette::ACCENT),
                _ => ("·", palette::BORDER),
            };
            ruler.push(Span::styled(ch, Style::default().fg(color)));
        }
        lines.push(Line::from(ruler));
        lines.push(Line::from(Span::styled(
            "Legend: #=DataPage  D=Dictionary  B=Bloom  I=PageIndex  F=Footer  ·=Header/Pad",
            Style::default().fg(palette::MUTED),
        )));
        lines.push(Line::from(""));
    }

    if let Some(fa) = state.current_file_analysis() {
        if fa.overlapping_segments.is_empty() {
            lines.push(Line::from(Span::styled(
                "Zero overlapping or duplicate byte ranges detected.",
                Style::default().fg(palette::GREEN),
            )));
        } else {
            let total_ov = fa.overlapping_segments.len();
            let clamped_scroll = state.scroll.min(total_ov.saturating_sub(1));
            lines.push(Line::from(Span::styled(
                format!("Overlapping Byte Segments ({total_ov}):"),
                Style::default()
                    .fg(palette::RED)
                    .add_modifier(Modifier::BOLD),
            )));
            for seg in fa.overlapping_segments.iter().skip(clamped_scroll).take(20) {
                lines.push(Line::from(format!(
                    "  [{}..{})  {}  fetched {}x by requests {:?}",
                    seg.start,
                    seg.end,
                    format_bytes(seg.len()),
                    seg.hit_count,
                    seg.request_seqs
                )));
            }
        }
    }

    let para = Paragraph::new(lines)
        .block(styled_block(" Parquet Byte-Offset Map & Overlaps "))
        .wrap(Wrap { trim: true });
    frame.render_widget(para, area);
}

fn draw_waterfall(frame: &mut Frame<'_>, area: Rect, state: &TuiState) {
    let report = state.current();
    let max_t = report
        .requests
        .iter()
        .map(|r| r.t_start_us.saturating_add(r.duration_us))
        .max()
        .unwrap_or(1)
        .max(1);

    let compact = area.width < 100;
    let bar_w = if compact { 12usize } else { 20usize };
    let range_w = if compact { 16usize } else { 24usize };

    let header = Row::new([
        "#",
        "Method",
        "Status",
        "Range",
        "Delivered",
        "Conn",
        "Dur ms",
        "Timeline",
    ])
    .style(
        Style::default()
            .fg(palette::ACCENT)
            .bg(palette::SURFACE)
            .add_modifier(Modifier::BOLD),
    );

    let visible_rows = area.height.saturating_sub(4).max(1) as usize;
    let max_scroll = report.requests.len().saturating_sub(visible_rows);
    let scroll = state.scroll.min(max_scroll);

    let rows: Vec<Row<'_>> = report
        .requests
        .iter()
        .skip(scroll)
        .take(visible_rows)
        .map(|r| {
            let start_col = ((r.t_start_us as u128 * bar_w as u128) / max_t as u128) as usize;
            let len_col =
                (((r.duration_us.max(1) as u128 * bar_w as u128) / max_t as u128) as usize).max(1);
            let mut bar_spans = Vec::with_capacity(bar_w);
            for i in 0..bar_w {
                if i >= start_col && i < (start_col + len_col).min(bar_w) {
                    bar_spans.push(Span::styled("█", Style::default().fg(palette::ACCENT)));
                } else {
                    bar_spans.push(Span::styled("·", Style::default().fg(palette::BORDER)));
                }
            }
            let status_style = if r.aborted || r.status >= 400 {
                Style::default().fg(palette::RED)
            } else if r.status == 200 && r.method == "GET" {
                Style::default().fg(palette::YELLOW)
            } else {
                Style::default().fg(palette::GREEN)
            };
            let range_str = truncate(r.range_header.as_deref().unwrap_or("full"), range_w);
            Row::new(vec![
                Cell::from(r.seq.to_string()).style(Style::default().fg(palette::MUTED)),
                Cell::from(r.method.clone()).style(Style::default().fg(palette::TEXT)),
                Cell::from(r.status.to_string()).style(status_style),
                Cell::from(range_str).style(Style::default().fg(palette::TEXT)),
                Cell::from(format_bytes(r.delivered_bytes))
                    .style(Style::default().fg(palette::TEAL)),
                Cell::from(r.connection_id.to_string()).style(Style::default().fg(palette::MAUVE)),
                Cell::from(format!("{:.2}", r.duration_us as f64 / 1000.0))
                    .style(Style::default().fg(palette::MUTED)),
                Cell::from(Line::from(bar_spans)),
            ])
        })
        .collect();

    let title = if report.requests.len() > visible_rows {
        let end = (scroll + visible_rows).min(report.requests.len());
        format!(
            " HTTP Request Waterfall [{}-{}/{}] (j/k scroll) ",
            scroll + 1,
            end,
            report.requests.len()
        )
    } else {
        format!(" HTTP Request Waterfall ({} reqs) ", report.requests.len())
    };

    let table = Table::new(
        rows,
        [
            Constraint::Length(4),
            Constraint::Length(6),
            Constraint::Length(6),
            Constraint::Length(range_w as u16),
            Constraint::Length(11),
            Constraint::Length(4),
            Constraint::Length(7),
            Constraint::Min(bar_w as u16),
        ],
    )
    .header(header)
    .block(styled_block(title));

    frame.render_widget(table, area);
}

fn draw_diagnostics(frame: &mut Frame<'_>, area: Rect, state: &TuiState) {
    let diags = &state.current().analysis.diagnostics;
    let mut lines = Vec::new();
    if diags.is_empty() {
        lines.push(Line::from(Span::styled(
            "No I/O pathologies detected. Parquet access looks healthy!",
            Style::default()
                .fg(palette::GREEN)
                .add_modifier(Modifier::BOLD),
        )));
    } else {
        let clamped_scroll = state.scroll.min(diags.len().saturating_sub(1));
        for d in diags.iter().skip(clamped_scroll) {
            let (badge, color) = match d.severity {
                DiagnosticSeverity::Critical => ("CRITICAL", palette::RED),
                DiagnosticSeverity::Warning => ("WARNING ", palette::YELLOW),
                DiagnosticSeverity::Info => ("INFO    ", palette::ACCENT),
            };
            lines.push(Line::from(vec![
                Span::styled(
                    format!("[{badge}] {} — ", d.code),
                    Style::default().fg(color).add_modifier(Modifier::BOLD),
                ),
                Span::styled(
                    &d.title,
                    Style::default()
                        .fg(palette::TEXT)
                        .add_modifier(Modifier::BOLD),
                ),
            ]));
            lines.push(Line::from(Span::styled(
                format!("  {}", d.detail),
                Style::default().fg(palette::TEXT),
            )));
            lines.push(Line::from(Span::styled(
                format!("  Remediation: {}", d.remediation),
                Style::default().fg(palette::GREEN),
            )));
            lines.push(Line::from(""));
        }
    }
    let para = Paragraph::new(lines)
        .block(styled_block(" Automated I/O Diagnostics (j/k scroll) "))
        .wrap(Wrap { trim: true });
    frame.render_widget(para, area);
}

fn draw_diff(frame: &mut Frame<'_>, area: Rect, state: &TuiState) {
    let Some(diff) = &state.diff else {
        let p = Paragraph::new(
            "Load two or more traces (`parqscope view base.json cand.json` or `parqscope demo --tui`) to compare engines side by side.",
        )
        .block(styled_block(" Trace Comparison Diff "))
        .wrap(Wrap { trim: true });
        frame.render_widget(p, area);
        return;
    };

    let ranked = state.ranked_trace_indices();
    let desired_rank_h = (ranked.len() as u16).saturating_add(3);
    let max_rank_h = (area.height / 2).max(5);
    let rank_h = desired_rank_h
        .min(max_rank_h)
        .min(area.height.saturating_sub(4));

    let split = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(rank_h), Constraint::Min(4)])
        .split(area);

    draw_ranking_strip(frame, split[0], state, &ranked);
    draw_diff_detail(frame, split[1], state, diff);
}

fn draw_ranking_strip(frame: &mut Frame<'_>, area: Rect, state: &TuiState, ranked: &[usize]) {
    let best_rep = ranked.first().and_then(|&i| state.reports.get(i));
    let worst_rep = ranked.last().and_then(|&i| state.reports.get(i));

    let (spread, worst_mo, best_mo) = match (best_rep, worst_rep) {
        (Some(best), Some(worst)) => {
            let b_bytes = best.analysis.total_bytes_downloaded;
            let w_bytes = worst.analysis.total_bytes_downloaded;
            let ratio = if b_bytes > 0 {
                w_bytes as f64 / b_bytes as f64
            } else {
                1.0
            };
            let w_mo =
                s3_internet_monthly_usd(w_bytes, worst.analysis.http_request_count, DEFAULT_QPD);
            let b_mo =
                s3_internet_monthly_usd(b_bytes, best.analysis.http_request_count, DEFAULT_QPD);
            (ratio, w_mo, b_mo)
        }
        _ => (1.0, 0.0, 0.0),
    };

    let compact = area.width < 94;
    let title = if compact {
        format!(" Ranking · {spread:.1}x spread · S3 10k/d: ${worst_mo:.2}→${best_mo:.2}/mo ")
    } else {
        format!(
            " Engine Ranking · {spread:.1}x spread · S3 Internet @ 10k q/day: ${worst_mo:.2}/mo -> ${best_mo:.2}/mo "
        )
    };

    let header = Row::new([
        "#",
        "Engine / Trace",
        "Downloaded",
        "Reqs",
        "Waves",
        "Pruned",
        "Overlap",
    ])
    .style(
        Style::default()
            .fg(palette::ACCENT)
            .bg(palette::SURFACE)
            .add_modifier(Modifier::BOLD),
    );

    let max_visible = area.height.saturating_sub(3) as usize;
    let label_max: usize = if compact { 20 } else { 32 };
    let last_rank = ranked.len().saturating_sub(1);

    let rows: Vec<Row<'_>> = ranked
        .iter()
        .enumerate()
        .take(max_visible)
        .filter_map(|(rank_idx, &trace_idx)| {
            let rep = state.reports.get(trace_idx)?;
            let a = &rep.analysis;
            let waves = causal_waves(rep);
            let role_tag = if trace_idx == state.baseline_idx && trace_idx == state.candidate_idx {
                " [B=C]"
            } else if trace_idx == state.baseline_idx {
                " [B]"
            } else if trace_idx == state.candidate_idx {
                " [C]"
            } else {
                ""
            };
            let label = format!(
                "{}{role_tag}",
                truncate(
                    &rep.display_label(),
                    label_max.saturating_sub(role_tag.len())
                )
            );
            let rank_style = if rank_idx == 0 {
                Style::default()
                    .fg(palette::GREEN)
                    .add_modifier(Modifier::BOLD)
            } else if rank_idx == last_rank && ranked.len() > 1 {
                Style::default().fg(palette::RED)
            } else {
                Style::default().fg(palette::MUTED)
            };
            let bytes_style = if rank_idx == 0 {
                Style::default()
                    .fg(palette::GREEN)
                    .add_modifier(Modifier::BOLD)
            } else if rank_idx == last_rank && ranked.len() > 1 {
                Style::default().fg(palette::RED)
            } else {
                Style::default().fg(palette::ACCENT)
            };
            let row_style = if trace_idx == state.baseline_idx || trace_idx == state.candidate_idx {
                Style::default().bg(palette::SURFACE)
            } else {
                Style::default()
            };
            let label_style = if trace_idx == state.baseline_idx {
                Style::default()
                    .fg(palette::MAUVE)
                    .add_modifier(Modifier::BOLD)
            } else if trace_idx == state.candidate_idx {
                Style::default()
                    .fg(palette::TEAL)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(palette::TEXT)
            };
            let ov_style = if a.overlap_pct > 5.0 {
                Style::default().fg(palette::YELLOW)
            } else {
                Style::default().fg(palette::GREEN)
            };

            Some(
                Row::new(vec![
                    Cell::from(format!("#{}", rank_idx + 1)).style(rank_style),
                    Cell::from(label).style(label_style),
                    Cell::from(format_bytes(a.total_bytes_downloaded)).style(bytes_style),
                    Cell::from(a.http_request_count.to_string())
                        .style(Style::default().fg(palette::TEXT)),
                    Cell::from(format!("{waves}w")).style(Style::default().fg(palette::YELLOW)),
                    Cell::from(format!("{:.1}%", a.row_group_pruning_pct))
                        .style(Style::default().fg(palette::GREEN)),
                    Cell::from(format!("{:.1}%", a.overlap_pct)).style(ov_style),
                ])
                .style(row_style),
            )
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Length(3),
            Constraint::Min(18),
            Constraint::Length(12),
            Constraint::Length(6),
            Constraint::Length(6),
            Constraint::Length(8),
            Constraint::Length(8),
        ],
    )
    .header(header)
    .block(styled_block(title));

    frame.render_widget(table, area);
}

fn draw_diff_detail(
    frame: &mut Frame<'_>,
    area: Rect,
    state: &TuiState,
    diff: &crate::analyze::TraceDiff,
) {
    let inner_w = area.width.saturating_sub(2) as usize;
    let inner_h = area.height.saturating_sub(2).max(1) as usize;
    let compact = inner_w < 96;

    let bytes_style = if diff.candidate_bytes < diff.baseline_bytes {
        Style::default()
            .fg(palette::GREEN)
            .add_modifier(Modifier::BOLD)
    } else if diff.candidate_bytes > diff.baseline_bytes {
        Style::default()
            .fg(palette::RED)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default().fg(palette::TEXT)
    };

    let reqs_style = if diff.candidate_requests < diff.baseline_requests {
        Style::default().fg(palette::GREEN)
    } else if diff.candidate_requests > diff.baseline_requests {
        Style::default().fg(palette::RED)
    } else {
        Style::default().fg(palette::TEXT)
    };

    let prune_style = if diff.pruning_pct_delta > 0.0 {
        Style::default().fg(palette::GREEN)
    } else if diff.pruning_pct_delta < 0.0 {
        Style::default().fg(palette::RED)
    } else {
        Style::default().fg(palette::MUTED)
    };

    let base_mo = s3_internet_monthly_usd(diff.baseline_bytes, diff.baseline_requests, DEFAULT_QPD);
    let cand_mo =
        s3_internet_monthly_usd(diff.candidate_bytes, diff.candidate_requests, DEFAULT_QPD);
    let cost_style = if cand_mo < base_mo {
        Style::default()
            .fg(palette::GREEN)
            .add_modifier(Modifier::BOLD)
    } else if cand_mo > base_mo {
        Style::default().fg(palette::RED)
    } else {
        Style::default().fg(palette::MUTED)
    };

    let mut parity_spans = Vec::new();
    if let Some(matches) = diff.results_match {
        parity_spans.push(Span::styled(
            "  │  Parity: ",
            Style::default().fg(palette::MUTED),
        ));
        if matches {
            parity_spans.push(Span::styled(
                "IDENTICAL",
                Style::default()
                    .fg(palette::GREEN)
                    .add_modifier(Modifier::BOLD),
            ));
        } else {
            parity_spans.push(Span::styled(
                "MISMATCH",
                Style::default()
                    .fg(palette::RED)
                    .add_modifier(Modifier::BOLD),
            ));
        }
    }

    let mut line_pair = vec![
        Span::styled("Base [b]: ", Style::default().fg(palette::MUTED)),
        Span::styled(
            truncate(&diff.baseline_label, if compact { 20 } else { 32 }),
            Style::default()
                .fg(palette::MAUVE)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled("  ->  Cand [c]: ", Style::default().fg(palette::MUTED)),
        Span::styled(
            truncate(&diff.candidate_label, if compact { 20 } else { 32 }),
            Style::default()
                .fg(palette::TEAL)
                .add_modifier(Modifier::BOLD),
        ),
    ];
    line_pair.extend(parity_spans);

    let mut lines = vec![
        Line::from(line_pair),
        Line::from(vec![
            Span::styled("Bytes: ", Style::default().fg(palette::MUTED)),
            Span::styled(
                format!(
                    "{} -> {} ({:+.1}%, {:.2}x)",
                    format_bytes(diff.baseline_bytes),
                    format_bytes(diff.candidate_bytes),
                    diff.bytes_change_pct,
                    diff.bytes_ratio
                ),
                bytes_style,
            ),
            Span::styled("  │  Reqs: ", Style::default().fg(palette::MUTED)),
            Span::styled(
                format!(
                    "{} -> {} ({:+})",
                    diff.baseline_requests, diff.candidate_requests, diff.requests_delta
                ),
                reqs_style,
            ),
        ]),
        Line::from(vec![
            Span::styled("Pruning: ", Style::default().fg(palette::MUTED)),
            Span::styled(
                format!(
                    "{:.1}% -> {:.1}% ({:+.1} pp)",
                    diff.baseline_pruning_pct, diff.candidate_pruning_pct, diff.pruning_pct_delta
                ),
                prune_style,
            ),
            Span::styled("  │  S3 @ 10k/d: ", Style::default().fg(palette::MUTED)),
            Span::styled(format!("${base_mo:.2} -> ${cand_mo:.2}/mo"), cost_style),
        ]),
        Line::from(Span::styled(
            "Per-Column Row-Group X-Ray (Baseline vs Candidate):",
            Style::default()
                .fg(palette::ACCENT)
                .add_modifier(Modifier::BOLD),
        )),
    ];

    let col_w = if compact { 11usize } else { 15usize };
    let bar_w = if inner_w >= 100 {
        ((inner_w.saturating_sub(col_w + 54)) / 2).clamp(10, 18)
    } else if inner_w >= 72 {
        ((inner_w.saturating_sub(col_w + 34)) / 2).clamp(6, 12)
    } else {
        6
    };

    let active_cols: Vec<_> = diff
        .columns
        .iter()
        .filter(|c| c.baseline_bytes > 0 || c.candidate_bytes > 0)
        .collect();
    let display_cols: Vec<_> = if active_cols.is_empty() {
        diff.columns.iter().collect()
    } else {
        active_cols
    };

    for col in display_cols {
        let delta_style = if col.candidate_bytes < col.baseline_bytes {
            Style::default().fg(palette::GREEN)
        } else if col.candidate_bytes > col.baseline_bytes {
            Style::default().fg(palette::RED)
        } else {
            Style::default().fg(palette::MUTED)
        };

        let mut spans = Vec::new();
        spans.push(Span::styled(
            format!("  {:<w$} ", truncate(&col.column_name, col_w), w = col_w),
            Style::default().fg(palette::TEXT),
        ));
        spans.push(Span::styled(
            format!("{:>10} ", format_bytes(col.baseline_bytes)),
            Style::default().fg(palette::MAUVE),
        ));
        spans.extend(render_colored_bitmap_spans(&col.baseline_bitmap, bar_w));
        spans.push(Span::styled(" │ ", Style::default().fg(palette::BORDER)));
        spans.push(Span::styled(
            format!("{:>10} ", format_bytes(col.candidate_bytes)),
            delta_style,
        ));
        spans.extend(render_colored_bitmap_spans(&col.candidate_bitmap, bar_w));
        if !compact {
            let signed = if col.bytes_delta == 0 {
                "0 B".to_string()
            } else if col.bytes_delta > 0 {
                format!("+{}", format_bytes(col.bytes_delta.unsigned_abs()))
            } else {
                format!("-{}", format_bytes(col.bytes_delta.unsigned_abs()))
            };
            spans.push(Span::styled(format!("  {signed:>11}"), delta_style));
        }
        lines.push(Line::from(spans));
    }

    let total_lines = lines.len();
    let max_scroll = total_lines.saturating_sub(inner_h);
    let scroll = state.scroll.min(max_scroll);
    let visible: Vec<Line<'_>> = lines.into_iter().skip(scroll).collect();

    let scroll_badge = if total_lines > inner_h {
        let end = (scroll + inner_h).min(total_lines);
        format!(" [{}-{}/{}]", scroll + 1, end, total_lines)
    } else {
        String::new()
    };
    let title = format!(
        " Side-by-Side Diff [b:#{} -> c:#{}]{scroll_badge} (b/c pair · j/k scroll) ",
        state.baseline_idx + 1,
        state.candidate_idx + 1
    );

    let para = Paragraph::new(visible)
        .block(styled_block(title))
        .wrap(Wrap { trim: true });
    frame.render_widget(para, area);
}

fn render_colored_bitmap_spans(coverage: &[u8], max_width: usize) -> Vec<Span<'static>> {
    if max_width == 0 {
        return Vec::new();
    }
    if coverage.is_empty() {
        return vec![Span::styled(
            "·".repeat(max_width),
            Style::default().fg(palette::BORDER),
        )];
    }
    let width = coverage.len().min(max_width);
    let mut out = Vec::with_capacity(width);
    for i in 0..width {
        let pct = if coverage.len() <= max_width {
            coverage.get(i).copied().unwrap_or(0)
        } else {
            let start = (i * coverage.len()) / width;
            let end = (((i + 1) * coverage.len()) / width).max(start + 1);
            coverage
                .get(start..end.min(coverage.len()))
                .and_then(|s| s.iter().copied().max())
                .unwrap_or(0)
        };
        out.push(Span::styled(
            coverage_glyph(pct),
            Style::default().fg(coverage_color(pct)),
        ));
    }
    out
}

const fn coverage_glyph(pct: u8) -> &'static str {
    match pct {
        0 => "·",
        1..=25 => "░",
        26..=60 => "▒",
        61..=90 => "▓",
        _ => "█",
    }
}

fn draw_footer(frame: &mut Frame<'_>, area: Rect, state: &TuiState) {
    let file_count = state.current().analysis.files.len();
    let key_style = Style::default()
        .fg(palette::ACCENT)
        .add_modifier(Modifier::BOLD);
    let muted = Style::default().fg(palette::MUTED);
    let sep = Span::styled(" │ ", Style::default().fg(palette::BORDER));

    let mut spans = vec![
        Span::raw(" "),
        Span::styled("1-5/Tab", key_style),
        Span::styled(": tabs", muted),
        sep.clone(),
        Span::styled("t", key_style),
        Span::styled(
            if state.reports.len() > 1 {
                format!(": trace ({})", state.reports.len())
            } else {
                ": trace".to_string()
            },
            muted,
        ),
    ];

    if state.reports.len() >= 2 {
        spans.push(sep.clone());
        spans.push(Span::styled("b/c", key_style));
        spans.push(Span::styled(": diff pair", muted));
    }
    if file_count > 1 {
        spans.push(sep.clone());
        spans.push(Span::styled("[/]", key_style));
        spans.push(Span::styled(format!(": file ({file_count})"), muted));
    }
    spans.push(sep.clone());
    spans.push(Span::styled("+/-", key_style));
    spans.push(Span::styled(
        format!(": RTT ({}ms)", state.sim_rtt_ms),
        muted,
    ));
    spans.push(sep.clone());
    spans.push(Span::styled("s/S", key_style));
    spans.push(Span::styled(": SVG", muted));
    spans.push(sep.clone());
    spans.push(Span::styled("H", key_style));
    spans.push(Span::styled(": HTML", muted));
    spans.push(sep);
    spans.push(Span::styled("q", key_style));
    spans.push(Span::styled(": quit", muted));
    if let Some(status) = &state.status_message {
        spans.push(Span::styled("  ", muted));
        spans.push(Span::styled(
            status.clone(),
            Style::default().fg(palette::GOOD),
        ));
    }

    let p = Paragraph::new(Line::from(spans))
        .style(Style::default().bg(palette::BG).fg(palette::MUTED))
        .wrap(Wrap { trim: true });
    frame.render_widget(p, area);
}

fn truncate(s: &str, max_len: usize) -> String {
    if max_len == 0 {
        return String::new();
    }
    if s.chars().count() <= max_len {
        return s.to_string();
    }
    let cut: String = s.chars().take(max_len.saturating_sub(1)).collect();
    format!("{cut}…")
}
