//! Ratatui frame rendering for Heatmap, ByteMap, Waterfall, Diagnostics, and Diff views.

use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Cell, Paragraph, Row, Table, Tabs, Wrap};
use ratatui::Frame;

use crate::analyze::DiagnosticSeverity;
use crate::parquet_map::RegionKind;
use crate::report::{format_bytes, render_block_bar};
use crate::tui::palette::{self, coverage_color};
use crate::tui::state::{TuiState, TuiTab};

/// Renders the entire TUI screen for `state`.
pub fn draw(frame: &mut Frame<'_>, state: &TuiState) {
    let outer = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(4),
            Constraint::Length(3),
            Constraint::Min(10),
            Constraint::Length(2),
        ])
        .split(frame.area());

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

fn draw_header(frame: &mut Frame<'_>, area: Rect, state: &TuiState) {
    let report = state.current();
    let a = &report.analysis;
    let sim_waves = if a.serial_waves > 0 {
        a.serial_waves as u64
    } else if a.http_request_count == 0 {
        0
    } else {
        let max_conc = a
            .files
            .first()
            .map(|f| f.max_concurrency)
            .unwrap_or(1)
            .max(1);
        (a.http_request_count as f64 / max_conc as f64).ceil() as u64
    };
    let sim_rtt_total = sim_waves.saturating_mul(state.sim_rtt_ms);

    let trace_badge = if state.reports.len() > 1 {
        format!(
            " [{}/{} {}] (t: switch)",
            state.active_trace + 1,
            state.reports.len(),
            report.display_label()
        )
    } else {
        format!(" [{}]", report.display_label())
    };
    let file_badge = if report.analysis.files.len() > 1 {
        let idx = state
            .active_file
            .min(report.analysis.files.len().saturating_sub(1));
        format!(
            "  File {}/{}: {}",
            idx + 1,
            report.analysis.files.len(),
            truncate(&report.analysis.files[idx].file_name, 34)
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
                    "  |  {} ({} meta reqs, {}w)",
                    lh.format.label(),
                    lh.metadata_request_count,
                    lh.metadata_waves
                )
            } else {
                format!(
                    "  |  {} ({}/{} files)",
                    lh.format.label(),
                    lh.data_files_touched,
                    lh.data_files_total
                )
            }
        })
        .unwrap_or_default();

    let line1 = Line::from(vec![
        Span::styled(
            "parqscope",
            Style::default()
                .fg(palette::ACCENT)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled(trace_badge, Style::default().fg(palette::TEXT)),
        Span::styled(file_badge, Style::default().fg(palette::ACCENT)),
        Span::styled(lh_badge, Style::default().fg(palette::WARN)),
    ]);

    let ov_style = if a.overlap_pct > 5.0 {
        Style::default().fg(palette::WARN)
    } else {
        Style::default().fg(palette::GOOD)
    };
    let line2 = Line::from(vec![
        Span::styled("Downloaded: ", Style::default().fg(palette::MUTED)),
        Span::styled(
            format_bytes(a.total_bytes_downloaded),
            Style::default()
                .fg(palette::ACCENT)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw("  |  "),
        Span::styled("Reqs: ", Style::default().fg(palette::MUTED)),
        Span::styled(
            format!("{}", a.http_request_count),
            Style::default().fg(palette::TEXT),
        ),
        Span::raw("  |  "),
        Span::styled("Pruned: ", Style::default().fg(palette::MUTED)),
        Span::styled(
            format!(
                "{:.1}% ({}/{})",
                a.row_group_pruning_pct, a.row_groups_touched, a.total_row_groups
            ),
            Style::default().fg(palette::GOOD),
        ),
        Span::raw("  |  "),
        Span::styled("Overlap: ", Style::default().fg(palette::MUTED)),
        Span::styled(format!("{:.2}%", a.overlap_pct), ov_style),
        Span::raw("  |  "),
        Span::styled(
            format!("Sim {}ms RTT: ", state.sim_rtt_ms),
            Style::default().fg(palette::MUTED),
        ),
        Span::styled(
            format!("~{sim_rtt_total} ms ({sim_waves}w)"),
            Style::default().fg(palette::WARN),
        ),
    ]);

    let block = Block::default()
        .borders(Borders::ALL)
        .title(" Trace Summary ");
    let para = Paragraph::new(vec![line1, line2]).block(block);
    frame.render_widget(para, area);
}

fn draw_tabs(frame: &mut Frame<'_>, area: Rect, state: &TuiState) {
    let titles: Vec<Line<'_>> = TuiTab::ALL.iter().map(|t| Line::from(t.title())).collect();
    let tabs = Tabs::new(titles)
        .select(state.tab.index())
        .block(Block::default().borders(Borders::ALL))
        .highlight_style(
            Style::default()
                .fg(palette::ACCENT)
                .add_modifier(Modifier::BOLD),
        );
    frame.render_widget(tabs, area);
}

fn draw_heatmap(frame: &mut Frame<'_>, area: Rect, state: &TuiState) {
    let split = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(8), Constraint::Length(6)])
        .split(area);

    let Some(fa) = state.current_file_analysis() else {
        let empty = Paragraph::new("No files recorded in trace.")
            .block(Block::default().borders(Borders::ALL).title(" Heatmap "));
        frame.render_widget(empty, area);
        return;
    };

    let mut lines: Vec<Line<'_>> = Vec::with_capacity(fa.columns.len() + 2);
    lines.push(Line::from(Span::styled(
        format!(
            "File: {} ({}, {} RGs)  |  Arrows/hjkl to inspect cell (col={}, rg={})",
            fa.file_name,
            format_bytes(fa.file_size),
            fa.total_row_groups,
            state.selected_col,
            state.selected_rg
        ),
        Style::default().fg(palette::MUTED),
    )));

    for (c_idx, col) in fa.columns.iter().enumerate() {
        let is_row = c_idx == state.selected_col;
        let marker = if is_row { "> " } else { "  " };
        let mut spans = vec![Span::styled(
            format!("{marker}{:<18} ", truncate(&col.column_name, 18)),
            if is_row {
                Style::default()
                    .fg(palette::ACCENT)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(palette::TEXT)
            },
        )];

        for (rg_idx, &pct) in col.row_group_coverage.iter().take(48).enumerate() {
            let ch = match pct {
                0 => ".",
                1..=25 => "░",
                26..=60 => "▒",
                61..=90 => "▓",
                _ => "█",
            };
            let mut st = Style::default().fg(coverage_color(pct));
            if is_row && rg_idx == state.selected_rg {
                st = st.add_modifier(Modifier::REVERSED | Modifier::BOLD);
            }
            spans.push(Span::styled(ch, st));
        }

        spans.push(Span::styled(
            format!(
                "  {:>10} ({}/{} RGs, {:>5.1}%)",
                format_bytes(col.bytes_downloaded),
                col.row_groups_touched,
                col.total_row_groups,
                col.coverage_pct
            ),
            Style::default().fg(palette::MUTED),
        ));
        lines.push(Line::from(spans));
    }

    let matrix = Paragraph::new(lines).block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Column x Row-Group Heatmap "),
    );
    frame.render_widget(matrix, split[0]);

    // Selected chunk inspector panel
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
                Line::from(format!(
                    "Chunk (col=`{}`, RG={}) | Coverage: {}% | Bytes: [{}..{}) ({}, codec={}, pages={})",
                    chunk.column_name,
                    chunk.row_group,
                    cov,
                    chunk.start_offset,
                    chunk.end_offset,
                    format_bytes(chunk.compressed_bytes),
                    chunk.compression,
                    chunk.page_count
                )),
                Line::from(format!(
                    "Stats: min={} | max={} | nulls={} | order={} | dict={} | page_idx={} | bloom={}",
                    chunk.min_value.as_deref().unwrap_or("-"),
                    chunk.max_value.as_deref().unwrap_or("-"),
                    chunk
                        .null_count
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| "-".into()),
                    chunk.boundary_order.as_deref().unwrap_or("-"),
                    chunk.has_dictionary,
                    chunk.has_page_index,
                    chunk.has_bloom_filter
                )),
            ]
        } else {
            vec![Line::from("Select a valid (column, row-group) cell.")]
        }
    } else {
        vec![Line::from("No file metadata available.")]
    };

    let inspector = Paragraph::new(detail_lines)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(" Selected Chunk Inspector "),
        )
        .wrap(Wrap { trim: true });
    frame.render_widget(inspector, split[1]);
}

fn draw_byte_map(frame: &mut Frame<'_>, area: Rect, state: &TuiState) {
    let report = state.current();
    let b = &report.analysis.category_breakdown;
    let mut lines = vec![
        Line::from(format!(
            "Structural Breakdown: Data={} | Dict={} | Footer={} | PageIdx={} | Bloom={} | Pad={} | GapWaste={}",
            format_bytes(b.data_page_bytes),
            format_bytes(b.dictionary_bytes),
            format_bytes(b.footer_bytes),
            format_bytes(b.page_index_bytes),
            format_bytes(b.bloom_filter_bytes),
            format_bytes(b.padding_bytes),
            format_bytes(report.analysis.coalescing_gap_bytes)
        )),
        Line::from(""),
    ];

    if let Some(map) = state.current_file_map() {
        // Linear 64-bucket visual ruler of file regions
        let buckets = 64usize;
        let mut ruler = vec![Span::raw("File Ruler [0..EOF]: ")];
        for i in 0..buckets {
            let off = ((i as u128) * (map.file_size as u128) / (buckets as u128)) as u64;
            let reg = map.regions.iter().find(|r| off >= r.start && off < r.end);
            let (ch, color) = match reg.map(|r| r.kind) {
                Some(RegionKind::FooterMetadata | RegionKind::FooterLengthAndMagic) => {
                    ("F", palette::WARN)
                }
                Some(RegionKind::ColumnIndex | RegionKind::OffsetIndex) => ("I", palette::ACCENT),
                Some(RegionKind::BloomFilter) => ("B", palette::GOOD),
                Some(RegionKind::DictionaryPage) => ("D", palette::ACCENT),
                Some(RegionKind::DataPage) => ("#", palette::TEXT),
                _ => (".", palette::MUTED),
            };
            ruler.push(Span::styled(ch, Style::default().fg(color)));
        }
        lines.push(Line::from(ruler));
        lines.push(Line::from(Span::styled(
            "Legend: #=DataPage  D=Dictionary  B=Bloom  I=PageIndex  F=Footer  .=Header/Pad",
            Style::default().fg(palette::MUTED),
        )));
        lines.push(Line::from(""));
    }

    if let Some(fa) = state.current_file_analysis() {
        if fa.overlapping_segments.is_empty() {
            lines.push(Line::from(Span::styled(
                "Zero overlapping or duplicate byte ranges detected.",
                Style::default().fg(palette::GOOD),
            )));
        } else {
            lines.push(Line::from(Span::styled(
                format!(
                    "Overlapping Byte Segments ({}):",
                    fa.overlapping_segments.len()
                ),
                Style::default().fg(palette::BAD),
            )));
            for seg in fa.overlapping_segments.iter().skip(state.scroll).take(20) {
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
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(" Parquet Byte-Offset Map & Overlaps "),
        )
        .wrap(Wrap { trim: false });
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
            .add_modifier(Modifier::BOLD),
    );

    let rows: Vec<Row<'_>> = report
        .requests
        .iter()
        .skip(state.scroll)
        .take(area.height.saturating_sub(4) as usize)
        .map(|r| {
            let start_col = ((r.t_start_us as u128 * 20) / max_t as u128) as usize;
            let len_col = (((r.duration_us.max(1) as u128 * 20) / max_t as u128) as usize).max(1);
            let mut bar = String::new();
            for i in 0..20 {
                if i >= start_col && i < (start_col + len_col).min(20) {
                    bar.push('█');
                } else {
                    bar.push('·');
                }
            }
            let status_style = if r.aborted || r.status >= 400 {
                Style::default().fg(palette::BAD)
            } else if r.status == 200 && r.method == "GET" {
                Style::default().fg(palette::WARN)
            } else {
                Style::default().fg(palette::GOOD)
            };
            Row::new(vec![
                Cell::from(r.seq.to_string()),
                Cell::from(r.method.clone()),
                Cell::from(r.status.to_string()).style(status_style),
                Cell::from(r.range_header.clone().unwrap_or_else(|| "full".into())),
                Cell::from(format_bytes(r.delivered_bytes)),
                Cell::from(r.connection_id.to_string()),
                Cell::from(format!("{:.2}", r.duration_us as f64 / 1000.0)),
                Cell::from(bar),
            ])
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Length(4),
            Constraint::Length(6),
            Constraint::Length(6),
            Constraint::Length(24),
            Constraint::Length(12),
            Constraint::Length(5),
            Constraint::Length(8),
            Constraint::Min(20),
        ],
    )
    .header(header)
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(" HTTP Request Waterfall (j/k to scroll) "),
    );

    frame.render_widget(table, area);
}

fn draw_diagnostics(frame: &mut Frame<'_>, area: Rect, state: &TuiState) {
    let diags = &state.current().analysis.diagnostics;
    let mut lines = Vec::new();
    if diags.is_empty() {
        lines.push(Line::from(Span::styled(
            "No I/O pathologies detected. Parquet access looks healthy!",
            Style::default().fg(palette::GOOD),
        )));
    } else {
        for d in diags.iter().skip(state.scroll) {
            let (badge, color) = match d.severity {
                DiagnosticSeverity::Critical => ("CRITICAL", palette::BAD),
                DiagnosticSeverity::Warning => ("WARNING ", palette::WARN),
                DiagnosticSeverity::Info => ("INFO    ", palette::ACCENT),
            };
            lines.push(Line::from(vec![
                Span::styled(
                    format!("[{badge}] {} — ", d.code),
                    Style::default().fg(color).add_modifier(Modifier::BOLD),
                ),
                Span::styled(&d.title, Style::default().fg(palette::TEXT)),
            ]));
            lines.push(Line::from(format!("  {}", d.detail)));
            lines.push(Line::from(Span::styled(
                format!("  Remediation: {}", d.remediation),
                Style::default().fg(palette::GOOD),
            )));
            lines.push(Line::from(""));
        }
    }
    let para = Paragraph::new(lines)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(" Automated I/O Diagnostics "),
        )
        .wrap(Wrap { trim: false });
    frame.render_widget(para, area);
}

fn draw_diff(frame: &mut Frame<'_>, area: Rect, state: &TuiState) {
    let Some(diff) = &state.diff else {
        let p = Paragraph::new(
            "Load two traces (`parqscope view baseline.json candidate.json` or `parqscope demo --tui`) to view a side-by-side Diff.",
        )
        .block(Block::default().borders(Borders::ALL).title(" Trace Comparison Diff "));
        frame.render_widget(p, area);
        return;
    };

    let mut lines = vec![
        Line::from(format!(
            "Baseline: {}  ->  Candidate: {}",
            diff.baseline_label, diff.candidate_label
        )),
        Line::from(format!(
            "Bytes:    {} -> {} ({:+.2}%, {:.2}x)",
            format_bytes(diff.baseline_bytes),
            format_bytes(diff.candidate_bytes),
            diff.bytes_change_pct,
            diff.bytes_ratio
        )),
        Line::from(format!(
            "Requests: {} -> {} ({:+.2}%, {:.2}x)",
            diff.baseline_requests,
            diff.candidate_requests,
            diff.requests_change_pct,
            diff.requests_ratio
        )),
        Line::from(format!(
            "Pruning:  {:.1}% -> {:.1}% ({:+.1} pp)",
            diff.baseline_pruning_pct, diff.candidate_pruning_pct, diff.pruning_pct_delta
        )),
        Line::from(""),
    ];

    for col in &diff.columns {
        if col.baseline_bytes == 0 && col.candidate_bytes == 0 {
            continue;
        }
        lines.push(Line::from(format!(
            "  {:<16} base {:>10} {}  |  cand {:>10} {}",
            truncate(&col.column_name, 16),
            format_bytes(col.baseline_bytes),
            render_block_bar(&col.baseline_bitmap, 20),
            format_bytes(col.candidate_bytes),
            render_block_bar(&col.candidate_bitmap, 20),
        )));
    }

    let para = Paragraph::new(lines)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(" Side-by-Side Trace Diff "),
        )
        .wrap(Wrap { trim: false });
    frame.render_widget(para, area);
}

fn draw_footer(frame: &mut Frame<'_>, area: Rect, state: &TuiState) {
    let file_count = state.current().analysis.files.len();
    let file_hint = if file_count > 1 {
        format!(" | [[/]] File ({file_count})")
    } else {
        String::new()
    };
    let help = format!(
        " [1-5/Tab] View | [Arrows/hjkl] Inspect | [t] Trace ({}){file_hint} | [+/-] Sim RTT ({}ms) | [q] Quit",
        state.reports.len(),
        state.sim_rtt_ms
    );
    let p = Paragraph::new(Line::from(Span::styled(
        help,
        Style::default().fg(palette::MUTED),
    )));
    frame.render_widget(p, area);
}

fn truncate(s: &str, max_len: usize) -> String {
    if s.chars().count() <= max_len {
        return s.to_string();
    }
    let cut: String = s.chars().take(max_len.saturating_sub(1)).collect();
    format!("{cut}…")
}
