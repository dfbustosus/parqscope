//! Interactive Ratatui terminal workbench (`--tui` / `parqscope view`).

pub mod palette;
pub mod render;
pub mod state;

use std::io;
use std::time::Duration;

use crossterm::event::{self, Event, KeyCode, KeyEventKind};
use crossterm::execute;
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use ratatui::backend::CrosstermBackend;
use ratatui::Terminal;

use crate::error::{Error, Result};
use crate::report::{render_html_report, render_svg_card, CardTheme};
use crate::trace::TraceReport;
use crate::tui::state::{TuiState, TuiTab};

struct TerminalGuard;

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen);
    }
}

/// Applies a single terminal key press to `state`.
pub fn handle_key(state: &mut TuiState, code: KeyCode) {
    match code {
        KeyCode::Char('q') | KeyCode::Esc => state.should_quit = true,
        KeyCode::Tab => state.select_tab(state.tab.next()),
        KeyCode::BackTab => state.select_tab(state.tab.prev()),
        KeyCode::Char('1') => state.select_tab(TuiTab::Heatmap),
        KeyCode::Char('2') => state.select_tab(TuiTab::ByteMap),
        KeyCode::Char('3') => state.select_tab(TuiTab::Waterfall),
        KeyCode::Char('4') => state.select_tab(TuiTab::Diagnostics),
        KeyCode::Char('5') => state.select_tab(TuiTab::Diff),
        KeyCode::Char('t') => state.next_trace(),
        KeyCode::Char('b') if state.tab == TuiTab::Diff => state.next_baseline(),
        KeyCode::Char('c') if state.tab == TuiTab::Diff => state.next_candidate(),
        KeyCode::Char(']') => state.next_file(),
        KeyCode::Char('[') => state.prev_file(),
        KeyCode::Down | KeyCode::Char('j') => state.move_down(),
        KeyCode::Up | KeyCode::Char('k') => state.move_up(),
        KeyCode::Right | KeyCode::Char('l') => state.move_right(),
        KeyCode::Left | KeyCode::Char('h') => state.move_left(),
        KeyCode::Char('+') | KeyCode::Char('=') => {
            state.sim_rtt_ms = (state.sim_rtt_ms + 10).min(500);
        }
        KeyCode::Char('-') => {
            state.sim_rtt_ms = state.sim_rtt_ms.saturating_sub(10);
        }
        KeyCode::Char('s') => state.pending_svg_export = Some(CardTheme::Dark),
        KeyCode::Char('S') => state.pending_svg_export = Some(CardTheme::Light),
        KeyCode::Char('H') => state.pending_html_export = true,
        _ => {}
    }
}

fn export_reports(state: &TuiState) -> Vec<TraceReport> {
    if state.reports.len() >= 2 && state.tab == TuiTab::Diff {
        vec![
            state.reports[state.baseline_idx].clone(),
            state.reports[state.candidate_idx].clone(),
        ]
    } else {
        vec![state.current().clone()]
    }
}

fn export_svg_card(state: &mut TuiState, theme: CardTheme) {
    let reports = export_reports(state);
    let stem = reports
        .first()
        .map(|r| r.trace_id.as_str())
        .unwrap_or("trace");
    let theme_name = match theme {
        CardTheme::Dark => "dark",
        CardTheme::Light => "light",
    };
    let path = format!("parqscope-{stem}-{theme_name}.svg");
    match std::fs::write(&path, render_svg_card(&reports, theme)) {
        Ok(()) => state.status_message = Some(format!("Wrote {path}")),
        Err(err) => state.status_message = Some(format!("SVG export failed: {err}")),
    }
}

fn export_html_report(state: &mut TuiState) {
    let reports = export_reports(state);
    let stem = reports
        .first()
        .map(|r| r.trace_id.as_str())
        .unwrap_or("trace");
    let path = format!("parqscope-{stem}.html");
    match std::fs::write(&path, render_html_report(&reports)) {
        Ok(()) => state.status_message = Some(format!("Wrote {path}")),
        Err(err) => state.status_message = Some(format!("HTML export failed: {err}")),
    }
}

/// Launches the interactive Ratatui TUI inspecting one or more [`TraceReport`]s.
pub fn run_tui(reports: Vec<TraceReport>) -> Result<()> {
    if reports.is_empty() {
        return Err(Error::Config("cannot launch TUI with zero traces".into()));
    }
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let _guard = TerminalGuard;

    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;
    let mut state = TuiState::new(reports);

    while !state.should_quit {
        terminal.draw(|f| render::draw(f, &state))?;
        if event::poll(Duration::from_millis(120))? {
            if let Event::Key(key) = event::read()? {
                if key.kind != KeyEventKind::Press {
                    continue;
                }
                handle_key(&mut state, key.code);
                if let Some(theme) = state.pending_svg_export.take() {
                    export_svg_card(&mut state, theme);
                }
                if state.pending_html_export {
                    state.pending_html_export = false;
                    export_html_report(&mut state);
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    use super::*;
    use crate::parquet_map::{
        ByteRegion, ColumnChunkSummary, ColumnInfo, ParquetFileMap, RegionKind, RowGroupInfo,
    };
    use crate::trace::{ByteRange, EngineMetadata, HttpRequestEvent, NetworkProfile};

    fn synthetic_file_map(num_cols: usize, num_rgs: usize) -> ParquetFileMap {
        let mut chunks = Vec::new();
        let mut row_groups = Vec::new();
        let mut regions = vec![ByteRegion {
            start: 0,
            end: 4,
            kind: RegionKind::MagicHeader,
            row_group: None,
            column_index: None,
            column_name: None,
            page_index: None,
            compression: None,
            uncompressed_bytes: None,
            row_count: None,
            min_value: None,
            max_value: None,
            null_count: None,
            is_null_page: None,
        }];
        let mut cursor = 4_u64;
        for rg in 0..num_rgs {
            let rg_start = cursor;
            for c in 0..num_cols {
                let col_name = format!("col_{c:02}");
                let sz = 16_384_u64;
                let start = cursor;
                let end = start + sz;
                cursor = end;
                chunks.push(ColumnChunkSummary {
                    row_group: rg,
                    column_index: c,
                    column_name: col_name.clone(),
                    start_offset: start,
                    end_offset: end,
                    compressed_bytes: sz,
                    uncompressed_bytes: sz * 2,
                    compression: "SNAPPY".into(),
                    num_values: 4096,
                    has_dictionary: c % 2 == 0,
                    has_bloom_filter: false,
                    has_page_index: true,
                    page_count: 2,
                    min_value: Some("20250101".into()),
                    max_value: Some("20250131".into()),
                    null_count: Some(0),
                    boundary_order: Some("ASCENDING".into()),
                });
                regions.push(ByteRegion {
                    start,
                    end,
                    kind: RegionKind::DataPage,
                    row_group: Some(rg),
                    column_index: Some(c),
                    column_name: Some(col_name),
                    page_index: Some(0),
                    compression: Some("SNAPPY".into()),
                    uncompressed_bytes: Some(sz * 2),
                    row_count: Some(4096),
                    min_value: None,
                    max_value: None,
                    null_count: None,
                    is_null_page: None,
                });
            }
            row_groups.push(RowGroupInfo {
                index: rg,
                num_rows: 4096,
                total_compressed_bytes: (num_cols as u64) * 16_384,
                total_uncompressed_bytes: (num_cols as u64) * 32_768,
                start_offset: rg_start,
                end_offset: cursor,
            });
        }
        let columns: Vec<ColumnInfo> = (0..num_cols)
            .map(|c| ColumnInfo {
                index: c,
                name: format!("col_{c:02}"),
                physical_type: "INT64".into(),
                logical_type: None,
                total_compressed_bytes: (num_rgs as u64) * 16_384,
                total_uncompressed_bytes: (num_rgs as u64) * 32_768,
                has_bloom_filter: false,
                has_page_index: true,
                boundary_order: Some("ASCENDING".into()),
            })
            .collect();
        let footer_offset = cursor;
        let footer_len = 4096_u64;
        let file_size = footer_offset + footer_len + 8;
        regions.push(ByteRegion {
            start: footer_offset,
            end: file_size - 8,
            kind: RegionKind::FooterMetadata,
            row_group: None,
            column_index: None,
            column_name: None,
            page_index: None,
            compression: None,
            uncompressed_bytes: None,
            row_count: None,
            min_value: None,
            max_value: None,
            null_count: None,
            is_null_page: None,
        });
        regions.push(ByteRegion {
            start: file_size - 8,
            end: file_size,
            kind: RegionKind::FooterLengthAndMagic,
            row_group: None,
            column_index: None,
            column_name: None,
            page_index: None,
            compression: None,
            uncompressed_bytes: None,
            row_count: None,
            min_value: None,
            max_value: None,
            null_count: None,
            is_null_page: None,
        });
        ParquetFileMap {
            file_name: "orders_sorted.parquet".into(),
            file_size,
            sha256: "abc123".into(),
            num_rows: (num_rgs * 4096) as u64,
            num_row_groups: num_rgs,
            num_columns: num_cols,
            created_by: Some("parqscope-test".into()),
            format_version: 2,
            footer_offset,
            footer_len,
            has_page_index: true,
            has_bloom_filters: false,
            columns,
            row_groups,
            chunks,
            regions,
        }
    }

    fn make_trace(
        label: &str,
        engine: &str,
        file_map: &ParquetFileMap,
        touched_rgs: usize,
    ) -> TraceReport {
        let mut reqs = Vec::new();
        let mut seq = 1_u64;
        for rg in 0..touched_rgs.min(file_map.num_row_groups) {
            for chunk in file_map.chunks.iter().filter(|c| c.row_group == rg) {
                reqs.push(HttpRequestEvent {
                    seq,
                    connection_id: 1,
                    method: "GET".into(),
                    path: file_map.file_name.clone(),
                    status: 206,
                    range_header: Some(format!(
                        "bytes={}-{}",
                        chunk.start_offset,
                        chunk.end_offset - 1
                    )),
                    ranges: vec![ByteRange {
                        start: chunk.start_offset,
                        end: chunk.end_offset,
                    }],
                    requested_bytes: chunk.compressed_bytes,
                    delivered_bytes: chunk.compressed_bytes,
                    aborted: false,
                    t_start_us: seq * 250,
                    ttfb_us: 80,
                    duration_us: 180,
                    user_agent: Some(engine.into()),
                });
                seq += 1;
            }
        }
        reqs.push(HttpRequestEvent {
            seq,
            connection_id: 1,
            method: "GET".into(),
            path: file_map.file_name.clone(),
            status: 206,
            range_header: Some(format!(
                "bytes={}-{}",
                file_map.footer_offset,
                file_map.file_size - 1
            )),
            ranges: vec![ByteRange {
                start: file_map.footer_offset,
                end: file_map.file_size,
            }],
            requested_bytes: file_map.file_size - file_map.footer_offset,
            delivered_bytes: file_map.file_size - file_map.footer_offset,
            aborted: false,
            t_start_us: 0,
            ttfb_us: 50,
            duration_us: 120,
            user_agent: Some(engine.into()),
        });

        TraceReport::build(
            Some(label.into()),
            Some("SELECT SUM(col_00) FROM data WHERE col_01 = 20250115".into()),
            NetworkProfile::local(),
            EngineMetadata {
                name: engine.into(),
                version: Some("1.0.0".into()),
                command: None,
                result_rows: Some(1),
                result_sha256: Some("deadbeef".into()),
                exit_code: 0,
                wall_time_ms: 12,
            },
            vec![file_map.clone()],
            reqs,
        )
    }

    fn buffer_text(term: &Terminal<TestBackend>) -> String {
        let buf = term.backend().buffer();
        let mut out = String::new();
        for y in 0..buf.area.height {
            for x in 0..buf.area.width {
                out.push_str(buf[(x, y)].symbol());
            }
            out.push('\n');
        }
        out
    }

    #[test]
    fn renders_all_tui_tabs_at_110x32_and_80x24_with_multitrace_diff_and_scroll() {
        let file_map = synthetic_file_map(10, 8);
        let traces = vec![
            make_trace("DuckDB (sorted)", "duckdb", &file_map, 1),
            make_trace("PyArrow (sorted)", "pyarrow", &file_map, 2),
            make_trace("Polars (partial)", "polars", &file_map, 4),
            make_trace("DataFusion (full)", "datafusion", &file_map, 8),
        ];

        for (w, h) in [(110_u16, 32_u16), (80_u16, 24_u16)] {
            let mut state = TuiState::new(traces.clone());
            let backend = TestBackend::new(w, h);
            let mut term = Terminal::new(backend).unwrap();

            // Render every tab cleanly at this terminal size
            for tab in TuiTab::ALL {
                state.select_tab(tab);
                term.draw(|f| render::draw(f, &state)).unwrap();
            }

            // Exercise Diff tab ranking strip, b/c trace switching, and j/k scrolling
            handle_key(&mut state, KeyCode::Char('s'));
            assert_eq!(state.pending_svg_export, Some(CardTheme::Dark));
            state.pending_svg_export = None;
            handle_key(&mut state, KeyCode::Char('S'));
            assert_eq!(state.pending_svg_export, Some(CardTheme::Light));
            state.pending_svg_export = None;
            handle_key(&mut state, KeyCode::Char('H'));
            assert!(state.pending_html_export);
            state.pending_html_export = false;

            handle_key(&mut state, KeyCode::Char('5'));
            assert_eq!(state.tab, TuiTab::Diff);
            assert_eq!(state.baseline_idx, 0);
            assert_eq!(state.candidate_idx, 1);

            term.draw(|f| render::draw(f, &state)).unwrap();
            let initial_screen = buffer_text(&term);
            assert!(
                initial_screen.contains("spread") && initial_screen.contains('$'),
                "expected Engine Ranking Strip with spread & S3 cost at {w}x{h}:\n{initial_screen}"
            );
            assert!(
                initial_screen.contains("b/c") && initial_screen.contains("diff pair"),
                "expected footer hint for b/c diff pair at {w}x{h}:\n{initial_screen}"
            );

            // Switch candidate with 'c' and baseline with 'b'
            handle_key(&mut state, KeyCode::Char('c'));
            assert_eq!(state.candidate_idx, 2);
            assert_eq!(
                state.diff.as_ref().map(|d| d.candidate_label.as_str()),
                Some("Polars (partial)")
            );

            handle_key(&mut state, KeyCode::Char('b'));
            assert_eq!(state.baseline_idx, 1);
            assert_eq!(
                state.diff.as_ref().map(|d| d.baseline_label.as_str()),
                Some("PyArrow (sorted)")
            );

            handle_key(&mut state, KeyCode::Char('c'));
            assert_eq!(state.candidate_idx, 3);
            assert_eq!(
                state.diff.as_ref().map(|d| d.candidate_label.as_str()),
                Some("DataFusion (full)")
            );

            term.draw(|f| render::draw(f, &state)).unwrap();
            let before_scroll = buffer_text(&term);

            // Scroll down with 'j' multiple times and verify smooth scrolling & clamping
            for _ in 0..8 {
                handle_key(&mut state, KeyCode::Char('j'));
            }
            assert!(state.scroll > 0);
            term.draw(|f| render::draw(f, &state)).unwrap();
            let after_scroll = buffer_text(&term);
            if h == 24 {
                assert_ne!(
                    before_scroll, after_scroll,
                    "expected j scrolling on Diff tab to advance visible rows at 80x24"
                );
            }

            // Excessive scroll down should clamp safely without panicking
            for _ in 0..100 {
                handle_key(&mut state, KeyCode::Char('j'));
            }
            term.draw(|f| render::draw(f, &state)).unwrap();

            // Scroll back to top with 'k'
            for _ in 0..100 {
                handle_key(&mut state, KeyCode::Char('k'));
            }
            assert_eq!(state.scroll, 0);
            term.draw(|f| render::draw(f, &state)).unwrap();
        }
    }
}
