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
use crate::trace::TraceReport;
use crate::tui::state::{TuiState, TuiTab};

struct TerminalGuard;

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen);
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
                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => state.should_quit = true,
                    KeyCode::Tab => {
                        state.tab = state.tab.next();
                        state.scroll = 0;
                    }
                    KeyCode::BackTab => {
                        state.tab = state.tab.prev();
                        state.scroll = 0;
                    }
                    KeyCode::Char('1') => {
                        state.tab = TuiTab::Heatmap;
                        state.scroll = 0;
                    }
                    KeyCode::Char('2') => {
                        state.tab = TuiTab::ByteMap;
                        state.scroll = 0;
                    }
                    KeyCode::Char('3') => {
                        state.tab = TuiTab::Waterfall;
                        state.scroll = 0;
                    }
                    KeyCode::Char('4') => {
                        state.tab = TuiTab::Diagnostics;
                        state.scroll = 0;
                    }
                    KeyCode::Char('5') => {
                        state.tab = TuiTab::Diff;
                        state.scroll = 0;
                    }
                    KeyCode::Char('t') => state.next_trace(),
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
                    _ => {}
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
    use crate::trace::{EngineMetadata, NetworkProfile};

    #[test]
    fn renders_all_tui_tabs_without_panicking() {
        let report = TraceReport::build(
            Some("sample".into()),
            Some("SELECT 1".into()),
            NetworkProfile::local(),
            EngineMetadata {
                name: "duckdb".into(),
                version: Some("1.2.0".into()),
                command: None,
                result_rows: Some(1),
                result_sha256: None,
                exit_code: 0,
                wall_time_ms: 4,
            },
            Vec::new(),
            Vec::new(),
        );
        let mut state = TuiState::new(vec![report.clone(), report]);
        let backend = TestBackend::new(110, 32);
        let mut term = Terminal::new(backend).unwrap();

        for tab in TuiTab::ALL {
            state.tab = tab;
            term.draw(|f| render::draw(f, &state)).unwrap();
        }
    }
}
