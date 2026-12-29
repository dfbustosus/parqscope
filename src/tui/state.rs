//! Interactive state machine for the `parqscope` Ratatui TUI.

use crate::analyze::{diff_analyses, FileTraceAnalysis, TraceDiff};
use crate::parquet_map::ParquetFileMap;
use crate::trace::TraceReport;

/// Active view tab inside the TUI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TuiTab {
    /// Column x Row-Group heatmap with chunk metadata inspector.
    Heatmap,
    /// Linear byte-offset Parquet file layout + overlap view.
    ByteMap,
    /// HTTP Range request waterfall timeline.
    Waterfall,
    /// Automated I/O diagnostics and remediation rules.
    Diagnostics,
    /// Side-by-side comparison diff (active when 2+ traces are loaded).
    Diff,
}

impl TuiTab {
    /// Ordered tabs list.
    pub const ALL: [Self; 5] = [
        Self::Heatmap,
        Self::ByteMap,
        Self::Waterfall,
        Self::Diagnostics,
        Self::Diff,
    ];

    /// Human-readable tab label.
    pub const fn title(self) -> &'static str {
        match self {
            Self::Heatmap => "1:Heatmap",
            Self::ByteMap => "2:ByteMap",
            Self::Waterfall => "3:Waterfall",
            Self::Diagnostics => "4:Diagnostics",
            Self::Diff => "5:Diff",
        }
    }

    /// Zero-based tab index.
    pub const fn index(self) -> usize {
        match self {
            Self::Heatmap => 0,
            Self::ByteMap => 1,
            Self::Waterfall => 2,
            Self::Diagnostics => 3,
            Self::Diff => 4,
        }
    }

    /// Advances to the next tab cyclically.
    pub const fn next(self) -> Self {
        match self {
            Self::Heatmap => Self::ByteMap,
            Self::ByteMap => Self::Waterfall,
            Self::Waterfall => Self::Diagnostics,
            Self::Diagnostics => Self::Diff,
            Self::Diff => Self::Heatmap,
        }
    }

    /// Moves to the previous tab cyclically.
    pub const fn prev(self) -> Self {
        match self {
            Self::Heatmap => Self::Diff,
            Self::ByteMap => Self::Heatmap,
            Self::Waterfall => Self::ByteMap,
            Self::Diagnostics => Self::Waterfall,
            Self::Diff => Self::Diagnostics,
        }
    }
}

/// Mutable UI navigation state across loaded traces.
#[derive(Debug)]
pub struct TuiState {
    /// Loaded traces (at least 1).
    pub reports: Vec<TraceReport>,
    /// Index of the currently inspected trace.
    pub active_trace: usize,
    /// Index of the currently inspected file within the active trace (multi-file datasets).
    pub active_file: usize,
    /// Active tab.
    pub tab: TuiTab,
    /// Selected column row in Heatmap tab.
    pub selected_col: usize,
    /// Selected row-group column in Heatmap tab.
    pub selected_rg: usize,
    /// Scroll offset for Waterfall / Diagnostics / ByteMap lists.
    pub scroll: usize,
    /// Simulated S3 RTT in ms for live what-if projection in header.
    pub sim_rtt_ms: u64,
    /// Cached diff between trace 0 and trace 1 if 2+ traces are loaded.
    pub diff: Option<TraceDiff>,
    /// Signals exit from the event loop.
    pub should_quit: bool,
}

impl TuiState {
    /// Builds initial state from one or more [`TraceReport`]s.
    pub fn new(reports: Vec<TraceReport>) -> Self {
        let diff = if reports.len() >= 2 {
            Some(diff_analyses(
                reports[0].display_label(),
                &reports[0].engine,
                &reports[0].analysis,
                reports[1].display_label(),
                &reports[1].engine,
                &reports[1].analysis,
            ))
        } else {
            None
        };
        Self {
            reports,
            active_trace: 0,
            active_file: 0,
            tab: TuiTab::Heatmap,
            selected_col: 0,
            selected_rg: 0,
            scroll: 0,
            sim_rtt_ms: 20,
            diff,
            should_quit: false,
        }
    }

    /// Returns the currently focused [`TraceReport`].
    pub fn current(&self) -> &TraceReport {
        &self.reports[self.active_trace.min(self.reports.len().saturating_sub(1))]
    }

    /// Returns the currently focused [`FileTraceAnalysis`] within the active trace.
    pub fn current_file_analysis(&self) -> Option<&FileTraceAnalysis> {
        let files = &self.current().analysis.files;
        if files.is_empty() {
            return None;
        }
        files.get(self.active_file.min(files.len() - 1))
    }

    /// Returns the currently focused [`ParquetFileMap`] within the active trace.
    pub fn current_file_map(&self) -> Option<&ParquetFileMap> {
        let files = &self.current().files;
        if files.is_empty() {
            return None;
        }
        files.get(self.active_file.min(files.len() - 1))
    }

    /// Cycles to the next file within a multi-file dataset trace (`]`).
    pub fn next_file(&mut self) {
        let len = self.current().analysis.files.len();
        if len > 1 {
            self.active_file = (self.active_file + 1) % len;
            self.selected_col = 0;
            self.selected_rg = 0;
            self.scroll = 0;
        }
    }

    /// Cycles to the previous file within a multi-file dataset trace (`[`).
    pub fn prev_file(&mut self) {
        let len = self.current().analysis.files.len();
        if len > 1 {
            self.active_file = if self.active_file == 0 {
                len - 1
            } else {
                self.active_file - 1
            };
            self.selected_col = 0;
            self.selected_rg = 0;
            self.scroll = 0;
        }
    }

    /// Cycles to the next loaded trace (when comparing multiple runs).
    pub fn next_trace(&mut self) {
        if self.reports.len() > 1 {
            self.active_trace = (self.active_trace + 1) % self.reports.len();
            self.active_file = 0;
            self.selected_col = 0;
            self.selected_rg = 0;
            self.scroll = 0;
        }
    }

    /// Moves vertical cursor down safely.
    pub fn move_down(&mut self) {
        match self.tab {
            TuiTab::Heatmap => {
                let max_cols = self
                    .current_file_analysis()
                    .map(|f| f.columns.len())
                    .unwrap_or(0);
                if self.selected_col + 1 < max_cols {
                    self.selected_col += 1;
                }
            }
            _ => {
                self.scroll = self.scroll.saturating_add(1);
            }
        }
    }

    /// Moves vertical cursor up safely.
    pub fn move_up(&mut self) {
        match self.tab {
            TuiTab::Heatmap => {
                self.selected_col = self.selected_col.saturating_sub(1);
            }
            _ => {
                self.scroll = self.scroll.saturating_sub(1);
            }
        }
    }

    /// Moves selected row group right.
    pub fn move_right(&mut self) {
        let max_rgs = self
            .current_file_analysis()
            .map(|f| f.total_row_groups)
            .unwrap_or(0);
        if self.selected_rg + 1 < max_rgs {
            self.selected_rg += 1;
        }
    }

    /// Moves selected row group left.
    pub fn move_left(&mut self) {
        self.selected_rg = self.selected_rg.saturating_sub(1);
    }
}
