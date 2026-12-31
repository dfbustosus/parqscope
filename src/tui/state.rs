//! Interactive state machine for the `parqscope` Ratatui TUI.

use crate::analyze::{diff_analyses, FileTraceAnalysis, TraceDiff};
use crate::parquet_map::ParquetFileMap;
use crate::report::CardTheme;
use crate::trace::TraceReport;

const BYTES_PER_GIB: f64 = 1024.0 * 1024.0 * 1024.0;
const DAYS_PER_MONTH: f64 = 30.0;
const S3_INTERNET_USD_PER_GIB: f64 = 0.09;
const S3_USD_PER_1K_GET: f64 = 0.0004;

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

/// Computes a structured [`TraceDiff`] comparing `baseline` against `candidate`.
pub fn diff_traces(baseline: &TraceReport, candidate: &TraceReport) -> TraceDiff {
    diff_analyses(
        baseline.display_label(),
        &baseline.engine,
        &baseline.analysis,
        candidate.display_label(),
        &candidate.engine,
        &candidate.analysis,
    )
}

/// Estimates monthly AWS S3 Internet egress (`$0.09/GiB`) plus GET API (`$0.0004/1k`)
/// cost in USD at `queries_per_day` (30-day month).
pub fn s3_internet_monthly_usd(
    bytes_per_query: u64,
    requests_per_query: usize,
    queries_per_day: f64,
) -> f64 {
    let egress_per_query = (bytes_per_query as f64 / BYTES_PER_GIB) * S3_INTERNET_USD_PER_GIB;
    let api_per_query = (requests_per_query as f64 / 1000.0) * S3_USD_PER_1K_GET;
    (egress_per_query + api_per_query) * queries_per_day * DAYS_PER_MONTH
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
    /// Scroll offset for Waterfall / Diagnostics / ByteMap / Diff views.
    pub scroll: usize,
    /// Simulated S3 RTT in ms for live what-if projection in header.
    pub sim_rtt_ms: u64,
    /// Index of the baseline trace compared on the Diff tab.
    pub baseline_idx: usize,
    /// Index of the candidate trace compared on the Diff tab.
    pub candidate_idx: usize,
    /// Cached diff between `reports[baseline_idx]` and `reports[candidate_idx]`.
    pub diff: Option<TraceDiff>,
    /// Signals exit from the event loop.
    pub should_quit: bool,
    /// Pending SVG export requested by `s` (dark) or `S` (light).
    pub pending_svg_export: Option<CardTheme>,
    /// Pending HTML export requested by `H`.
    pub pending_html_export: bool,
    /// Transient status line shown in the footer after an export.
    pub status_message: Option<String>,
}

impl TuiState {
    /// Builds initial state from one or more [`TraceReport`]s.
    pub fn new(reports: Vec<TraceReport>) -> Self {
        let baseline_idx = 0;
        let candidate_idx = usize::from(reports.len() >= 2);
        let diff = match (reports.get(baseline_idx), reports.get(candidate_idx)) {
            (Some(base), Some(cand)) if reports.len() >= 2 => Some(diff_traces(base, cand)),
            _ => None,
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
            baseline_idx,
            candidate_idx,
            diff,
            should_quit: false,
            pending_svg_export: None,
            pending_html_export: false,
            status_message: None,
        }
    }

    /// Recomputes `self.diff` from the current `baseline_idx` and `candidate_idx`.
    pub fn recompute_diff(&mut self) {
        if self.reports.len() < 2 {
            self.diff = None;
            return;
        }
        let max_idx = self.reports.len().saturating_sub(1);
        self.baseline_idx = self.baseline_idx.min(max_idx);
        self.candidate_idx = self.candidate_idx.min(max_idx);
        self.diff = match (
            self.reports.get(self.baseline_idx),
            self.reports.get(self.candidate_idx),
        ) {
            (Some(base), Some(cand)) => Some(diff_traces(base, cand)),
            _ => None,
        };
    }

    /// Cycles the Diff baseline trace index (`b`) and recomputes the side-by-side diff.
    pub fn next_baseline(&mut self) {
        let len = self.reports.len();
        if len < 2 {
            return;
        }
        self.baseline_idx = (self.baseline_idx + 1) % len;
        if self.baseline_idx == self.candidate_idx {
            if len == 2 {
                self.candidate_idx = (self.baseline_idx + 1) % len;
            } else {
                self.baseline_idx = (self.baseline_idx + 1) % len;
            }
        }
        self.scroll = 0;
        self.recompute_diff();
    }

    /// Cycles the Diff candidate trace index (`c`) and recomputes the side-by-side diff.
    pub fn next_candidate(&mut self) {
        let len = self.reports.len();
        if len < 2 {
            return;
        }
        self.candidate_idx = (self.candidate_idx + 1) % len;
        if self.candidate_idx == self.baseline_idx {
            if len == 2 {
                self.baseline_idx = (self.candidate_idx + 1) % len;
            } else {
                self.candidate_idx = (self.candidate_idx + 1) % len;
            }
        }
        self.scroll = 0;
        self.recompute_diff();
    }

    /// Returns trace indices sorted by downloaded bytes ascending (then request count).
    pub fn ranked_trace_indices(&self) -> Vec<usize> {
        let mut indices: Vec<usize> = (0..self.reports.len()).collect();
        indices.sort_by_key(|&i| {
            self.reports.get(i).map_or((u64::MAX, usize::MAX, i), |r| {
                (
                    r.analysis.total_bytes_downloaded,
                    r.analysis.http_request_count,
                    i,
                )
            })
        });
        indices
    }

    /// Switches to `tab` and resets vertical scroll.
    pub fn select_tab(&mut self, tab: TuiTab) {
        self.tab = tab;
        self.scroll = 0;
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
        files.get(self.active_file.min(files.len().saturating_sub(1)))
    }

    /// Returns the currently focused [`ParquetFileMap`] within the active trace.
    pub fn current_file_map(&self) -> Option<&ParquetFileMap> {
        let files = &self.current().files;
        if files.is_empty() {
            return None;
        }
        files.get(self.active_file.min(files.len().saturating_sub(1)))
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

    /// Moves vertical cursor or scroll offset down safely within bounds.
    pub fn move_down(&mut self) {
        match self.tab {
            TuiTab::Heatmap => {
                let max_cols = self.current_file_analysis().map_or(0, |f| f.columns.len());
                if self.selected_col + 1 < max_cols {
                    self.selected_col += 1;
                }
            }
            TuiTab::ByteMap => {
                let max_rows = self
                    .current_file_analysis()
                    .map_or(0, |f| f.overlapping_segments.len());
                if self.scroll + 1 < max_rows {
                    self.scroll += 1;
                }
            }
            TuiTab::Waterfall => {
                let max_rows = self.current().requests.len();
                if self.scroll + 1 < max_rows {
                    self.scroll += 1;
                }
            }
            TuiTab::Diagnostics => {
                let max_rows = self.current().analysis.diagnostics.len();
                if self.scroll + 1 < max_rows {
                    self.scroll += 1;
                }
            }
            TuiTab::Diff => {
                let max_rows = self.diff.as_ref().map_or(0, |d| {
                    let active_cols = d
                        .columns
                        .iter()
                        .filter(|c| c.baseline_bytes > 0 || c.candidate_bytes > 0)
                        .count();
                    let col_rows = if active_cols > 0 {
                        active_cols
                    } else {
                        d.columns.len()
                    };
                    col_rows.saturating_add(6)
                });
                if self.scroll + 1 < max_rows {
                    self.scroll += 1;
                }
            }
        }
    }

    /// Moves vertical cursor or scroll offset up safely.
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
            .map_or(0, |f| f.total_row_groups);
        if self.selected_rg + 1 < max_rgs {
            self.selected_rg += 1;
        }
    }

    /// Moves selected row group left.
    pub fn move_left(&mut self) {
        self.selected_rg = self.selected_rg.saturating_sub(1);
    }
}
