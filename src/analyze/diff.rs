//! Side-by-side comparison and regression diffing between two traces.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::analyze::metrics::TraceAnalysis;
use crate::trace::events::EngineMetadata;

/// Per-column delta between a baseline trace and a candidate trace.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnDiff {
    /// Column name.
    pub column_name: String,
    /// Baseline downloaded bytes.
    pub baseline_bytes: u64,
    /// Candidate downloaded bytes.
    pub candidate_bytes: u64,
    /// Signed byte delta (`candidate - baseline`).
    pub bytes_delta: i64,
    /// Multiplier (`candidate / baseline`, or `1.0` if both 0).
    pub bytes_ratio: f64,
    /// Baseline per-row-group coverage bitmap (`0..=100`).
    pub baseline_bitmap: Vec<u8>,
    /// Candidate per-row-group coverage bitmap (`0..=100`).
    pub candidate_bitmap: Vec<u8>,
}

/// Complete comparison between a baseline run and a candidate run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TraceDiff {
    /// Baseline label or engine name.
    pub baseline_label: String,
    /// Candidate label or engine name.
    pub candidate_label: String,
    /// Baseline total bytes downloaded.
    pub baseline_bytes: u64,
    /// Candidate total bytes downloaded.
    pub candidate_bytes: u64,
    /// Signed byte delta (`candidate - baseline`).
    pub bytes_delta: i64,
    /// Percentage change in bytes (`+20.0` means 20% regression, `-50.0` means 50% savings).
    pub bytes_change_pct: f64,
    /// Byte ratio (`candidate / baseline`).
    pub bytes_ratio: f64,
    /// Baseline HTTP request count.
    pub baseline_requests: usize,
    /// Candidate HTTP request count.
    pub candidate_requests: usize,
    /// Signed HTTP request count delta.
    pub requests_delta: i64,
    /// Percentage change in HTTP request count.
    pub requests_change_pct: f64,
    /// Request ratio (`candidate / baseline`).
    pub requests_ratio: f64,
    /// Baseline overlap percentage.
    pub baseline_overlap_pct: f64,
    /// Candidate overlap percentage.
    pub candidate_overlap_pct: f64,
    /// Overlap delta in percentage points.
    pub overlap_pct_delta: f64,
    /// Baseline row-group pruning percentage.
    pub baseline_pruning_pct: f64,
    /// Candidate row-group pruning percentage.
    pub candidate_pruning_pct: f64,
    /// Pruning delta in percentage points (`positive` = better pruning).
    pub pruning_pct_delta: f64,
    /// Wall-clock runtime delta in milliseconds.
    pub wall_time_ms_delta: i64,
    /// Whether both runs produced identical `result_sha256` (`None` if either lacks a hash).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub results_match: Option<bool>,
    /// Per-column diffs matched by column name.
    pub columns: Vec<ColumnDiff>,
}

/// Computes a structured diff between `baseline` and `candidate`.
pub fn diff_analyses(
    baseline_label: String,
    baseline_engine: &EngineMetadata,
    baseline: &TraceAnalysis,
    candidate_label: String,
    candidate_engine: &EngineMetadata,
    candidate: &TraceAnalysis,
) -> TraceDiff {
    let b_bytes = baseline.total_bytes_downloaded;
    let c_bytes = candidate.total_bytes_downloaded;
    let bytes_delta =
        (c_bytes as i128 - b_bytes as i128).clamp(i64::MIN as i128, i64::MAX as i128) as i64;
    let (bytes_change_pct, bytes_ratio) = change_and_ratio(b_bytes as f64, c_bytes as f64);

    let b_reqs = baseline.http_request_count;
    let c_reqs = candidate.http_request_count;
    let requests_delta = c_reqs as i64 - b_reqs as i64;
    let (requests_change_pct, requests_ratio) = change_and_ratio(b_reqs as f64, c_reqs as f64);

    let results_match = match (
        &baseline_engine.result_sha256,
        &candidate_engine.result_sha256,
    ) {
        (Some(a), Some(b)) => Some(a == b),
        _ => None,
    };

    let mut base_cols: BTreeMap<&str, (u64, Vec<u8>)> = BTreeMap::new();
    if let Some(f) = baseline.files.first() {
        for col in &f.columns {
            base_cols.insert(
                col.column_name.as_str(),
                (col.bytes_downloaded, col.row_group_coverage.clone()),
            );
        }
    }
    let mut cand_cols: BTreeMap<&str, (u64, Vec<u8>)> = BTreeMap::new();
    if let Some(f) = candidate.files.first() {
        for col in &f.columns {
            cand_cols.insert(
                col.column_name.as_str(),
                (col.bytes_downloaded, col.row_group_coverage.clone()),
            );
        }
    }

    let mut all_names: Vec<String> = base_cols
        .keys()
        .chain(cand_cols.keys())
        .map(|s| (*s).to_string())
        .collect();
    all_names.sort();
    all_names.dedup();

    let columns = all_names
        .into_iter()
        .map(|name| {
            let (bb, bmap) = base_cols
                .get(name.as_str())
                .cloned()
                .unwrap_or((0, Vec::new()));
            let (cb, cmap) = cand_cols
                .get(name.as_str())
                .cloned()
                .unwrap_or((0, Vec::new()));
            let delta = (cb as i128 - bb as i128).clamp(i64::MIN as i128, i64::MAX as i128) as i64;
            let (_, ratio) = change_and_ratio(bb as f64, cb as f64);
            ColumnDiff {
                column_name: name,
                baseline_bytes: bb,
                candidate_bytes: cb,
                bytes_delta: delta,
                bytes_ratio: ratio,
                baseline_bitmap: bmap,
                candidate_bitmap: cmap,
            }
        })
        .collect();

    TraceDiff {
        baseline_label,
        candidate_label,
        baseline_bytes: b_bytes,
        candidate_bytes: c_bytes,
        bytes_delta,
        bytes_change_pct,
        bytes_ratio,
        baseline_requests: b_reqs,
        candidate_requests: c_reqs,
        requests_delta,
        requests_change_pct,
        requests_ratio,
        baseline_overlap_pct: baseline.overlap_pct,
        candidate_overlap_pct: candidate.overlap_pct,
        overlap_pct_delta: round2(candidate.overlap_pct - baseline.overlap_pct),
        baseline_pruning_pct: baseline.row_group_pruning_pct,
        candidate_pruning_pct: candidate.row_group_pruning_pct,
        pruning_pct_delta: round2(candidate.row_group_pruning_pct - baseline.row_group_pruning_pct),
        wall_time_ms_delta: candidate_engine.wall_time_ms as i64
            - baseline_engine.wall_time_ms as i64,
        results_match,
        columns,
    }
}

fn change_and_ratio(base: f64, cand: f64) -> (f64, f64) {
    if base == 0.0 && cand == 0.0 {
        (0.0, 1.0)
    } else if base == 0.0 {
        (100.0, f64::INFINITY)
    } else {
        let pct = round2(((cand - base) / base) * 100.0);
        let ratio = round2(cand / base);
        (pct, ratio)
    }
}

fn round2(v: f64) -> f64 {
    if v.is_finite() {
        (v * 100.0).round() / 100.0
    } else {
        v
    }
}
