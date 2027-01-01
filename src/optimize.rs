//! Counterfactual Parquet physical layout optimizer and cloud egress cost calculator
//! (`parqscope optimize` / alias `advise`).
//!
//! Instead of guessing whether sorting, changing compression, tuning row-group
//! sizes, or adding Page Indexes / Bloom filters will actually reduce S3/R2/GCS
//! egress on your engine, `parqscope optimize` materializes candidate Parquet
//! layouts in pure safe Rust, re-traces the **exact same query and engine**
//! over HTTP Range requests, verifies result-checksum parity, and reports
//! measured byte / wave / USD savings.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;

use arrow_array::types::{
    Date32Type, Date64Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, LargeBinaryArray, LargeStringArray, RecordBatch,
    StringArray, StringViewArray, UInt32Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use arrow_select::take::take;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use serde::{Deserialize, Serialize};

use crate::engines::EngineKind;
use crate::error::{Error, Result};
use crate::parquet_map::{decode_parquet_file, ParquetFileMap};
use crate::report::format_bytes;
use crate::runner::{trace_query, TraceRunOptions};
use crate::server::walk_dataset_files;
use crate::trace::{NetworkProfile, TraceReport};

const BYTES_PER_GIB: f64 = 1024.0 * 1024.0 * 1024.0;
pub(crate) const DAYS_PER_MONTH: f64 = 30.0;

/// Supported pure-Rust Parquet compression codecs for counterfactual layout trials.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CodecChoice {
    /// Snappy (fast decompression, moderate ratio).
    Snappy,
    /// LZ4_RAW (very fast decompression, moderate ratio).
    Lz4,
    /// Gzip default level (strong compression ratio, pure Rust `zlib-rs`).
    Gzip,
    /// Brotli level 4 (highest pure-Rust compression ratio, slower write).
    Brotli,
    /// Uncompressed (baseline control).
    Uncompressed,
    /// ZSTD level 3 (strong ratio, widely used in lakehouse writers).
    Zstd,
}

impl CodecChoice {
    /// Parses a codec name (`snappy`, `lz4`, `gzip`, `brotli`, `zstd`, `uncompressed`).
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "snappy" => Ok(Self::Snappy),
            "lz4" | "lz4_raw" => Ok(Self::Lz4),
            "gzip" | "gz" => Ok(Self::Gzip),
            "brotli" | "br" => Ok(Self::Brotli),
            "zstd" | "zst" => Ok(Self::Zstd),
            "none" | "uncompressed" => Ok(Self::Uncompressed),
            other => Err(Error::Config(format!(
                "unsupported compression codec `{other}` (expected snappy, lz4, gzip, brotli, zstd, or uncompressed)"
            ))),
        }
    }

    /// Lowercase display name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Snappy => "snappy",
            Self::Lz4 => "lz4",
            Self::Gzip => "gzip",
            Self::Brotli => "brotli",
            Self::Uncompressed => "uncompressed",
            Self::Zstd => "zstd",
        }
    }

    fn to_parquet_compression(self) -> Compression {
        match self {
            Self::Snappy => Compression::SNAPPY,
            Self::Lz4 => Compression::LZ4_RAW,
            Self::Gzip => Compression::GZIP(GzipLevel::default()),
            Self::Brotli => Compression::BROTLI(BrotliLevel::try_new(4).unwrap_or_default()),
            Self::Uncompressed => Compression::UNCOMPRESSED,
            Self::Zstd => Compression::ZSTD(ZstdLevel::try_new(3).unwrap_or_default()),
        }
    }
}

/// Published cloud object-store pricing profile for HTTP GET & egress cost projections.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CloudPricingProfile {
    /// Short identifier (e.g. `s3-same-region`, `s3-cross-region`, `s3-internet`, `r2`, `gcs`).
    pub id: String,
    /// Human-readable cloud pricing tier label.
    pub label: String,
    /// Data transfer / egress price in USD per GiB.
    pub usd_per_gib_egress: f64,
    /// HTTP GET API request price in USD per 1,000 requests.
    pub usd_per_1k_get: f64,
}

impl CloudPricingProfile {
    /// Returns all standard cloud pricing profiles used in cost projections.
    pub fn standard_profiles() -> Vec<Self> {
        vec![
            Self {
                id: "s3-same-region".to_string(),
                label: "AWS S3 Standard (same-region)".to_string(),
                usd_per_gib_egress: 0.0,
                usd_per_1k_get: 0.0004,
            },
            Self {
                id: "s3-cross-region".to_string(),
                label: "AWS S3 Cross-Region / Inter-AZ".to_string(),
                usd_per_gib_egress: 0.02,
                usd_per_1k_get: 0.0004,
            },
            Self {
                id: "s3-internet".to_string(),
                label: "AWS S3 Internet / Cross-Cloud Egress".to_string(),
                usd_per_gib_egress: 0.09,
                usd_per_1k_get: 0.0004,
            },
            Self {
                id: "r2".to_string(),
                label: "Cloudflare R2 (zero egress)".to_string(),
                usd_per_gib_egress: 0.0,
                usd_per_1k_get: 0.00036,
            },
            Self {
                id: "gcs".to_string(),
                label: "GCS Standard (inter-region)".to_string(),
                usd_per_gib_egress: 0.02,
                usd_per_1k_get: 0.0004,
            },
        ]
    }

    /// Computes total USD cost for `query_count` queries downloading
    /// `bytes_per_query` bytes across `requests_per_query` HTTP GET requests.
    pub fn cost_usd(
        &self,
        bytes_per_query: u64,
        requests_per_query: usize,
        query_count: f64,
    ) -> f64 {
        let egress_usd = (bytes_per_query as f64 / BYTES_PER_GIB) * self.usd_per_gib_egress;
        let api_usd = (requests_per_query as f64 / 1000.0) * self.usd_per_1k_get;
        (egress_usd + api_usd) * query_count
    }
}

/// Projected cloud cost comparison between baseline and an optimized candidate layout.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CloudCostProjection {
    /// Cloud pricing profile identifier.
    pub profile_id: String,
    /// Human-readable pricing profile label.
    pub label: String,
    /// Baseline cost per 1,000,000 queries (USD).
    pub baseline_usd_per_1m_queries: f64,
    /// Optimized cost per 1,000,000 queries (USD).
    pub optimized_usd_per_1m_queries: f64,
    /// Baseline monthly cost at `queries_per_day` (USD).
    pub baseline_monthly_usd: f64,
    /// Optimized monthly cost at `queries_per_day` (USD).
    pub optimized_monthly_usd: f64,
    /// Projected monthly USD saved (`baseline - optimized`).
    pub monthly_savings_usd: f64,
    /// Projected annual USD saved (`monthly_savings_usd * 12`).
    pub annual_savings_usd: f64,
}

/// Specification for one counterfactual Parquet physical layout candidate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LayoutCandidateSpec {
    /// Short candidate label (e.g. `sorted(event_date)+snappy+rg32768`).
    pub name: String,
    /// Ordered sort key columns (empty = preserve original row order).
    pub sort_columns: Vec<String>,
    /// Parquet compression codec.
    pub compression: CodecChoice,
    /// Target maximum rows per row group.
    pub row_group_rows: usize,
    /// Whether to write Parquet `ColumnIndex` + `OffsetIndex` page statistics.
    pub page_index: bool,
    /// Whether to write split-block Bloom filters on the sort key column(s).
    pub bloom_filter_on_sort_keys: bool,
}

/// Verified trace result and deltas for one evaluated layout candidate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvaluatedCandidate {
    /// Physical layout settings that generated this Parquet file.
    pub spec: LayoutCandidateSpec,
    /// Rewritten Parquet file size in bytes.
    pub file_size_bytes: u64,
    /// Rewritten Parquet file row-group count.
    pub num_row_groups: usize,
    /// Bytes downloaded during the counterfactual trace (the median run, when repeated).
    pub bytes_downloaded: u64,
    /// Fewest bytes downloaded in any run.
    #[serde(default)]
    pub bytes_min: u64,
    /// Most bytes downloaded in any run. Candidates are ranked by this.
    #[serde(default)]
    pub bytes_max: u64,
    /// Times this layout was measured. Below [`OptimizeReport::repeat`] when it was ruled out.
    #[serde(default)]
    pub runs: usize,
    /// HTTP request count during the counterfactual trace.
    pub http_requests: usize,
    /// Causal sequential HTTP round-trip waves during the counterfactual trace.
    pub serial_waves: usize,
    /// Projected S3 RTT overhead (`serial_waves * 20 ms`).
    pub projected_s3_rtt_ms: u64,
    /// Signed projected S3 RTT delta relative to baseline (`candidate - baseline`; negative means faster).
    #[serde(default)]
    pub rtt_delta_ms: i64,
    /// Row-group pruning percentage achieved by this candidate.
    pub row_group_pruning_pct: f64,
    /// Overlap waste percentage.
    pub overlap_pct: f64,
    /// Bytes saved relative to baseline (`baseline - candidate`, negative if larger).
    pub bytes_saved: i64,
    /// Percentage byte reduction relative to baseline (`(baseline - candidate) / baseline * 100`).
    pub bytes_reduction_pct: f64,
    /// Ratio `baseline_bytes / candidate_bytes` (`> 1.0` means smaller download).
    pub speedup_factor: f64,
    /// Whether result SHA-256 matched baseline (`None` if either run had no result hash).
    pub parity_verified: Option<bool>,
    /// Full canonical `TraceReport` of the median run.
    pub report: TraceReport,
}

/// Configuration for [`run_optimize`].
#[derive(Debug, Clone)]
pub struct OptimizeOptions {
    /// Path to the input Parquet file, or a folder of Parquet files to combine into one.
    pub input_path: PathBuf,
    /// SQL query to optimize physical layout for.
    pub query: String,
    /// Query engine to evaluate baseline and candidates on.
    pub engine: EngineKind,
    /// Optional custom `--cmd` template when `engine == EngineKind::Custom`.
    pub custom_cmd: Option<String>,
    /// Explicit sort key column(s); when empty, inferred automatically from SQL `WHERE`.
    pub sort_by: Vec<String>,
    /// Compression codecs to test (defaults to `[Snappy, Gzip]` or `[Snappy, Lz4, Gzip]`).
    pub codecs: Vec<CodecChoice>,
    /// Optional explicit row-group row count override; when `None`, auto-tuned from file size.
    pub row_group_rows: Option<usize>,
    /// Include an additional Bloom-filter candidate on sort-key column(s).
    pub test_bloom: bool,
    /// Queries per day used for monthly/annual cloud cost savings projections.
    pub queries_per_day: u64,
    /// Times to measure the input file and every layout that could win (at least 1).
    pub repeat: usize,
    /// Network profile used when tracing baseline and candidates.
    pub network_profile: NetworkProfile,
    /// Optional path to write the winning optimized Parquet file.
    pub out_parquet: Option<PathBuf>,
}

/// Full counterfactual layout optimization report comparing baseline vs all tested layouts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OptimizeReport {
    /// Input Parquet file path.
    pub input_file: String,
    /// Input Parquet file size in bytes.
    pub input_file_size_bytes: u64,
    /// SQL query evaluated.
    pub query: String,
    /// Engine evaluated.
    pub engine: String,
    /// Sort-key columns inferred from SQL `WHERE` or explicitly requested.
    pub inferred_sort_columns: Vec<String>,
    /// Queries per day assumed for monthly/annual cost projections.
    pub queries_per_day: u64,
    /// Times the input file and every layout that could win were measured.
    #[serde(default)]
    pub repeat: usize,
    /// Baseline `TraceReport` on the unmodified input file (the median run).
    pub baseline: TraceReport,
    /// Fewest bytes downloaded from the input file in any run.
    #[serde(default)]
    pub baseline_bytes_min: u64,
    /// Most bytes downloaded from the input file in any run.
    #[serde(default)]
    pub baseline_bytes_max: u64,
    /// Evaluated candidates sorted from best to worst.
    pub candidates: Vec<EvaluatedCandidate>,
    /// Index of the best candidate inside `candidates`, or `None` when no layout returns the
    /// same results and downloads less than the input file in every run.
    pub recommended_index: Option<usize>,
    /// Path where the winning optimized Parquet file was saved, if `--out` was supplied.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub written_output_path: Option<String>,
    /// Cloud egress + API request cost projections comparing baseline vs winning candidate.
    pub cost_projections: Vec<CloudCostProjection>,
}

impl OptimizeReport {
    /// Returns the winning recommended candidate, if any.
    pub fn winner(&self) -> Option<&EvaluatedCandidate> {
        self.recommended_index.and_then(|i| self.candidates.get(i))
    }
}

/// Extracts likely sort-key columns from SQL `WHERE` predicates that exist in
/// `schema_columns`, ordering equality (`=` / `IN`) predicates before range
/// (`BETWEEN` / `<` / `<=` / `>` / `>=`) predicates, with support for
/// table-qualified names (`t.col`), reversed comparisons (`20250115 = col`),
/// and fallback to `ORDER BY` columns when `WHERE` yields no matches.
pub fn infer_sort_columns_from_sql(query: &str, schema_columns: &[String]) -> Vec<String> {
    let lower = query.to_ascii_lowercase();
    if let Some((where_pos, where_len)) = find_phrase(&lower, &["where"]) {
        let after_where = &query[where_pos + where_len..];
        let lower_after = &lower[where_pos + where_len..];
        let end_pos = [
            &["group", "by"][..],
            &["order", "by"][..],
            &["having"][..],
            &["limit"][..],
            &["offset"][..],
            &[";"][..],
        ]
        .iter()
        .filter_map(|kw| find_phrase(lower_after, kw).map(|(p, _)| p))
        .min()
        .unwrap_or(after_where.len());
        let clause = &after_where[..end_pos];

        let mut eq_cols: Vec<String> = Vec::new();
        let mut range_cols: Vec<String> = Vec::new();
        let mut eq_seen: BTreeSet<String> = BTreeSet::new();
        let mut range_seen: BTreeSet<String> = BTreeSet::new();

        // Tokenize into identifiers & operators.
        let tokens = tokenize_sql_clause(clause);
        for i in 0..tokens.len() {
            let Some(canonical) = resolve_schema_column(&tokens[i], schema_columns) else {
                continue;
            };
            let next_op = tokens
                .get(i + 1)
                .map(|s| s.to_ascii_lowercase())
                .unwrap_or_default();
            let prev_op = i
                .checked_sub(1)
                .and_then(|p| tokens.get(p))
                .map(|s| s.to_ascii_lowercase())
                .unwrap_or_default();

            let is_eq = matches!(next_op.as_str(), "=" | "in") || prev_op == "=";
            let is_range = matches!(next_op.as_str(), "<" | "<=" | ">" | ">=" | "between")
                || matches!(prev_op.as_str(), "<" | "<=" | ">" | ">=");

            if is_eq {
                if eq_seen.insert(canonical.clone()) {
                    eq_cols.push(canonical);
                }
            } else if is_range && range_seen.insert(canonical.clone()) {
                range_cols.push(canonical);
            }
        }

        for col in range_cols {
            if eq_seen.insert(col.clone()) {
                eq_cols.push(col);
            }
        }

        if !eq_cols.is_empty() {
            return eq_cols;
        }
    }

    // Fallback: extract schema-matching sort keys from `ORDER BY` when `WHERE`
    // is absent or references no schema columns.
    infer_order_by_columns(query, &lower, schema_columns)
}

fn infer_order_by_columns(query: &str, lower: &str, schema_columns: &[String]) -> Vec<String> {
    let Some((order_pos, order_len)) = find_phrase(lower, &["order", "by"]) else {
        return Vec::new();
    };
    let after_order = &query[order_pos + order_len..];
    let lower_after = &lower[order_pos + order_len..];
    let end_pos = [&["limit"][..], &["offset"][..], &["fetch"][..], &[";"][..]]
        .iter()
        .filter_map(|kw| find_phrase(lower_after, kw).map(|(p, _)| p))
        .min()
        .unwrap_or(after_order.len());
    let clause = &after_order[..end_pos];

    let mut cols: Vec<String> = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for item in clause.split(',') {
        for tok in tokenize_sql_clause(item) {
            let lower_tok = tok.to_ascii_lowercase();
            if matches!(
                lower_tok.as_str(),
                "asc" | "desc" | "nulls" | "first" | "last"
            ) {
                continue;
            }
            if let Some(canonical) = resolve_schema_column(&tok, schema_columns) {
                if seen.insert(canonical.clone()) {
                    cols.push(canonical);
                }
            }
        }
    }
    cols
}

fn resolve_schema_column(raw_tok: &str, schema_columns: &[String]) -> Option<String> {
    if raw_tok.starts_with('\'') {
        return None;
    }
    let cleaned = strip_ident_quotes(raw_tok);
    if let Some(found) = schema_columns
        .iter()
        .find(|c| c.eq_ignore_ascii_case(cleaned))
    {
        return Some(found.clone());
    }
    if let Some((_, col_part)) = raw_tok.rsplit_once('.') {
        let col_clean = strip_ident_quotes(col_part);
        if !col_clean.is_empty() {
            if let Some(found) = schema_columns
                .iter()
                .find(|c| c.eq_ignore_ascii_case(col_clean))
            {
                return Some(found.clone());
            }
        }
    }
    None
}

fn strip_ident_quotes(tok: &str) -> &str {
    tok.trim_matches(|c| matches!(c, '"' | '`' | '[' | ']'))
}

pub(crate) fn find_phrase(lower_sql: &str, words: &[&str]) -> Option<(usize, usize)> {
    let first = *words.first()?;
    if first == ";" {
        return lower_sql.find(';').map(|pos| (pos, 1));
    }
    let bytes = lower_sql.as_bytes();
    let mut offset = 0;
    while let Some(rel) = lower_sql[offset..].find(first) {
        let start = offset + rel;
        let before_ok =
            start == 0 || !(bytes[start - 1].is_ascii_alphanumeric() || bytes[start - 1] == b'_');
        let mut cursor = start + first.len();
        let mut after_ok = cursor >= bytes.len()
            || !(bytes[cursor].is_ascii_alphanumeric() || bytes[cursor] == b'_');
        if before_ok && after_ok {
            let mut matched_all = true;
            for &word in &words[1..] {
                let ws_start = cursor;
                while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
                    cursor += 1;
                }
                if cursor == ws_start || !lower_sql[cursor..].starts_with(word) {
                    matched_all = false;
                    break;
                }
                cursor += word.len();
                after_ok = cursor >= bytes.len()
                    || !(bytes[cursor].is_ascii_alphanumeric() || bytes[cursor] == b'_');
                if !after_ok {
                    matched_all = false;
                    break;
                }
            }
            if matched_all {
                return Some((start, cursor - start));
            }
        }
        offset = start + 1;
    }
    None
}

fn tokenize_sql_clause(clause: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let chars: Vec<char> = clause.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let ch = chars[i];
        if ch.is_whitespace() || ch == '(' || ch == ')' || ch == ',' {
            i += 1;
            continue;
        }
        if ch == '\'' {
            // Skip single-quoted string literal so column names inside strings don't match.
            i += 1;
            while i < chars.len() {
                if chars[i] == '\'' {
                    i += 1;
                    if i < chars.len() && chars[i] == '\'' {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            tokens.push("'str'".to_string());
            continue;
        }
        if matches!(ch, '=' | '<' | '>' | '!') {
            let mut op = String::from(ch);
            if i + 1 < chars.len() && matches!(chars[i + 1], '=' | '>') {
                op.push(chars[i + 1]);
                i += 2;
            } else {
                i += 1;
            }
            tokens.push(op);
            continue;
        }
        let start = i;
        while i < chars.len()
            && !chars[i].is_whitespace()
            && !matches!(chars[i], '(' | ')' | ',' | '=' | '<' | '>' | '!' | '\'')
        {
            i += 1;
        }
        let word: String = chars[start..i].iter().collect();
        tokens.push(word);
    }
    tokens
}

/// Computes an optimal target row-group row count aiming for ~16–32 pruneable
/// row groups (clamped to `[500, 131_072]` for practical Parquet files).
pub(crate) fn auto_tune_row_group_rows(total_rows: u64) -> usize {
    if total_rows == 0 {
        return 32_768;
    }
    if total_rows <= 4_000 {
        return (total_rows / 4).clamp(250, 1_000) as usize;
    }
    let target = (total_rows / 32).clamp(1_000, 131_072);
    target as usize
}

/// Computes a finer-grained counterfactual row-group size (`target_rg / 2`,
/// clamped to `>= 4_096` for large datasets and `>= 512` for medium datasets)
/// to test pruning precision vs. Thrift footer overhead.
pub(crate) fn finer_row_group_rows(target_rg: usize) -> Option<usize> {
    let fine = if target_rg >= 8_192 {
        (target_rg / 2).max(4_096)
    } else {
        (target_rg / 2).max(512)
    };
    (fine < target_rg).then_some(fine)
}

/// Default number of runs for the input file and every layout that could win.
pub const DEFAULT_REPEAT: usize = 3;

/// Whether runs differ enough to matter: more than 5% between the lowest and the highest.
pub(crate) fn bytes_vary(min: f64, max: f64) -> bool {
    max > min * 1.05
}

/// Said when some layouts were ruled out before all runs, so their numbers are less certain.
pub(crate) const FEWER_RUNS_NOTE: &str =
    "Layouts that could not win were measured fewer times, so their numbers are approximate.";

pub(crate) fn range_label(min: f64, max: f64) -> String {
    format!(
        "{} to {}",
        format_bytes(min as u64),
        format_bytes(max as u64)
    )
}

/// The median run by bytes downloaded, with the lowest and highest bytes of all runs.
fn median_run(mut runs: Vec<TraceReport>) -> (TraceReport, u64, u64) {
    let bytes = |r: &TraceReport| r.analysis.total_bytes_downloaded;
    runs.sort_by_key(bytes);
    let (min, max) = (bytes(&runs[0]), bytes(&runs[runs.len() - 1]));
    (runs.swap_remove(runs.len() / 2), min, max)
}

/// Runs counterfactual physical layout optimization:
/// 1. Traces the unmodified input file (baseline).
/// 2. Rewrites candidate Parquet layouts in a temporary directory.
/// 3. Traces the exact same engine & SQL query against each candidate.
/// 4. Verifies query result SHA-256 parity and computes cloud cost savings.
pub async fn run_optimize(opts: &OptimizeOptions) -> Result<OptimizeReport> {
    let input = OptimizeInput::open(&opts.input_path, opts.out_parquet.as_deref())?;
    let schema_cols: Vec<String> = input.maps[0]
        .columns
        .iter()
        .map(|c| c.name.clone())
        .collect();

    let sort_columns = if !opts.sort_by.is_empty() {
        let mut resolved = Vec::with_capacity(opts.sort_by.len());
        for requested in &opts.sort_by {
            let trimmed = requested.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Some(found) = schema_cols.iter().find(|c| c.eq_ignore_ascii_case(trimmed)) else {
                return Err(Error::Config(format!(
                    "sort column `{trimmed}` not found in Parquet schema (available: {})",
                    schema_cols.join(", ")
                )));
            };
            resolved.push(found.clone());
        }
        resolved
    } else {
        infer_sort_columns_from_sql(&opts.query, &schema_cols)
    };

    // 1. Baseline trace on the original unmodified Parquet file.
    let baseline_opts = TraceRunOptions {
        path: opts.input_path.clone(),
        query: opts.query.clone(),
        engine: opts.engine,
        custom_cmd: opts.custom_cmd.clone(),
        net_profile: opts.network_profile.clone(),
        label: Some("baseline (original)".to_string()),
        verify_results: true,
        clickhouse_read_method: None,
    };
    let repeat = opts.repeat.max(1);
    let mut baseline_runs = Vec::with_capacity(repeat);
    while baseline_runs.len() < repeat {
        baseline_runs.push(trace_query(&baseline_opts).await?);
    }
    let (baseline, baseline_bytes_min, baseline_bytes_max) = median_run(baseline_runs);

    // 2. Load the input into one Arrow RecordBatch so every candidate rewrites cleanly.
    let merged_batch = input.load()?;

    // 3. Build candidate layout matrix.
    let codecs = if opts.codecs.is_empty() {
        vec![CodecChoice::Snappy, CodecChoice::Gzip]
    } else {
        opts.codecs.clone()
    };
    let target_rg = opts
        .row_group_rows
        .unwrap_or_else(|| auto_tune_row_group_rows(input.num_rows()));

    let mut specs: Vec<LayoutCandidateSpec> = Vec::new();
    for &codec in &codecs {
        let name = if sort_columns.is_empty() {
            format!("tuned-rg{target_rg}+{}", codec.as_str())
        } else {
            format!(
                "sorted({})+pageidx+{}",
                sort_columns.join(","),
                codec.as_str()
            )
        };
        specs.push(LayoutCandidateSpec {
            name,
            sort_columns: sort_columns.clone(),
            compression: codec,
            row_group_rows: target_rg,
            page_index: true,
            bloom_filter_on_sort_keys: false,
        });
    }

    if opts.row_group_rows.is_none() && input.num_rows() >= 16_384 && !sort_columns.is_empty() {
        let reserved_for_bloom = usize::from(opts.test_bloom);
        if specs.len() + reserved_for_bloom < 6 {
            if let (Some(&primary_codec), Some(fine_rg)) =
                (codecs.first(), finer_row_group_rows(target_rg))
            {
                specs.push(LayoutCandidateSpec {
                    name: format!(
                        "sorted({})+rg{fine_rg}+{}",
                        sort_columns.join(","),
                        primary_codec.as_str()
                    ),
                    sort_columns: sort_columns.clone(),
                    compression: primary_codec,
                    row_group_rows: fine_rg,
                    page_index: true,
                    bloom_filter_on_sort_keys: false,
                });
            }
        }
    }

    if opts.test_bloom && !sort_columns.is_empty() {
        if let Some(&primary_codec) = codecs.first() {
            specs.push(LayoutCandidateSpec {
                name: format!(
                    "sorted({})+bloom+{}",
                    sort_columns.join(","),
                    primary_codec.as_str()
                ),
                sort_columns: sort_columns.clone(),
                compression: primary_codec,
                row_group_rows: target_rg,
                page_index: true,
                bloom_filter_on_sort_keys: true,
            });
        }
    }

    // 4. Materialize candidates into a drop-guarded temp workspace and trace each with identical engine & query.
    let work_dir = create_temp_work_dir()?;
    let mut candidate_paths: Vec<(LayoutCandidateSpec, PathBuf)> = Vec::with_capacity(specs.len());

    // Pre-sort once if all candidates share the same sort columns (big speedup on 1M+ rows).
    let sorted_batch = if !sort_columns.is_empty() {
        sort_record_batch(&merged_batch, &sort_columns)?
    } else {
        merged_batch.clone()
    };

    for (idx, spec) in specs.into_iter().enumerate() {
        let out_path = work_dir.path().join(format!("candidate_{idx}.parquet"));
        let batch_ref = if spec.sort_columns == sort_columns {
            &sorted_batch
        } else {
            &merged_batch
        };
        write_parquet_candidate(batch_ref, &out_path, &spec)?;
        candidate_paths.push((spec, out_path));
    }

    let baseline_bytes = baseline.analysis.total_bytes_downloaded;
    let baseline_rtt_ms = baseline.analysis.projected_s3_rtt_ms;
    let baseline_hash = baseline.engine.result_sha256.as_deref();

    let mut evaluated: Vec<(EvaluatedCandidate, PathBuf)> =
        Vec::with_capacity(candidate_paths.len());
    let mut best_worst_run: Option<u64> = None;
    for (spec, cand_path) in candidate_paths {
        let cand_map = decode_parquet_file(&cand_path)?;
        let trace_opts = TraceRunOptions {
            path: cand_path.clone(),
            query: opts.query.clone(),
            engine: opts.engine,
            custom_cmd: opts.custom_cmd.clone(),
            net_profile: opts.network_profile.clone(),
            label: Some(spec.name.clone()),
            verify_results: true,
            clickhouse_read_method: None,
        };
        // Repeat only while this layout could still win: more runs never lower its worst one.
        let mut runs: Vec<TraceReport> = Vec::with_capacity(repeat);
        let mut parity_verified = None;
        loop {
            let run = trace_query(&trace_opts).await?;
            if let (Some(a), Some(b)) = (baseline_hash, run.engine.result_sha256.as_deref()) {
                parity_verified = Some(a == b && parity_verified != Some(false));
            }
            let bytes = run.analysis.total_bytes_downloaded;
            runs.push(run);
            let could_win =
                parity_verified != Some(false) && best_worst_run.is_none_or(|best| bytes <= best);
            if runs.len() == repeat || !could_win {
                break;
            }
        }
        let run_count = runs.len();
        let (report, bytes_min, bytes_max) = median_run(runs);
        if parity_verified != Some(false) {
            best_worst_run = Some(best_worst_run.map_or(bytes_max, |best| best.min(bytes_max)));
        }
        let cand_bytes = report.analysis.total_bytes_downloaded;
        let cand_rtt_ms = report.analysis.projected_s3_rtt_ms;
        let rtt_delta_ms = cand_rtt_ms as i64 - baseline_rtt_ms as i64;
        let bytes_saved = baseline_bytes as i64 - cand_bytes as i64;
        let bytes_reduction_pct = if baseline_bytes == 0 {
            0.0
        } else {
            (bytes_saved as f64 / baseline_bytes as f64) * 100.0
        };
        let speedup_factor = if cand_bytes == 0 {
            1.0
        } else {
            baseline_bytes as f64 / cand_bytes as f64
        };

        evaluated.push((
            EvaluatedCandidate {
                spec,
                file_size_bytes: cand_map.file_size,
                num_row_groups: cand_map.num_row_groups,
                bytes_downloaded: cand_bytes,
                bytes_min,
                bytes_max,
                runs: run_count,
                http_requests: report.analysis.http_request_count,
                serial_waves: report.analysis.serial_waves,
                projected_s3_rtt_ms: cand_rtt_ms,
                rtt_delta_ms,
                row_group_pruning_pct: report.analysis.row_group_pruning_pct,
                overlap_pct: report.analysis.overlap_pct,
                bytes_saved,
                bytes_reduction_pct,
                speedup_factor,
                parity_verified,
                report,
            },
            cand_path,
        ));
    }

    // Rank best candidate first: parity must not fail, then lowest bytes in the worst run,
    // then fewest causal RTT waves, then smallest on-disk file size.
    evaluated.sort_by(|(a, _), (b, _)| {
        let a_ok = a.parity_verified != Some(false);
        let b_ok = b.parity_verified != Some(false);
        b_ok.cmp(&a_ok)
            .then_with(|| a.bytes_max.cmp(&b.bytes_max))
            .then_with(|| a.serial_waves.cmp(&b.serial_waves))
            .then_with(|| a.http_requests.cmp(&b.http_requests))
            .then_with(|| a.file_size_bytes.cmp(&b.file_size_bytes))
    });

    // Never recommend or write a layout that changes results or downloads as much as the input.
    let recommended_index = evaluated
        .first()
        .filter(|(best, _)| best.parity_verified != Some(false) && best.bytes_max < baseline_bytes)
        .map(|_| 0);

    let mut written_output_path = None;
    if let (Some(dest), Some((_, best_path))) = (
        &opts.out_parquet,
        recommended_index.and_then(|i: usize| evaluated.get(i)),
    ) {
        if let Some(parent) = dest.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        std::fs::copy(best_path, dest)?;
        written_output_path = Some(dest.display().to_string());
    }

    // Release temporary candidate directory immediately via RAII drop guard.
    drop(work_dir);

    let candidates: Vec<EvaluatedCandidate> = evaluated.into_iter().map(|(c, _)| c).collect();
    let cost_projections = if let Some(best) = recommended_index.and_then(|i| candidates.get(i)) {
        compute_cost_projections(
            baseline.analysis.total_bytes_downloaded,
            baseline.analysis.http_request_count,
            best.bytes_downloaded,
            best.http_requests,
            opts.queries_per_day,
        )
    } else {
        Vec::new()
    };

    Ok(OptimizeReport {
        input_file: opts.input_path.display().to_string(),
        input_file_size_bytes: input.file_size(),
        query: opts.query.clone(),
        engine: baseline.engine.name.clone(),
        inferred_sort_columns: sort_columns,
        queries_per_day: opts.queries_per_day,
        repeat,
        baseline,
        baseline_bytes_min,
        baseline_bytes_max,
        candidates,
        recommended_index,
        written_output_path,
        cost_projections,
    })
}

/// Computes cloud egress + API request cost projections across all standard profiles.
pub fn compute_cost_projections(
    baseline_bytes: u64,
    baseline_requests: usize,
    optimized_bytes: u64,
    optimized_requests: usize,
    queries_per_day: u64,
) -> Vec<CloudCostProjection> {
    let monthly_queries = (queries_per_day as f64) * DAYS_PER_MONTH;
    CloudPricingProfile::standard_profiles()
        .into_iter()
        .map(|profile| {
            let baseline_1m = profile.cost_usd(baseline_bytes, baseline_requests, 1_000_000.0);
            let optimized_1m = profile.cost_usd(optimized_bytes, optimized_requests, 1_000_000.0);
            let baseline_mo = profile.cost_usd(baseline_bytes, baseline_requests, monthly_queries);
            let optimized_mo =
                profile.cost_usd(optimized_bytes, optimized_requests, monthly_queries);
            let monthly_savings = baseline_mo - optimized_mo;
            CloudCostProjection {
                profile_id: profile.id,
                label: profile.label,
                baseline_usd_per_1m_queries: round_cents(baseline_1m),
                optimized_usd_per_1m_queries: round_cents(optimized_1m),
                baseline_monthly_usd: round_cents(baseline_mo),
                optimized_monthly_usd: round_cents(optimized_mo),
                monthly_savings_usd: round_cents(monthly_savings),
                annual_savings_usd: round_cents(monthly_savings * 12.0),
            }
        })
        .collect()
}

pub(crate) fn round_cents(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

/// The Parquet files to optimize: one file, or a folder whose files are combined into one.
pub(crate) struct OptimizeInput {
    paths: Vec<PathBuf>,
    /// Layout of each file, never empty.
    pub(crate) maps: Vec<ParquetFileMap>,
}

impl OptimizeInput {
    /// Finds and checks the input. `out` must not land inside an input folder, where the next
    /// reader would count its rows twice.
    pub(crate) fn open(path: &Path, out: Option<&Path>) -> Result<Self> {
        let paths = if path.is_dir() {
            if let Some(out) = out {
                reject_output_inside(path, out)?;
            }
            folder_files(path)?
        } else if path.is_file() {
            vec![path.to_path_buf()]
        } else {
            return Err(Error::InvalidPath(path.to_path_buf()));
        };
        let maps = paths
            .iter()
            .map(|p| decode_parquet_file(p))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { paths, maps })
    }

    pub(crate) fn num_rows(&self) -> u64 {
        self.maps.iter().map(|m| m.num_rows).sum()
    }

    pub(crate) fn file_size(&self) -> u64 {
        self.maps.iter().map(|m| m.file_size).sum()
    }

    /// Reads every row, in file name order.
    pub(crate) fn load(&self) -> Result<RecordBatch> {
        load_as_single_batch(&self.paths)
    }
}

fn reject_output_inside(folder: &Path, out: &Path) -> Result<()> {
    // The output need not exist yet, so compare its closest existing parent.
    let absolute = std::path::absolute(out)?;
    let parent = absolute.ancestors().skip(1).find(|p| p.exists());
    if let Some(parent) = parent {
        if parent.canonicalize()?.starts_with(folder.canonicalize()?) {
            return Err(Error::Config(format!(
                "`--out` is inside the input folder `{}`, so its rows would be read twice: write it elsewhere",
                folder.display()
            )));
        }
    }
    Ok(())
}

fn folder_files(folder: &Path) -> Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    walk_dataset_files(folder, folder, 0, &mut found)?;
    found.sort();
    if found
        .iter()
        .any(|(rel, _, _)| rel.contains("_delta_log/") || rel.ends_with(".metadata.json"))
    {
        return Err(Error::Config(format!(
            "`{}` is a Delta or Iceberg table, whose files must not be rewritten directly: use the table's own OPTIMIZE or rewrite command",
            folder.display()
        )));
    }
    let files: Vec<(String, PathBuf)> = found
        .into_iter()
        .filter(|(_, _, is_parquet)| *is_parquet)
        .map(|(rel, path, _)| (rel, path))
        .collect();
    let partition = files.iter().find_map(|(rel, _)| {
        let (dirs, _) = rel.rsplit_once('/')?;
        dirs.split('/').find(|dir| dir.contains('='))
    });
    if let Some(partition) = partition {
        return Err(Error::Config(format!(
            "`{}` is partitioned (`{partition}`), and combining its files would lose the values stored in folder names: optimize one partition folder at a time",
            folder.display()
        )));
    }
    if files.is_empty() {
        return Err(Error::InvalidPath(folder.to_path_buf()));
    }
    Ok(files.into_iter().map(|(_, path)| path).collect())
}

/// Schema shared by all files; a column is nullable if it is in any of them.
fn common_schema(paths: &[PathBuf], schemas: &[SchemaRef]) -> Result<SchemaRef> {
    let first = &schemas[0];
    let mut fields: Vec<Field> = first.fields().iter().map(|f| f.as_ref().clone()).collect();
    for (path, schema) in paths.iter().zip(schemas).skip(1) {
        let same = schema.fields().len() == fields.len()
            && schema
                .fields()
                .iter()
                .zip(&fields)
                .all(|(a, b)| a.name() == b.name() && a.data_type() == b.data_type());
        if !same {
            return Err(Error::Config(format!(
                "`{}` and `{}` have different columns or types, so they cannot be combined",
                paths[0].display(),
                path.display()
            )));
        }
        for (field, other) in fields.iter_mut().zip(schema.fields()) {
            if other.is_nullable() {
                field.set_nullable(true);
            }
        }
    }
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        first.metadata().clone(),
    )))
}

fn load_as_single_batch(paths: &[PathBuf]) -> Result<RecordBatch> {
    let arrow_err = |e| Error::Config(format!("failed reading Arrow batch: {e}"));
    let mut readers = Vec::with_capacity(paths.len());
    for path in paths {
        readers.push(ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?);
    }
    let schemas: Vec<SchemaRef> = readers.iter().map(|r| Arc::clone(r.schema())).collect();
    let schema = common_schema(paths, &schemas)?;
    let mut batches = Vec::new();
    for reader in readers {
        for batch in reader.with_batch_size(65_536).build()? {
            let batch = batch.map_err(arrow_err)?;
            let columns = batch.columns().to_vec();
            batches.push(RecordBatch::try_new(Arc::clone(&schema), columns).map_err(arrow_err)?);
        }
    }
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    if batches.len() == 1 {
        return Ok(batches.remove(0));
    }
    concat_batches(&schema, &batches)
        .map_err(|e| Error::Config(format!("failed concatenating Arrow batches: {e}")))
}

/// Sorts an Arrow [`RecordBatch`] in ascending order by `sort_columns` (nulls last)
/// using pure safe Rust and `arrow_select::take::take`.
pub fn sort_record_batch(batch: &RecordBatch, sort_columns: &[String]) -> Result<RecordBatch> {
    if sort_columns.is_empty() || batch.num_rows() <= 1 {
        return Ok(batch.clone());
    }
    let col_refs = resolve_sort_arrays(batch, sort_columns)?;

    let n = batch.num_rows();
    let mut order: Vec<u32> = (0..n as u32).collect();
    order.sort_by(|&a, &b| {
        let ia = a as usize;
        let ib = b as usize;
        for col in &col_refs {
            let cmp = compare_array_values(col.as_ref(), ia, ib);
            if cmp != Ordering::Equal {
                return cmp;
            }
        }
        ia.cmp(&ib)
    });

    take_rows(batch, order)
}

/// Orders an Arrow [`RecordBatch`] along a Z-order curve over `columns` (at most 4).
///
/// Values are replaced by their dense rank scaled to 16 bits, so columns of any type and
/// cardinality contribute equally, then the bits are interleaved. Neighbouring rows end up
/// close in every column, which lets min/max statistics prune filters on any of them.
pub fn sort_record_batch_zorder(batch: &RecordBatch, columns: &[String]) -> Result<RecordBatch> {
    const RANK_BITS: u32 = 16;
    if columns.len() > 4 {
        return Err(Error::Config(
            "Z-order supports at most 4 columns; more would dilute pruning on each".into(),
        ));
    }
    if columns.is_empty() || batch.num_rows() <= 1 {
        return Ok(batch.clone());
    }
    let mut keys = vec![0_u64; batch.num_rows()];
    let stride = columns.len() as u32;
    for (offset, array) in resolve_sort_arrays(batch, columns)?.iter().enumerate() {
        let mut order: Vec<u32> = (0..batch.num_rows() as u32).collect();
        let compare = |a: u32, b: u32| compare_array_values(array.as_ref(), a as usize, b as usize);
        order.sort_by(|&a, &b| compare(a, b));
        let mut ranks = vec![0_u64; order.len()];
        for pair in order.windows(2) {
            let step = u64::from(compare(pair[0], pair[1]) != Ordering::Equal);
            ranks[pair[1] as usize] = ranks[pair[0] as usize] + step;
        }
        let highest = order.last().map_or(0, |&i| ranks[i as usize]).max(1);
        for (key, rank) in keys.iter_mut().zip(ranks) {
            let scaled = rank * ((1 << RANK_BITS) - 1) / highest;
            for bit in 0..RANK_BITS {
                *key |= ((scaled >> bit) & 1) << (bit * stride + (stride - 1 - offset as u32));
            }
        }
    }
    let mut order: Vec<u32> = (0..batch.num_rows() as u32).collect();
    order.sort_by_key(|&i| keys[i as usize]);
    take_rows(batch, order)
}

fn resolve_sort_arrays(batch: &RecordBatch, sort_columns: &[String]) -> Result<Vec<ArrayRef>> {
    let schema = batch.schema();
    sort_columns
        .iter()
        .map(|col_name| {
            let idx = schema.index_of(col_name).map_err(|_| {
                Error::Config(format!(
                    "sort column `{col_name}` missing from Arrow schema"
                ))
            })?;
            Ok(Arc::clone(batch.column(idx)))
        })
        .collect()
}

fn take_rows(batch: &RecordBatch, order: Vec<u32>) -> Result<RecordBatch> {
    let schema = batch.schema();
    let indices = UInt32Array::from(order);
    let mut sorted_cols: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for col in batch.columns() {
        let taken = take(col.as_ref(), &indices, None)
            .map_err(|e| Error::Config(format!("Arrow take failed during sort: {e}")))?;
        sorted_cols.push(taken);
    }
    RecordBatch::try_new(schema, sorted_cols)
        .map_err(|e| Error::Config(format!("failed rebuilding sorted RecordBatch: {e}")))
}

fn compare_array_values(arr: &dyn Array, a: usize, b: usize) -> Ordering {
    match (arr.is_null(a), arr.is_null(b)) {
        (true, true) => return Ordering::Equal,
        (true, false) => return Ordering::Greater,
        (false, true) => return Ordering::Less,
        (false, false) => {}
    }
    match arr.data_type() {
        DataType::Int8 => cmp_typed::<Int8Type>(arr, a, b, |x, y| x.cmp(&y)),
        DataType::Int16 => cmp_typed::<Int16Type>(arr, a, b, |x, y| x.cmp(&y)),
        DataType::Int32 => cmp_typed::<Int32Type>(arr, a, b, |x, y| x.cmp(&y)),
        DataType::Int64 => cmp_typed::<Int64Type>(arr, a, b, |x, y| x.cmp(&y)),
        DataType::UInt8 => cmp_typed::<UInt8Type>(arr, a, b, |x, y| x.cmp(&y)),
        DataType::UInt16 => cmp_typed::<UInt16Type>(arr, a, b, |x, y| x.cmp(&y)),
        DataType::UInt32 => cmp_typed::<UInt32Type>(arr, a, b, |x, y| x.cmp(&y)),
        DataType::UInt64 => cmp_typed::<UInt64Type>(arr, a, b, |x, y| x.cmp(&y)),
        DataType::Float32 => cmp_typed::<Float32Type>(arr, a, b, |x, y| x.total_cmp(&y)),
        DataType::Float64 => cmp_typed::<Float64Type>(arr, a, b, |x, y| x.total_cmp(&y)),
        DataType::Boolean => arr
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map_or(Ordering::Equal, |v| v.value(a).cmp(&v.value(b))),
        DataType::Date32 => cmp_typed::<Date32Type>(arr, a, b, |x, y| x.cmp(&y)),
        DataType::Date64 => cmp_typed::<Date64Type>(arr, a, b, |x, y| x.cmp(&y)),
        DataType::Timestamp(arrow_schema::TimeUnit::Second, _) => {
            cmp_typed::<TimestampSecondType>(arr, a, b, |x, y| x.cmp(&y))
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, _) => {
            cmp_typed::<TimestampMillisecondType>(arr, a, b, |x, y| x.cmp(&y))
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _) => {
            cmp_typed::<TimestampMicrosecondType>(arr, a, b, |x, y| x.cmp(&y))
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, _) => {
            cmp_typed::<TimestampNanosecondType>(arr, a, b, |x, y| x.cmp(&y))
        }
        DataType::Decimal128(_, _) => cmp_typed::<Decimal128Type>(arr, a, b, |x, y| x.cmp(&y)),
        DataType::Utf8 => arr
            .as_any()
            .downcast_ref::<StringArray>()
            .map_or(Ordering::Equal, |v| v.value(a).cmp(v.value(b))),
        DataType::LargeUtf8 => arr
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map_or(Ordering::Equal, |v| v.value(a).cmp(v.value(b))),
        DataType::Utf8View => arr
            .as_any()
            .downcast_ref::<StringViewArray>()
            .map_or(Ordering::Equal, |v| v.value(a).cmp(v.value(b))),
        DataType::Binary => arr
            .as_any()
            .downcast_ref::<BinaryArray>()
            .map_or(Ordering::Equal, |v| v.value(a).cmp(v.value(b))),
        DataType::LargeBinary => arr
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .map_or(Ordering::Equal, |v| v.value(a).cmp(v.value(b))),
        _ => Ordering::Equal,
    }
}

fn cmp_typed<T>(
    arr: &dyn Array,
    a: usize,
    b: usize,
    f: impl Fn(T::Native, T::Native) -> Ordering,
) -> Ordering
where
    T: arrow_array::ArrowPrimitiveType,
{
    arr.as_any()
        .downcast_ref::<arrow_array::PrimitiveArray<T>>()
        .map_or(Ordering::Equal, |v| f(v.value(a), v.value(b)))
}

pub(crate) fn write_parquet_candidate(
    batch: &RecordBatch,
    out_path: &Path,
    spec: &LayoutCandidateSpec,
) -> Result<()> {
    let mut builder = WriterProperties::builder()
        .set_compression(spec.compression.to_parquet_compression())
        .set_max_row_group_row_count(Some(spec.row_group_rows.max(1)))
        .set_data_page_row_count_limit((spec.row_group_rows / 4).clamp(256, 16_384));

    builder = if spec.page_index {
        builder
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_offset_index_disabled(false)
    } else {
        builder
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_offset_index_disabled(true)
    };

    if spec.bloom_filter_on_sort_keys {
        for col in &spec.sort_columns {
            builder = builder.set_column_bloom_filter_enabled(ColumnPath::from(col.as_str()), true);
        }
    }

    let props = builder.build();
    let file = File::create(out_path)?;
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props))?;
    writer.write(batch)?;
    writer.close()?;
    Ok(())
}

static NEXT_TEMP_DIR_ID: AtomicU64 = AtomicU64::new(0);

/// RAII guard that removes its temporary candidate workspace on drop (including
/// early error returns or panics).
pub(crate) struct TempDirGuard(PathBuf);

impl TempDirGuard {
    pub(crate) fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub(crate) fn create_temp_work_dir() -> Result<TempDirGuard> {
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = NEXT_TEMP_DIR_ID.fetch_add(1, AtomicOrdering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "parqscope-optimize-{}-{ts}-{seq}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir)?;
    Ok(TempDirGuard(dir))
}

/// Renders a rich terminal summary comparing baseline vs all counterfactual
/// layouts, verified result parity, and monthly/annual cloud cost projections.
pub fn render_optimize_terminal(report: &OptimizeReport) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "parqscope optimize — Counterfactual Physical Layout Advisor"
    );
    let _ = writeln!(
        out,
        "Input: {} ({}) | Engine: {}",
        report.input_file,
        format_bytes(report.input_file_size_bytes),
        report.engine
    );
    let _ = writeln!(out, "Query: {}", report.query);
    if report.inferred_sort_columns.is_empty() {
        let _ = writeln!(
            out,
            "Sort key: none inferred (pass --sort-by <col> to test sorted layouts)"
        );
    } else {
        let _ = writeln!(
            out,
            "Sort key: {} (verified against schema)",
            report.inferred_sort_columns.join(", ")
        );
    }

    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "  {:<36} {:>11} {:>5} {:>5} {:>8} {:>8} {:>9} {:>15} {:>6}",
        "LAYOUT", "DOWNLOADED", "REQS", "WAVES", "RTT", "PRUNED", "FILE SIZE", "DELTA", "PARITY"
    );
    let _ = writeln!(out, "  {}", "-".repeat(111));

    let varies = |min: u64, max: u64| {
        if bytes_vary(min as f64, max as f64) {
            format!("  varies {}", range_label(min as f64, max as f64))
        } else {
            String::new()
        }
    };
    let base_a = &report.baseline.analysis;
    let _ = writeln!(
        out,
        "  {:<36} {:>11} {:>5} {:>5} {:>8} {:>7.1}% {:>9} {:>15} {:>6}{}",
        "baseline (original)",
        format_bytes(base_a.total_bytes_downloaded),
        base_a.http_request_count,
        base_a.serial_waves,
        format!("~{}ms", base_a.projected_s3_rtt_ms),
        base_a.row_group_pruning_pct,
        format_bytes(report.input_file_size_bytes),
        "—",
        "base",
        varies(report.baseline_bytes_min, report.baseline_bytes_max)
    );

    for (idx, cand) in report.candidates.iter().enumerate() {
        let marker = if report.recommended_index == Some(idx) {
            "★ "
        } else {
            "  "
        };
        let label = format!("{marker}{}", cand.spec.name);
        let delta = if cand.bytes_saved > 0 {
            format!(
                "-{:.1}% ({:.1}x)",
                cand.bytes_reduction_pct, cand.speedup_factor
            )
        } else if cand.bytes_saved < 0 {
            format!("+{:.1}%", -cand.bytes_reduction_pct)
        } else {
            "0.0%".to_string()
        };
        let parity = match cand.parity_verified {
            Some(true) => "OK",
            Some(false) => "DIFF!",
            None => "n/a",
        };
        let _ = writeln!(
            out,
            "  {:<36} {:>11} {:>5} {:>5} {:>8} {:>7.1}% {:>9} {:>15} {:>6}{}",
            truncate_str(&label, 36),
            format_bytes(cand.bytes_downloaded),
            cand.http_requests,
            cand.serial_waves,
            format!("~{}ms", cand.projected_s3_rtt_ms),
            cand.row_group_pruning_pct,
            format_bytes(cand.file_size_bytes),
            delta,
            parity,
            varies(cand.bytes_min, cand.bytes_max)
        );
    }

    let any_varies = bytes_vary(
        report.baseline_bytes_min as f64,
        report.baseline_bytes_max as f64,
    ) || report
        .candidates
        .iter()
        .any(|c| bytes_vary(c.bytes_min as f64, c.bytes_max as f64));
    if any_varies {
        let _ = writeln!(
            out,
            "\n`varies`: the engine read different amounts in each run. The table shows the median run, and the ranking uses the worst."
        );
    }

    if report.candidates.iter().any(|c| c.runs < report.repeat) {
        let _ = writeln!(out, "\n{FEWER_RUNS_NOTE}");
    }

    if let Some(best) = report.winner() {
        let rtt_note = if best.rtt_delta_ms < 0 {
            format!(", ~{}ms faster S3 RTT", -best.rtt_delta_ms)
        } else {
            String::new()
        };
        let _ = writeln!(
            out,
            "\nRecommended Layout: {} — saves {} / query ({:.1}% smaller, {:.1}x less egress, {} -> {} causal waves{rtt_note}).",
            best.spec.name,
            format_bytes(best.bytes_saved.max(0) as u64),
            best.bytes_reduction_pct,
            best.speedup_factor,
            base_a.serial_waves,
            best.serial_waves,
        );
        if let Some(ref saved) = report.written_output_path {
            let _ = writeln!(out, "Wrote optimized Parquet file to: {saved}");
        }
    } else if let Some(best) = report.candidates.first() {
        let reason = if best.parity_verified == Some(false) {
            "No layout recommended: query results changed when rows were reordered. \
             If the query uses LIMIT, add an ORDER BY so its result is well defined."
        } else if best.bytes_saved > 0 {
            "No tested layout beats the original in every run. Keep it."
        } else {
            "No tested layout beats the original for this query. Keep it."
        };
        let _ = writeln!(out, "\n{reason}");
    }

    if !report.cost_projections.is_empty() {
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "Cloud Egress & API Cost Projections ({} queries/day = {} queries/month):",
            report.queries_per_day,
            report.queries_per_day.saturating_mul(30)
        );
        let _ = writeln!(
            out,
            "  {:<38} {:>12} {:>12} {:>13} {:>13}",
            "CLOUD PROFILE", "BASE / MO", "OPT / MO", "SAVED / MO", "SAVED / YR"
        );
        let _ = writeln!(out, "  {}", "-".repeat(94));
        for p in &report.cost_projections {
            let base = format!("${:.2}", p.baseline_monthly_usd);
            let opt = format!("${:.2}", p.optimized_monthly_usd);
            let save_mo = format!("${:.2}", p.monthly_savings_usd);
            let save_yr = format!("${:.2}", p.annual_savings_usd);
            let _ = writeln!(
                out,
                "  {:<38} {:>12} {:>12} {:>13} {:>13}",
                p.label, base, opt, save_mo, save_yr
            );
        }
    }

    out
}

pub(crate) fn truncate_str(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    let truncated: String = s.chars().take(max_chars.saturating_sub(1)).collect();
    format!("{truncated}…")
}

/// A custom engine whose `n`-th call downloads `sizes[n]` bytes and always returns one result.
#[cfg(all(test, unix))]
pub(crate) fn unsteady_command(dir: &Path, sizes: &[u32]) -> String {
    let (calls, list) = (dir.join("calls"), dir.join("sizes"));
    std::fs::write(&calls, "0").unwrap();
    let last_bytes: Vec<String> = sizes.iter().map(|n| (n - 1).to_string()).collect();
    std::fs::write(&list, last_bytes.join("\n") + "\n").unwrap();
    format!(
        "n=$(($(cat '{calls}') + 1)); echo $n > '{calls}'; \
         curl -sf -o /dev/null -r 0-$(sed -n ${{n}}p '{list}') '{{{{url}}}}' && echo same",
        calls = calls.display(),
        list = list.display()
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::synth::{generate_parquet, SynthConfig, SynthLayout, DEFAULT_DEMO_QUERY};

    #[test]
    fn infers_equality_before_range_sort_columns_from_sql() {
        let schema = vec![
            "id".to_string(),
            "event_date".to_string(),
            "region".to_string(),
            "amount".to_string(),
        ];
        let cols = infer_sort_columns_from_sql(
            "SELECT COUNT(*), SUM(amount) FROM data WHERE amount > 100 AND event_date = 20250115 AND region = 'us-east'",
            &schema,
        );
        assert_eq!(cols, vec!["event_date", "region", "amount"]);
    }

    #[test]
    fn computes_exact_cloud_egress_and_api_costs() {
        let projs = compute_cost_projections(
            8 * 1024 * 1024, // 8 MiB baseline
            66,              // 66 GETs baseline
            256 * 1024,      // 256 KiB optimized
            4,               // 4 GETs optimized
            10_000,          // 10k queries/day = 300k/mo
        );
        let internet = projs
            .iter()
            .find(|p| p.profile_id == "s3-internet")
            .unwrap();
        assert!(internet.monthly_savings_usd > 150.0);
        assert!(internet.optimized_monthly_usd < internet.baseline_monthly_usd);

        let same_region = projs
            .iter()
            .find(|p| p.profile_id == "s3-same-region")
            .unwrap();
        assert!(same_region.monthly_savings_usd > 0.0);
    }

    #[tokio::test]
    async fn optimize_counterfactually_improves_shuffled_parquet_with_verified_parity() {
        let dir = tempfile::tempdir().unwrap();
        let shuffled = dir.path().join("shuffled.parquet");
        let out_opt = dir.path().join("optimized.parquet");
        generate_parquet(
            &shuffled,
            &SynthConfig {
                rows: 16_000,
                row_group_rows: 1_000,
                layout: SynthLayout::Shuffled,
                ..Default::default()
            },
        )
        .unwrap();

        let report = run_optimize(&OptimizeOptions {
            input_path: shuffled,
            query: DEFAULT_DEMO_QUERY.to_string(),
            engine: EngineKind::BuiltinProbe,
            custom_cmd: None,
            sort_by: Vec::new(), // auto-inferred from SQL WHERE event_date = 20250115
            codecs: vec![CodecChoice::Snappy, CodecChoice::Gzip],
            row_group_rows: Some(1_000),
            test_bloom: true,
            queries_per_day: 10_000,
            repeat: 2,
            network_profile: NetworkProfile::local(),
            out_parquet: Some(out_opt.clone()),
        })
        .await
        .unwrap();

        assert_eq!(report.inferred_sort_columns, vec!["event_date"]);
        assert_eq!(report.candidates.len(), 3);
        let winner = report.winner().unwrap();
        assert!(
            winner.bytes_saved > 0,
            "sorted counterfactual candidate must download strictly fewer bytes than shuffled baseline"
        );
        assert!(
            winner.bytes_reduction_pct > 50.0,
            "expected >50% byte reduction on shuffled->sorted, got {:.1}%",
            winner.bytes_reduction_pct
        );
        assert!(
            winner.row_group_pruning_pct > report.baseline.analysis.row_group_pruning_pct,
            "sorted candidate must prune more row groups"
        );
        assert!(
            out_opt.is_file(),
            "winning optimized Parquet file must be written to --out"
        );

        let rendered = render_optimize_terminal(&report);
        assert!(rendered.contains("Counterfactual Physical Layout Advisor"));
        assert!(rendered.contains("Cloud Egress & API Cost Projections"));
        assert!(rendered.contains("RTT"));
        assert!(rendered.contains("ms"));
    }

    #[test]
    fn infers_qualified_reversed_in_and_order_by_fallback() {
        let schema = vec![
            "id".to_string(),
            "event_date".to_string(),
            "region".to_string(),
            "amount".to_string(),
        ];

        // Table-qualified columns (`t.col`), reversed equality (`20250115 = t.event_date`),
        // `IN (...)` treated as equality, and range predicates (`BETWEEN`, `<`) after equalities.
        let cols = infer_sort_columns_from_sql(
            "SELECT t.id, SUM(t.amount) FROM data t WHERE t.amount BETWEEN 10 AND 500 AND 20250115 = t.event_date AND \"t\".\"region\" IN ('us-east', 'eu-west')",
            &schema,
        );
        assert_eq!(cols, vec!["event_date", "region", "amount"]);

        // Reversed range (`100 < amount`) + deduplication when same column has both range and equality.
        let dedup = infer_sort_columns_from_sql(
            "SELECT * FROM data WHERE 100 < amount AND event_date >= 20250101 AND event_date = 20250115",
            &schema,
        );
        assert_eq!(dedup, vec!["event_date", "amount"]);

        // ORDER BY fallback when WHERE clause is absent.
        let order_no_where = infer_sort_columns_from_sql(
            "SELECT id, amount FROM data t ORDER BY t.event_date DESC NULLS LAST, region ASC LIMIT 100",
            &schema,
        );
        assert_eq!(order_no_where, vec!["event_date", "region"]);

        // ORDER BY fallback when WHERE yields no schema-matching columns.
        let order_nonmatching_where = infer_sort_columns_from_sql(
            "SELECT * FROM data WHERE 1 = 1 ORDER BY amount DESC, event_date ASC",
            &schema,
        );
        assert_eq!(order_nonmatching_where, vec!["amount", "event_date"]);

        // Non-empty WHERE match takes priority over ORDER BY.
        let where_wins = infer_sort_columns_from_sql(
            "SELECT * FROM data WHERE region IN ('us-east') ORDER BY amount DESC",
            &schema,
        );
        assert_eq!(where_wins, vec!["region"]);
    }

    #[tokio::test]
    async fn multi_row_group_grid_tests_finer_rg_and_tracks_rtt_delta() {
        let dir = tempfile::tempdir().unwrap();
        let shuffled = dir.path().join("shuffled_16k.parquet");
        generate_parquet(
            &shuffled,
            &SynthConfig {
                rows: 16_384,
                row_group_rows: 1_024,
                layout: SynthLayout::Shuffled,
                ..Default::default()
            },
        )
        .unwrap();

        let report = run_optimize(&OptimizeOptions {
            input_path: shuffled,
            query: DEFAULT_DEMO_QUERY.to_string(),
            engine: EngineKind::BuiltinProbe,
            custom_cmd: None,
            sort_by: Vec::new(),
            codecs: vec![CodecChoice::Snappy, CodecChoice::Gzip],
            row_group_rows: None, // Auto-tuned multi-RG grid
            test_bloom: false,
            queries_per_day: 5_000,
            repeat: 1,
            network_profile: NetworkProfile::local(),
            out_parquet: None,
        })
        .await
        .unwrap();

        // Expect 2 base-RG codecs + 1 finer-RG candidate (<= 6 total).
        assert_eq!(report.candidates.len(), 3);
        let distinct_rgs: BTreeSet<usize> = report
            .candidates
            .iter()
            .map(|c| c.spec.row_group_rows)
            .collect();
        assert_eq!(
            distinct_rgs.len(),
            2,
            "multi-RG grid must evaluate both auto-tuned and finer RG sizes, got {distinct_rgs:?}"
        );
        for c in &report.candidates {
            assert_eq!(
                c.rtt_delta_ms,
                c.projected_s3_rtt_ms as i64 - report.baseline.analysis.projected_s3_rtt_ms as i64
            );
        }
        let winner = report.winner().unwrap();
        assert!(winner.rtt_delta_ms <= 0);
        let rendered = render_optimize_terminal(&report);
        assert!(rendered.contains(&format!("~{}ms", winner.projected_s3_rtt_ms)));
    }

    #[test]
    fn zorder_keeps_every_row_and_tightens_ranges_on_both_columns() {
        use arrow_array::{Int64Array, StringArray};
        use arrow_schema::{Field, Schema};
        let n = 4_096_i64;
        let a: Vec<i64> = (0..n).map(|i| (i * 1_103) % n).collect();
        let b: Vec<Option<String>> = (0..n)
            .map(|i| (i % 97 != 0).then(|| format!("{:05}", (i * 2_741) % n)))
            .collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(a)),
                Arc::new(StringArray::from(b)),
            ],
        )
        .unwrap();
        let cols = ["a".to_string(), "b".to_string()];
        let z = sort_record_batch_zorder(&batch, &cols).unwrap();
        let by_a = |rb: &RecordBatch| sort_record_batch(rb, &cols[..1]).unwrap();
        assert_eq!(by_a(&z), by_a(&batch), "rows must be a permutation");

        // Row groups a point lookup must read, out of 16.
        let touched = |rb: &RecordBatch, col: usize| {
            let sorted = sort_record_batch(rb, &cols[col..=col]).unwrap();
            let probe = sorted.column(col).slice(1_000, 1);
            (0..16)
                .filter(|g| {
                    let chunk = rb.slice(g * 256, 256);
                    let chunk = sort_record_batch(&chunk, &cols[col..=col]).unwrap();
                    let valid = 256 - chunk.column(col).null_count();
                    let ends = concat_batches(
                        &chunk.schema(),
                        &[
                            chunk.slice(0, 1),
                            sorted.slice(1_000, 1),
                            chunk.slice(valid - 1, 1),
                        ],
                    )
                    .unwrap();
                    assert_eq!(ends.column(col).slice(1, 1).as_ref(), probe.as_ref());
                    let c = ends.column(col).as_ref();
                    compare_array_values(c, 0, 1).is_le() && compare_array_values(c, 1, 2).is_le()
                })
                .count()
        };
        let sorted = sort_record_batch(&batch, &cols).unwrap();
        assert!(touched(&sorted, 1) >= 14, "sorting by a leaves b scattered");
        assert!(touched(&z, 0) <= 6 && touched(&z, 1) <= 6);
        assert!(sort_record_batch_zorder(&batch, &vec!["a".to_string(); 5]).is_err());
    }

    #[test]
    fn temp_dir_guard_cleans_up_on_drop() {
        let guard = create_temp_work_dir().unwrap();
        let path = guard.path().to_path_buf();
        std::fs::write(path.join("probe.tmp"), b"ok").unwrap();
        assert!(path.is_dir());
        drop(guard);
        assert!(!path.exists(), "TempDirGuard must remove workspace on drop");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_lucky_run_does_not_win_and_losers_are_not_repeated() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.parquet");
        generate_parquet(
            &input,
            &SynthConfig {
                rows: 16_000,
                ..Default::default()
            },
        )
        .unwrap();
        let sizes = [
            5_000, 5_000, 5_000, // input
            1_000, 9_000, 1_000, // snappy: cheapest at first sight, worst later
            2_000, 2_000, 2_000, // gzip: steady
            3_000, // zstd: cannot win after one run
        ];
        let report = run_optimize(&OptimizeOptions {
            input_path: input,
            query: DEFAULT_DEMO_QUERY.to_string(),
            engine: EngineKind::Custom,
            custom_cmd: Some(unsteady_command(dir.path(), &sizes)),
            sort_by: Vec::new(),
            codecs: vec![CodecChoice::Snappy, CodecChoice::Gzip, CodecChoice::Zstd],
            row_group_rows: Some(1_000),
            test_bloom: false,
            queries_per_day: 1_000,
            repeat: 3,
            network_profile: NetworkProfile::local(),
            out_parquet: None,
        })
        .await
        .unwrap();
        let ranked: Vec<_> = report
            .candidates
            .iter()
            .map(|c| (c.spec.compression, c.bytes_downloaded, c.bytes_max, c.runs))
            .collect();
        assert_eq!(
            ranked,
            [
                (CodecChoice::Gzip, 2_000, 2_000, 3),
                (CodecChoice::Zstd, 3_000, 3_000, 1),
                (CodecChoice::Snappy, 1_000, 9_000, 3),
            ]
        );
        let text = render_optimize_terminal(&report);
        assert!(text.contains("varies 1000 B to 8.79 KiB"), "{text}");
    }

    #[tokio::test]
    async fn a_layout_that_downloads_more_is_not_recommended_or_written() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("sorted.parquet");
        let out = dir.path().join("out.parquet");
        generate_parquet(
            &input,
            &SynthConfig {
                rows: 16_000,
                row_group_rows: 1_000,
                layout: SynthLayout::Sorted,
                ..Default::default()
            },
        )
        .unwrap();
        let report = run_optimize(&OptimizeOptions {
            input_path: input,
            query: DEFAULT_DEMO_QUERY.to_string(),
            engine: EngineKind::BuiltinProbe,
            custom_cmd: None,
            sort_by: vec!["order_id".into()],
            codecs: vec![CodecChoice::Uncompressed],
            row_group_rows: Some(16_000),
            test_bloom: false,
            queries_per_day: 1_000,
            repeat: 1,
            network_profile: NetworkProfile::local(),
            out_parquet: Some(out.clone()),
        })
        .await
        .unwrap();
        assert!(report.candidates[0].bytes_saved < 0);
        assert!(report.winner().is_none() && report.cost_projections.is_empty());
        assert!(!out.exists());
        let text = render_optimize_terminal(&report);
        assert!(text.contains("Keep it") && !text.contains('★'), "{text}");
    }
}
