//! Layout optimization for a whole set of queries (`parqscope optimize --workload`).
//!
//! Sorting a file for one query can make another one slower. This module traces every
//! query of a workload against each candidate layout, ranks layouts by weighted bytes
//! downloaded, and reports which queries a layout makes worse. Besides plain sort keys it
//! tries Z-order, which interleaves columns so that filters on any of them can prune.

use std::collections::BTreeMap;
use std::path::PathBuf;

use arrow_array::RecordBatch;
use serde::{Deserialize, Serialize};

use crate::engines::EngineKind;
use crate::error::{Error, Result};
use crate::optimize::{
    auto_tune_row_group_rows, bytes_vary, create_temp_work_dir, find_phrase, finer_row_group_rows,
    infer_sort_columns_from_sql, range_label, round_cents, sort_record_batch,
    sort_record_batch_zorder, truncate_str, write_parquet_candidate, CloudCostProjection,
    CloudPricingProfile, CodecChoice, LayoutCandidateSpec, OptimizeInput, DAYS_PER_MONTH,
    FEWER_RUNS_NOTE,
};
use crate::parquet_map::ParquetFileMap;
use crate::report::format_bytes;
use crate::runner::{trace_query, TraceRunOptions};
use crate::trace::{NetworkProfile, TraceReport};

/// Most queries accepted in one workload; every candidate layout traces all of them.
pub const MAX_WORKLOAD_QUERIES: usize = 50;
/// Most row orders compared before tuning codecs and row groups on the best one.
const MAX_ROW_ORDERS: usize = 8;
/// A query counts as worse when it downloads more than this much extra.
const REGRESSION_PCT: f64 = 5.0;

/// One query of a workload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkloadQuery {
    /// Name shown in reports (`-- name: ...`, or `q1`, `q2`, ...).
    pub name: String,
    /// SQL text without comments.
    pub sql: String,
    /// Relative frequency (`-- weight: ...`, default `1`).
    pub weight: f64,
}

/// Physical row order of a candidate layout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "columns")]
pub enum RowOrder {
    /// Rows stay in the input file's order; only encoding changes.
    Original,
    /// Rows sorted by these columns, most significant first.
    Sorted(Vec<String>),
    /// Rows ordered along a Z-order curve over these columns.
    ZOrder(Vec<String>),
}

impl RowOrder {
    fn label(&self) -> String {
        match self {
            Self::Original => "original order".into(),
            Self::Sorted(cols) => format!("sorted({})", cols.join(",")),
            Self::ZOrder(cols) => format!("zorder({})", cols.join(",")),
        }
    }

    fn columns(&self) -> &[String] {
        match self {
            Self::Original => &[],
            Self::Sorted(cols) | Self::ZOrder(cols) => cols,
        }
    }

    fn apply(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        match self {
            Self::Original => Ok(batch.clone()),
            Self::Sorted(cols) => sort_record_batch(batch, cols),
            Self::ZOrder(cols) => sort_record_batch_zorder(batch, cols),
        }
    }
}

/// Physical settings of one candidate layout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkloadLayout {
    /// Row order.
    pub order: RowOrder,
    /// Compression codec.
    pub compression: CodecChoice,
    /// Maximum rows per row group.
    pub row_group_rows: usize,
    /// Whether Bloom filters are written on the ordering columns.
    pub bloom_filter: bool,
}

impl WorkloadLayout {
    /// Short display name such as `zorder(a,b)+gzip+rg32768`.
    pub fn name(&self) -> String {
        format!(
            "{}+{}+rg{}{}",
            self.order.label(),
            self.compression.as_str(),
            self.row_group_rows,
            if self.bloom_filter { "+bloom" } else { "" }
        )
    }
}

/// Cost of one query on one layout. With several runs, this is the run with median bytes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueryMeasurement {
    /// Bytes downloaded.
    pub bytes_downloaded: u64,
    /// Fewest bytes downloaded in any run.
    #[serde(default)]
    pub bytes_min: u64,
    /// Most bytes downloaded in any run.
    #[serde(default)]
    pub bytes_max: u64,
    /// HTTP requests issued.
    pub http_requests: usize,
    /// Sequential HTTP round trips.
    pub serial_waves: usize,
    /// Row groups skipped, in percent.
    pub row_group_pruning_pct: f64,
    /// Whether results match the input file's (`None` when not comparable).
    pub parity_verified: Option<bool>,
}

/// One evaluated layout. `queries` is parallel to [`WorkloadReport::queries`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkloadCandidate {
    /// Physical settings.
    pub layout: WorkloadLayout,
    /// Rewritten file size.
    pub file_size_bytes: u64,
    /// Per-query cost.
    pub queries: Vec<QueryMeasurement>,
    /// Average bytes per query, weighted by query frequency.
    pub weighted_bytes: f64,
    /// `weighted_bytes` if every query had its best run.
    #[serde(default)]
    pub weighted_bytes_min: f64,
    /// `weighted_bytes` if every query had its worst run. Layouts are ranked by this.
    #[serde(default)]
    pub weighted_bytes_max: f64,
    /// Times this layout was measured. Below [`WorkloadReport::repeat`] when it was ruled out.
    #[serde(default)]
    pub runs: usize,
    /// Reduction of `weighted_bytes` versus the input file, in percent.
    pub bytes_reduction_pct: f64,
    /// Names of queries that download noticeably more than on the input file.
    pub regressed_queries: Vec<String>,
}

impl WorkloadCandidate {
    fn results_match(&self) -> bool {
        self.queries
            .iter()
            .all(|q| q.parity_verified != Some(false))
    }

    fn varies(&self) -> bool {
        bytes_vary(self.weighted_bytes_min, self.weighted_bytes_max)
    }
}

/// Configuration for [`run_workload`].
#[derive(Debug, Clone)]
pub struct WorkloadOptions {
    /// Local Parquet file, or a folder of Parquet files to combine into one.
    pub input_path: PathBuf,
    /// Queries to optimize for.
    pub queries: Vec<WorkloadQuery>,
    /// Engine used for every trace.
    pub engine: EngineKind,
    /// Command template when `engine` is [`EngineKind::Custom`].
    pub custom_cmd: Option<String>,
    /// Restrict row orders to these columns; inferred from the queries when empty.
    pub sort_by: Vec<String>,
    /// Codecs to try. The first is used while comparing row orders. When empty, tries the
    /// input file's own codec, then ZSTD and Gzip.
    pub codecs: Vec<CodecChoice>,
    /// Fixed row-group size; tuned automatically when `None`.
    pub row_group_rows: Option<usize>,
    /// Also try Bloom filters on the winning order's columns.
    pub test_bloom: bool,
    /// Total queries per day across the workload, for cost projections.
    pub queries_per_day: u64,
    /// Times to measure the input file and every layout that could win (at least 1).
    pub repeat: usize,
    /// Simulated network.
    pub network_profile: NetworkProfile,
    /// Where to write the recommended file.
    pub out_parquet: Option<PathBuf>,
}

/// Result of [`run_workload`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkloadReport {
    /// Input path.
    pub input_file: String,
    /// Input size; the total for a folder.
    pub input_file_size_bytes: u64,
    /// Engine used.
    pub engine: String,
    /// Workload queries.
    pub queries: Vec<WorkloadQuery>,
    /// Per-query cost on the input file, parallel to `queries`.
    pub baseline: Vec<QueryMeasurement>,
    /// Weighted average bytes per query on the input file.
    pub baseline_weighted_bytes: f64,
    /// Times the input file and every layout that could win were measured.
    #[serde(default)]
    pub repeat: usize,
    /// Layouts, best first by `weighted_bytes_max`; layouts whose results differ come last.
    pub candidates: Vec<WorkloadCandidate>,
    /// Best layout, or `None` when nothing beats the input file.
    pub recommended_index: Option<usize>,
    /// Best improving layout that makes no query worse, when the recommended one does.
    pub no_regression_index: Option<usize>,
    /// Where the recommended file was written.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub written_output_path: Option<String>,
    /// Queries per day assumed by `cost_projections`.
    pub queries_per_day: u64,
    /// Cloud cost of the input file versus the recommended layout.
    pub cost_projections: Vec<CloudCostProjection>,
}

impl WorkloadReport {
    /// Recommended layout, if any beats the input file.
    pub fn winner(&self) -> Option<&WorkloadCandidate> {
        self.recommended_index.and_then(|i| self.candidates.get(i))
    }
}

/// Parses `;`-separated SQL. Comments before a query may set `-- name: x` and `-- weight: 10`.
pub fn parse_workload(text: &str) -> Result<Vec<WorkloadQuery>> {
    let mut queries: Vec<WorkloadQuery> = Vec::new();
    let mut sql = String::new();
    let mut name: Option<String> = None;
    let mut weight = 1.0_f64;
    let mut rest = text;

    loop {
        let next = rest.chars().next();
        if matches!(next, None | Some(';')) {
            let statement = sql.trim();
            if !statement.is_empty() {
                let name = name
                    .take()
                    .unwrap_or_else(|| format!("q{}", queries.len() + 1));
                queries.push(WorkloadQuery {
                    name,
                    sql: statement.to_string(),
                    weight,
                });
                weight = 1.0;
            }
            sql.clear();
            if next.is_none() {
                break;
            }
            rest = &rest[1..];
        } else if let Some(comment) = rest.strip_prefix("--") {
            let end = comment.find('\n').unwrap_or(comment.len());
            if let Some((key, value)) = comment[..end].split_once(':') {
                let value = value.trim();
                match key.trim().to_ascii_lowercase().as_str() {
                    "name" if !value.is_empty() => name = Some(value.to_string()),
                    "weight" => {
                        weight = value
                            .parse()
                            .ok()
                            .filter(|w: &f64| w.is_finite() && *w > 0.0)
                            .ok_or_else(|| {
                                Error::Config(format!(
                                    "query weight must be a positive number (got `{value}`)"
                                ))
                            })?;
                    }
                    _ => {}
                }
            }
            sql.push(' ');
            rest = &comment[end..];
        } else if let Some(comment) = rest.strip_prefix("/*") {
            let end = comment.find("*/").map_or(comment.len(), |i| i + 2);
            sql.push(' ');
            rest = &comment[end..];
        } else if let Some(quote @ ('\'' | '"')) = next {
            // A doubled quote re-enters this branch, so escapes need no special case.
            let end = rest[1..].find(quote).map_or(rest.len(), |i| i + 2);
            sql.push_str(&rest[..end]);
            rest = &rest[end..];
        } else if let Some(c) = next {
            sql.push(c);
            rest = &rest[c.len_utf8()..];
        }
    }

    validate_queries(&queries)?;
    Ok(queries)
}

/// Checks a workload however it was built: SQL file, MCP arguments, or library code.
fn validate_queries(queries: &[WorkloadQuery]) -> Result<()> {
    if queries.is_empty() {
        return Err(Error::Config("the workload contains no SQL queries".into()));
    }
    if queries.len() > MAX_WORKLOAD_QUERIES {
        return Err(Error::Config(format!(
            "the workload has {} queries (maximum {MAX_WORKLOAD_QUERIES}); keep the most frequent ones",
            queries.len()
        )));
    }
    for (i, query) in queries.iter().enumerate() {
        let name = &query.name;
        if query.sql.trim().is_empty() {
            return Err(Error::Config(format!("query `{name}` has no SQL")));
        }
        if !(query.weight.is_finite() && query.weight > 0.0) {
            return Err(Error::Config(format!(
                "query weight must be a positive number (got `{}` for `{name}`)",
                query.weight
            )));
        }
        if queries[..i].iter().any(|q| q.name == *name) {
            return Err(Error::Config(format!("duplicate query name `{name}`")));
        }
    }
    Ok(())
}

/// Builds the row orders worth comparing, most promising first.
fn candidate_orders(
    queries: &[WorkloadQuery],
    sort_by: &[String],
    columns: &[String],
) -> Result<Vec<RowOrder>> {
    let mut orders = vec![RowOrder::Original];
    let mut push = |order: RowOrder| {
        if !order.columns().is_empty() && !orders.contains(&order) && orders.len() < MAX_ROW_ORDERS
        {
            orders.push(order);
        }
    };

    if !sort_by.is_empty() {
        let resolved = sort_by
            .iter()
            .map(|want| {
                columns
                    .iter()
                    .find(|c| c.eq_ignore_ascii_case(want.trim()))
                    .cloned()
                    .ok_or_else(|| {
                        Error::Config(format!(
                            "sort column `{want}` not found (available: {})",
                            columns.join(", ")
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        push(RowOrder::Sorted(resolved.clone()));
        if resolved.len() > 1 {
            push(RowOrder::ZOrder(resolved));
        }
        return Ok(orders);
    }

    let mut column_weight: BTreeMap<String, f64> = BTreeMap::new();
    let mut keys: Vec<(Vec<String>, f64)> = Vec::new();
    for query in queries {
        let key = infer_sort_columns_from_sql(&query.sql, columns);
        for col in &key {
            *column_weight.entry(col.clone()).or_default() += query.weight;
        }
        match keys.iter_mut().find(|(k, _)| *k == key) {
            Some((_, w)) => *w += query.weight,
            None => keys.push((key, query.weight)),
        }
    }
    let mut ranked: Vec<(String, f64)> = column_weight.into_iter().collect();
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1));
    let top = |n: usize| -> Vec<String> { ranked.iter().take(n).map(|(c, _)| c.clone()).collect() };
    if ranked.len() > 1 {
        push(RowOrder::ZOrder(top(2)));
        push(RowOrder::Sorted(top(2)));
        push(RowOrder::Sorted(top(2).into_iter().rev().collect()));
    }
    if ranked.len() > 2 {
        push(RowOrder::ZOrder(top(3)));
    }
    keys.sort_by(|a, b| b.1.total_cmp(&a.1));
    for (key, _) in keys {
        push(RowOrder::Sorted(key));
    }
    Ok(orders)
}

/// Starts from the input's codec so row orders are compared like for like.
fn default_codecs(inputs: &[ParquetFileMap]) -> Vec<CodecChoice> {
    let current = inputs
        .iter()
        .flat_map(|map| &map.chunks)
        .max_by_key(|c| c.compressed_bytes)
        .and_then(|c| CodecChoice::parse(c.compression.split('(').next()?).ok())
        .filter(|c| *c != CodecChoice::Uncompressed);
    let mut codecs: Vec<CodecChoice> = current.into_iter().collect();
    for codec in [CodecChoice::Zstd, CodecChoice::Gzip] {
        if !codecs.contains(&codec) {
            codecs.push(codec);
        }
    }
    codecs
}

/// Without `ORDER BY`, a `LIMIT` query may return any rows, so results cannot be compared.
fn has_comparable_results(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    find_phrase(&lower, &["limit"]).is_none() || find_phrase(&lower, &["order", "by"]).is_some()
}

fn weighted_mean(
    queries: &[WorkloadQuery],
    measured: &[QueryMeasurement],
    value: impl Fn(&QueryMeasurement) -> f64,
) -> f64 {
    let total: f64 = queries.iter().map(|q| q.weight).sum();
    queries
        .iter()
        .zip(measured)
        .map(|(q, m)| q.weight * value(m))
        .sum::<f64>()
        / total
}

fn reduction_pct(before: f64, after: f64) -> f64 {
    if before > 0.0 {
        (before - after) / before * 100.0
    } else {
        0.0
    }
}

async fn trace_all(opts: &WorkloadOptions, path: &std::path::Path) -> Result<Vec<TraceReport>> {
    let mut reports = Vec::with_capacity(opts.queries.len());
    for query in &opts.queries {
        let report = trace_query(&TraceRunOptions {
            path: path.to_path_buf(),
            query: query.sql.clone(),
            engine: opts.engine,
            custom_cmd: opts.custom_cmd.clone(),
            label: Some(query.name.clone()),
            net_profile: opts.network_profile.clone(),
            verify_results: true,
            clickhouse_read_method: None,
        })
        .await
        .map_err(|e| match e {
            Error::Engine { engine, message } => Error::Engine {
                engine,
                message: format!("query `{}`: {message}", query.name),
            },
            other => other,
        })?;
        reports.push(report);
    }
    Ok(reports)
}

fn measure(report: &TraceReport, parity_verified: Option<bool>) -> QueryMeasurement {
    let bytes = report.analysis.total_bytes_downloaded;
    QueryMeasurement {
        bytes_downloaded: bytes,
        bytes_min: bytes,
        bytes_max: bytes,
        http_requests: report.analysis.http_request_count,
        serial_waves: report.analysis.serial_waves,
        row_group_pruning_pct: report.analysis.row_group_pruning_pct,
        parity_verified,
    }
}

/// Combines the runs of one query: the median run, the range of bytes, and the worst parity.
fn summarize(runs: &[QueryMeasurement]) -> QueryMeasurement {
    let mut sorted: Vec<&QueryMeasurement> = runs.iter().collect();
    sorted.sort_by_key(|run| run.bytes_downloaded);
    let differs = runs.iter().any(|run| run.parity_verified == Some(false));
    QueryMeasurement {
        bytes_min: sorted[0].bytes_downloaded,
        bytes_max: sorted[sorted.len() - 1].bytes_downloaded,
        parity_verified: if differs {
            Some(false)
        } else {
            runs[0].parity_verified
        },
        ..sorted[sorted.len() / 2].clone()
    }
}

/// What every layout is compared with: the input file's measurements.
struct Baseline<'a> {
    queries: &'a [WorkloadQuery],
    measured: Vec<QueryMeasurement>,
    weighted_bytes: f64,
}

impl Baseline<'_> {
    /// Builds the candidate from `runs[run][query]`.
    fn evaluate(
        &self,
        layout: WorkloadLayout,
        file_size_bytes: u64,
        runs: &[Vec<QueryMeasurement>],
    ) -> WorkloadCandidate {
        let queries = summarize_runs(runs);
        let weighted = |value: fn(&QueryMeasurement) -> u64| {
            weighted_mean(self.queries, &queries, |m| value(m) as f64)
        };
        let weighted_bytes = weighted(|m| m.bytes_downloaded);
        WorkloadCandidate {
            layout,
            file_size_bytes,
            weighted_bytes,
            weighted_bytes_min: weighted(|m| m.bytes_min),
            weighted_bytes_max: weighted(|m| m.bytes_max),
            runs: runs.len(),
            bytes_reduction_pct: reduction_pct(self.weighted_bytes, weighted_bytes),
            // Worst run against worst run, so an unsteady input file is not held against a layout.
            regressed_queries: self
                .queries
                .iter()
                .zip(self.measured.iter().zip(&queries))
                .filter(|(_, (before, after))| {
                    reduction_pct(before.bytes_max as f64, after.bytes_max as f64) < -REGRESSION_PCT
                })
                .map(|(query, _)| query.name.clone())
                .collect(),
            queries,
        }
    }

    /// Whether even the layout's worst run beats the input file's typical one.
    fn improved_by(&self, candidate: &WorkloadCandidate) -> bool {
        candidate.results_match() && candidate.weighted_bytes_max < self.weighted_bytes
    }

    fn safely_improved_by(&self, candidate: &WorkloadCandidate) -> bool {
        self.improved_by(candidate) && candidate.regressed_queries.is_empty()
    }
}

fn summarize_runs(runs: &[Vec<QueryMeasurement>]) -> Vec<QueryMeasurement> {
    (0..runs[0].len())
        .map(|query| {
            let of_query: Vec<QueryMeasurement> =
                runs.iter().map(|run| run[query].clone()).collect();
            summarize(&of_query)
        })
        .collect()
}

/// Traces every query against every candidate layout and recommends the cheapest overall.
///
/// First compares row orders with one codec, then tunes codec, row-group size, and Bloom
/// filters on the best order. `progress` receives one line per layout traced.
///
/// Engines can read different amounts from run to run, so layouts are ranked by their worst
/// run. A layout is repeated only while it could still win: more runs never lower its worst,
/// so stopping early cannot change the recommendation.
pub async fn run_workload(
    opts: &WorkloadOptions,
    progress: &(dyn Fn(&str) + Send + Sync),
) -> Result<WorkloadReport> {
    validate_queries(&opts.queries)?;
    let input = OptimizeInput::open(&opts.input_path, opts.out_parquet.as_deref())?;
    let batch = input.load()?;
    let columns: Vec<String> = batch
        .schema()
        .fields()
        .iter()
        .filter(|f| !f.data_type().is_nested())
        .map(|f| f.name().clone())
        .collect();
    let orders = candidate_orders(&opts.queries, &opts.sort_by, &columns)?;
    let codecs = if opts.codecs.is_empty() {
        default_codecs(&input.maps)
    } else {
        opts.codecs.clone()
    };
    let row_group_rows = opts
        .row_group_rows
        .unwrap_or_else(|| auto_tune_row_group_rows(input.num_rows()))
        .max(1);

    progress(&format!(
        "original {}, {} queries",
        match input.maps.len() {
            1 => "file".into(),
            n => format!("{n} files"),
        },
        opts.queries.len()
    ));
    let repeat = opts.repeat.max(1);
    let baseline_reports = trace_all(opts, &opts.input_path).await?;
    let unverified =
        |reports: &[TraceReport]| reports.iter().map(|r| measure(r, None)).collect::<Vec<_>>();
    let mut baseline_runs = vec![unverified(&baseline_reports)];
    while baseline_runs.len() < repeat {
        baseline_runs.push(unverified(&trace_all(opts, &opts.input_path).await?));
    }
    let measured = summarize_runs(&baseline_runs);
    let baseline = Baseline {
        queries: &opts.queries,
        weighted_bytes: weighted_mean(&opts.queries, &measured, |m| m.bytes_downloaded as f64),
        measured,
    };

    let work_dir = create_temp_work_dir()?;
    let best_path = work_dir.path().join("best.parquet");
    let trial_path = work_dir.path().join("trial.parquet");
    let mut candidates: Vec<WorkloadCandidate> = Vec::new();
    let mut best: Option<(usize, RecordBatch)> = None;
    let mut best_safe: Option<usize> = None;

    let mut queue: Vec<WorkloadLayout> = orders
        .into_iter()
        .map(|order| WorkloadLayout {
            order,
            compression: codecs[0],
            row_group_rows,
            bloom_filter: false,
        })
        .collect();
    let mut tuned = false;
    loop {
        for layout in std::mem::take(&mut queue) {
            progress(&layout.name());
            let ordered = match &best {
                Some((i, batch)) if candidates[*i].layout.order == layout.order => batch.clone(),
                _ => layout.order.apply(&batch)?,
            };
            write_parquet_candidate(
                &ordered,
                &trial_path,
                &LayoutCandidateSpec {
                    name: layout.name(),
                    sort_columns: layout.order.columns().to_vec(),
                    compression: layout.compression,
                    row_group_rows: layout.row_group_rows,
                    page_index: true,
                    bloom_filter_on_sort_keys: layout.bloom_filter,
                },
            )?;
            let file_size_bytes = std::fs::metadata(&trial_path)?.len();
            let mut runs: Vec<Vec<QueryMeasurement>> = Vec::with_capacity(repeat);
            let (candidate, improves, improves_safely) = loop {
                let run = trace_all(opts, &trial_path)
                    .await?
                    .iter()
                    .zip(&baseline_reports)
                    .zip(&opts.queries)
                    .map(|((after, before), query)| {
                        let hashes = before
                            .engine
                            .result_sha256
                            .as_ref()
                            .zip(after.engine.result_sha256.as_ref())
                            .filter(|_| has_comparable_results(&query.sql));
                        measure(after, hashes.map(|(a, b)| a == b))
                    })
                    .collect();
                runs.push(run);
                let candidate = baseline.evaluate(layout.clone(), file_size_bytes, &runs);
                let beats =
                    |i: usize| candidate.weighted_bytes_max < candidates[i].weighted_bytes_max;
                let improves =
                    candidate.results_match() && best.as_ref().is_none_or(|(i, _)| beats(*i));
                let improves_safely =
                    baseline.safely_improved_by(&candidate) && best_safe.is_none_or(beats);
                if runs.len() == repeat || !(improves || improves_safely) {
                    break (candidate, improves, improves_safely);
                }
            };
            candidates.push(candidate);
            let index = candidates.len() - 1;
            if improves_safely {
                best_safe = Some(index);
            }
            if improves {
                std::fs::rename(&trial_path, &best_path)?;
                best = Some((index, ordered));
            }
        }
        let Some((i, _)) = best.as_ref().filter(|_| !tuned) else {
            break;
        };
        tuned = true;
        let winner = candidates[*i].layout.clone();
        for &compression in &codecs[1..] {
            queue.push(WorkloadLayout {
                compression,
                ..winner.clone()
            });
        }
        if opts.row_group_rows.is_none() && input.num_rows() >= 16_384 {
            if let Some(finer) = finer_row_group_rows(row_group_rows) {
                queue.push(WorkloadLayout {
                    row_group_rows: finer,
                    ..winner.clone()
                });
            }
        }
        if opts.test_bloom && !winner.order.columns().is_empty() {
            queue.push(WorkloadLayout {
                bloom_filter: true,
                ..winner
            });
        }
    }

    // Stable sort: `best` keeps the first of equally cheap layouts, and so does this ranking.
    candidates.sort_by(|a, b| {
        b.results_match()
            .cmp(&a.results_match())
            .then_with(|| a.weighted_bytes_max.total_cmp(&b.weighted_bytes_max))
    });
    let recommended_index = candidates
        .first()
        .filter(|c| baseline.improved_by(c))
        .map(|_| 0);
    let no_regression_index = recommended_index
        .filter(|&i| !candidates[i].regressed_queries.is_empty())
        .and_then(|_| {
            candidates
                .iter()
                .position(|c| c.runs == repeat && baseline.safely_improved_by(c))
        });

    let mut written_output_path = None;
    if let (Some(dest), Some(_)) = (&opts.out_parquet, recommended_index) {
        if let Some(parent) = dest.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::copy(&best_path, dest)?;
        written_output_path = Some(dest.display().to_string());
    }

    let cost_projections = recommended_index.map_or_else(Vec::new, |i| {
        project_costs(
            &opts.queries,
            &baseline.measured,
            &candidates[i].queries,
            opts.queries_per_day,
        )
    });
    Ok(WorkloadReport {
        input_file: opts.input_path.display().to_string(),
        input_file_size_bytes: input.file_size(),
        engine: baseline_reports[0].engine.name.clone(),
        queries: opts.queries.clone(),
        baseline_weighted_bytes: baseline.weighted_bytes,
        baseline: baseline.measured,
        repeat,
        candidates,
        recommended_index,
        no_regression_index,
        written_output_path,
        queries_per_day: opts.queries_per_day,
        cost_projections,
    })
}

fn project_costs(
    queries: &[WorkloadQuery],
    before: &[QueryMeasurement],
    after: &[QueryMeasurement],
    queries_per_day: u64,
) -> Vec<CloudCostProjection> {
    CloudPricingProfile::standard_profiles()
        .into_iter()
        .map(|profile| {
            let per_query = |measured: &[QueryMeasurement]| {
                weighted_mean(queries, measured, |m| {
                    profile.cost_usd(m.bytes_downloaded, m.http_requests, 1.0)
                })
            };
            let monthly_queries = queries_per_day as f64 * DAYS_PER_MONTH;
            let (base, opt) = (per_query(before), per_query(after));
            let saved = (base - opt) * monthly_queries;
            CloudCostProjection {
                profile_id: profile.id.clone(),
                label: profile.label.clone(),
                baseline_usd_per_1m_queries: round_cents(base * 1e6),
                optimized_usd_per_1m_queries: round_cents(opt * 1e6),
                baseline_monthly_usd: round_cents(base * monthly_queries),
                optimized_monthly_usd: round_cents(opt * monthly_queries),
                monthly_savings_usd: round_cents(saved),
                annual_savings_usd: round_cents(saved * 12.0),
            }
        })
        .collect()
}

fn usd(amount: f64) -> String {
    let sign = if amount < 0.0 { "-" } else { "" };
    format!("{sign}${:.2}", amount.abs())
}

fn delta_label(reduction_pct: f64) -> String {
    if reduction_pct.abs() < 0.05 {
        "0.0%".into()
    } else {
        format!("{:+.1}%", -reduction_pct)
    }
}

/// Renders the layout ranking, the per-query effect of the recommendation, and its cost.
pub fn render_workload_terminal(report: &WorkloadReport) -> String {
    let width = report
        .candidates
        .iter()
        .map(|c| c.layout.name().chars().count() + 2)
        .max()
        .unwrap_or(0)
        .clamp(24, 90);
    let varies = |min: f64, max: f64| {
        if bytes_vary(min, max) {
            format!("  varies {}", range_label(min, max))
        } else {
            String::new()
        }
    };
    let baseline_range = |value: fn(&QueryMeasurement) -> u64| {
        weighted_mean(&report.queries, &report.baseline, |m| value(m) as f64)
    };
    let (baseline_min, baseline_max) = (
        baseline_range(|m| m.bytes_min),
        baseline_range(|m| m.bytes_max),
    );
    let mut lines: Vec<String> = vec![
        "parqscope optimize: best layout for a workload".into(),
        format!(
            "Input: {} ({}) | Engine: {} | Queries: {}",
            report.input_file,
            format_bytes(report.input_file_size_bytes),
            report.engine,
            report.queries.len()
        ),
        String::new(),
        format!(
            "  {:<width$} {:>12} {:>8} {:>7} {:>11} {:>7}",
            "LAYOUT", "AVG / QUERY", "DELTA", "WORSE", "FILE SIZE", "RESULTS"
        ),
        format!("  {}", "-".repeat(width + 50)),
        format!(
            "  {:<width$} {:>12} {:>8} {:>7} {:>11} {:>7}{}",
            "  original",
            format_bytes(report.baseline_weighted_bytes as u64),
            "",
            "",
            format_bytes(report.input_file_size_bytes),
            "",
            varies(baseline_min, baseline_max)
        ),
    ];
    for (i, c) in report.candidates.iter().enumerate() {
        let marker = if report.recommended_index == Some(i) {
            "★"
        } else {
            " "
        };
        let results = if !c.results_match() {
            "DIFF!"
        } else if c.queries.iter().all(|q| q.parity_verified.is_some()) {
            "OK"
        } else if c.queries.iter().any(|q| q.parity_verified.is_some()) {
            "partial"
        } else {
            "n/a"
        };
        lines.push(format!(
            "  {:<width$} {:>12} {:>8} {:>7} {:>11} {:>7}{}",
            truncate_str(&format!("{marker} {}", c.layout.name()), width),
            format_bytes(c.weighted_bytes as u64),
            delta_label(c.bytes_reduction_pct),
            format!("{}/{}", c.regressed_queries.len(), report.queries.len()),
            format_bytes(c.file_size_bytes),
            results,
            varies(c.weighted_bytes_min, c.weighted_bytes_max)
        ));
    }

    lines.push(String::new());
    if bytes_vary(baseline_min, baseline_max)
        || report.candidates.iter().any(WorkloadCandidate::varies)
    {
        lines.push(
            "`varies`: the engine read different amounts in each run. Averages use the median run, and the ranking uses the worst."
                .into(),
        );
        lines.push(String::new());
    }
    if report.candidates.iter().any(|c| c.runs < report.repeat) {
        lines.push(FEWER_RUNS_NOTE.into());
        lines.push(String::new());
    }
    let Some(best) = report.winner() else {
        let sometimes = report
            .candidates
            .iter()
            .any(|c| c.results_match() && c.weighted_bytes < report.baseline_weighted_bytes);
        lines.push(if sometimes {
            "No tested layout beats the original in every run. Keep it.".into()
        } else {
            "No tested layout beats the original for this workload. Keep it.".into()
        });
        return lines.join("\n") + "\n";
    };
    lines.push(format!(
        "Recommended: {} downloads {:.1}% less on average{}.",
        best.layout.name(),
        best.bytes_reduction_pct,
        if best.varies() {
            format!(
                ", and {:.1}% less in the worst of {} runs",
                reduction_pct(report.baseline_weighted_bytes, best.weighted_bytes_max),
                best.runs
            )
        } else if best.runs > 1 {
            format!(", steady over {} runs", best.runs)
        } else {
            String::new()
        }
    ));
    lines.push(String::new());
    lines.push(format!(
        "  {:<30} {:>6} {:>12} {:>12} {:>8}",
        "QUERY", "SHARE", "BEFORE", "AFTER", "DELTA"
    ));
    lines.push(format!("  {}", "-".repeat(72)));
    let total_weight: f64 = report.queries.iter().map(|q| q.weight).sum();
    for ((query, before), after) in report
        .queries
        .iter()
        .zip(&report.baseline)
        .zip(&best.queries)
    {
        let reduction = reduction_pct(
            before.bytes_downloaded as f64,
            after.bytes_downloaded as f64,
        );
        lines.push(format!(
            "  {:<30} {:>5.1}% {:>12} {:>12} {:>8}{}{}",
            truncate_str(&query.name, 30),
            query.weight / total_weight * 100.0,
            format_bytes(before.bytes_downloaded),
            format_bytes(after.bytes_downloaded),
            delta_label(reduction),
            if best.regressed_queries.contains(&query.name) {
                "  WORSE"
            } else {
                ""
            },
            varies(after.bytes_min as f64, after.bytes_max as f64)
        ));
    }
    if !best.regressed_queries.is_empty() {
        lines.push(String::new());
        lines.push(
            match report.no_regression_index.map(|i| &report.candidates[i]) {
                Some(safe) => format!(
                    "To make no query worse, use {} instead ({} on average).",
                    safe.layout.name(),
                    delta_label(safe.bytes_reduction_pct)
                ),
                None => "Every layout that helps overall makes some query worse.".into(),
            },
        );
    }
    if let Some(path) = &report.written_output_path {
        lines.push(String::new());
        lines.push(format!("Wrote the recommended file to {path}"));
    }

    lines.push(String::new());
    lines.push(format!(
        "Projected cost at {} queries/day:",
        report.queries_per_day
    ));
    lines.push(format!(
        "  {:<38} {:>12} {:>12} {:>13}",
        "CLOUD PROFILE", "NOW / MO", "THEN / MO", "SAVED / YR"
    ));
    lines.push(format!("  {}", "-".repeat(78)));
    for p in &report.cost_projections {
        lines.push(format!(
            "  {:<38} {:>12} {:>12} {:>13}",
            p.label,
            usd(p.baseline_monthly_usd),
            usd(p.optimized_monthly_usd),
            usd(p.annual_savings_usd)
        ));
    }
    let costlier: Vec<&str> = report
        .cost_projections
        .iter()
        .filter(|p| p.annual_savings_usd < 0.0)
        .map(|p| p.label.as_str())
        .collect();
    if !costlier.is_empty() {
        lines.push(format!(
            "\nNote: this layout needs more HTTP requests, so it costs more where only requests are billed ({}).",
            costlier.join(", ")
        ));
    }
    let growth = best.file_size_bytes as f64 / report.input_file_size_bytes.max(1) as f64 - 1.0;
    if growth > 0.1 {
        lines.push(format!(
            "\nNote: the rewritten file is {:.0}% larger ({} instead of {}).",
            growth * 100.0,
            format_bytes(best.file_size_bytes),
            format_bytes(report.input_file_size_bytes)
        ));
    }
    lines.join("\n") + "\n"
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_map::decode_parquet_file;
    use crate::synth::{generate_parquet, SynthConfig, SynthLayout};

    #[test]
    fn parses_names_weights_comments_and_quoted_semicolons() {
        let parsed = parse_workload(
            "-- name: by day\n-- weight: 20\nSELECT 1 -- trailing; note\nFROM data;\n\
             /* skip; me */ SELECT ';--' AS \"a;b\", 'it''s' FROM data;\n;\n",
        )
        .unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(
            (parsed[0].name.as_str(), parsed[0].weight),
            ("by day", 20.0)
        );
        assert!(!parsed[0].sql.contains("trailing"));
        assert_eq!((parsed[1].name.as_str(), parsed[1].weight), ("q2", 1.0));
        assert_eq!(parsed[1].sql, "SELECT ';--' AS \"a;b\", 'it''s' FROM data");
    }

    #[test]
    fn rejects_empty_duplicate_and_badly_weighted_workloads() {
        for text in [
            "",
            "-- only a comment",
            "-- weight: 0\nSELECT 1",
            "-- weight: lots\nSELECT 1",
            "-- name: a\nSELECT 1;\n-- name: a\nSELECT 2",
            "SELECT 'unterminated; é",
        ] {
            let parsed = parse_workload(text);
            assert_eq!(parsed.is_err(), !text.contains("unterminated"), "{text}");
        }
        let many = "SELECT 1;".repeat(MAX_WORKLOAD_QUERIES + 1);
        assert!(parse_workload(&many).is_err());
    }

    #[test]
    fn default_codecs_start_from_the_input_files_own() {
        let dir = tempfile::tempdir().unwrap();
        for (codec, expected) in [
            ("zstd", vec![CodecChoice::Zstd, CodecChoice::Gzip]),
            (
                "lz4",
                vec![CodecChoice::Lz4, CodecChoice::Zstd, CodecChoice::Gzip],
            ),
            ("uncompressed", vec![CodecChoice::Zstd, CodecChoice::Gzip]),
        ] {
            let path = dir.path().join(format!("{codec}.parquet"));
            generate_parquet(
                &path,
                &SynthConfig {
                    rows: 500,
                    row_group_rows: 500,
                    compression: codec.into(),
                    ..Default::default()
                },
            )
            .unwrap();
            assert_eq!(
                default_codecs(&[decode_parquet_file(&path).unwrap()]),
                expected
            );
        }
    }

    #[test]
    fn money_puts_the_sign_before_the_currency() {
        assert_eq!((usd(-54.0), usd(2.5)), ("-$54.00".into(), "$2.50".into()));
    }

    #[test]
    fn limit_without_order_by_is_not_comparable() {
        assert!(has_comparable_results("SELECT a FROM data"));
        assert!(has_comparable_results(
            "SELECT a FROM data ORDER BY a LIMIT 5"
        ));
        assert!(!has_comparable_results("SELECT a FROM data LIMIT 5"));
    }

    fn conflicting_workload() -> Vec<WorkloadQuery> {
        parse_workload(
            "-- name: day\nSELECT COUNT(*), SUM(amount) FROM data WHERE event_date = 20250115;\n\
             -- name: order\nSELECT COUNT(*), SUM(amount) FROM data WHERE order_id = 1500;",
        )
        .unwrap()
    }

    #[test]
    fn orders_cover_each_query_and_their_combination_without_repeats() {
        let columns = ["order_id".to_string(), "event_date".to_string()];
        let orders = candidate_orders(&conflicting_workload(), &[], &columns).unwrap();
        for cols in [vec!["event_date"], vec!["order_id"]] {
            let cols = cols.into_iter().map(String::from).collect();
            assert!(orders.contains(&RowOrder::Sorted(cols)));
        }
        assert!(orders
            .iter()
            .any(|o| matches!(o, RowOrder::ZOrder(c) if c.len() == 2)));
        for (i, order) in orders.iter().enumerate() {
            assert!(!orders[..i].contains(order), "{order:?} repeated");
        }
        assert!(candidate_orders(&conflicting_workload(), &["nope".into()], &columns).is_err());
    }

    #[tokio::test]
    async fn recommendation_beats_the_input_and_reports_every_query() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.parquet");
        let out = dir.path().join("out.parquet");
        generate_parquet(
            &input,
            &SynthConfig {
                rows: 16_000,
                row_group_rows: 1_000,
                layout: SynthLayout::Shuffled,
                ..Default::default()
            },
        )
        .unwrap();
        let options = WorkloadOptions {
            input_path: input.clone(),
            queries: conflicting_workload(),
            engine: EngineKind::BuiltinProbe,
            custom_cmd: None,
            sort_by: Vec::new(),
            codecs: vec![CodecChoice::Snappy, CodecChoice::Gzip],
            row_group_rows: Some(1_000),
            test_bloom: false,
            queries_per_day: 1_000,
            repeat: 2,
            network_profile: NetworkProfile::local(),
            out_parquet: Some(out.clone()),
        };
        let report = run_workload(&options, &|_| {}).await.unwrap();
        let best = report.winner().unwrap();
        assert!(best.weighted_bytes < report.baseline_weighted_bytes);
        assert!(report
            .candidates
            .windows(2)
            .all(|w| w[0].weighted_bytes <= w[1].weighted_bytes));
        assert_eq!(best.queries.len(), 2);

        // The file written is the one that was measured, with every row still present.
        let written = decode_parquet_file(&out).unwrap();
        assert_eq!(written.file_size, best.file_size_bytes);
        assert_eq!(written.num_rows, 16_000);

        let text = render_workload_terminal(&report);
        for expected in ["day", "order", "Recommended:", &best.layout.name()] {
            assert!(text.contains(expected), "missing {expected}:\n{text}");
        }

        // Optimizing the already optimized file for the same order must not claim a win.
        let again = WorkloadOptions {
            input_path: out.clone(),
            sort_by: best.layout.order.columns().to_vec(),
            codecs: vec![CodecChoice::Uncompressed],
            out_parquet: Some(dir.path().join("again.parquet")),
            ..options
        };
        let report = run_workload(&again, &|_| {}).await.unwrap();
        assert!(report.winner().is_none(), "{:?}", report.winner());
        assert!(!dir.path().join("again.parquet").exists());
        assert!(render_workload_terminal(&report).contains("Keep it"));
    }

    fn folder_of_shuffled_files(root: &std::path::Path, files: usize) -> PathBuf {
        let folder = root.join("sales");
        std::fs::create_dir(&folder).unwrap();
        for i in 0..files {
            generate_parquet(
                &folder.join(format!("part-{i}.parquet")),
                &SynthConfig {
                    rows: 4_000,
                    row_group_rows: 1_000,
                    layout: SynthLayout::Shuffled,
                    seed: i as u64,
                    ..Default::default()
                },
            )
            .unwrap();
        }
        folder
    }

    fn folder_options(folder: PathBuf, out: PathBuf) -> WorkloadOptions {
        WorkloadOptions {
            input_path: folder,
            queries: conflicting_workload(),
            engine: EngineKind::BuiltinProbe,
            custom_cmd: None,
            sort_by: Vec::new(),
            codecs: Vec::new(),
            row_group_rows: Some(1_000),
            test_bloom: false,
            queries_per_day: 1_000,
            repeat: 2,
            network_profile: NetworkProfile::local(),
            out_parquet: Some(out),
        }
    }

    #[tokio::test]
    async fn combines_a_folder_into_one_file_with_every_row() {
        let dir = tempfile::tempdir().unwrap();
        let folder = folder_of_shuffled_files(dir.path(), 3);
        let out = dir.path().join("new/combined.parquet");
        let report = run_workload(&folder_options(folder.clone(), out.clone()), &|_| {})
            .await
            .unwrap();

        let size = |i: usize| {
            let file = folder.join(format!("part-{i}.parquet"));
            std::fs::metadata(file).unwrap().len()
        };
        assert_eq!(report.input_file_size_bytes, (0..3).map(size).sum::<u64>());
        assert!(report.winner().is_some());
        assert_eq!(decode_parquet_file(&out).unwrap().num_rows, 12_000);
    }

    #[tokio::test]
    async fn refuses_folders_that_cannot_be_combined_safely() {
        let dir = tempfile::tempdir().unwrap();
        let folder = folder_of_shuffled_files(dir.path(), 1);
        let elsewhere = dir.path().join("out.parquet");
        let error = |folder: PathBuf, out: PathBuf| async move {
            let result = run_workload(&folder_options(folder, out), &|_| {}).await;
            result.unwrap_err().to_string()
        };

        for inside in ["out.parquet", "part-0.parquet", "new/deep/out.parquet"] {
            let message = error(folder.clone(), folder.join(inside)).await;
            assert!(message.contains("read twice"), "{message}");
        }

        let log = folder.join("_delta_log");
        std::fs::create_dir(&log).unwrap();
        std::fs::write(log.join("00000000000000000000.json"), "{}").unwrap();
        let message = error(folder.clone(), elsewhere.clone()).await;
        assert!(message.contains("Delta or Iceberg"), "{message}");
        std::fs::remove_dir_all(&log).unwrap();

        let partition = folder.join("day=1");
        std::fs::create_dir(&partition).unwrap();
        std::fs::copy(folder.join("part-0.parquet"), partition.join("a.parquet")).unwrap();
        let message = error(folder.clone(), elsewhere.clone()).await;
        assert!(message.contains("`day=1`"), "{message}");
        // A single partition holds plain files, so it is fine on its own.
        let one = folder_options(partition.clone(), elsewhere.clone());
        assert!(run_workload(&one, &|_| {}).await.is_ok());
        std::fs::remove_dir_all(&partition).unwrap();

        let other = RecordBatch::try_from_iter([(
            "x",
            std::sync::Arc::new(arrow_array::Int32Array::from(vec![1])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let file = std::fs::File::create(folder.join("zz.parquet")).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, other.schema(), None).unwrap();
        writer.write(&other).unwrap();
        writer.close().unwrap();
        let message = error(folder, elsewhere).await;
        assert!(message.contains("different columns or types"), "{message}");
    }

    #[cfg(unix)]
    async fn run_unsteady(sizes: &[u32]) -> WorkloadReport {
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
        let options = WorkloadOptions {
            queries: parse_workload("SELECT COUNT(*) FROM data").unwrap(),
            engine: EngineKind::Custom,
            custom_cmd: Some(crate::optimize::unsteady_command(dir.path(), sizes)),
            sort_by: vec!["event_date".into(), "order_id".into()],
            codecs: vec![CodecChoice::Snappy],
            repeat: 3,
            out_parquet: None,
            ..folder_options(input, PathBuf::new())
        };
        run_workload(&options, &|_| {}).await.unwrap()
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_lucky_run_does_not_win_and_losers_are_not_repeated() {
        let report = run_unsteady(&[
            5_000, 5_000, 5_000, // input
            1_000, 9_000, 1_000, // original order: cheapest at first sight, worst later
            2_000, 2_000, 2_000, // sorted: steady
            3_000, // Z-order: cannot win after one run
        ])
        .await;
        let ranked: Vec<_> = report
            .candidates
            .iter()
            .map(|c| (c.layout.order.label(), c.weighted_bytes_max, c.runs))
            .collect();
        assert_eq!(
            ranked,
            [
                ("sorted(event_date,order_id)".to_string(), 2_000.0, 3),
                ("zorder(event_date,order_id)".to_string(), 3_000.0, 1),
                ("original order".to_string(), 9_000.0, 3),
            ]
        );
        assert_eq!(report.candidates[2].regressed_queries, ["q1"]);
        let text = render_workload_terminal(&report);
        for expected in ["steady over 3 runs", "varies 1000 B to 8.79 KiB"] {
            assert!(text.contains(expected), "missing {expected}:\n{text}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn recommends_nothing_when_no_layout_wins_every_run() {
        let report = run_unsteady(&[
            5_000, 5_000, 5_000, // input
            1_000, 9_000, 1_000, // original order
            2_000, 6_000, 2_000, // sorted
            7_000, // Z-order
        ])
        .await;
        assert_eq!(report.recommended_index, None);
        let text = render_workload_terminal(&report);
        assert!(text.contains("in every run. Keep it"), "{text}");
    }
}
