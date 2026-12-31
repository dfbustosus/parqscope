//! High-level trace execution orchestrator (`trace_query`, `run_demo`, and CI scaffolder).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::engines::{detect_engines, execute_engine, ClickHouseReadMethod, EngineKind, RunSpec};

static DEMO_COUNTER: AtomicU64 = AtomicU64::new(0);
use crate::error::Result;
use crate::server::ParquetServer;
use crate::synth::{generate_parquet, SynthConfig, SynthLayout, DEFAULT_DEMO_QUERY};
use crate::trace::{NetworkProfile, TraceReport};

/// Options for executing a single traced Parquet HTTP Range query.
#[derive(Debug, Clone)]
pub struct TraceRunOptions {
    /// Path to a local `.parquet` file or directory of Parquet files.
    pub path: PathBuf,
    /// SQL query to execute (`FROM data` or `{{url}}`).
    pub query: String,
    /// Engine adapter to invoke.
    pub engine: EngineKind,
    /// Optional custom command template (`--cmd`) when `engine == EngineKind::Custom`.
    pub custom_cmd: Option<String>,
    /// Optional human-readable label for reports and comparison tables.
    pub label: Option<String>,
    /// Simulated network latency and bandwidth profile.
    pub net_profile: NetworkProfile,
    /// Whether to compute canonical SHA-256 checksums of query output rows.
    pub verify_results: bool,
    /// Optional ClickHouse `remote_filesystem_read_method` preset.
    pub clickhouse_read_method: Option<ClickHouseReadMethod>,
}

/// Runs a single traced query against `opts.path` over an ephemeral loopback HTTP Range server.
pub async fn trace_query(opts: &TraceRunOptions) -> Result<TraceReport> {
    let server = ParquetServer::bind_path(&opts.path, opts.net_profile.clone()).await?;
    let base_url = server.base_url();
    let url = if opts.path.is_dir() {
        format!("{base_url}/data/")
    } else {
        server.primary_url()
    };
    let file_maps = server.file_maps();

    let spec = RunSpec {
        engine: opts.engine,
        query: opts.query.clone(),
        url,
        base_url,
        custom_cmd: opts.custom_cmd.clone(),
        verify_results: opts.verify_results,
        file_map: file_maps.first().cloned(),
        clickhouse_read_method: opts.clickhouse_read_method,
        directory_dataset: opts.path.is_dir(),
        file_urls: file_maps
            .iter()
            .map(|m| server.file_url(&m.file_name))
            .collect(),
    };

    let engine_meta = execute_engine(&spec).await;
    let events = server.shutdown().await;
    let engine_meta = engine_meta?;

    Ok(TraceReport::build(
        opts.label.clone(),
        Some(opts.query.clone()),
        opts.net_profile.clone(),
        engine_meta,
        file_maps,
        events,
    ))
}

/// Generates deterministic sorted and shuffled Parquet files and traces them
/// across all requested (or auto-detected) engines, reproducing the flagship
/// sorted-vs-shuffled byte reduction experiment.
pub async fn run_demo(
    rows: usize,
    row_group_rows: usize,
    requested_engines: &[EngineKind],
    net_profile: NetworkProfile,
) -> Result<Vec<TraceReport>> {
    let seq = DEMO_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = std::env::temp_dir().join(format!("parqscope-demo-{}-{seq}", std::process::id()));
    std::fs::create_dir_all(&tmp)?;
    let sorted_path = tmp.join("sales_sorted.parquet");
    let shuffled_path = tmp.join("sales_shuffled.parquet");

    generate_parquet(
        &sorted_path,
        &SynthConfig {
            rows,
            row_group_rows,
            layout: SynthLayout::Sorted,
            compression: "snappy".into(),
            seed: 42,
        },
    )?;
    generate_parquet(
        &shuffled_path,
        &SynthConfig {
            rows,
            row_group_rows,
            layout: SynthLayout::Shuffled,
            compression: "snappy".into(),
            seed: 42,
        },
    )?;

    let engines: Vec<EngineKind> = if !requested_engines.is_empty() {
        requested_engines.to_vec()
    } else {
        let real: Vec<EngineKind> = detect_engines()
            .into_iter()
            .filter(|d| {
                d.available
                    && matches!(
                        d.kind,
                        EngineKind::DuckDb | EngineKind::Polars | EngineKind::DataFusion
                    )
            })
            .map(|d| d.kind)
            .collect();
        if real.is_empty() {
            vec![EngineKind::BuiltinProbe]
        } else {
            real
        }
    };

    let mut reports = Vec::with_capacity(engines.len() * 2);
    for engine in engines {
        for (layout_name, path) in [("sorted", &sorted_path), ("shuffled", &shuffled_path)] {
            let report = trace_query(&TraceRunOptions {
                path: path.clone(),
                query: DEFAULT_DEMO_QUERY.to_string(),
                engine,
                custom_cmd: None,
                label: Some(format!("{} ({layout_name})", engine.as_str())),
                net_profile: net_profile.clone(),
                verify_results: true,
                clickhouse_read_method: None,
            })
            .await?;
            reports.push(report);
        }
    }

    let _ = std::fs::remove_dir_all(&tmp);
    Ok(reports)
}

/// Generates a ready-to-commit GitHub Actions CI workflow (`.github/workflows/parqscope-gate.yml`).
pub fn render_init_ci_workflow(file_arg: &str, query_arg: &str) -> String {
    let file_esc = escape_yaml_double_quoted(file_arg);
    let query_esc = escape_yaml_double_quoted(query_arg);
    let version = env!("CARGO_PKG_VERSION");
    format!(
        r#"name: parqscope Parquet I/O Gate

on:
  pull_request:
  push:
    branches: [main]

permissions:
  contents: read
  pull-requests: write
  security-events: write

jobs:
  parqscope-gate:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - uses: dfbustosus/parqscope@v{version}
        with:
          file: "{file_esc}"
          query: "{query_esc}"
          engine: "auto"
          slo: "max_overlap_pct=5,max_full_scans=0,min_pruning_pct=75"
          baseline: "baseline/parqscope-trace.json"
          max-bytes-regression: "15"
          max-requests-regression: "25"
          fail-on-overlap: "false"
          post-comment: "true"

      - name: Upload SARIF diagnostics to GitHub Code Scanning
        if: always() && hashFiles('parqscope-results.sarif') != ''
        uses: github/codeql-action/upload-sarif@v3
        with:
          sarif_file: parqscope-results.sarif
"#
    )
}

fn escape_yaml_double_quoted(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

/// Writes the scaffolded CI workflow into `<root>/.github/workflows/parqscope-gate.yml`.
pub fn write_init_ci(root: &Path, file_arg: &str, query_arg: &str) -> Result<PathBuf> {
    let dir = root.join(".github").join("workflows");
    std::fs::create_dir_all(&dir)?;
    let out = dir.join("parqscope-gate.yml");
    std::fs::write(&out, render_init_ci_workflow(file_arg, query_arg))?;
    Ok(out)
}
