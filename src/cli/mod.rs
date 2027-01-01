//! Command-line interface definition and dispatch for `parqscope`.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use clap::{Args, CommandFactory, Parser, Subcommand};

use crate::analyze::diff_analyses;
use crate::config::{ParqscopeConfig, ProfileConfig};
use crate::doctor::{format_doctor_report, format_first_run, run_doctor};
use crate::engines::{detect_engines, ClickHouseReadMethod, EngineKind};
use crate::error::{Error, Result};
use crate::gates::{evaluate_gate, SloPolicy};
use crate::mcp::run_mcp_stdio;
use crate::optimize::{
    render_optimize_terminal, run_optimize, CodecChoice, OptimizeOptions, DEFAULT_REPEAT,
};
use crate::parquet_map::decode_parquet_file;
use crate::proxy::{build_proxy_trace_report, ReverseProxy};
use crate::remote::{fetch_remote_map, trace_remote_query, RemoteParquet};
use crate::report::{
    render_comparison_terminal, render_diff_terminal, render_html_report, render_inspect_findings,
    render_inspect_terminal, render_junit_xml, render_markdown_report, render_pr_comment,
    render_remote_inspect_terminal, render_sarif_json, render_summary_csv, render_summary_jsonl,
    render_svg_card, render_trace_terminal, CardTheme,
};
use crate::runner::{run_demo, trace_query, write_init_ci, TraceRunOptions};
use crate::server::ParquetServer;
use crate::synth::{generate_synth, SynthConfig, SynthLayout, DEFAULT_DEMO_QUERY};
use crate::trace::{
    encode_share_token, load_trace_json, save_trace_json, trace_report_json_schema, NetworkProfile,
    TraceReport,
};
use crate::tui::run_tui;
use crate::ui::StudioServer;
use crate::workload::{parse_workload, render_workload_terminal, run_workload, WorkloadOptions};

/// Visualize, compare, and CI-gate what SQL and dataframe engines download from Parquet over HTTP.
#[derive(Debug, Parser)]
#[command(name = "parqscope", version, about, long_about = None)]
pub struct Cli {
    /// Print the canonical TraceReport v1 JSON Schema and exit.
    #[arg(long)]
    pub schema: bool,

    /// Launch the embedded Local Web Studio (`127.0.0.1`, zero external CDNs).
    #[arg(long)]
    pub ui: bool,

    /// Start the cancel-safe JSON-RPC 2.0 stdio MCP server.
    #[arg(long)]
    pub mcp: bool,

    /// Loopback port for `--ui` (`0` picks an ephemeral port; default `7890`).
    #[arg(long, default_value_t = 7890)]
    pub ui_port: u16,

    /// Do not automatically open the system browser when `--ui` starts.
    #[arg(long)]
    pub no_open: bool,

    /// Path to a `parqscope.toml` configuration file (auto-discovered in CWD if omitted).
    #[arg(long, global = true)]
    pub config: Option<PathBuf>,

    /// Named profile from `parqscope.toml` (`[profiles.<name>]`).
    #[arg(long, global = true)]
    pub profile: Option<String>,

    /// Subcommand to execute.
    #[command(subcommand)]
    pub command: Option<Commands>,
}

impl Cli {
    /// Parses process arguments, accepting `parqscope <file-or-url>` as shorthand for
    /// `parqscope inspect <file-or-url>`.
    pub fn parse_args() -> Self {
        Self::parse_from(expand_shorthand(std::env::args_os().collect()))
    }
}

fn expand_shorthand(mut args: Vec<OsString>) -> Vec<OsString> {
    let is_target = args.get(1).and_then(|a| a.to_str()).is_some_and(|first| {
        let is_command = first == "help"
            || Cli::command()
                .get_subcommands()
                .any(|c| c.get_name() == first || c.get_all_aliases().any(|a| a == first));
        let looks_like_parquet =
            first.contains("://") || first.to_ascii_lowercase().ends_with(".parquet");
        !first.starts_with('-') && !is_command && looks_like_parquet
    });
    if is_target {
        args.insert(1, "inspect".into());
    }
    args
}

/// Arguments for `parqscope run`.
#[derive(Debug, Args)]
pub struct RunArgs {
    /// Parquet file, directory of Parquet files, or URL of one file (`https://`, `s3://`, `gs://`, `hf://`).
    pub path: PathBuf,
    /// SQL query string or path to a `.sql` file (`FROM data` or `{{url}}`).
    #[arg(short, long)]
    pub query: String,
    /// Engine adapter(s) to trace (`auto`, `duckdb`, `polars`, `datafusion`, `pyarrow`, `clickhouse`, `clickhouse-read`, `clickhouse-threadpool`, `spark`, `trino`, `probe`, `custom`).
    /// Pass multiple times (`--engine duckdb --engine polars`) or comma-separated to compare side by side.
    #[arg(short, long, value_delimiter = ',')]
    pub engine: Vec<String>,
    /// ClickHouse `remote_filesystem_read_method` preset (`read` or `threadpool`).
    #[arg(long)]
    pub clickhouse_read_method: Option<String>,
    /// Number of cold iterations to execute per engine (reports median-bytes run + IQR/p95/CV when > 1).
    #[arg(long)]
    pub repeat: Option<usize>,
    /// Custom shell command when `--engine custom` (receives `$PARQSCOPE_URL` and `{{url}}`).
    #[arg(long)]
    pub cmd: Option<String>,
    /// Human-readable label stamped onto reports and cards.
    #[arg(long)]
    pub label: Option<String>,
    /// Simulated network profile (`local`, `s3-same-region`, `s3-cross-region`, `wan`).
    #[arg(long)]
    pub net_profile: Option<String>,
    /// Override per-request simulated RTT latency in milliseconds.
    #[arg(long)]
    pub latency_ms: Option<u64>,
    /// Override simulated bandwidth ceiling in Mbps.
    #[arg(long)]
    pub bandwidth_mbps: Option<f64>,
    /// Verify query output checksum across engines.
    #[arg(long)]
    pub verify_results: bool,
    /// Fail with exit code 2 if any overlapping or duplicate byte ranges are downloaded.
    #[arg(long)]
    pub fail_on_overlap: bool,
    /// Write canonical TraceReport v1 JSON to this path.
    #[arg(long)]
    pub json: Option<PathBuf>,
    /// Write shareable SVG benchmark card to this path.
    #[arg(long)]
    pub card: Option<PathBuf>,
    /// SVG card color theme (`dark` or `light`).
    #[arg(long, default_value = "dark")]
    pub theme: String,
    /// Write self-contained HTML report to this path.
    #[arg(long)]
    pub html: Option<PathBuf>,
    /// Write Markdown report to this path.
    #[arg(long)]
    pub markdown: Option<PathBuf>,
    /// Write sticky GitHub PR comment Markdown to this path.
    #[arg(long)]
    pub pr_comment: Option<PathBuf>,
    /// Compare against a baseline TraceReport JSON file.
    #[arg(long)]
    pub baseline: Option<PathBuf>,
    /// Declarative SLO gate (`max_bytes_mib=2,max_http_requests=25,max_overlap_pct=5,min_pruning_pct=80,max_full_scans=0`).
    #[arg(long)]
    pub slo: Option<String>,
    /// Maximum allowed downloaded-bytes regression % vs `--baseline`.
    #[arg(long)]
    pub max_bytes_regression: Option<f64>,
    /// Maximum allowed HTTP request count regression % vs `--baseline`.
    #[arg(long)]
    pub max_requests_regression: Option<f64>,
    /// Write JUnit XML CI gate output to this path.
    #[arg(long)]
    pub junit: Option<PathBuf>,
    /// Write SARIF 2.1.0 output to this path.
    #[arg(long)]
    pub sarif: Option<PathBuf>,
    /// Print a zero-backend `#share=v1.` Studio permalink token.
    #[arg(long)]
    pub share: bool,
    /// Open interactive Ratatui TUI after tracing.
    #[arg(long)]
    pub tui: bool,
    /// Open embedded Local Web Studio (`127.0.0.1`) after tracing.
    #[arg(long)]
    pub ui: bool,
    /// Port for `--ui` (default `7890`).
    #[arg(long, default_value_t = 7890)]
    pub ui_port: u16,
    /// Do not automatically open the system browser when `--ui` starts.
    #[arg(long)]
    pub no_open: bool,
    /// Summary output format (`terminal`, `csv`, or `jsonl`). Full TraceReport JSON remains `--json`.
    #[arg(long, default_value = "terminal")]
    pub format: String,
}

/// Top-level `parqscope` subcommands.
#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Run a SQL query against a Parquet file, directory, or URL and trace every HTTP Range request.
    Run(Box<RunArgs>),

    /// Reproduce the flagship sorted-vs-shuffled Parquet HTTP download experiment locally.
    Demo {
        /// Number of synthetic rows per file (default: 262144 for fast demo; use 1048576 for 1M).
        #[arg(long, default_value_t = 262_144)]
        rows: usize,
        /// Rows per Parquet row group (default: 8192 -> 32 row groups).
        #[arg(long, default_value_t = 8_192)]
        row_group_rows: usize,
        /// Comma-separated engines to run (defaults to auto-detected engines or built-in probe).
        #[arg(short, long)]
        engines: Option<String>,
        /// Simulated network profile (`local`, `s3-same-region`, `s3-cross-region`, `wan`).
        #[arg(long, default_value = "local")]
        net_profile: String,
        /// Write shareable comparison SVG card to this path.
        #[arg(long)]
        card: Option<PathBuf>,
        /// SVG card color theme (`dark` or `light`).
        #[arg(long, default_value = "dark")]
        theme: String,
        /// Write JSON array of TraceReports to this path.
        #[arg(long)]
        json: Option<PathBuf>,
        /// Write standalone HTML report to this path.
        #[arg(long)]
        html: Option<PathBuf>,
        /// Print a zero-backend `#share=v1.` Studio permalink token for the primary trace.
        #[arg(long)]
        share: bool,
        /// Open interactive Ratatui TUI after running the demo.
        #[arg(long)]
        tui: bool,
        /// Open embedded Local Web Studio after running the demo.
        #[arg(long)]
        ui: bool,
        /// Port for `--ui` (default `7890`).
        #[arg(long, default_value_t = 7890)]
        ui_port: u16,
        /// Do not automatically open the system browser when `--ui` starts.
        #[arg(long)]
        no_open: bool,
    },

    /// Inspect or re-render one or more saved TraceReport JSON files (TUI, Web Studio, SVG, or HTML).
    View {
        /// One or more `.json` trace files (pass two to enable Side-by-Side Diff).
        files: Vec<PathBuf>,
        /// Export a shareable SVG card from the loaded trace(s) and exit (unless `--ui` is set).
        #[arg(long)]
        card: Option<PathBuf>,
        /// SVG card color theme (`dark` or `light`).
        #[arg(long, default_value = "dark")]
        theme: String,
        /// Export a standalone offline HTML report from the loaded trace(s).
        #[arg(long)]
        html: Option<PathBuf>,
        /// Open in the embedded Local Web Studio instead of the terminal TUI.
        #[arg(long)]
        ui: bool,
        /// Port for `--ui` (default `7890`).
        #[arg(long, default_value_t = 7890)]
        ui_port: u16,
        /// Do not automatically open the system browser when `--ui` starts.
        #[arg(long)]
        no_open: bool,
        /// Summary output format (`terminal`, `csv`, or `jsonl`).
        #[arg(long, default_value = "terminal")]
        format: String,
    },

    /// Generate a deterministic synthetic Parquet file or Hive directory for benchmarking.
    Synth {
        /// Output `.parquet` file path, or a directory when `--layout hive`.
        out: PathBuf,
        /// Layout preset (`sorted`, `shuffled`, `clustered`, `no-page-index`, `with-bloom`, `wide`, `nested`, `hive`).
        #[arg(long, default_value = "sorted")]
        layout: String,
        /// Total logical rows to generate.
        #[arg(long, default_value_t = 1_048_576)]
        rows: usize,
        /// Rows per Parquet row group.
        #[arg(long, default_value_t = 32_768)]
        row_group_rows: usize,
        /// Compression codec (`snappy`, `lz4`, `gzip`, `brotli`, `zstd`, `uncompressed`).
        #[arg(long, default_value = "snappy")]
        compression: String,
        /// Deterministic PRNG seed.
        #[arg(long, default_value_t = 42)]
        seed: u64,
    },

    /// Inspect the layout of a Parquet file or URL and lint it (reads only metadata over HTTP).
    Inspect {
        /// Parquet file, or URL of one (`https://`, `s3://`, `gs://`, `hf://`).
        path: PathBuf,
        /// Output raw decoded `ParquetFileMap` as JSON.
        #[arg(long)]
        json: bool,
    },

    /// Compare two recorded TraceReport JSON files and optionally enforce regression gates.
    Compare {
        /// Baseline trace JSON path.
        baseline: PathBuf,
        /// Candidate trace JSON path.
        candidate: PathBuf,
        /// Declarative SLO gate rules.
        #[arg(long)]
        slo: Option<String>,
        /// Max allowed byte regression percentage.
        #[arg(long)]
        max_bytes_regression: Option<f64>,
        /// Max allowed HTTP request regression percentage.
        #[arg(long)]
        max_requests_regression: Option<f64>,
        /// Fail with exit code 2 if candidate trace has any overlapping byte ranges.
        #[arg(long)]
        fail_on_overlap: bool,
        /// Write comparison SVG card.
        #[arg(long)]
        card: Option<PathBuf>,
        /// Card color theme (`dark` or `light`).
        #[arg(long, default_value = "dark")]
        theme: String,
        /// Write standalone HTML comparison report.
        #[arg(long)]
        html: Option<PathBuf>,
        /// Write Markdown comparison report.
        #[arg(long)]
        markdown: Option<PathBuf>,
        /// Write sticky PR comment Markdown.
        #[arg(long)]
        pr_comment: Option<PathBuf>,
        /// Write JUnit XML gate report.
        #[arg(long)]
        junit: Option<PathBuf>,
        /// Write SARIF 2.1.0 report.
        #[arg(long)]
        sarif: Option<PathBuf>,
        /// Summary output format (`terminal`, `csv`, or `jsonl`).
        #[arg(long, default_value = "terminal")]
        format: String,
    },

    /// Serve a local Parquet file/directory over HTTP and record live Range requests until Ctrl+C.
    Serve {
        /// Path to a `.parquet` file or directory of Parquet files.
        path: PathBuf,
        /// Loopback port (`0` chooses an ephemeral OS port).
        #[arg(short, long, default_value_t = 0)]
        port: u16,
        /// Simulated network profile (`local`, `s3-same-region`, `s3-cross-region`, `wan`).
        #[arg(long, default_value = "local")]
        net_profile: String,
        /// Save recorded TraceReport JSON on shutdown.
        #[arg(long)]
        json: Option<PathBuf>,
        /// Save shareable SVG card on shutdown.
        #[arg(long)]
        card: Option<PathBuf>,
    },

    /// Reverse-proxy a remote HTTPS or S3-compatible endpoint, passively decode
    /// Parquet footers from intercepted Range responses, and produce full X-Ray
    /// heatmaps, diagnostics, SVG cards, HTML reports, or Web Studio on shutdown.
    Proxy {
        /// Upstream base URL (e.g. `https://s3.us-east-1.amazonaws.com` or `https://example.com`).
        upstream: String,
        /// Loopback listen port (`0` picks an ephemeral port).
        #[arg(short, long, default_value_t = 0)]
        port: u16,
        /// Optional label stored in the captured TraceReport.
        #[arg(long)]
        label: Option<String>,
        /// Save full TraceReport JSON (with passively decoded Parquet maps & diagnostics) on shutdown.
        #[arg(long)]
        json: Option<PathBuf>,
        /// Save shareable SVG X-Ray card on shutdown.
        #[arg(long)]
        card: Option<PathBuf>,
        /// SVG card color theme (`dark` or `light`).
        #[arg(long, default_value = "dark")]
        theme: String,
        /// Save self-contained HTML X-Ray report on shutdown.
        #[arg(long)]
        html: Option<PathBuf>,
        /// Save Markdown summary report on shutdown.
        #[arg(long)]
        markdown: Option<PathBuf>,
        /// Launch interactive Ratatui TUI on shutdown.
        #[arg(long)]
        tui: bool,
        /// Launch local Web Studio on shutdown with the captured TraceReport.
        #[arg(long)]
        ui: bool,
    },

    /// Counterfactually test Parquet physical layouts (sort key, compression,
    /// row-group sizing, Page Index, Bloom filters), re-trace before vs after,
    /// verify result parity, and compute monthly S3/R2/GCS egress cost savings.
    #[command(visible_alias = "advise")]
    Optimize {
        /// Path to a local Parquet file, or a folder of files to combine into one.
        path: PathBuf,
        /// SQL query, or path to a `.sql` file, to optimize physical layout for.
        #[arg(short, long, required_unless_present = "workload")]
        query: Option<String>,
        /// Optimize for many queries: a file of `;`-separated SQL, where comments may set
        /// `-- name: daily` and `-- weight: 10` (relative frequency) for the next query.
        #[arg(short, long, conflicts_with_all = ["query", "card", "html", "ui"])]
        workload: Option<PathBuf>,
        /// Query engine (`auto`, `duckdb`, `polars`, `datafusion`, `pyarrow`, `clickhouse`, `spark`, `trino`, `probe`).
        #[arg(short, long)]
        engine: Option<String>,
        /// Custom command template containing `{{url}}` (implies `--engine custom`).
        #[arg(long)]
        cmd: Option<String>,
        /// Explicit comma-separated sort key column(s); auto-inferred from SQL `WHERE` if omitted.
        #[arg(long, value_delimiter = ',')]
        sort_by: Vec<String>,
        /// Compression codecs to test (`snappy`, `lz4`, `gzip`, `brotli`, `zstd`, `uncompressed`).
        #[arg(long, value_delimiter = ',')]
        codecs: Vec<String>,
        /// Target maximum rows per row group (auto-tuned from dataset size when omitted).
        #[arg(long)]
        row_group_rows: Option<usize>,
        /// Also benchmark split-block Bloom filters on sort-key columns.
        #[arg(long)]
        bloom: bool,
        /// Daily query volume used for monthly/annual S3/R2/GCS cost projections.
        #[arg(long)]
        queries_per_day: Option<u64>,
        /// Times to measure the original and every layout that could win [default: 3].
        /// Layouts are ranked by their worst run, because engines can read more or less each time.
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=100))]
        repeat: Option<u32>,
        /// Network profile (`local`, `s3-same-region`, `s3-cross-region`, `wan`).
        #[arg(long)]
        net_profile: Option<String>,
        /// Write the winning optimized Parquet file to this path, if any layout beats the input.
        #[arg(short, long)]
        out: Option<PathBuf>,
        /// Save structured OptimizeReport JSON.
        #[arg(long)]
        json: Option<PathBuf>,
        /// Save a shareable Before-vs-After SVG comparison card.
        #[arg(long)]
        card: Option<PathBuf>,
        /// SVG card color theme (`dark` or `light`).
        #[arg(long, default_value = "dark")]
        theme: String,
        /// Save a self-contained HTML Before-vs-After comparison report.
        #[arg(long)]
        html: Option<PathBuf>,
        /// Launch local Web Studio comparing baseline vs optimized layout(s).
        #[arg(long)]
        ui: bool,
    },

    /// Check installed query engines (DuckDB, Polars, DataFusion, PyArrow, ClickHouse, Spark, Trino).
    Doctor {
        /// Output detected host and engine report as JSON.
        #[arg(long)]
        json: bool,
    },

    /// Scaffold `.github/workflows/parqscope-gate.yml` for PR I/O regression gating.
    InitCi {
        /// Parquet file path referenced in the generated workflow.
        #[arg(long, default_value = "data/sales.parquet")]
        file: String,
        /// SQL query referenced in the generated workflow.
        #[arg(long, default_value = DEFAULT_DEMO_QUERY)]
        query: String,
    },

    /// Generate shell completions (`bash`, `zsh`, `fish`, `powershell`).
    Completions {
        /// Target shell.
        shell: clap_complete::Shell,
    },

    /// Generate a Unix roff man page (`parqscope manpage > parqscope.1`).
    Manpage,
}

/// Executes the parsed CLI command.
pub async fn run_cli(cli: Cli) -> Result<()> {
    if cli.schema {
        let schema = serde_json::to_string_pretty(&trace_report_json_schema())?;
        println!("{schema}");
        return Ok(());
    }

    if cli.mcp {
        return Box::pin(run_mcp_stdio()).await;
    }

    if cli.ui && cli.command.is_none() {
        return Box::pin(launch_studio(Vec::new(), cli.ui_port, !cli.no_open)).await;
    }

    let Some(cmd) = cli.command else {
        print!("{}", format_first_run(&run_doctor()));
        return Ok(());
    };

    let profile_cfg = resolve_cli_profile(cli.config.as_deref(), cli.profile.as_deref())?;

    Box::pin(dispatch_command(
        cmd,
        cli.ui,
        cli.ui_port,
        cli.no_open,
        profile_cfg,
    ))
    .await
}

fn resolve_cli_profile(
    config_path: Option<&std::path::Path>,
    profile_name: Option<&str>,
) -> Result<ProfileConfig> {
    if let Some(path) = config_path {
        let cfg = ParqscopeConfig::load(path)?;
        return cfg.resolve_profile(profile_name);
    }
    let cwd = std::env::current_dir()?;
    if let Some((_, cfg)) = ParqscopeConfig::discover(&cwd)? {
        return cfg.resolve_profile(profile_name);
    }
    if let Some(name) = profile_name {
        return Err(Error::Config(format!(
            "profile `{name}` requested via --profile, but no parqscope.toml was found in {}",
            cwd.display()
        )));
    }
    Ok(ProfileConfig::default())
}

async fn dispatch_command(
    cmd: Commands,
    global_ui: bool,
    global_ui_port: u16,
    global_no_open: bool,
    profile_cfg: ProfileConfig,
) -> Result<()> {
    match cmd {
        Commands::Doctor { json } => {
            let report = run_doctor();
            if json {
                let doc = serde_json::json!({
                    "version": env!("CARGO_PKG_VERSION"),
                    "os": report.os,
                    "arch": report.arch,
                    "engines": report.engines,
                });
                println!("{}", serde_json::to_string_pretty(&doc)?);
            } else {
                print!("{}", format_doctor_report(&report));
            }
            Ok(())
        }
        Commands::Inspect { path, json } => {
            if let Some(remote) = parse_remote(&path)? {
                return Box::pin(run_remote_inspect(&path, &remote, json)).await;
            }
            let map = decode_parquet_file(&path)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&map)?);
            } else {
                print!("{}", render_inspect_terminal(&map));
                print!("{}", render_inspect_findings(&map, &path.to_string_lossy()));
            }
            Ok(())
        }
        Commands::Synth {
            out,
            layout,
            rows,
            row_group_rows,
            compression,
            seed,
        } => {
            let layout_enum = SynthLayout::parse(&layout)?;
            generate_synth(
                &out,
                &SynthConfig {
                    rows,
                    row_group_rows,
                    layout: layout_enum,
                    compression,
                    seed,
                },
            )?;
            if layout_enum.is_directory() {
                println!(
                    "Generated Hive directory {} ({} rows, layout={})",
                    out.display(),
                    rows,
                    layout_enum.as_str()
                );
            } else {
                let map = decode_parquet_file(&out)?;
                println!(
                    "Generated {} ({}, {} rows, {} row groups, {} columns, layout={})",
                    out.display(),
                    crate::report::format_bytes(map.file_size),
                    map.num_rows,
                    map.num_row_groups,
                    map.num_columns,
                    layout_enum.as_str()
                );
            }
            Ok(())
        }
        Commands::Run(boxed) => {
            let RunArgs {
                path,
                query,
                engine,
                clickhouse_read_method,
                repeat,
                cmd,
                label,
                net_profile,
                latency_ms,
                bandwidth_mbps,
                verify_results,
                fail_on_overlap,
                json,
                card,
                theme,
                html,
                markdown,
                pr_comment,
                baseline,
                slo,
                max_bytes_regression,
                max_requests_regression,
                junit,
                sarif,
                share,
                tui,
                ui,
                ui_port,
                no_open,
                format,
            } = *boxed;
            let summary_format = parse_summary_format(&format)?;
            let sql = resolve_query_arg(&query)?;
            let remote = parse_remote(&path)?;
            if remote.is_some()
                && (net_profile.is_some() || latency_ms.is_some() || bandwidth_mbps.is_some())
            {
                return Err(Error::Config(
                    "--net-profile, --latency-ms, and --bandwidth-mbps simulate a network for local files; a URL is traced over the real one".into(),
                ));
            }
            let effective_engines: Vec<String> = if !engine.is_empty() {
                engine
            } else if let Some(ref cfg_engine) = profile_cfg.engine {
                cfg_engine
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            } else {
                Vec::new()
            };
            let engine_targets = resolve_engine_targets(
                &effective_engines,
                cmd.is_some(),
                clickhouse_read_method.as_deref(),
            )?;
            let repeats = repeat
                .or_else(|| profile_cfg.repeat.map(|r| r as usize))
                .unwrap_or(1)
                .clamp(1, 20);
            let effective_net = net_profile
                .or_else(|| profile_cfg.net_profile.clone())
                .unwrap_or_else(|| "local".to_string());
            let effective_verify = verify_results || profile_cfg.verify_results.unwrap_or(false);
            let effective_fail_overlap =
                fail_on_overlap || profile_cfg.fail_on_overlap.unwrap_or(false);
            let effective_slo = slo.or_else(|| profile_cfg.slo.clone());
            let effective_max_bytes_reg = max_bytes_regression.or(profile_cfg.max_bytes_regression);
            let effective_max_reqs_reg =
                max_requests_regression.or(profile_cfg.max_requests_regression);
            let mut profile = NetworkProfile::from_preset(&effective_net)?;
            if let Some(ms) = latency_ms {
                profile.latency_ms = ms;
                profile.name = "custom".into();
            }
            if let Some(bw) = bandwidth_mbps {
                profile.bandwidth_mbps = Some(bw);
                profile.name = "custom".into();
            }

            let multi_engine = engine_targets.len() > 1;
            let mut reports: Vec<TraceReport> = Vec::with_capacity(engine_targets.len());

            let engine_count = engine_targets.len();
            let mut engine_failures: Vec<(&'static str, Error)> = Vec::new();

            'engines: for target in engine_targets {
                let engine_kind = target.kind;
                let engine_label = target.display_name();
                let run_label = match (&label, multi_engine) {
                    (Some(l), true) => Some(format!("{l} ({engine_label})")),
                    (Some(l), false) => Some(l.clone()),
                    (None, _) => None,
                };
                let mut runs = Vec::with_capacity(repeats);
                for _ in 0..repeats {
                    let opts = TraceRunOptions {
                        path: path.clone(),
                        query: sql.clone(),
                        engine: engine_kind,
                        custom_cmd: cmd.clone(),
                        label: run_label.clone(),
                        net_profile: profile.clone(),
                        verify_results: effective_verify,
                        clickhouse_read_method: target.clickhouse_read_method,
                    };
                    let traced = match &remote {
                        Some(remote) => Box::pin(trace_remote_query(remote, &opts)).await,
                        None => trace_query(&opts).await,
                    };
                    match traced {
                        Ok(report) => runs.push(report),
                        // One engine rejecting the query must not discard the others' results.
                        Err(err) if multi_engine => {
                            engine_failures.push((engine_label, err));
                            continue 'engines;
                        }
                        Err(err) => return Err(err),
                    }
                }
                if runs.len() > 1 {
                    runs.sort_by_key(|r| r.analysis.total_bytes_downloaded);
                    let bytes_samples: Vec<f64> = runs
                        .iter()
                        .map(|r| r.analysis.total_bytes_downloaded as f64)
                        .collect();
                    let wave_samples: Vec<f64> = runs
                        .iter()
                        .map(|r| r.analysis.serial_waves as f64)
                        .collect();
                    let bytes_disp = compute_repeat_dispersion(&bytes_samples);
                    let waves_disp = compute_repeat_dispersion(&wave_samples);
                    let med = runs[runs.len() / 2].clone();
                    eprintln!(
                        "[repeat={repeats} · {}] {}: bytes min={} med={} p95={} max={} IQR={} CV={:.1}% | waves med={:.0} p95={:.0} ({} reqs)",
                        bytes_disp.stability_label(),
                        med.display_label(),
                        crate::report::format_bytes(bytes_disp.min as u64),
                        crate::report::format_bytes(bytes_disp.median as u64),
                        crate::report::format_bytes(bytes_disp.p95 as u64),
                        crate::report::format_bytes(bytes_disp.max as u64),
                        crate::report::format_bytes(bytes_disp.iqr as u64),
                        bytes_disp.cv_pct,
                        waves_disp.median,
                        waves_disp.p95,
                        med.analysis.http_request_count
                    );
                    reports.push(med);
                } else if let Some(rep) = runs.into_iter().next() {
                    reports.push(rep);
                }
            }

            if reports.is_empty() {
                if let Some((_, err)) = engine_failures.into_iter().next() {
                    return Err(err);
                }
                return Err(Error::Config("no engine selected".into()));
            }
            emit_human_or_summary(&reports, summary_format, multi_engine)?;
            for (name, err) in &engine_failures {
                eprintln!(
                    "\n{name} failed: {}",
                    concise_engine_error(&err.to_string())
                );
            }

            // Cross-engine result checksum parity check when --verify-results is active.
            let mut parity_failed = false;
            if effective_verify && reports.len() > 1 {
                let hashes: Vec<(String, &str)> = reports
                    .iter()
                    .filter_map(|r| {
                        r.engine
                            .result_sha256
                            .as_deref()
                            .map(|h| (r.display_label(), h))
                    })
                    .collect();
                if hashes.len() > 1 {
                    let first_hash = hashes[0].1;
                    if hashes.iter().any(|(_, h)| *h != first_hash) {
                        parity_failed = true;
                        eprintln!("\nRESULT PARITY MISMATCH across engines:");
                        for (name, h) in &hashes {
                            eprintln!("  {name}: sha256={h}");
                        }
                    } else {
                        let msg = format!(
                            "\nResult parity verified across {} engine(s) (sha256={}).",
                            hashes.len(),
                            &first_hash[..12.min(first_hash.len())]
                        );
                        if summary_format == SummaryFormat::Terminal {
                            println!("{msg}");
                        } else {
                            eprintln!("{msg}");
                        }
                    }
                }
            }

            let primary = &reports[0];

            let base_report = match baseline {
                Some(ref bp) => Some(load_trace_json(bp)?),
                None => None,
            };
            let mut policy = match effective_slo {
                Some(ref expr) => SloPolicy::parse(expr)?,
                None => SloPolicy::default(),
            };
            if effective_fail_overlap {
                policy.max_overlap_pct = Some(0.0);
            }
            if let Some(v) = effective_max_bytes_reg {
                policy.max_bytes_regression_pct = Some(v);
            }
            if let Some(v) = effective_max_reqs_reg {
                policy.max_requests_regression_pct = Some(v);
            }

            let verdict = if !policy.is_empty() || base_report.is_some() {
                let v = evaluate_gate(primary, base_report.as_ref(), &policy);
                if let Some(d) = &v.diff {
                    let rendered = format!("\n{}", render_diff_terminal(d, Some(&v)));
                    if summary_format == SummaryFormat::Terminal {
                        print!("{rendered}");
                    } else {
                        eprint!("{rendered}");
                    }
                } else if !v.checks.is_empty() {
                    let mut rendered = format!(
                        "\nCI Gate Verdict: {}\n",
                        if v.passed { "PASSED" } else { "FAILED" }
                    );
                    for c in &v.checks {
                        rendered.push_str(&format!(
                            "  [{}] {}: {}\n",
                            if c.passed { "PASS" } else { "FAIL" },
                            c.rule,
                            c.message
                        ));
                    }
                    if summary_format == SummaryFormat::Terminal {
                        print!("{rendered}");
                    } else {
                        eprint!("{rendered}");
                    }
                }
                Some(v)
            } else {
                None
            };

            if let Some(p) = json {
                if reports.len() == 1 {
                    save_trace_json(&p, primary)?;
                } else {
                    if let Some(parent) = p.parent() {
                        if !parent.as_os_str().is_empty() {
                            std::fs::create_dir_all(parent)?;
                        }
                    }
                    std::fs::write(&p, serde_json::to_string_pretty(&reports)?)?;
                }
            }
            if let Some(p) = card {
                let t = CardTheme::parse(&theme)?;
                std::fs::write(&p, render_svg_card(&reports, t))?;
            }
            if let Some(p) = html {
                std::fs::write(&p, render_html_report(&reports))?;
            }
            if let Some(p) = markdown {
                std::fs::write(&p, render_markdown_report(&reports, verdict.as_ref()))?;
            }
            if let Some(p) = pr_comment {
                let diff_ref = verdict.as_ref().and_then(|v| v.diff.as_ref());
                std::fs::write(&p, render_pr_comment(primary, diff_ref, verdict.as_ref()))?;
            }
            if let Some(p) = junit {
                let empty_v = crate::gates::GateVerdict {
                    passed: true,
                    checks: Vec::new(),
                    diff: None,
                };
                let vref = verdict.as_ref().unwrap_or(&empty_v);
                std::fs::write(&p, render_junit_xml("parqscope", vref))?;
            }
            if let Some(p) = sarif {
                let doc = render_sarif_json(primary, verdict.as_ref());
                std::fs::write(&p, serde_json::to_string_pretty(&doc)?)?;
            }
            if share {
                let token = encode_share_token(primary)?;
                println!(
                    "\nShare URL:\n  https://dfbustosus.github.io/parqscope/studio/#share={token}"
                );
            }

            if ui {
                launch_studio(reports.clone(), ui_port, !no_open).await?;
            } else if tui {
                run_tui(reports.clone())?;
            }

            if parity_failed {
                return Err(Error::GateFailed(
                    "result parity mismatch across compared engines".into(),
                ));
            }
            if effective_fail_overlap {
                if let Some(offender) = reports.iter().find(|r| r.analysis.overlap_bytes > 0) {
                    return Err(Error::GateFailed(format!(
                        "`{}` downloaded {} overlapping bytes ({:.2}%)",
                        offender.display_label(),
                        crate::report::format_bytes(offender.analysis.overlap_bytes),
                        offender.analysis.overlap_pct
                    )));
                }
            }
            if let Some(v) = verdict {
                if !v.passed {
                    return Err(Error::GateFailed(
                        "one or more SLO / baseline regression checks failed".into(),
                    ));
                }
            }
            if !engine_failures.is_empty() {
                let names: Vec<&str> = engine_failures.iter().map(|(n, _)| *n).collect();
                return Err(Error::Engine {
                    engine: names.join(", "),
                    message: format!(
                        "{} of {engine_count} engines failed; the results above cover the rest",
                        engine_failures.len()
                    ),
                });
            }
            Ok(())
        }
        Commands::Demo {
            rows,
            row_group_rows,
            engines,
            net_profile,
            card,
            theme,
            json,
            html,
            share,
            tui,
            ui,
            ui_port,
            no_open,
        } => {
            let profile = NetworkProfile::from_preset(&net_profile)?;
            let parsed_engines: Vec<EngineKind> = match engines {
                Some(list) => list
                    .split(',')
                    .filter(|s| !s.trim().is_empty())
                    .map(EngineKind::parse)
                    .collect::<Result<Vec<_>>>()?,
                None => Vec::new(),
            };
            let reports = run_demo(rows, row_group_rows, &parsed_engines, profile).await?;
            print!(
                "{}",
                render_comparison_terminal(&reports, Some("event_date"))
            );
            println!(
                "\nSame rows, same query: only the sort order differs. Try your own data:\n  \
                 parqscope data.parquet                          audit a file's layout\n  \
                 parqscope run data.parquet --query \"SELECT ...\"  trace a query (paths or https:// URLs)"
            );

            if let Some(p) = card {
                let t = CardTheme::parse(&theme)?;
                std::fs::write(&p, render_svg_card(&reports, t))?;
                println!("Wrote SVG card to {}", p.display());
            }
            if let Some(p) = json {
                std::fs::write(&p, serde_json::to_string_pretty(&reports)?)?;
                println!("Wrote JSON traces to {}", p.display());
            }
            if let Some(p) = html {
                std::fs::write(&p, render_html_report(&reports))?;
                println!("Wrote HTML report to {}", p.display());
            }
            if share {
                if let Some(first) = reports.first() {
                    let token = encode_share_token(first)?;
                    println!(
                        "\nShare URL:\n  https://dfbustosus.github.io/parqscope/studio/#share={token}"
                    );
                }
            }
            if ui {
                launch_studio(reports, ui_port, !no_open).await?;
            } else if tui {
                run_tui(reports)?;
            }
            Ok(())
        }
        Commands::View {
            files,
            card,
            theme,
            html,
            ui,
            ui_port,
            no_open,
            format,
        } => {
            let summary_format = parse_summary_format(&format)?;
            if files.is_empty() {
                return Err(Error::Config(
                    "provide at least one TraceReport JSON file".into(),
                ));
            }
            let mut reports = Vec::with_capacity(files.len());
            for f in files {
                let meta_len = std::fs::metadata(&f)?.len();
                if meta_len > crate::trace::io::MAX_TRACE_JSON_BYTES {
                    return Err(Error::Config(format!(
                        "trace JSON `{}` is {} bytes, exceeding maximum allowed size of {} bytes",
                        f.display(),
                        meta_len,
                        crate::trace::io::MAX_TRACE_JSON_BYTES
                    )));
                }
                let text = std::fs::read_to_string(&f)?;
                let trimmed = text.trim_start();
                if trimmed.starts_with('[') {
                    let batch: Vec<TraceReport> = serde_json::from_str(&text)?;
                    reports.extend(batch);
                } else {
                    reports.push(serde_json::from_str(&text)?);
                }
            }
            if summary_format != SummaryFormat::Terminal {
                emit_summary(&reports, summary_format)?;
            }
            let exported =
                card.is_some() || html.is_some() || summary_format != SummaryFormat::Terminal;
            if let Some(p) = card {
                let t = CardTheme::parse(&theme)?;
                std::fs::write(&p, render_svg_card(&reports, t))?;
                let msg = format!("Wrote SVG card to {}", p.display());
                if summary_format == SummaryFormat::Terminal {
                    println!("{msg}");
                } else {
                    eprintln!("{msg}");
                }
            }
            if let Some(p) = html {
                std::fs::write(&p, render_html_report(&reports))?;
                let msg = format!("Wrote HTML report to {}", p.display());
                if summary_format == SummaryFormat::Terminal {
                    println!("{msg}");
                } else {
                    eprintln!("{msg}");
                }
            }
            let effective_ui = ui || global_ui;
            let effective_port = if ui { ui_port } else { global_ui_port };
            let effective_open = !(no_open || global_no_open);
            if effective_ui {
                launch_studio(reports, effective_port, effective_open).await
            } else if !exported {
                run_tui(reports)
            } else {
                Ok(())
            }
        }
        Commands::Compare {
            baseline,
            candidate,
            slo,
            max_bytes_regression,
            max_requests_regression,
            fail_on_overlap,
            card,
            theme,
            html,
            markdown,
            pr_comment,
            junit,
            sarif,
            format,
        } => {
            let summary_format = parse_summary_format(&format)?;
            let base = load_trace_json(&baseline)?;
            let cand = load_trace_json(&candidate)?;
            let mut policy = match slo {
                Some(ref expr) => SloPolicy::parse(expr)?,
                None => SloPolicy::default(),
            };
            if fail_on_overlap {
                policy.max_overlap_pct = Some(0.0);
            }
            if let Some(v) = max_bytes_regression {
                policy.max_bytes_regression_pct = Some(v);
            }
            if let Some(v) = max_requests_regression {
                policy.max_requests_regression_pct = Some(v);
            }
            let verdict = evaluate_gate(&cand, Some(&base), &policy);
            let diff = diff_analyses(
                base.display_label(),
                &base.engine,
                &base.analysis,
                cand.display_label(),
                &cand.engine,
                &cand.analysis,
            );
            if summary_format == SummaryFormat::Terminal {
                print!("{}", render_diff_terminal(&diff, Some(&verdict)));
            } else {
                eprint!("{}", render_diff_terminal(&diff, Some(&verdict)));
                emit_summary(&[base.clone(), cand.clone()], summary_format)?;
            }

            let pair = [base, cand];
            if let Some(p) = card {
                let t = CardTheme::parse(&theme)?;
                std::fs::write(&p, render_svg_card(&pair, t))?;
            }
            if let Some(p) = html {
                std::fs::write(&p, render_html_report(&pair))?;
            }
            if let Some(p) = markdown {
                std::fs::write(&p, render_markdown_report(&pair, Some(&verdict)))?;
            }
            if let Some(p) = pr_comment {
                std::fs::write(&p, render_pr_comment(&pair[1], Some(&diff), Some(&verdict)))?;
            }
            if let Some(p) = junit {
                std::fs::write(&p, render_junit_xml("parqscope-compare", &verdict))?;
            }
            if let Some(p) = sarif {
                let doc = render_sarif_json(&pair[1], Some(&verdict));
                std::fs::write(&p, serde_json::to_string_pretty(&doc)?)?;
            }
            if !verdict.passed {
                return Err(Error::GateFailed("comparison gate failed".into()));
            }
            Ok(())
        }
        Commands::Serve {
            path,
            port,
            net_profile,
            json,
            card,
        } => {
            let profile = NetworkProfile::from_preset(&net_profile)?;
            let server = ParquetServer::bind_path_on_port(&path, profile.clone(), port).await?;
            let maps = server.file_maps();
            println!("parqscope Range server listening on {}", server.base_url());
            println!("Primary Parquet URL: {}", server.primary_url());
            println!("S3 ListObjectsV2:    {}/?list-type=2", server.base_url());
            println!("Press Ctrl+C to stop and print the trace summary...");

            let mut rx = server.subscribe();
            let log_task = tokio::spawn(async move {
                while let Ok(ev) = rx.recv().await {
                    println!(
                        "  [#{:>3}] {:<4} {} {}  {} ({:.2} ms)",
                        ev.seq,
                        ev.method,
                        ev.status,
                        ev.range_header.as_deref().unwrap_or("full"),
                        crate::report::format_bytes(ev.delivered_bytes),
                        ev.duration_us as f64 / 1000.0
                    );
                }
            });

            tokio::signal::ctrl_c().await?;
            log_task.abort();
            let events = server.shutdown().await;
            let report = TraceReport::build(
                Some("external-client".into()),
                None,
                profile,
                crate::trace::EngineMetadata {
                    name: "external".into(),
                    version: None,
                    command: None,
                    result_rows: None,
                    result_sha256: None,
                    exit_code: 0,
                    wall_time_ms: 0,
                },
                maps,
                events,
            );
            println!();
            print!("{}", render_trace_terminal(&report));
            if let Some(p) = json {
                save_trace_json(&p, &report)?;
            }
            if let Some(p) = card {
                std::fs::write(&p, render_svg_card(&[report], CardTheme::Dark))?;
            }
            Ok(())
        }
        Commands::Proxy {
            upstream,
            port,
            label,
            json,
            card,
            theme,
            html,
            markdown,
            tui,
            ui,
        } => {
            Box::pin(run_proxy_cmd(ProxyCmdArgs {
                upstream,
                port,
                label,
                json,
                card,
                theme,
                html,
                markdown,
                tui,
                ui: ui || global_ui,
                ui_port: global_ui_port,
                auto_open: !global_no_open,
            }))
            .await
        }
        Commands::Optimize {
            path,
            query,
            workload,
            engine,
            cmd,
            sort_by,
            codecs,
            row_group_rows,
            bloom,
            queries_per_day,
            repeat,
            net_profile,
            out,
            json,
            card,
            theme,
            html,
            ui,
        } => {
            let effective_engine = engine
                .or_else(|| profile_cfg.engine.clone())
                .unwrap_or_else(|| "auto".to_string());
            let effective_codecs = if !codecs.is_empty() {
                codecs
            } else if let Some(ref cfg_codecs) = profile_cfg.codecs {
                cfg_codecs.clone()
            } else if workload.is_some() {
                Vec::new() // derived from the input file
            } else {
                vec!["snappy".to_string(), "gzip".to_string()]
            };
            let effective_rg = row_group_rows.or(profile_cfg.row_group_rows);
            let effective_bloom = bloom || profile_cfg.bloom.unwrap_or(false);
            let effective_qpd = queries_per_day
                .or(profile_cfg.queries_per_day)
                .unwrap_or(10_000);
            let effective_net = net_profile
                .or_else(|| profile_cfg.net_profile.clone())
                .unwrap_or_else(|| "local".to_string());
            Box::pin(run_optimize_cmd(OptimizeCmdArgs {
                path,
                query: query.unwrap_or_default(),
                workload,
                engine: effective_engine,
                cmd,
                sort_by,
                codecs: effective_codecs,
                row_group_rows: effective_rg,
                bloom: effective_bloom,
                queries_per_day: effective_qpd,
                // Not read from the config: its `repeat = 1` is meant for `run`, and would let lucky runs win.
                repeat: repeat.map_or(DEFAULT_REPEAT, |n| n as usize),
                net_profile: effective_net,
                out,
                json,
                card,
                theme,
                html,
                ui: ui || global_ui,
                ui_port: global_ui_port,
                auto_open: !global_no_open,
            }))
            .await
        }
        Commands::InitCi { file, query } => {
            let cwd = std::env::current_dir()?;
            let written = write_init_ci(&cwd, &file, &query)?;
            println!("Scaffolded CI workflow at {}", written.display());
            Ok(())
        }
        Commands::Completions { shell } => {
            let mut cmd = Cli::command();
            clap_complete::generate(shell, &mut cmd, "parqscope", &mut std::io::stdout());
            Ok(())
        }
        Commands::Manpage => {
            let cmd = Cli::command();
            let man = clap_mangen::Man::new(cmd);
            man.render(&mut std::io::stdout())?;
            Ok(())
        }
    }
}

/// Picks the line that explains a failure out of a multi-line engine traceback.
fn concise_engine_error(message: &str) -> &str {
    message
        .lines()
        .rev()
        .map(str::trim)
        .find(|line| line.contains("Error: ") || line.contains("error: "))
        .or_else(|| message.lines().next())
        .unwrap_or(message)
}

fn parse_remote(path: &Path) -> Result<Option<RemoteParquet>> {
    path.to_str().map_or(Ok(None), RemoteParquet::parse)
}

async fn run_remote_inspect(path: &Path, remote: &RemoteParquet, json: bool) -> Result<()> {
    let fetched = fetch_remote_map(remote).await?;
    if json {
        println!("{}", serde_json::to_string_pretty(&fetched.map)?);
        return Ok(());
    }
    print!(
        "{}",
        render_remote_inspect_terminal(&fetched, &remote.display_url())
    );
    // Never echo presigned credentials back to the terminal or CI logs.
    let target = if remote.has_secrets() {
        "<url>".into()
    } else {
        path.to_string_lossy()
    };
    print!("{}", render_inspect_findings(&fetched.map, &target));
    Ok(())
}

struct ProxyCmdArgs {
    upstream: String,
    port: u16,
    label: Option<String>,
    json: Option<PathBuf>,
    card: Option<PathBuf>,
    theme: String,
    html: Option<PathBuf>,
    markdown: Option<PathBuf>,
    tui: bool,
    ui: bool,
    ui_port: u16,
    auto_open: bool,
}

async fn run_proxy_cmd(args: ProxyCmdArgs) -> Result<()> {
    let proxy = ReverseProxy::bind(&args.upstream, args.port).await?;
    println!("parqscope reverse proxy listening at {}", proxy.base_url());
    println!("Forwarding to upstream: {}", args.upstream);
    println!("Passive Parquet X-Ray enabled (zero extra egress — decodes intercepted footers).");
    println!(
        "Tip: export AWS_ENDPOINT_URL={} for S3 clients",
        proxy.base_url()
    );
    println!("Press Ctrl+C to stop and print full X-Ray report...");

    let mut rx = proxy.subscribe();
    let log_task = tokio::spawn(async move {
        while let Ok(ev) = rx.recv().await {
            println!(
                "  [#{:>3}] {:<4} {} {} {} ({:.2} ms)",
                ev.seq,
                ev.method,
                ev.status,
                ev.path,
                crate::report::format_bytes(ev.delivered_bytes),
                ev.duration_us as f64 / 1000.0
            );
        }
    });

    tokio::signal::ctrl_c().await?;
    log_task.abort();
    let (maps, events) = proxy.shutdown_with_maps().await;
    let total_bytes: u64 = events.iter().map(|e| e.delivered_bytes).sum();
    println!(
        "\nProxy captured {} HTTP request(s), {} delivered, {} Parquet file(s) decoded.",
        events.len(),
        crate::report::format_bytes(total_bytes),
        maps.len()
    );

    let report = build_proxy_trace_report(&args.upstream, args.label, maps, events);
    if !report.files.is_empty() {
        println!("\n{}", render_trace_terminal(&report));
    }
    if let Some(p) = args.json {
        save_trace_json(&p, &report)?;
    }
    if let Some(p) = args.card {
        let card_theme = CardTheme::parse(&args.theme)?;
        std::fs::write(
            &p,
            render_svg_card(std::slice::from_ref(&report), card_theme),
        )?;
    }
    if let Some(p) = args.html {
        std::fs::write(&p, render_html_report(std::slice::from_ref(&report)))?;
    }
    if let Some(p) = args.markdown {
        std::fs::write(
            &p,
            render_markdown_report(std::slice::from_ref(&report), None),
        )?;
    }
    if args.tui {
        run_tui(vec![report.clone()])?;
    }
    if args.ui {
        launch_studio(vec![report], args.ui_port, args.auto_open).await?;
    }
    Ok(())
}

struct OptimizeCmdArgs {
    path: PathBuf,
    query: String,
    workload: Option<PathBuf>,
    engine: String,
    cmd: Option<String>,
    sort_by: Vec<String>,
    codecs: Vec<String>,
    row_group_rows: Option<usize>,
    bloom: bool,
    queries_per_day: u64,
    repeat: usize,
    net_profile: String,
    out: Option<PathBuf>,
    json: Option<PathBuf>,
    card: Option<PathBuf>,
    theme: String,
    html: Option<PathBuf>,
    ui: bool,
    ui_port: u16,
    auto_open: bool,
}

async fn run_optimize_cmd(args: OptimizeCmdArgs) -> Result<()> {
    if parse_remote(&args.path)?.is_some() {
        return Err(Error::Config(
            "`optimize` rewrites the file, so it needs a local copy: download it first (e.g. `curl -LO <url>`)".into(),
        ));
    }
    let engine_kind = if args.cmd.is_some() {
        EngineKind::Custom
    } else {
        resolve_single_engine_arg(&args.engine)?
    };
    let parsed_codecs: Vec<CodecChoice> = args
        .codecs
        .iter()
        .map(|c| CodecChoice::parse(c))
        .collect::<Result<_>>()?;
    let profile = NetworkProfile::from_preset(&args.net_profile)?;
    let is_folder = args.path.is_dir();
    let out = args.out.clone();
    let warn_if_unwritten = |written: &Option<String>| {
        if let (Some(out), None) = (&out, written) {
            eprintln!(
                "nothing written to {}: no layout is recommended",
                out.display()
            );
        }
    };
    let combine_note = "Every layout above combines the folder's files into one.";

    if let Some(workload) = args.workload {
        let text = std::fs::read_to_string(&workload)
            .map_err(|e| Error::Config(format!("cannot read `{}`: {e}", workload.display())))?;
        let report = run_workload(
            &WorkloadOptions {
                input_path: args.path,
                queries: parse_workload(&text)?,
                engine: engine_kind,
                custom_cmd: args.cmd,
                sort_by: args.sort_by,
                codecs: parsed_codecs,
                row_group_rows: args.row_group_rows,
                test_bloom: args.bloom,
                queries_per_day: args.queries_per_day,
                repeat: args.repeat,
                network_profile: profile,
                out_parquet: args.out,
            },
            &|step| eprintln!("tracing {step}"),
        )
        .await?;
        print!("{}", render_workload_terminal(&report));
        if is_folder {
            println!("\n{combine_note}");
        }
        warn_if_unwritten(&report.written_output_path);
        if let Some(p) = args.json {
            std::fs::write(&p, serde_json::to_string_pretty(&report)?)?;
        }
        return Ok(());
    }

    let opt_report = run_optimize(&OptimizeOptions {
        input_path: args.path,
        query: resolve_query_arg(&args.query)?,
        engine: engine_kind,
        custom_cmd: args.cmd,
        sort_by: args.sort_by,
        codecs: parsed_codecs,
        row_group_rows: args.row_group_rows,
        test_bloom: args.bloom,
        queries_per_day: args.queries_per_day,
        repeat: args.repeat,
        network_profile: profile,
        out_parquet: args.out,
    })
    .await?;

    println!("{}", render_optimize_terminal(&opt_report));
    if is_folder {
        println!("{combine_note}");
    }

    warn_if_unwritten(&opt_report.written_output_path);
    if let Some(p) = args.json {
        std::fs::write(&p, serde_json::to_string_pretty(&opt_report)?)?;
    }

    let mut compare_reports = vec![opt_report.baseline.clone()];
    if let Some(best) = opt_report.winner() {
        compare_reports.push(best.report.clone());
    }
    if let Some(p) = args.card {
        let card_theme = CardTheme::parse(&args.theme)?;
        std::fs::write(&p, render_svg_card(&compare_reports, card_theme))?;
    }
    if let Some(p) = args.html {
        std::fs::write(&p, render_html_report(&compare_reports))?;
    }
    if args.ui {
        let mut all = vec![opt_report.baseline];
        all.extend(opt_report.candidates.into_iter().map(|c| c.report));
        launch_studio(all, args.ui_port, args.auto_open).await?;
    }
    Ok(())
}

async fn launch_studio(traces: Vec<TraceReport>, port: u16, auto_open: bool) -> Result<()> {
    let server = StudioServer::bind(traces, port).await?;
    let url = server.url();
    println!("parqscope Web Studio listening at {url}");
    println!("Bound strictly to 127.0.0.1 (zero telemetry, zero external CDNs).");
    if auto_open && should_auto_open_browser() {
        try_open_browser(&url);
    }
    println!("Press Ctrl+C to stop.");
    tokio::signal::ctrl_c().await?;
    server.shutdown().await;
    Ok(())
}

fn should_auto_open_browser() -> bool {
    let interactive =
        std::env::var_os("CI").is_none() && std::env::var_os("SSH_CONNECTION").is_none();
    #[cfg(target_os = "linux")]
    {
        interactive
            && (std::env::var_os("DISPLAY").is_some()
                || std::env::var_os("WAYLAND_DISPLAY").is_some())
    }
    #[cfg(not(target_os = "linux"))]
    {
        interactive
    }
}

fn try_open_browser(url: &str) {
    #[cfg(target_os = "macos")]
    let _ = std::process::Command::new("open")
        .arg(url)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();

    #[cfg(target_os = "linux")]
    let _ = std::process::Command::new("xdg-open")
        .arg(url)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();

    #[cfg(target_os = "windows")]
    let _ = std::process::Command::new("cmd")
        .args(["/C", "start", "", url])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
}

fn resolve_query_arg(query: &str) -> Result<String> {
    let p = PathBuf::from(query);
    if p.is_file() {
        Ok(std::fs::read_to_string(p)?)
    } else {
        Ok(query.to_string())
    }
}

#[derive(Debug, Clone, Copy)]
struct EngineRunTarget {
    kind: EngineKind,
    clickhouse_read_method: Option<ClickHouseReadMethod>,
}

impl EngineRunTarget {
    fn display_name(self) -> &'static str {
        self.clickhouse_read_method
            .map(ClickHouseReadMethod::engine_name)
            .unwrap_or(self.kind.as_str())
    }
}

fn resolve_engine_targets(
    engines: &[String],
    has_custom_cmd: bool,
    clickhouse_read_method: Option<&str>,
) -> Result<Vec<EngineRunTarget>> {
    let flag_method = clickhouse_read_method
        .map(ClickHouseReadMethod::parse)
        .transpose()?;
    if has_custom_cmd {
        return Ok(vec![EngineRunTarget {
            kind: EngineKind::Custom,
            clickhouse_read_method: None,
        }]);
    }
    if engines.is_empty() {
        return Ok(vec![resolve_single_engine_target("auto", flag_method)?]);
    }
    let mut out = Vec::with_capacity(engines.len());
    for e in engines {
        let trimmed = e.trim();
        if trimmed.is_empty() {
            continue;
        }
        out.push(resolve_single_engine_target(trimmed, flag_method)?);
    }
    if out.is_empty() {
        out.push(resolve_single_engine_target("auto", flag_method)?);
    }
    Ok(out)
}

fn resolve_single_engine_target(
    engine: &str,
    flag_method: Option<ClickHouseReadMethod>,
) -> Result<EngineRunTarget> {
    let kind = resolve_single_engine_arg(engine)?;
    let alias_method = ClickHouseReadMethod::from_engine_alias(engine);
    let method = match (alias_method, flag_method) {
        (Some(alias), Some(flag)) if alias != flag => {
            return Err(Error::Config(format!(
                "engine `{engine}` conflicts with `--clickhouse-read-method {}`",
                flag.as_str()
            )));
        }
        (Some(alias), _) => Some(alias),
        (None, Some(flag)) if kind == EngineKind::ClickHouse => Some(flag),
        (None, Some(flag)) => {
            return Err(Error::Config(format!(
                "`--clickhouse-read-method {}` requires `--engine clickhouse`",
                flag.as_str()
            )));
        }
        (None, None) => None,
    };
    Ok(EngineRunTarget {
        kind,
        clickhouse_read_method: method,
    })
}

fn resolve_single_engine_arg(engine: &str) -> Result<EngineKind> {
    if engine.eq_ignore_ascii_case("auto") {
        let detected = detect_engines();
        for pref in [
            EngineKind::DuckDb,
            EngineKind::Polars,
            EngineKind::DataFusion,
            EngineKind::PyArrow,
            EngineKind::ClickHouse,
            EngineKind::Spark,
            EngineKind::Trino,
        ] {
            if detected.iter().any(|d| d.kind == pref && d.available) {
                return Ok(pref);
            }
        }
        return Ok(EngineKind::BuiltinProbe);
    }
    EngineKind::parse(engine)
}

/// Across-run statistical dispersion summary for `--repeat N` traces.
#[derive(Debug, Clone, Copy, PartialEq)]
struct RepeatDispersion {
    min: f64,
    median: f64,
    p95: f64,
    max: f64,
    iqr: f64,
    cv_pct: f64,
}

impl RepeatDispersion {
    fn stability_label(self) -> &'static str {
        if self.cv_pct <= 2.0 {
            "STABLE"
        } else if self.cv_pct <= 10.0 {
            "MODERATE"
        } else {
            "NOISY"
        }
    }
}

fn compute_repeat_dispersion(samples: &[f64]) -> RepeatDispersion {
    if samples.is_empty() {
        return RepeatDispersion {
            min: 0.0,
            median: 0.0,
            p95: 0.0,
            max: 0.0,
            iqr: 0.0,
            cv_pct: 0.0,
        };
    }
    let mut sorted: Vec<f64> = samples.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let n = sorted.len();
    let pct = |p: f64| -> f64 {
        let idx = ((p / 100.0) * (n.saturating_sub(1) as f64)).round() as usize;
        sorted[idx.min(n - 1)]
    };
    let min = sorted[0];
    let max = sorted[n - 1];
    let median = if n % 2 == 1 {
        sorted[n / 2]
    } else {
        (sorted[n / 2 - 1] + sorted[n / 2]) / 2.0
    };
    let q25 = pct(25.0);
    let q75 = pct(75.0);
    let p95 = pct(95.0);
    let iqr = (q75 - q25).max(0.0);
    let mean = sorted.iter().sum::<f64>() / (n as f64);
    let cv_pct = if n > 1 && mean > 0.0 {
        let var = sorted
            .iter()
            .map(|x| {
                let d = *x - mean;
                d * d
            })
            .sum::<f64>()
            / ((n - 1) as f64);
        (var.sqrt() / mean) * 100.0
    } else {
        0.0
    };
    RepeatDispersion {
        min,
        median,
        p95,
        max,
        iqr,
        cv_pct,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SummaryFormat {
    Terminal,
    Csv,
    Jsonl,
}

fn parse_summary_format(value: &str) -> Result<SummaryFormat> {
    match value.trim().to_ascii_lowercase().as_str() {
        "terminal" | "text" => Ok(SummaryFormat::Terminal),
        "csv" => Ok(SummaryFormat::Csv),
        "jsonl" | "ndjson" => Ok(SummaryFormat::Jsonl),
        other => Err(Error::Config(format!(
            "unknown --format `{other}` (expected: terminal, csv, jsonl)"
        ))),
    }
}

fn emit_summary(reports: &[TraceReport], format: SummaryFormat) -> Result<()> {
    match format {
        SummaryFormat::Terminal => Ok(()),
        SummaryFormat::Csv => {
            print!("{}", render_summary_csv(reports));
            Ok(())
        }
        SummaryFormat::Jsonl => {
            print!("{}", render_summary_jsonl(reports));
            Ok(())
        }
    }
}

fn emit_human_or_summary(
    reports: &[TraceReport],
    format: SummaryFormat,
    multi_engine: bool,
) -> Result<()> {
    if format == SummaryFormat::Terminal {
        if multi_engine {
            print!("{}", render_comparison_terminal(reports, None));
        } else if let Some(report) = reports.first() {
            print!("{}", render_trace_terminal(report));
        }
        return Ok(());
    }
    if multi_engine {
        eprint!("{}", render_comparison_terminal(reports, None));
    } else if let Some(report) = reports.first() {
        eprint!("{}", render_trace_terminal(report));
    }
    emit_summary(reports, format)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_cli_future_stays_small_for_windows_stack() {
        let cli = Cli {
            schema: true,
            ui: false,
            ui_port: 0,
            no_open: true,
            mcp: false,
            config: None,
            profile: None,
            command: None,
        };
        let fut = run_cli(cli);
        let size = std::mem::size_of_val(&fut);
        assert!(
            size < 8192,
            "run_cli future is too large ({size} bytes) — box heavy subcommand futures"
        );
    }

    #[test]
    fn engine_tracebacks_are_reduced_to_their_cause() {
        let traceback = "engine `x` error: Traceback (most recent call last):\n  File \"a\"\nValueError: No field named foo.\nValid fields are bar.";
        assert_eq!(
            concise_engine_error(traceback),
            "ValueError: No field named foo."
        );
        assert_eq!(concise_engine_error("not installed"), "not installed");
    }

    #[test]
    fn bare_file_or_url_is_shorthand_for_inspect() {
        let expand = |args: &[&str]| -> Vec<String> {
            expand_shorthand(args.iter().map(OsString::from).collect())
                .into_iter()
                .map(|a| a.into_string().unwrap())
                .collect()
        };
        assert_eq!(
            expand(&["parqscope", "a.parquet", "--json"]),
            ["parqscope", "inspect", "a.parquet", "--json"]
        );
        assert_eq!(
            expand(&["parqscope", "https://h/x"]),
            ["parqscope", "inspect", "https://h/x"]
        );
        for unchanged in [
            &["parqscope"][..],
            &["parqscope", "run", "a.parquet"],
            &["parqscope", "advise", "a.parquet"],
            &["parqscope", "--ui"],
            &["parqscope", "typo"],
        ] {
            assert_eq!(expand(unchanged), unchanged);
        }
    }

    #[test]
    fn repeat_dispersion_classifies_stable_and_noisy_runs() {
        let stable = compute_repeat_dispersion(&[1000.0, 1000.0, 1005.0, 1000.0, 1000.0]);
        assert_eq!(stable.stability_label(), "STABLE");
        assert!((stable.median - 1000.0).abs() < 1e-6);
        assert!(stable.cv_pct < 1.0);

        let noisy = compute_repeat_dispersion(&[100.0, 200.0, 400.0, 800.0, 1600.0]);
        assert_eq!(noisy.stability_label(), "NOISY");
        assert!((noisy.median - 400.0).abs() < 1e-6);
        assert!(noisy.iqr > 0.0);
        assert!(noisy.p95 >= 800.0);
    }
}
