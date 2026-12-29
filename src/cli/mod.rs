//! Command-line interface definition and dispatch for `parqscope`.

use std::path::PathBuf;

use clap::{Args, CommandFactory, Parser, Subcommand};

use crate::analyze::diff_analyses;
use crate::doctor::{format_doctor_report, run_doctor};
use crate::engines::{detect_engines, EngineKind};
use crate::error::{Error, Result};
use crate::gates::{evaluate_gate, SloPolicy};
use crate::mcp::run_mcp_stdio;
use crate::optimize::{render_optimize_terminal, run_optimize, CodecChoice, OptimizeOptions};
use crate::parquet_map::decode_parquet_file;
use crate::proxy::{build_proxy_trace_report, ReverseProxy};
use crate::report::{
    render_comparison_terminal, render_diff_terminal, render_html_report, render_inspect_terminal,
    render_junit_xml, render_markdown_report, render_pr_comment, render_sarif_json,
    render_svg_card, render_trace_terminal, CardTheme,
};
use crate::runner::{run_demo, trace_query, write_init_ci, TraceRunOptions};
use crate::server::ParquetServer;
use crate::synth::{generate_parquet, SynthConfig, SynthLayout, DEFAULT_DEMO_QUERY};
use crate::trace::{
    encode_share_token, load_trace_json, save_trace_json, trace_report_json_schema, NetworkProfile,
    TraceReport,
};
use crate::tui::run_tui;
use crate::ui::StudioServer;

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

    /// Subcommand to execute.
    #[command(subcommand)]
    pub command: Option<Commands>,
}

/// Arguments for `parqscope run`.
#[derive(Debug, Args)]
pub struct RunArgs {
    /// Path to a `.parquet` file or directory of Parquet files.
    pub path: PathBuf,
    /// SQL query string or path to a `.sql` file (`FROM data` or `{{url}}`).
    #[arg(short, long)]
    pub query: String,
    /// Engine adapter(s) to trace (`auto`, `duckdb`, `polars`, `datafusion`, `pyarrow`, `clickhouse`, `probe`, `custom`).
    /// Pass multiple times (`--engine duckdb --engine polars`) or comma-separated to compare side by side.
    #[arg(short, long, value_delimiter = ',')]
    pub engine: Vec<String>,
    /// Number of cold iterations to execute per engine (reports median-bytes run when > 1).
    #[arg(long, default_value_t = 1)]
    pub repeat: usize,
    /// Custom shell command when `--engine custom` (receives `$PARQSCOPE_URL` and `{{url}}`).
    #[arg(long)]
    pub cmd: Option<String>,
    /// Human-readable label stamped onto reports and cards.
    #[arg(long)]
    pub label: Option<String>,
    /// Simulated network profile (`local`, `s3-same-region`, `s3-cross-region`, `wan`).
    #[arg(long, default_value = "local")]
    pub net_profile: String,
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
}

/// Top-level `parqscope` subcommands.
#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Run a SQL query against a local Parquet file/dir over a traced loopback HTTP Range server.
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
    },

    /// Generate a deterministic synthetic Parquet file for benchmarking and layout testing.
    Synth {
        /// Output `.parquet` file path.
        out: PathBuf,
        /// Layout preset (`sorted`, `shuffled`, `clustered`, `no-page-index`, `with-bloom`, `wide`).
        #[arg(long, default_value = "sorted")]
        layout: String,
        /// Total logical rows to generate.
        #[arg(long, default_value_t = 1_048_576)]
        rows: usize,
        /// Rows per Parquet row group.
        #[arg(long, default_value_t = 32_768)]
        row_group_rows: usize,
        /// Compression codec (`snappy`, `lz4`, `gzip`, `brotli`, `uncompressed`).
        #[arg(long, default_value = "snappy")]
        compression: String,
        /// Deterministic PRNG seed.
        #[arg(long, default_value_t = 42)]
        seed: u64,
    },

    /// Inspect static byte layout, row groups, page indexes, and Bloom filters of a Parquet file.
    Inspect {
        /// Path to a local `.parquet` file.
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
        /// Path to a local Parquet file.
        path: PathBuf,
        /// SQL query (or `@file.sql`) to optimize physical layout for.
        #[arg(short, long)]
        query: String,
        /// Query engine (`auto`, `duckdb`, `polars`, `datafusion`, `pyarrow`, `clickhouse`, `probe`).
        #[arg(short, long, default_value = "auto")]
        engine: String,
        /// Custom command template containing `{{url}}` (implies `--engine custom`).
        #[arg(long)]
        cmd: Option<String>,
        /// Explicit comma-separated sort key column(s); auto-inferred from SQL `WHERE` if omitted.
        #[arg(long, value_delimiter = ',')]
        sort_by: Vec<String>,
        /// Compression codecs to test (`snappy`, `lz4`, `gzip`, `brotli`, `uncompressed`).
        #[arg(long, value_delimiter = ',', default_values_t = vec!["snappy".to_string(), "gzip".to_string()])]
        codecs: Vec<String>,
        /// Target maximum rows per row group (auto-tuned from dataset size when omitted).
        #[arg(long)]
        row_group_rows: Option<usize>,
        /// Also benchmark split-block Bloom filters on sort-key columns.
        #[arg(long)]
        bloom: bool,
        /// Daily query volume used for monthly/annual S3/R2/GCS cost projections.
        #[arg(long, default_value_t = 10_000)]
        queries_per_day: u64,
        /// Network profile (`local`, `s3-same-region`, `s3-cross-region`, `wan`).
        #[arg(long, default_value = "local")]
        net_profile: String,
        /// Write the winning optimized Parquet file to this path.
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

    /// Check installed query engines (DuckDB, Polars, DataFusion, PyArrow, ClickHouse).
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
        Cli::command().print_help()?;
        println!();
        return Ok(());
    };

    Box::pin(dispatch_command(cmd, cli.ui, cli.ui_port, cli.no_open)).await
}

async fn dispatch_command(
    cmd: Commands,
    global_ui: bool,
    global_ui_port: u16,
    global_no_open: bool,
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
            let map = decode_parquet_file(&path)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&map)?);
            } else {
                print!("{}", render_inspect_terminal(&map));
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
            generate_parquet(
                &out,
                &SynthConfig {
                    rows,
                    row_group_rows,
                    layout: layout_enum,
                    compression,
                    seed,
                },
            )?;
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
            Ok(())
        }
        Commands::Run(boxed) => {
            let RunArgs {
                path,
                query,
                engine,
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
            } = *boxed;
            let sql = resolve_query_arg(&query)?;
            let engine_kinds = resolve_engine_args(&engine, cmd.is_some())?;
            let repeats = repeat.clamp(1, 20);
            let mut profile = NetworkProfile::from_preset(&net_profile)?;
            if let Some(ms) = latency_ms {
                profile.latency_ms = ms;
                profile.name = "custom".into();
            }
            if let Some(bw) = bandwidth_mbps {
                profile.bandwidth_mbps = Some(bw);
                profile.name = "custom".into();
            }

            let multi_engine = engine_kinds.len() > 1;
            let mut reports: Vec<TraceReport> = Vec::with_capacity(engine_kinds.len());

            for engine_kind in engine_kinds {
                let run_label = match (&label, multi_engine) {
                    (Some(l), true) => Some(format!("{l} ({})", engine_kind.as_str())),
                    (Some(l), false) => Some(l.clone()),
                    (None, _) => None,
                };
                let mut runs = Vec::with_capacity(repeats);
                for _ in 0..repeats {
                    let rep = trace_query(&TraceRunOptions {
                        path: path.clone(),
                        query: sql.clone(),
                        engine: engine_kind,
                        custom_cmd: cmd.clone(),
                        label: run_label.clone(),
                        net_profile: profile.clone(),
                        verify_results,
                    })
                    .await?;
                    runs.push(rep);
                }
                if runs.len() > 1 {
                    runs.sort_by_key(|r| r.analysis.total_bytes_downloaded);
                    let min_b = runs
                        .first()
                        .map_or(0, |r| r.analysis.total_bytes_downloaded);
                    let max_b = runs.last().map_or(0, |r| r.analysis.total_bytes_downloaded);
                    let med = runs[runs.len() / 2].clone();
                    eprintln!(
                        "[repeat={repeats}] {}: min={} median={} max={} ({} reqs)",
                        med.display_label(),
                        crate::report::format_bytes(min_b),
                        crate::report::format_bytes(med.analysis.total_bytes_downloaded),
                        crate::report::format_bytes(max_b),
                        med.analysis.http_request_count
                    );
                    reports.push(med);
                } else if let Some(rep) = runs.into_iter().next() {
                    reports.push(rep);
                }
            }

            if multi_engine {
                print!("{}", render_comparison_terminal(&reports, None));
            } else if let Some(report) = reports.first() {
                print!("{}", render_trace_terminal(report));
            }

            // Cross-engine result checksum parity check when --verify-results is active.
            let mut parity_failed = false;
            if verify_results && reports.len() > 1 {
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
                        println!(
                            "\nResult parity verified across {} engine(s) (sha256={}).",
                            hashes.len(),
                            &first_hash[..12.min(first_hash.len())]
                        );
                    }
                }
            }

            let primary = &reports[0];

            let base_report = match baseline {
                Some(ref bp) => Some(load_trace_json(bp)?),
                None => None,
            };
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

            let verdict = if !policy.is_empty() || base_report.is_some() {
                let v = evaluate_gate(primary, base_report.as_ref(), &policy);
                if let Some(d) = &v.diff {
                    println!();
                    print!("{}", render_diff_terminal(d, Some(&v)));
                } else if !v.checks.is_empty() {
                    println!(
                        "\nCI Gate Verdict: {}",
                        if v.passed { "PASSED" } else { "FAILED" }
                    );
                    for c in &v.checks {
                        println!(
                            "  [{}] {}: {}",
                            if c.passed { "PASS" } else { "FAIL" },
                            c.rule,
                            c.message
                        );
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
            if fail_on_overlap {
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
        } => {
            if files.is_empty() {
                return Err(Error::Config(
                    "provide at least one TraceReport JSON file".into(),
                ));
            }
            let mut reports = Vec::with_capacity(files.len());
            for f in files {
                let text = std::fs::read_to_string(&f)?;
                let trimmed = text.trim_start();
                if trimmed.starts_with('[') {
                    let batch: Vec<TraceReport> = serde_json::from_str(&text)?;
                    reports.extend(batch);
                } else {
                    reports.push(serde_json::from_str(&text)?);
                }
            }
            let exported = card.is_some() || html.is_some();
            if let Some(p) = card {
                let t = CardTheme::parse(&theme)?;
                std::fs::write(&p, render_svg_card(&reports, t))?;
                println!("Wrote SVG card to {}", p.display());
            }
            if let Some(p) = html {
                std::fs::write(&p, render_html_report(&reports))?;
                println!("Wrote HTML report to {}", p.display());
            }
            if ui {
                launch_studio(reports, ui_port, !no_open).await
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
        } => {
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
            print!("{}", render_diff_terminal(&diff, Some(&verdict)));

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
            engine,
            cmd,
            sort_by,
            codecs,
            row_group_rows,
            bloom,
            queries_per_day,
            net_profile,
            out,
            json,
            card,
            theme,
            html,
            ui,
        } => {
            Box::pin(run_optimize_cmd(OptimizeCmdArgs {
                path,
                query,
                engine,
                cmd,
                sort_by,
                codecs,
                row_group_rows,
                bloom,
                queries_per_day,
                net_profile,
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
    engine: String,
    cmd: Option<String>,
    sort_by: Vec<String>,
    codecs: Vec<String>,
    row_group_rows: Option<usize>,
    bloom: bool,
    queries_per_day: u64,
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
    let resolved_query = resolve_query_arg(&args.query)?;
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

    let opt_report = run_optimize(&OptimizeOptions {
        input_path: args.path,
        query: resolved_query,
        engine: engine_kind,
        custom_cmd: args.cmd,
        sort_by: args.sort_by,
        codecs: parsed_codecs,
        row_group_rows: args.row_group_rows,
        test_bloom: args.bloom,
        queries_per_day: args.queries_per_day,
        network_profile: profile,
        out_parquet: args.out,
    })
    .await?;

    println!("{}", render_optimize_terminal(&opt_report));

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

fn resolve_engine_args(engines: &[String], has_custom_cmd: bool) -> Result<Vec<EngineKind>> {
    if has_custom_cmd {
        return Ok(vec![EngineKind::Custom]);
    }
    if engines.is_empty() {
        return Ok(vec![resolve_single_engine_arg("auto")?]);
    }
    let mut out = Vec::with_capacity(engines.len());
    for e in engines {
        let trimmed = e.trim();
        if trimmed.is_empty() {
            continue;
        }
        out.push(resolve_single_engine_arg(trimmed)?);
    }
    if out.is_empty() {
        out.push(resolve_single_engine_arg("auto")?);
    }
    Ok(out)
}

fn resolve_single_engine_arg(engine: &str) -> Result<EngineKind> {
    if engine.eq_ignore_ascii_case("auto") {
        let detected = detect_engines();
        for pref in [
            EngineKind::DuckDb,
            EngineKind::Polars,
            EngineKind::DataFusion,
            EngineKind::PyArrow,
        ] {
            if detected.iter().any(|d| d.kind == pref && d.available) {
                return Ok(pref);
            }
        }
        return Ok(EngineKind::BuiltinProbe);
    }
    EngineKind::parse(engine)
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
            command: None,
        };
        let fut = run_cli(cli);
        let size = std::mem::size_of_val(&fut);
        assert!(
            size < 8192,
            "run_cli future is too large ({size} bytes) — box heavy subcommand futures"
        );
    }
}
