//! Cancel-safe JSON-RPC 2.0 stdio Model Context Protocol server (`parqscope --mcp`).

pub mod schema;

use std::path::PathBuf;

use serde_json::{json, Value};
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader,
};

use crate::analyze::{analyze_trace, diff_analyses};
use crate::doctor::run_doctor;
use crate::engines::{detect_engines, ClickHouseReadMethod, EngineKind};
use crate::error::Result;
use crate::gates::{evaluate_gate, SloPolicy};
use crate::mcp::schema::tool_definitions;
use crate::optimize::{run_optimize, CodecChoice, OptimizeOptions, DEFAULT_REPEAT};
use crate::parquet_map::{decode_parquet_file, ParquetFileMap};
use crate::remote::{fetch_remote_map, trace_remote_query, RemoteParquet};
use crate::runner::{run_demo, trace_query, TraceRunOptions};
use crate::trace::{load_trace_json, NetworkProfile, TraceReport};
use crate::workload::{
    run_workload, QueryMeasurement, WorkloadOptions, WorkloadQuery, WorkloadReport,
};

const PROTOCOL_VERSION: &str = "2025-03-26";

/// Maximum accepted byte length of a single newline-delimited JSON-RPC request line (4 MiB).
pub const MAX_MCP_LINE_BYTES: usize = 4 * 1024 * 1024;

/// Runs the newline-delimited JSON-RPC 2.0 MCP server on stdin/stdout until EOF.
pub async fn run_mcp_stdio() -> Result<()> {
    let reader = BufReader::new(tokio::io::stdin());
    let writer = tokio::io::stdout();
    run_mcp_io(reader, writer, MAX_MCP_LINE_BYTES).await
}

enum BoundedLine {
    Eof,
    Line(String),
    TooLong,
    InvalidUtf8,
}

async fn run_mcp_io<R, W>(mut reader: R, mut writer: W, max_line_bytes: usize) -> Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    loop {
        let response = match read_bounded_line(&mut reader, max_line_bytes).await? {
            BoundedLine::Eof => break,
            BoundedLine::TooLong => Some(rpc_error(
                Value::Null,
                -32600,
                &format!("invalid request: line exceeds maximum size of {max_line_bytes} bytes"),
            )),
            BoundedLine::InvalidUtf8 => Some(rpc_error(
                Value::Null,
                -32700,
                "parse error: request line is not valid UTF-8",
            )),
            BoundedLine::Line(line) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                handle_rpc_line(trimmed).await
            }
        };

        if let Some(resp) = response {
            let mut out = serde_json::to_string(&resp)?;
            out.push('\n');
            writer.write_all(out.as_bytes()).await?;
            writer.flush().await?;
        }
    }
    Ok(())
}

async fn read_bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> std::io::Result<BoundedLine> {
    let mut buf = Vec::new();
    let limit = (max_bytes as u64).saturating_add(1);
    let n = (&mut *reader)
        .take(limit)
        .read_until(b'\n', &mut buf)
        .await?;
    if n == 0 {
        return Ok(BoundedLine::Eof);
    }

    let ended_with_newline = buf.last() == Some(&b'\n');
    if !ended_with_newline && buf.len() > max_bytes {
        drain_until_newline(reader).await?;
        return Ok(BoundedLine::TooLong);
    }

    if buf.ends_with(b"\n") {
        buf.pop();
        if buf.ends_with(b"\r") {
            buf.pop();
        }
    }
    if buf.len() > max_bytes {
        return Ok(BoundedLine::TooLong);
    }

    match String::from_utf8(buf) {
        Ok(line) => Ok(BoundedLine::Line(line)),
        Err(_) => Ok(BoundedLine::InvalidUtf8),
    }
}

async fn drain_until_newline<R: AsyncBufRead + Unpin>(reader: &mut R) -> std::io::Result<()> {
    loop {
        let chunk = reader.fill_buf().await?;
        if chunk.is_empty() {
            return Ok(());
        }
        if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
            reader.consume(pos + 1);
            return Ok(());
        }
        let len = chunk.len();
        reader.consume(len);
    }
}

/// Dispatches a single JSON-RPC 2.0 request line and returns an optional response object.
pub async fn handle_rpc_line(line: &str) -> Option<Value> {
    let msg: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(e) => {
            return Some(rpc_error(Value::Null, -32700, &format!("parse error: {e}")));
        }
    };

    let id = msg.get("id").cloned();
    let method = msg.get("method").and_then(Value::as_str).unwrap_or("");

    // Notifications (no `id`) do not receive a JSON-RPC response.
    let id = id?;

    match method {
        "initialize" => Some(rpc_ok(
            id,
            json!({
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": { "tools": {} },
                "serverInfo": {
                    "name": "parqscope",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }),
        )),
        "ping" => Some(rpc_ok(id, json!({}))),
        "tools/list" => Some(rpc_ok(id, json!({ "tools": tool_definitions() }))),
        "tools/call" => {
            let params = msg.get("params").cloned().unwrap_or_else(|| json!({}));
            let tool_name = params.get("name").and_then(Value::as_str).unwrap_or("");
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let result = dispatch_tool(tool_name, &args).await;
            Some(rpc_ok(id, result))
        }
        other => Some(rpc_error(id, -32601, &format!("method not found: {other}"))),
    }
}

async fn dispatch_tool(name: &str, args: &Value) -> Value {
    match name {
        "parqscope_doctor" => {
            let doc = run_doctor();
            tool_json(&json!({
                "os": doc.os,
                "arch": doc.arch,
                "engines": doc.engines
            }))
        }
        "parqscope_inspect" => {
            let Some(path) = args.get("path").and_then(Value::as_str) else {
                return tool_error("missing required argument `path`");
            };
            let include_raw = args
                .get("include_raw_regions")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let decoded = match RemoteParquet::parse(path) {
                Ok(Some(remote)) => fetch_remote_map(&remote)
                    .await
                    .map(|r| (r.map, Some((r.fetched_bytes, r.request_count)))),
                Ok(None) => decode_parquet_file(&PathBuf::from(path)).map(|map| (map, None)),
                Err(e) => Err(e),
            };
            match decoded {
                Ok((map, _)) if include_raw => {
                    tool_json(&serde_json::to_value(map).unwrap_or_else(|_| json!({})))
                }
                Ok((map, fetched)) => {
                    let mut payload = compact_file_map(&map);
                    // With zero requests only the rules about the file itself can fire.
                    payload["layout_findings"] =
                        json!(analyze_trace(std::slice::from_ref(&map), &[]).diagnostics);
                    if let Some((bytes, requests)) = fetched {
                        payload["inspect_cost"] =
                            json!({ "bytes_downloaded": bytes, "http_requests": requests });
                    }
                    tool_json(&payload)
                }
                Err(e) => tool_error(&e.to_string()),
            }
        }
        "parqscope_trace" => {
            let Some(path) = args.get("path").and_then(Value::as_str) else {
                return tool_error("missing required argument `path`");
            };
            let Some(query) = args.get("query").and_then(Value::as_str) else {
                return tool_error("missing required argument `query`");
            };
            let engine_str = args.get("engine").and_then(Value::as_str).unwrap_or("auto");
            let net_str = args
                .get("net_profile")
                .and_then(Value::as_str)
                .unwrap_or("local");
            let include_raw = args
                .get("include_raw_regions")
                .and_then(Value::as_bool)
                .unwrap_or(false);

            let policy = match args.get("slo").and_then(Value::as_str) {
                Some(expr) if !expr.trim().is_empty() => match SloPolicy::parse(expr) {
                    Ok(p) => Some(p),
                    Err(e) => return tool_error(&e.to_string()),
                },
                _ => None,
            };

            let engine = match resolve_mcp_engine(engine_str) {
                Ok(k) => k,
                Err(msg) => return tool_error(&msg),
            };
            let clickhouse_read_method = ClickHouseReadMethod::from_engine_alias(engine_str);
            let net_profile = match NetworkProfile::from_preset(net_str) {
                Ok(p) => p,
                Err(e) => return tool_error(&e.to_string()),
            };

            let remote = match RemoteParquet::parse(path) {
                Ok(remote) => remote,
                Err(e) => return tool_error(&e.to_string()),
            };
            if remote.is_some() && !net_str.eq_ignore_ascii_case("local") {
                return tool_error(
                    "`net_profile` simulates a network for local files; a URL is traced over the real one, so omit it",
                );
            }
            let opts = TraceRunOptions {
                path: PathBuf::from(path),
                query: query.to_string(),
                engine,
                custom_cmd: None,
                label: None,
                net_profile,
                verify_results: true,
                clickhouse_read_method,
            };
            let traced = match &remote {
                Some(remote) => Box::pin(trace_remote_query(remote, &opts)).await,
                None => trace_query(&opts).await,
            };
            match traced {
                Ok(report) => {
                    let verdict = policy.as_ref().map(|p| evaluate_gate(&report, None, p));
                    let mut payload = if include_raw {
                        serde_json::to_value(&report).unwrap_or_else(|_| json!({}))
                    } else {
                        compact_trace_report(&report)
                    };
                    if let (Some(v), Some(obj)) = (verdict, payload.as_object_mut()) {
                        obj.insert(
                            "verdict".into(),
                            serde_json::to_value(v).unwrap_or_else(|_| json!({})),
                        );
                    }
                    tool_json(&payload)
                }
                Err(e) => tool_error(&e.to_string()),
            }
        }
        "parqscope_demo" => {
            let rows = args
                .get("rows")
                .and_then(Value::as_u64)
                .unwrap_or(131_072)
                .clamp(1024, 1_048_576) as usize;
            let rg_rows = args
                .get("row_group_rows")
                .and_then(Value::as_u64)
                .unwrap_or(4_096)
                .clamp(256, rows as u64) as usize;
            let engine_str = args.get("engine").and_then(Value::as_str).unwrap_or("auto");
            let requested = if engine_str.eq_ignore_ascii_case("auto") {
                Vec::new()
            } else {
                match EngineKind::parse(engine_str) {
                    Ok(k) => vec![k],
                    Err(e) => return tool_error(&e.to_string()),
                }
            };
            match run_demo(rows, rg_rows, &requested, NetworkProfile::local()).await {
                Ok(reports) => {
                    let summaries: Vec<Value> = reports.iter().map(compact_trace_report).collect();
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
                    tool_json(&json!({ "runs": summaries, "diff": diff }))
                }
                Err(e) => tool_error(&e.to_string()),
            }
        }
        "parqscope_compare" => {
            let Some(base_path) = args.get("baseline").and_then(Value::as_str) else {
                return tool_error("missing required argument `baseline`");
            };
            let Some(cand_path) = args.get("candidate").and_then(Value::as_str) else {
                return tool_error("missing required argument `candidate`");
            };
            let base = match load_trace_json(&PathBuf::from(base_path)) {
                Ok(r) => r,
                Err(e) => return tool_error(&e.to_string()),
            };
            let cand = match load_trace_json(&PathBuf::from(cand_path)) {
                Ok(r) => r,
                Err(e) => return tool_error(&e.to_string()),
            };
            let policy = match args.get("slo").and_then(Value::as_str) {
                Some(expr) => match SloPolicy::parse(expr) {
                    Ok(p) => p,
                    Err(e) => return tool_error(&e.to_string()),
                },
                None => SloPolicy::default(),
            };
            let diff = diff_analyses(
                base.display_label(),
                &base.engine,
                &base.analysis,
                cand.display_label(),
                &cand.engine,
                &cand.analysis,
            );
            let verdict = evaluate_gate(&cand, Some(&base), &policy);
            tool_json(&json!({ "diff": diff, "verdict": verdict }))
        }
        "parqscope_optimize" => {
            let Some(path) = args.get("path").and_then(Value::as_str) else {
                return tool_error("missing required argument `path`");
            };
            let Some(query) = args.get("query").and_then(Value::as_str) else {
                return tool_error("missing required argument `query`");
            };
            let layout = match LayoutArgs::parse(path, args) {
                Ok(layout) => layout,
                Err(msg) => return tool_error(&msg),
            };

            match run_optimize(&OptimizeOptions {
                input_path: PathBuf::from(path),
                query: query.to_string(),
                engine: layout.engine,
                custom_cmd: None,
                sort_by: layout.sort_by,
                codecs: layout
                    .codecs
                    .unwrap_or_else(|| vec![CodecChoice::Snappy, CodecChoice::Gzip]),
                row_group_rows: layout.row_group_rows,
                test_bloom: layout.test_bloom,
                queries_per_day: layout.queries_per_day,
                repeat: layout.repeat,
                network_profile: NetworkProfile::local(),
                out_parquet: layout.out_parquet,
            })
            .await
            {
                Ok(report) => {
                    let compact_candidates: Vec<Value> = report
                        .candidates
                        .iter()
                        .map(|c| {
                            json!({
                                "spec": c.spec,
                                "file_size_bytes": c.file_size_bytes,
                                "num_row_groups": c.num_row_groups,
                                "bytes_downloaded": c.bytes_downloaded,
                                "bytes_min": c.bytes_min,
                                "bytes_max": c.bytes_max,
                                "runs": c.runs,
                                "http_requests": c.http_requests,
                                "serial_waves": c.serial_waves,
                                "projected_s3_rtt_ms": c.projected_s3_rtt_ms,
                                "row_group_pruning_pct": c.row_group_pruning_pct,
                                "overlap_pct": c.overlap_pct,
                                "bytes_saved": c.bytes_saved,
                                "bytes_reduction_pct": c.bytes_reduction_pct,
                                "speedup_factor": c.speedup_factor,
                                "parity_verified": c.parity_verified
                            })
                        })
                        .collect();
                    tool_json(&json!({
                        "input_file": report.input_file,
                        "input_file_size_bytes": report.input_file_size_bytes,
                        "engine": report.engine,
                        "inferred_sort_columns": report.inferred_sort_columns,
                        "baseline": {
                            "bytes_downloaded": report.baseline.analysis.total_bytes_downloaded,
                            "bytes_min": report.baseline_bytes_min,
                            "bytes_max": report.baseline_bytes_max,
                            "http_requests": report.baseline.analysis.http_request_count,
                            "serial_waves": report.baseline.analysis.serial_waves,
                            "row_group_pruning_pct": report.baseline.analysis.row_group_pruning_pct,
                            "result_sha256": report.baseline.engine.result_sha256
                        },
                        "candidates": compact_candidates,
                        "recommended_index": report.recommended_index,
                        "written_output_path": report.written_output_path,
                        "cost_projections": report.cost_projections
                    }))
                }
                Err(e) => tool_error(&e.to_string()),
            }
        }
        "parqscope_optimize_workload" => {
            let Some(path) = args.get("path").and_then(Value::as_str) else {
                return tool_error("missing required argument `path`");
            };
            let queries = match parse_workload_args(args) {
                Ok(queries) => queries,
                Err(msg) => return tool_error(&msg),
            };
            let layout = match LayoutArgs::parse(path, args) {
                Ok(layout) => layout,
                Err(msg) => return tool_error(&msg),
            };
            let opts = WorkloadOptions {
                input_path: PathBuf::from(path),
                queries,
                engine: layout.engine,
                custom_cmd: None,
                sort_by: layout.sort_by,
                codecs: layout.codecs.unwrap_or_default(),
                row_group_rows: layout.row_group_rows,
                test_bloom: layout.test_bloom,
                queries_per_day: layout.queries_per_day,
                repeat: layout.repeat,
                network_profile: NetworkProfile::local(),
                out_parquet: layout.out_parquet,
            };
            match Box::pin(run_workload(&opts, &|_| {})).await {
                Ok(report) => tool_json(&compact_workload_report(&report)),
                Err(e) => tool_error(&e.to_string()),
            }
        }
        other => tool_error(&format!("unknown tool `{other}`")),
    }
}

/// Arguments shared by `parqscope_optimize` and `parqscope_optimize_workload`.
struct LayoutArgs {
    engine: EngineKind,
    sort_by: Vec<String>,
    codecs: Option<Vec<CodecChoice>>,
    row_group_rows: Option<usize>,
    test_bloom: bool,
    queries_per_day: u64,
    repeat: usize,
    out_parquet: Option<PathBuf>,
}

impl LayoutArgs {
    fn parse(path: &str, args: &Value) -> std::result::Result<Self, String> {
        if RemoteParquet::parse(path)
            .map_err(|e| e.to_string())?
            .is_some()
        {
            return Err(
                "optimizing rewrites the file, so `path` must be a local copy: download it first"
                    .into(),
            );
        }
        let strings = |key: &str| {
            args.get(key).and_then(Value::as_array).map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(ToOwned::to_owned)
                    .collect::<Vec<String>>()
            })
        };
        Ok(Self {
            engine: resolve_mcp_engine(
                args.get("engine").and_then(Value::as_str).unwrap_or("auto"),
            )?,
            sort_by: strings("sort_by").unwrap_or_default(),
            codecs: strings("codecs")
                .map(|names| names.iter().map(|n| CodecChoice::parse(n)).collect())
                .transpose()
                .map_err(|e: crate::error::Error| e.to_string())?,
            row_group_rows: args
                .get("row_group_rows")
                .and_then(Value::as_u64)
                .map(|v| v as usize),
            test_bloom: args.get("bloom").and_then(Value::as_bool).unwrap_or(false),
            queries_per_day: args
                .get("queries_per_day")
                .and_then(Value::as_u64)
                .unwrap_or(10_000),
            repeat: match args.get("repeat") {
                None | Some(Value::Null) => DEFAULT_REPEAT,
                Some(n) => n
                    .as_u64()
                    .filter(|n| (1..=100).contains(n))
                    .ok_or("`repeat` must be a whole number from 1 to 100")?
                    as usize,
            },
            out_parquet: args.get("out").and_then(Value::as_str).map(PathBuf::from),
        })
    }
}

fn parse_workload_args(args: &Value) -> std::result::Result<Vec<WorkloadQuery>, String> {
    let Some(items) = args.get("queries").and_then(Value::as_array) else {
        return Err("missing required argument `queries` (an array of {sql, name, weight})".into());
    };
    items
        .iter()
        .enumerate()
        .map(|(i, item)| {
            let Some(sql) = item.get("sql").and_then(Value::as_str) else {
                return Err(format!("`queries[{i}]` needs a string `sql`"));
            };
            let weight = match item.get("weight") {
                None | Some(Value::Null) => 1.0,
                Some(w) => w
                    .as_f64()
                    .ok_or_else(|| format!("`queries[{i}].weight` must be a number"))?,
            };
            Ok(WorkloadQuery {
                name: item
                    .get("name")
                    .and_then(Value::as_str)
                    .map_or_else(|| format!("q{}", i + 1), ToOwned::to_owned),
                sql: sql.trim().trim_end_matches(';').to_string(),
                weight,
            })
        })
        .collect()
}

/// One line per layout, with per-query detail only for the layouts worth choosing.
fn compact_workload_report(report: &WorkloadReport) -> Value {
    let detail = |index: Option<usize>| {
        let candidate = report.candidates.get(index?)?;
        let cost = |m: &QueryMeasurement| {
            json!({
                "bytes_downloaded": m.bytes_downloaded,
                "bytes_min": m.bytes_min,
                "bytes_max": m.bytes_max,
                "http_requests": m.http_requests,
                "row_group_pruning_pct": m.row_group_pruning_pct
            })
        };
        let queries: Vec<Value> = report
            .queries
            .iter()
            .zip(report.baseline.iter().zip(&candidate.queries))
            .map(|(query, (before, after))| {
                json!({
                    "name": query.name,
                    "weight": query.weight,
                    "before": cost(before),
                    "after": cost(after),
                    "parity_verified": after.parity_verified
                })
            })
            .collect();
        Some(json!({
            "name": candidate.layout.name(),
            "layout": candidate.layout,
            "bytes_reduction_pct": candidate.bytes_reduction_pct,
            "regressed_queries": candidate.regressed_queries,
            "queries": queries
        }))
    };
    let candidates: Vec<Value> = report
        .candidates
        .iter()
        .map(|c| {
            json!({
                "name": c.layout.name(),
                "file_size_bytes": c.file_size_bytes,
                "weighted_bytes": c.weighted_bytes,
                "weighted_bytes_max": c.weighted_bytes_max,
                "runs": c.runs,
                "bytes_reduction_pct": c.bytes_reduction_pct,
                "regressed_queries": c.regressed_queries,
                "results_match": c.queries.iter().all(|q| q.parity_verified != Some(false))
            })
        })
        .collect();
    json!({
        "input_file": report.input_file,
        "input_file_size_bytes": report.input_file_size_bytes,
        "engine": report.engine,
        "baseline_weighted_bytes": report.baseline_weighted_bytes,
        "recommended": detail(report.recommended_index),
        "best_without_regressions": detail(report.no_regression_index),
        "candidates": candidates,
        "written_output_path": report.written_output_path,
        "cost_projections": report.cost_projections
    })
}

fn resolve_mcp_engine(engine_str: &str) -> std::result::Result<EngineKind, String> {
    if engine_str.eq_ignore_ascii_case("auto") {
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
    EngineKind::parse(engine_str).map_err(|e| e.to_string())
}

fn compact_file_map(map: &ParquetFileMap) -> Value {
    json!({
        "file_name": map.file_name,
        "file_size": map.file_size,
        "sha256": map.sha256,
        "num_rows": map.num_rows,
        "num_row_groups": map.num_row_groups,
        "num_columns": map.num_columns,
        "created_by": map.created_by,
        "format_version": map.format_version,
        "footer_offset": map.footer_offset,
        "footer_len": map.footer_len,
        "has_page_index": map.has_page_index,
        "has_bloom_filters": map.has_bloom_filters,
        "columns": map.columns,
        "total_chunks": map.chunks.len(),
        "total_regions": map.regions.len()
    })
}

fn compact_trace_report(report: &TraceReport) -> Value {
    let files: Vec<Value> = report.files.iter().map(compact_file_map).collect();
    let sample_requests: Vec<&crate::trace::HttpRequestEvent> =
        report.requests.iter().take(50).collect();
    json!({
        "schema_version": report.schema_version,
        "trace_id": report.trace_id,
        "label": report.display_label(),
        "query": report.query,
        "network_profile": report.network_profile,
        "engine": report.engine,
        "files": files,
        "analysis": report.analysis,
        "total_requests": report.requests.len(),
        "requests_sample": sample_requests,
        "requests_truncated": report.requests.len() > 50
    })
}

fn tool_json(val: &Value) -> Value {
    let text = serde_json::to_string_pretty(val).unwrap_or_else(|_| "{}".into());
    json!({
        "content": [{ "type": "text", "text": text }],
        "isError": false
    })
}

fn tool_error(msg: &str) -> Value {
    json!({
        "content": [{ "type": "text", "text": msg }],
        "isError": true
    })
}

fn rpc_ok(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn rpc_error(id: Value, code: i32, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::ParquetServer;
    use crate::synth::{generate_synth, SynthConfig, SynthLayout, DEFAULT_DEMO_QUERY};

    #[tokio::test]
    async fn handles_initialize_tools_list_and_doctor() {
        let init = handle_rpc_line(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#)
            .await
            .unwrap();
        assert_eq!(init["result"]["serverInfo"]["name"], "parqscope");

        let list = handle_rpc_line(r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#)
            .await
            .unwrap();
        assert_eq!(list["result"]["tools"].as_array().unwrap().len(), 7);

        let doc = handle_rpc_line(
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"parqscope_doctor","arguments":{}}}"#,
        )
        .await
        .unwrap();
        assert_eq!(doc["result"]["isError"], false);

        let demo = handle_rpc_line(
            r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"parqscope_demo","arguments":{"rows":2048,"row_group_rows":512,"engine":"probe"}}}"#,
        )
        .await
        .unwrap();
        assert_eq!(demo["result"]["isError"], false);
        let text = demo["result"]["content"][0]["text"].as_str().unwrap();
        let parsed: Value = serde_json::from_str(text).unwrap();
        assert_eq!(parsed["runs"].as_array().unwrap().len(), 2);
        assert!(parsed["diff"]["bytes_ratio"].as_f64().unwrap() > 1.0);
    }

    async fn call(name: &str, args: Value) -> (bool, Value) {
        let request = json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": { "name": name, "arguments": args }
        });
        let reply = handle_rpc_line(&request.to_string()).await.unwrap();
        let text = reply["result"]["content"][0]["text"].as_str().unwrap();
        (
            reply["result"]["isError"].as_bool().unwrap(),
            serde_json::from_str(text).unwrap_or_else(|_| json!(text)),
        )
    }

    fn shuffled_file(dir: &std::path::Path) -> PathBuf {
        let path = dir.join("events.parquet");
        generate_synth(
            &path,
            &SynthConfig {
                rows: 8_192,
                row_group_rows: 1_024,
                layout: SynthLayout::Shuffled,
                ..SynthConfig::default()
            },
        )
        .unwrap();
        path
    }

    #[tokio::test]
    async fn inspects_and_traces_a_url_like_the_local_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = shuffled_file(dir.path());
        let server = ParquetServer::bind_path(&path, NetworkProfile::local())
            .await
            .unwrap();
        let url = format!("{}?X-Amz-Signature=topsecret", server.primary_url());

        let (is_error, remote) = call("parqscope_inspect", json!({ "path": url })).await;
        assert!(!is_error, "{remote}");
        let (_, local) = call("parqscope_inspect", json!({ "path": path })).await;
        assert_eq!(remote["columns"], local["columns"]);
        assert_eq!(remote["layout_findings"], local["layout_findings"]);
        assert!(remote["inspect_cost"]["bytes_downloaded"].as_u64().unwrap() > 0);
        assert!(local.get("inspect_cost").is_none());

        let args = |target: Value| json!({ "path": target, "query": DEFAULT_DEMO_QUERY, "engine": "probe" });
        let (is_error, remote) = call("parqscope_trace", args(json!(url))).await;
        assert!(!is_error, "{remote}");
        let (_, local) = call("parqscope_trace", args(json!(path))).await;
        assert_eq!(
            remote["analysis"]["total_bytes_downloaded"],
            local["analysis"]["total_bytes_downloaded"]
        );
        assert!(!remote.to_string().contains("topsecret"));

        let mut simulated = args(json!(url));
        simulated["net_profile"] = json!("wan");
        let (is_error, message) = call("parqscope_trace", simulated).await;
        assert!(is_error && message.as_str().unwrap().contains("net_profile"));

        let (is_error, message) = call("parqscope_optimize", args(json!(url))).await;
        assert!(is_error && message.as_str().unwrap().contains("local copy"));
        assert!(!message.to_string().contains("topsecret"));
    }

    #[tokio::test]
    async fn optimizes_a_workload_from_json_queries() {
        let dir = tempfile::tempdir().unwrap();
        let path = shuffled_file(dir.path());
        let (is_error, report) = call(
            "parqscope_optimize_workload",
            json!({
                "path": path,
                "engine": "probe",
                "queries": [
                    { "name": "daily", "sql": format!("{DEFAULT_DEMO_QUERY};"), "weight": 5 },
                    { "sql": "SELECT COUNT(*) FROM data" }
                ]
            }),
        )
        .await;
        assert!(!is_error, "{report}");
        let queries = report["recommended"]["queries"].as_array().unwrap();
        assert_eq!(queries[0]["name"], "daily");
        assert_eq!(queries[1]["name"], "q2");
        assert!(
            report["recommended"]["bytes_reduction_pct"]
                .as_f64()
                .unwrap()
                > 0.0
        );

        let args = json!({ "path": path, "queries": [{ "sql": "SELECT 1" }], "repeat": 0 });
        let (is_error, message) = call("parqscope_optimize_workload", args).await;
        assert!(is_error && message.as_str().unwrap().contains("from 1 to 100"));

        for (queries, expected) in [
            (json!(null), "missing required argument `queries`"),
            (json!([]), "no SQL queries"),
            (json!(["SELECT 1"]), "`queries[0]` needs"),
            (
                json!([{ "sql": "SELECT 1", "weight": 0 }]),
                "positive number",
            ),
            (
                json!([{ "sql": "SELECT 1", "weight": "5" }]),
                "must be a number",
            ),
            (
                json!([{ "sql": "SELECT 1", "name": "a" }, { "sql": "SELECT 2", "name": "a" }]),
                "duplicate query name",
            ),
        ] {
            let args = json!({ "path": path, "engine": "probe", "queries": queries });
            let (is_error, message) = call("parqscope_optimize_workload", args).await;
            let message = message.as_str().unwrap();
            assert!(is_error && message.contains(expected), "{message}");
        }
    }

    #[tokio::test]
    async fn rejects_oversized_mcp_line_and_recovers_for_next_request() {
        let mut input = vec![b'a'; MAX_MCP_LINE_BYTES + 256];
        input.push(b'\n');
        input.extend_from_slice(br#"{"jsonrpc":"2.0","id":99,"method":"ping"}"#);
        input.push(b'\n');

        let reader = BufReader::new(std::io::Cursor::new(input));
        let mut output = Vec::new();
        run_mcp_io(reader, &mut output, MAX_MCP_LINE_BYTES)
            .await
            .unwrap();

        let text = String::from_utf8(output).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 2);

        let err_resp: Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(err_resp["id"], Value::Null);
        assert_eq!(err_resp["error"]["code"], -32600);

        let ok_resp: Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(ok_resp["id"], 99);
        assert_eq!(ok_resp["result"], json!({}));
    }
}
