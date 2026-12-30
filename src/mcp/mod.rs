//! Cancel-safe JSON-RPC 2.0 stdio Model Context Protocol server (`parqscope --mcp`).

pub mod schema;

use std::path::PathBuf;

use serde_json::{json, Value};
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader,
};

use crate::analyze::diff_analyses;
use crate::doctor::run_doctor;
use crate::engines::{detect_engines, ClickHouseReadMethod, EngineKind};
use crate::error::Result;
use crate::gates::{evaluate_gate, SloPolicy};
use crate::mcp::schema::tool_definitions;
use crate::optimize::{run_optimize, CodecChoice, OptimizeOptions};
use crate::parquet_map::{decode_parquet_file, ParquetFileMap};
use crate::runner::{run_demo, trace_query, TraceRunOptions};
use crate::trace::{load_trace_json, NetworkProfile, TraceReport};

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
            match decode_parquet_file(&PathBuf::from(path)) {
                Ok(map) if include_raw => {
                    tool_json(&serde_json::to_value(map).unwrap_or_else(|_| json!({})))
                }
                Ok(map) => tool_json(&compact_file_map(&map)),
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

            match trace_query(&TraceRunOptions {
                path: PathBuf::from(path),
                query: query.to_string(),
                engine,
                custom_cmd: None,
                label: None,
                net_profile,
                verify_results: true,
                clickhouse_read_method,
            })
            .await
            {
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
            let engine_str = args.get("engine").and_then(Value::as_str).unwrap_or("auto");
            let engine = match resolve_mcp_engine(engine_str) {
                Ok(e) => e,
                Err(e) => return tool_error(&e),
            };
            let sort_by: Vec<String> = args
                .get("sort_by")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(ToOwned::to_owned)
                        .collect()
                })
                .unwrap_or_default();
            let codecs: Vec<CodecChoice> = match args.get("codecs").and_then(Value::as_array) {
                Some(arr) => {
                    let mut parsed = Vec::new();
                    for item in arr {
                        if let Some(s) = item.as_str() {
                            match CodecChoice::parse(s) {
                                Ok(c) => parsed.push(c),
                                Err(e) => return tool_error(&e.to_string()),
                            }
                        }
                    }
                    parsed
                }
                None => vec![CodecChoice::Snappy, CodecChoice::Gzip],
            };
            let row_group_rows = args
                .get("row_group_rows")
                .and_then(Value::as_u64)
                .map(|v| v as usize);
            let test_bloom = args.get("bloom").and_then(Value::as_bool).unwrap_or(false);
            let queries_per_day = args
                .get("queries_per_day")
                .and_then(Value::as_u64)
                .unwrap_or(10_000);
            let out_parquet = args.get("out").and_then(Value::as_str).map(PathBuf::from);

            match run_optimize(&OptimizeOptions {
                input_path: PathBuf::from(path),
                query: query.to_string(),
                engine,
                custom_cmd: None,
                sort_by,
                codecs,
                row_group_rows,
                test_bloom,
                queries_per_day,
                network_profile: NetworkProfile::local(),
                out_parquet,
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
        other => tool_error(&format!("unknown tool `{other}`")),
    }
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

    #[tokio::test]
    async fn handles_initialize_tools_list_and_doctor() {
        let init = handle_rpc_line(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#)
            .await
            .unwrap();
        assert_eq!(init["result"]["serverInfo"]["name"], "parqscope");

        let list = handle_rpc_line(r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#)
            .await
            .unwrap();
        assert_eq!(list["result"]["tools"].as_array().unwrap().len(), 6);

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
