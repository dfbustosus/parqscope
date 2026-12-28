//! Cancel-safe JSON-RPC 2.0 stdio Model Context Protocol server (`parqscope --mcp`).

pub mod schema;

use std::path::PathBuf;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::analyze::diff_analyses;
use crate::doctor::run_doctor;
use crate::engines::{detect_engines, EngineKind};
use crate::error::Result;
use crate::gates::{evaluate_gate, SloPolicy};
use crate::mcp::schema::tool_definitions;
use crate::parquet_map::{decode_parquet_file, ParquetFileMap};
use crate::runner::{run_demo, trace_query, TraceRunOptions};
use crate::trace::{load_trace_json, NetworkProfile, TraceReport};

const PROTOCOL_VERSION: &str = "2025-03-26";

/// Runs the newline-delimited JSON-RPC 2.0 MCP server on stdin/stdout until EOF.
pub async fn run_mcp_stdio() -> Result<()> {
    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut lines = BufReader::new(stdin).lines();

    while let Some(line) = lines.next_line().await? {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let response = handle_rpc_line(trimmed).await;
        if let Some(resp) = response {
            let mut out = serde_json::to_string(&resp)?;
            out.push('\n');
            stdout.write_all(out.as_bytes()).await?;
            stdout.flush().await?;
        }
    }
    Ok(())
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
        assert_eq!(list["result"]["tools"].as_array().unwrap().len(), 5);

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
}
