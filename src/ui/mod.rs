//! Embedded zero-CDN Local Web Studio (`parqscope --ui`) bound strictly to `127.0.0.1`.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use bytes::Bytes;
use http::{header, HeaderValue, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Semaphore};

use crate::doctor::run_doctor;
use crate::engines::{detect_engines, ClickHouseReadMethod, EngineKind};
use crate::error::Result;
use crate::report::{render_svg_card, CardTheme};
use crate::runner::{run_demo, trace_query, TraceRunOptions};
use crate::trace::{sha256_bytes, NetworkProfile, TraceReport};

/// Maximum concurrent HTTP connections accepted by [`StudioServer`].
pub const MAX_CONCURRENT_STUDIO_CONNECTIONS: usize = 64;

/// Maximum number of in-memory [`TraceReport`] entries retained by [`StudioServer`].
pub const MAX_STUDIO_TRACES: usize = 32;

const INDEX_HTML: &str = include_str!("assets/index.html");
const APP_JS: &str = include_str!("assets/app.js");
const APP_CSS: &str = include_str!("assets/app.css");
const MAX_API_BODY_BYTES: usize = 64 * 1024;
const CSP_HEADER: &str =
    "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; connect-src 'self'; frame-ancestors 'none'";

type StudioBody = Full<Bytes>;

struct StudioState {
    traces: RwLock<Vec<TraceReport>>,
    token: String,
    rendered_index: String,
}

#[derive(Debug, Deserialize)]
struct DemoPayload {
    #[serde(default = "default_demo_rows")]
    rows: usize,
    #[serde(default = "default_demo_rg_rows")]
    row_group_rows: usize,
}

fn default_demo_rows() -> usize {
    131_072
}

fn default_demo_rg_rows() -> usize {
    4_096
}

#[derive(Debug, Deserialize)]
struct RunPayload {
    path: String,
    query: String,
    #[serde(default = "default_engine")]
    engine: String,
    #[serde(default)]
    label: Option<String>,
}

fn default_engine() -> String {
    "auto".into()
}

/// Running local Web Studio server handle.
pub struct StudioServer {
    addr: SocketAddr,
    token: String,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join_handle: Option<tokio::task::JoinHandle<()>>,
}

impl StudioServer {
    /// Starts the embedded Web Studio on `127.0.0.1:<port>` (`0` chooses an ephemeral port).
    pub async fn bind(initial_traces: Vec<TraceReport>, port: u16) -> Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", port)).await?;
        let addr = listener.local_addr()?;

        let seed = format!(
            "{}-{}-{}",
            std::process::id(),
            addr.port(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        );
        let token = sha256_bytes(seed.as_bytes())[..32].to_string();
        let rendered_index = INDEX_HTML.replace("__PARQSCOPE_TOKEN__", &token);

        let mut initial_traces = initial_traces;
        initial_traces.truncate(MAX_STUDIO_TRACES);

        let state = Arc::new(StudioState {
            traces: RwLock::new(initial_traces),
            token: token.clone(),
            rendered_index,
        });

        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let state_loop = Arc::clone(&state);
        let conn_limit = Arc::new(Semaphore::new(MAX_CONCURRENT_STUDIO_CONNECTIONS));

        let join_handle = tokio::spawn(async move {
            loop {
                let permit = tokio::select! {
                    _ = &mut shutdown_rx => break,
                    res = Arc::clone(&conn_limit).acquire_owned() => match res {
                        Ok(p) => p,
                        Err(_) => break,
                    },
                };
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        let st = Arc::clone(&state_loop);
                        tokio::spawn(async move {
                            let _permit = permit;
                            let io = TokioIo::new(stream);
                            let svc = service_fn(move |req| handle_studio_req(req, Arc::clone(&st)));
                            let _ = http1::Builder::new()
                                .keep_alive(false)
                                .serve_connection(io, svc)
                                .await;
                        });
                    }
                }
            }
        });

        Ok(Self {
            addr,
            token,
            shutdown_tx: Some(shutdown_tx),
            join_handle: Some(join_handle),
        })
    }

    /// Loopback URL (`http://127.0.0.1:<port>`).
    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Session CSRF token required for `POST /api/*` requests.
    pub fn token(&self) -> &str {
        &self.token
    }

    /// Stops the Studio server gracefully.
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.join_handle.take() {
            let _ = handle.await;
        }
    }
}

impl Drop for StudioServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

async fn handle_studio_req(
    req: Request<Incoming>,
    state: Arc<StudioState>,
) -> std::result::Result<Response<StudioBody>, std::convert::Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    match (method, path.as_str()) {
        (Method::GET, "/" | "/index.html") => Ok(asset_resp(
            StatusCode::OK,
            "text/html; charset=utf-8",
            Bytes::from(state.rendered_index.clone()),
        )),
        (Method::GET, "/app.js") => Ok(asset_resp(
            StatusCode::OK,
            "application/javascript; charset=utf-8",
            Bytes::from_static(APP_JS.as_bytes()),
        )),
        (Method::GET, "/app.css") => Ok(asset_resp(
            StatusCode::OK,
            "text/css; charset=utf-8",
            Bytes::from_static(APP_CSS.as_bytes()),
        )),
        (Method::GET, "/api/health") => Ok(json_resp(
            StatusCode::OK,
            &json!({ "status": "ok", "version": env!("CARGO_PKG_VERSION") }),
        )),
        (Method::GET, "/api/traces") => {
            let list = state.traces.read().map(|g| g.clone()).unwrap_or_default();
            Ok(json_resp(StatusCode::OK, &json!({ "traces": list })))
        }
        (Method::GET, "/api/doctor") => {
            let doc = run_doctor();
            Ok(json_resp(
                StatusCode::OK,
                &json!({ "os": doc.os, "arch": doc.arch, "engines": doc.engines }),
            ))
        }
        (Method::POST, "/api/demo") => {
            if !valid_csrf(&req, &state.token) {
                return Ok(json_resp(
                    StatusCode::FORBIDDEN,
                    &json!({ "error": "invalid CSRF token" }),
                ));
            }
            let body = match read_bounded_body(req).await {
                Ok(b) => b,
                Err(msg) => {
                    return Ok(json_resp(StatusCode::BAD_REQUEST, &json!({ "error": msg })))
                }
            };
            let payload: DemoPayload = if body.is_empty() {
                DemoPayload {
                    rows: default_demo_rows(),
                    row_group_rows: default_demo_rg_rows(),
                }
            } else {
                match serde_json::from_slice(&body) {
                    Ok(p) => p,
                    Err(e) => {
                        return Ok(json_resp(
                            StatusCode::BAD_REQUEST,
                            &json!({ "error": e.to_string() }),
                        ));
                    }
                }
            };
            let rows = payload.rows.clamp(1024, 2_097_152);
            let rg_rows = payload.row_group_rows.clamp(256, rows);
            match run_demo(rows, rg_rows, &[], NetworkProfile::local()).await {
                Ok(reports) => {
                    if let Ok(mut guard) = state.traces.write() {
                        let mut bounded = reports.clone();
                        bounded.truncate(MAX_STUDIO_TRACES);
                        *guard = bounded;
                    }
                    Ok(json_resp(StatusCode::OK, &json!({ "traces": reports })))
                }
                Err(e) => Ok(json_resp(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &json!({ "error": e.to_string() }),
                )),
            }
        }
        (Method::POST, "/api/run") => {
            if !valid_csrf(&req, &state.token) {
                return Ok(json_resp(
                    StatusCode::FORBIDDEN,
                    &json!({ "error": "invalid CSRF token" }),
                ));
            }
            let body = match read_bounded_body(req).await {
                Ok(b) => b,
                Err(msg) => {
                    return Ok(json_resp(StatusCode::BAD_REQUEST, &json!({ "error": msg })))
                }
            };
            let payload: RunPayload = match serde_json::from_slice(&body) {
                Ok(p) => p,
                Err(e) => {
                    return Ok(json_resp(
                        StatusCode::BAD_REQUEST,
                        &json!({ "error": e.to_string() }),
                    ));
                }
            };
            let engine = if payload.engine.eq_ignore_ascii_case("auto") {
                detect_engines()
                    .into_iter()
                    .find(|d| {
                        d.available
                            && matches!(
                                d.kind,
                                EngineKind::DuckDb | EngineKind::Polars | EngineKind::DataFusion
                            )
                    })
                    .map(|d| d.kind)
                    .unwrap_or(EngineKind::BuiltinProbe)
            } else {
                match EngineKind::parse(&payload.engine) {
                    Ok(k) => k,
                    Err(e) => {
                        return Ok(json_resp(
                            StatusCode::BAD_REQUEST,
                            &json!({ "error": e.to_string() }),
                        ));
                    }
                }
            };
            match trace_query(&TraceRunOptions {
                path: PathBuf::from(payload.path),
                query: payload.query,
                engine,
                custom_cmd: None,
                label: payload.label,
                net_profile: NetworkProfile::local(),
                verify_results: true,
                clickhouse_read_method: ClickHouseReadMethod::from_engine_alias(&payload.engine),
            })
            .await
            {
                Ok(report) => {
                    if let Ok(mut guard) = state.traces.write() {
                        guard.insert(0, report.clone());
                        guard.truncate(MAX_STUDIO_TRACES);
                    }
                    let val = serde_json::to_value(&report).unwrap_or_else(|_| json!({}));
                    Ok(json_resp(StatusCode::OK, &val))
                }
                Err(e) => Ok(json_resp(
                    StatusCode::BAD_REQUEST,
                    &json!({ "error": e.to_string() }),
                )),
            }
        }
        (Method::GET, "/api/card.svg") => {
            let list = state.traces.read().map(|g| g.clone()).unwrap_or_default();
            let svg = render_svg_card(&list, CardTheme::Dark);
            Ok(asset_resp(
                StatusCode::OK,
                "image/svg+xml; charset=utf-8",
                Bytes::from(svg),
            ))
        }
        _ => Ok(json_resp(
            StatusCode::NOT_FOUND,
            &json!({ "error": "not found" }),
        )),
    }
}

fn valid_csrf(req: &Request<Incoming>, expected: &str) -> bool {
    let Some(got) = req
        .headers()
        .get("x-parqscope-token")
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    constant_time_eq(got.as_bytes(), expected.as_bytes())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0_u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

async fn read_bounded_body(req: Request<Incoming>) -> std::result::Result<Bytes, String> {
    let limited = Limited::new(req.into_body(), MAX_API_BODY_BYTES);
    limited
        .collect()
        .await
        .map(|c| c.to_bytes())
        .map_err(|e| format!("failed reading request body: {e}"))
}

fn asset_resp(status: StatusCode, content_type: &'static str, body: Bytes) -> Response<StudioBody> {
    let content_len = body.len();
    let mut resp = Response::new(Full::new(body));
    *resp.status_mut() = status;
    let headers = resp.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(content_len));
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(CSP_HEADER),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

fn json_resp(status: StatusCode, val: &serde_json::Value) -> Response<StudioBody> {
    let bytes = serde_json::to_vec(val).unwrap_or_else(|_| b"{}".to_vec());
    asset_resp(
        status,
        "application/json; charset=utf-8",
        Bytes::from(bytes),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn studio_serves_embedded_assets_and_enforces_csrf() {
        let server = StudioServer::bind(Vec::new(), 0).await.unwrap();
        let client = reqwest::Client::new();

        let idx = client.get(server.url()).send().await.unwrap();
        assert_eq!(idx.status(), 200);
        assert!(idx.headers().contains_key("content-security-policy"));
        let html = idx.text().await.unwrap();
        assert!(html.contains(server.token()));

        let js = client
            .get(format!("{}/app.js", server.url()))
            .send()
            .await
            .unwrap();
        assert_eq!(js.status(), 200);

        let health = client
            .get(format!("{}/api/health", server.url()))
            .send()
            .await
            .unwrap();
        assert_eq!(health.status(), 200);

        // POST without CSRF token must be rejected with 403
        let forbidden = client
            .post(format!("{}/api/demo", server.url()))
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(forbidden.status(), 403);

        server.shutdown().await;
    }
}
