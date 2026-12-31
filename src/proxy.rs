//! Live HTTPS and S3-compatible reverse proxy (`parqscope proxy`) for tracing
//! remote Parquet files (S3, R2, GCS, public HTTPS URLs) without query rewrites.
//!
//! Streams upstream response bodies directly in constant O(1) memory using
//! `reqwest`'s byte stream + [`InFlightTracker`], preserving exact upstream TTFB
//! and mid-stream client abort accounting.
//!
//! While streaming, passively captures a bounded tail window (up to 4 MiB per
//! object, max 64 objects) of intercepted Parquet responses so `parqscope proxy`
//! decodes full `[0, file_size)` [`ParquetFileMap`]s (Thrift footer + optional
//! Page Indexes) with **zero extra upstream egress** and produces complete
//! [`TraceReport`] heatmaps, causal RTT waves, and 21 diagnostics.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use http::{header, HeaderName, HeaderValue, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, oneshot, Semaphore};

use crate::error::{Error, Result};
use crate::parquet_map::{decode_parquet_from_segments, ParquetFileMap};
use crate::server::range::{parse_range_header, RangeParseResult};
use crate::server::recorder::{InFlightTracker, TraceRecorder};
use crate::trace::events::{ByteRange, EngineMetadata, HttpRequestEvent, NetworkProfile};
use crate::trace::schema::TraceReport;

type ProxyBody = http_body_util::combinators::UnsyncBoxBody<Bytes, std::io::Error>;

/// Maximum simultaneous client TCP connections accepted by the reverse proxy.
const MAX_PROXY_CONNECTIONS: usize = 128;
/// Maximum trailing window per remote object captured passively for footer + Page Index decoding.
const MAX_TAIL_WINDOW_BYTES: u64 = 4 * 1024 * 1024;
/// Maximum total captured tail bytes retained per object (hard O(1) memory cap).
const MAX_CAPTURED_BYTES_PER_OBJECT: usize = 4 * 1024 * 1024;
/// Maximum distinct remote objects tracked simultaneously in the passive footer store.
const MAX_TRACKED_OBJECTS: usize = 64;
/// Maximum distinct remote object sizes cached from `HEAD` / `200` / `Content-Range` responses.
const MAX_TRACKED_SIZES: usize = 1024;

#[derive(Default)]
struct ObjectTailBuffer {
    file_size: u64,
    etag: Option<String>,
    segments: Vec<(u64, Bytes)>,
    stored_bytes: usize,
}

#[derive(Default)]
struct TailCaptureStore {
    objects: Mutex<BTreeMap<String, ObjectTailBuffer>>,
    known_sizes: Mutex<BTreeMap<String, u64>>,
}

impl TailCaptureStore {
    fn record_known_size(&self, path: &str, file_size: u64) {
        if path.is_empty() || file_size == 0 {
            return;
        }
        let mut guard = self
            .known_sizes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !guard.contains_key(path) && guard.len() >= MAX_TRACKED_SIZES {
            return;
        }
        guard.insert(path.to_string(), file_size);
    }

    fn known_size(&self, path: &str) -> Option<u64> {
        if path.is_empty() {
            return None;
        }
        {
            let guard = self
                .objects
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(buf) = guard.get(path) {
                if buf.file_size > 0 {
                    return Some(buf.file_size);
                }
            }
        }
        let guard = self
            .known_sizes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.get(path).copied()
    }

    fn record_segments(
        &self,
        path: &str,
        file_size: u64,
        etag: Option<String>,
        new_segments: Vec<(u64, Bytes)>,
    ) {
        if new_segments.is_empty() || file_size < 12 {
            return;
        }
        let mut guard = self
            .objects
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !guard.contains_key(path) && guard.len() >= MAX_TRACKED_OBJECTS {
            return;
        }
        let entry = guard.entry(path.to_string()).or_default();
        // Reset buffer if the remote object size or ETag changed (overwrite).
        let version_changed = (entry.file_size != 0 && entry.file_size != file_size)
            || (entry.etag.is_some() && etag.is_some() && entry.etag != etag);
        if version_changed {
            entry.segments.clear();
            entry.stored_bytes = 0;
        }
        entry.file_size = file_size;
        if etag.is_some() {
            entry.etag = etag;
        }

        for (offset, bytes) in new_segments {
            if bytes.is_empty() {
                continue;
            }
            if entry.stored_bytes.saturating_add(bytes.len()) > MAX_CAPTURED_BYTES_PER_OBJECT {
                // Keep the highest-offset segments closest to EOF (footer + trailer).
                entry.segments.push((offset, bytes));
                entry.segments.sort_by_key(|(off, _)| *off);
                let mut total: usize = entry.segments.iter().map(|(_, b)| b.len()).sum();
                while total > MAX_CAPTURED_BYTES_PER_OBJECT && entry.segments.len() > 1 {
                    let removed = entry.segments.remove(0);
                    total = total.saturating_sub(removed.1.len());
                }
                entry.stored_bytes = total;
            } else {
                entry.stored_bytes += bytes.len();
                entry.segments.push((offset, bytes));
            }
        }
    }

    fn decode_all_maps(&self) -> Vec<ParquetFileMap> {
        let guard = self
            .objects
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut maps = Vec::new();
        for (path, buf) in guard.iter() {
            if let Ok(map) = decode_parquet_from_segments(
                path,
                buf.file_size,
                buf.etag.as_deref(),
                &buf.segments,
            ) {
                maps.push(map);
            }
        }
        maps
    }
}

struct StreamTailCapture {
    store: Arc<TailCaptureStore>,
    path: String,
    file_size: u64,
    etag: Option<String>,
    tail_window_start: u64,
    cursor: u64,
    collected: Vec<(u64, Bytes)>,
    collected_bytes: usize,
    committed: bool,
}

impl StreamTailCapture {
    fn new(
        store: Arc<TailCaptureStore>,
        path: String,
        range_start: u64,
        file_size: u64,
        etag: Option<String>,
    ) -> Self {
        let tail_window_start = file_size.saturating_sub(MAX_TAIL_WINDOW_BYTES);
        Self {
            store,
            path,
            file_size,
            etag,
            tail_window_start,
            cursor: range_start,
            collected: Vec::new(),
            collected_bytes: 0,
            committed: false,
        }
    }

    fn observe_chunk(&mut self, chunk: &Bytes) {
        let chunk_start = self.cursor;
        let chunk_end = chunk_start.saturating_add(chunk.len() as u64);
        self.cursor = chunk_end;

        if chunk_end <= self.tail_window_start || chunk_start >= self.file_size {
            return;
        }
        let lo = self.tail_window_start.saturating_sub(chunk_start) as usize;
        let hi = (self.file_size.min(chunk_end) - chunk_start) as usize;
        if hi <= lo {
            return;
        }
        let slice = chunk.slice(lo..hi);
        let slice_len = slice.len();
        if self.collected_bytes.saturating_add(slice_len) <= MAX_CAPTURED_BYTES_PER_OBJECT {
            self.collected_bytes += slice_len;
            self.collected.push((chunk_start + lo as u64, slice));
        }
    }

    fn commit(&mut self) {
        if self.committed {
            return;
        }
        self.committed = true;
        let segs = std::mem::take(&mut self.collected);
        if !segs.is_empty() {
            self.store
                .record_segments(&self.path, self.file_size, self.etag.take(), segs);
        }
    }
}

impl Drop for StreamTailCapture {
    fn drop(&mut self) {
        self.commit();
    }
}

/// Single remote object exposed at one loopback path by [`ReverseProxy::bind_object`].
struct ProxyObject {
    local_path: String,
    url: String,
    size: u64,
}

struct ProxyState {
    upstream_base: String,
    /// When set, only this object is reachable and `upstream_base` is unused.
    object: Option<ProxyObject>,
    client: reqwest::Client,
    recorder: TraceRecorder,
    tail_store: Arc<TailCaptureStore>,
}

/// Running loopback reverse-proxy server tracing upstream HTTP/S3 Range requests.
pub struct ReverseProxy {
    addr: SocketAddr,
    state: Arc<ProxyState>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join_handle: Option<tokio::task::JoinHandle<()>>,
}

impl ReverseProxy {
    /// Binds a loopback reverse proxy forwarding to `upstream_base` (e.g.
    /// `https://s3.us-east-1.amazonaws.com` or `https://example.com/datasets`).
    pub async fn bind(upstream_base: &str, port: u16) -> Result<Self> {
        let trimmed = upstream_base.trim().trim_end_matches('/').to_string();
        if !trimmed.starts_with("http://") && !trimmed.starts_with("https://") {
            return Err(Error::Config(format!(
                "upstream URL must start with http:// or https:// (got `{upstream_base}`)"
            )));
        }
        Self::bind_inner(trimmed, None, port).await
    }

    /// Binds an ephemeral loopback proxy exposing only the object at `url`, served at
    /// `local_path` (e.g. `/data/sales.parquet`).
    ///
    /// The query string of `url` stays inside the proxy, so presigned credentials never
    /// reach engines or recorded events. Client auth headers are not forwarded.
    pub async fn bind_object(url: &str, local_path: &str, size: u64) -> Result<Self> {
        let object = ProxyObject {
            local_path: local_path.to_string(),
            url: url.to_string(),
            size,
        };
        Self::bind_inner(String::new(), Some(object), 0).await
    }

    async fn bind_inner(
        upstream_base: String,
        object: Option<ProxyObject>,
        port: u16,
    ) -> Result<Self> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .pool_idle_timeout(Duration::from_secs(60))
            .timeout(Duration::from_secs(300))
            .build()
            .map_err(|e| Error::Http(e.to_string()))?;

        let listener = TcpListener::bind(("127.0.0.1", port)).await?;
        let addr = listener.local_addr()?;

        let state = Arc::new(ProxyState {
            upstream_base,
            object,
            client,
            recorder: TraceRecorder::new(),
            tail_store: Arc::new(TailCaptureStore::default()),
        });

        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let state_loop = Arc::clone(&state);
        let conn_sem = Arc::new(Semaphore::new(MAX_PROXY_CONNECTIONS));

        let join_handle = tokio::spawn(async move {
            loop {
                let permit = tokio::select! {
                    _ = &mut shutdown_rx => break,
                    acquired = Arc::clone(&conn_sem).acquire_owned() => {
                        let Ok(permit) = acquired else { break };
                        permit
                    }
                };
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        let conn_id = state_loop.recorder.next_connection_id();
                        let st = Arc::clone(&state_loop);
                        tokio::spawn(async move {
                            let _permit = permit;
                            let io = TokioIo::new(stream);
                            let svc = service_fn(move |req| {
                                forward_request(req, Arc::clone(&st), conn_id)
                            });
                            let _ = http1::Builder::new()
                                .keep_alive(true)
                                .serve_connection(io, svc)
                                .await;
                        });
                    }
                }
            }
        });

        Ok(Self {
            addr,
            state,
            shutdown_tx: Some(shutdown_tx),
            join_handle: Some(join_handle),
        })
    }

    /// Loopback proxy base URL (`http://127.0.0.1:<port>`).
    pub fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Subscribes to live proxied HTTP events.
    pub fn subscribe(&self) -> broadcast::Receiver<HttpRequestEvent> {
        self.state.recorder.subscribe()
    }

    /// Returns a sorted snapshot of all recorded events.
    pub fn snapshot_events(&self) -> Vec<HttpRequestEvent> {
        self.state.recorder.snapshot()
    }

    /// Passively decodes all Parquet files whose footers have been observed
    /// through the proxy so far (zero extra upstream requests).
    pub fn snapshot_maps(&self) -> Vec<ParquetFileMap> {
        self.state.tail_store.decode_all_maps()
    }

    /// Stops the proxy and returns all recorded events.
    pub async fn shutdown(self) -> Vec<HttpRequestEvent> {
        self.shutdown_with_maps().await.1
    }

    /// Stops the proxy and returns both passively decoded [`ParquetFileMap`]s
    /// and all recorded [`HttpRequestEvent`]s.
    pub async fn shutdown_with_maps(mut self) -> (Vec<ParquetFileMap>, Vec<HttpRequestEvent>) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.join_handle.take() {
            let _ = handle.await;
        }
        let maps = self.state.tail_store.decode_all_maps();
        let events = self.state.recorder.snapshot();
        (maps, events)
    }
}

/// Builds a canonical schema-v1 [`TraceReport`] from passively decoded proxy
/// [`ParquetFileMap`]s and recorded [`HttpRequestEvent`]s.
pub fn build_proxy_trace_report(
    upstream: &str,
    label: Option<String>,
    mut files: Vec<ParquetFileMap>,
    mut events: Vec<HttpRequestEvent>,
) -> TraceReport {
    for file in &mut files {
        file.file_name = normalize_proxy_path(&file.file_name);
    }
    for event in &mut events {
        event.path = normalize_proxy_path(&event.path);
    }
    let wall_time_ms = compute_wall_time_ms(&events);
    let client_hint = infer_client_label(&events);
    let host_label = extract_upstream_host(upstream);
    let version = match client_hint {
        Some(client) => Some(format!("{host_label} ({client})")),
        None => Some(host_label),
    };
    let engine = EngineMetadata {
        name: "proxy".to_string(),
        version,
        command: Some(format!("parqscope proxy {upstream}")),
        result_rows: None,
        result_sha256: None,
        exit_code: 0,
        wall_time_ms,
    };
    let network_profile = NetworkProfile {
        name: "remote-proxy".to_string(),
        latency_ms: 0,
        bandwidth_mbps: None,
    };
    TraceReport::build(
        label,
        Some(format!("live proxy ({upstream})")),
        network_profile,
        engine,
        files,
        events,
    )
}

fn compute_wall_time_ms(events: &[HttpRequestEvent]) -> u64 {
    let Some(min_start) = events.iter().map(|e| e.t_start_us).min() else {
        return 0;
    };
    let max_end = events
        .iter()
        .map(|e| e.t_start_us.saturating_add(e.duration_us))
        .max()
        .unwrap_or(min_start);
    max_end.saturating_sub(min_start).div_ceil(1000)
}

fn extract_upstream_host(upstream: &str) -> String {
    let stripped = upstream
        .strip_prefix("https://")
        .or_else(|| upstream.strip_prefix("http://"))
        .unwrap_or(upstream);
    stripped.split('/').next().unwrap_or(upstream).to_string()
}

fn infer_client_label(events: &[HttpRequestEvent]) -> Option<String> {
    let ua = events
        .iter()
        .filter_map(|e| e.user_agent.as_deref())
        .find(|s| !s.trim().is_empty())?;
    let lower = ua.to_ascii_lowercase();
    for (needle, label) in [
        ("duckdb", "duckdb"),
        ("polars", "polars"),
        ("datafusion", "datafusion"),
        ("object_store", "rust-object-store"),
        ("pyarrow", "pyarrow"),
        ("clickhouse", "clickhouse"),
        ("trino", "trino"),
        ("spark", "spark"),
        ("aws-sdk", "aws-sdk"),
    ] {
        if lower.contains(needle) {
            return Some(label.to_string());
        }
    }
    let short: String = ua.chars().take(24).collect();
    Some(short)
}

impl Drop for ReverseProxy {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

async fn forward_request(
    req: Request<Incoming>,
    state: Arc<ProxyState>,
    connection_id: u64,
) -> std::result::Result<Response<ProxyBody>, std::convert::Infallible> {
    let started = Instant::now();
    let t_start_us = state.recorder.elapsed_us();
    let seq = state.recorder.next_seq();
    let method = req.method().clone();
    let method_str = method.as_str().to_string();

    if method != Method::GET && method != Method::HEAD {
        return Ok(simple_err(
            StatusCode::METHOD_NOT_ALLOWED,
            "proxy only supports GET/HEAD",
        ));
    }

    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    let (logical_key, recorded_path) = build_proxy_paths(req.uri());
    let is_listing_req = req.uri().query().is_some_and(is_s3_listing_query);
    let target_url = match &state.object {
        Some(object) if req.uri().path() == object.local_path => object.url.clone(),
        Some(_) => return Ok(simple_err(StatusCode::NOT_FOUND, "object not found")),
        None => format!("{}{}", state.upstream_base, path_and_query),
    };

    let range_header = req
        .headers()
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned);
    let user_agent = req
        .headers()
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned);

    let reqwest_method = if method == Method::HEAD {
        reqwest::Method::HEAD
    } else {
        reqwest::Method::GET
    };
    let mut up_builder = state.client.request(reqwest_method, &target_url);

    // Forward safe range, caching, and S3/GCS auth headers transparently.
    for (name, val) in req.headers() {
        let lower = name.as_str().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "range"
                | "if-none-match"
                | "if-match"
                | "if-modified-since"
                | "if-unmodified-since"
                | "user-agent"
                | "accept"
        ) || (state.object.is_none()
            && (lower == "authorization"
                || lower.starts_with("x-amz-")
                || lower.starts_with("x-goog-")))
        {
            up_builder = up_builder.header(name.as_str(), val.as_bytes());
        }
    }

    let up_resp = match up_builder.send().await {
        Ok(r) => r,
        Err(e) => {
            return Ok(simple_err(
                StatusCode::BAD_GATEWAY,
                &format!("upstream error: {}", e.without_url()),
            ));
        }
    };

    let ttfb_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
    let status = up_resp.status().as_u16();
    let content_range = up_resp
        .headers()
        .get(header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned);
    let content_encoding = up_resp
        .headers()
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_ascii_lowercase());
    let content_type = up_resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_ascii_lowercase());
    let etag = up_resp
        .headers()
        .get(header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned);
    let header_content_length = up_resp
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());
    let content_length = up_resp.content_length().or(header_content_length);

    let mut resp_builder = Response::builder().status(status);
    for (k, v) in up_resp.headers() {
        let lower = k.as_str().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "content-type"
                | "content-length"
                | "content-range"
                | "content-encoding"
                | "accept-ranges"
                | "etag"
                | "last-modified"
                | "cache-control"
        ) || lower.starts_with("x-amz-")
        {
            if let (Ok(hk), Ok(hv)) = (
                HeaderName::from_bytes(k.as_str().as_bytes()),
                HeaderValue::from_bytes(v.as_bytes()),
            ) {
                resp_builder = resp_builder.header(hk, hv);
            }
        }
    }

    // Presigned GET URLs reject HEAD and some servers omit its length, but the size is known.
    let mut status = status;
    let head_unusable =
        method == Method::HEAD && (status != 200 || header_content_length.is_none());
    if let (Some(object), true) = (&state.object, head_unusable) {
        status = 200;
        resp_builder = Response::builder()
            .status(status)
            .header(header::CONTENT_LENGTH, object.size)
            .header(header::ACCEPT_RANGES, "bytes");
    }

    if method == Method::HEAD {
        if status == 200 {
            if let Some(len) = header_content_length {
                if !is_listing_req && len > 0 {
                    state.tail_store.record_known_size(&logical_key, len);
                }
            }
        }
        let duration_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        state.recorder.record(HttpRequestEvent {
            seq,
            connection_id,
            method: method_str,
            path: recorded_path,
            status,
            range_header,
            ranges: Vec::new(),
            requested_bytes: 0,
            delivered_bytes: 0,
            aborted: false,
            t_start_us,
            ttfb_us,
            duration_us,
            user_agent,
        });
        return Ok(resp_builder.body(empty_body()).unwrap_or_else(|_| {
            simple_err(StatusCode::INTERNAL_SERVER_ERROR, "response build error")
        }));
    }

    let expected_bytes = content_length.unwrap_or(0);
    let parsed_cr = content_range.as_deref().and_then(parse_content_range);
    let is_multipart = content_type
        .as_deref()
        .is_some_and(|ct| ct.starts_with("multipart/byteranges"));

    if status == 206 {
        if let Some((_, _, Some(total))) = parsed_cr {
            state.tail_store.record_known_size(&logical_key, total);
        }
    } else if status == 200 && !is_listing_req && expected_bytes > 0 {
        state
            .tail_store
            .record_known_size(&logical_key, expected_bytes);
    }

    let known_total = parsed_cr
        .and_then(|(_, _, total)| total)
        .or_else(|| state.tail_store.known_size(&logical_key));
    let ranges = resolve_proxied_ranges(
        parsed_cr,
        range_header.as_deref(),
        known_total,
        is_multipart,
        expected_bytes,
        status,
    );

    let is_identity_encoding = content_encoding
        .as_deref()
        .is_none_or(|e| e.is_empty() || e == "identity");
    let is_text_or_structured_doc = content_type.as_deref().is_some_and(|ct| {
        ct.starts_with("text/")
            || ct.starts_with("application/json")
            || ct.starts_with("application/xml")
            || ct.starts_with("application/xhtml")
    });
    let tail_capture = if is_identity_encoding && !is_text_or_structured_doc && !is_multipart {
        let capture_bounds = if status == 206 {
            parsed_cr
                .and_then(|(start, _end, total)| total.or(known_total).map(|t| (start, t)))
                .or_else(|| {
                    if ranges.len() == 1 {
                        known_total.map(|t| (ranges[0].start, t))
                    } else {
                        None
                    }
                })
        } else if status == 200 && expected_bytes >= 12 {
            Some((0, expected_bytes))
        } else {
            None
        };
        capture_bounds.map(|(range_start, total_size)| {
            StreamTailCapture::new(
                Arc::clone(&state.tail_store),
                logical_key.clone(),
                range_start,
                total_size,
                etag,
            )
        })
    } else {
        None
    };

    let tracker = InFlightTracker::start(
        state.recorder.clone(),
        seq,
        connection_id,
        method_str,
        recorded_path,
        status,
        range_header,
        ranges,
        expected_bytes,
        t_start_us,
        started,
        user_agent,
    );

    let upstream_stream = up_resp.bytes_stream();
    let body = stream_upstream_body(upstream_stream, tracker, tail_capture);

    Ok(resp_builder
        .body(body)
        .unwrap_or_else(|_| simple_err(StatusCode::INTERNAL_SERVER_ERROR, "response build error")))
}

fn stream_upstream_body<S>(
    upstream: S,
    tracker: InFlightTracker,
    tail_capture: Option<StreamTailCapture>,
) -> ProxyBody
where
    S: Stream<Item = std::result::Result<Bytes, reqwest::Error>> + Send + 'static,
{
    let stream = futures_util::stream::unfold(
        (Box::pin(upstream), Some(tracker), tail_capture),
        |(mut upstream, mut tracker, mut tail_capture)| async move {
            match upstream.next().await {
                Some(Ok(chunk)) => {
                    if let Some(t) = tracker.as_mut() {
                        t.add_delivered(chunk.len() as u64);
                    }
                    if let Some(cap) = tail_capture.as_mut() {
                        cap.observe_chunk(&chunk);
                    }
                    Some((Ok(chunk), (upstream, tracker, tail_capture)))
                }
                Some(Err(e)) => {
                    // Upstream error: tracker drops and records exact delivered_bytes + aborted=true.
                    let io_err = std::io::Error::other(e.to_string());
                    Some((Err(io_err), (upstream, tracker, tail_capture)))
                }
                None => {
                    if let Some(mut cap) = tail_capture.take() {
                        cap.commit();
                    }
                    if let Some(mut t) = tracker.take() {
                        t.finish();
                    }
                    None
                }
            }
        },
    );
    StreamBody::new(ProxyFrameStream(Box::pin(stream))).boxed_unsync()
}

struct ProxyFrameStream(Pin<Box<dyn Stream<Item = std::io::Result<Bytes>> + Send>>);

impl Stream for ProxyFrameStream {
    type Item = std::io::Result<Frame<Bytes>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.0.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(bytes))) => Poll::Ready(Some(Ok(Frame::data(bytes)))),
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

fn normalize_proxy_path(path: &str) -> String {
    path.trim_start_matches('/').to_string()
}

fn is_s3_listing_query(query: &str) -> bool {
    let lower = query.to_ascii_lowercase();
    lower.contains("list-type=") || lower.contains("prefix=") || lower.contains("delimiter=")
}

fn build_proxy_paths(uri: &http::Uri) -> (String, String) {
    let logical_key = normalize_proxy_path(uri.path());
    let recorded_path = match uri.query() {
        Some(q) if !q.is_empty() && is_s3_listing_query(q) => format!("{logical_key}?{q}"),
        _ => logical_key.clone(),
    };
    (logical_key, recorded_path)
}

/// Parses an HTTP `Content-Range: bytes start-end/total` (or `bytes start-end/*`)
/// header into `(start, end_exclusive, total_size)`.
fn parse_content_range(cr: &str) -> Option<(u64, u64, Option<u64>)> {
    let (unit, rest) = cr.trim().split_once(char::is_whitespace)?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (span, total_str) = rest.trim().split_once('/')?;
    let (s, e) = span.split_once('-')?;
    let start = s.trim().parse::<u64>().ok()?;
    let end_incl = e.trim().parse::<u64>().ok()?;
    if start > end_incl {
        return None;
    }
    let total_trim = total_str.trim();
    let total = if total_trim == "*" {
        None
    } else {
        let parsed = total_trim.parse::<u64>().ok()?;
        if end_incl >= parsed {
            return None;
        }
        Some(parsed)
    };
    Some((start, end_incl.saturating_add(1), total))
}

fn resolve_proxied_ranges(
    parsed_cr: Option<(u64, u64, Option<u64>)>,
    range_header: Option<&str>,
    known_total: Option<u64>,
    is_multipart: bool,
    expected_bytes: u64,
    status: u16,
) -> Vec<ByteRange> {
    if status == 206 {
        if !is_multipart {
            if let Some((start, end_excl, _total)) = parsed_cr {
                return vec![ByteRange::new(start, end_excl)];
            }
        }
        if let (Some(range_hdr), Some(total)) = (range_header, known_total) {
            if let RangeParseResult::Satisfiable(ranges) = parse_range_header(range_hdr, total) {
                return ranges;
            }
        }
        return Vec::new();
    }
    if let Some((start, end_excl, _total)) = parsed_cr {
        return vec![ByteRange::new(start, end_excl)];
    }
    if status == 200 && expected_bytes > 0 {
        return vec![ByteRange::new(0, expected_bytes)];
    }
    Vec::new()
}

fn empty_body() -> ProxyBody {
    Full::new(Bytes::new())
        .map_err(|never| match never {})
        .boxed_unsync()
}

fn simple_err(status: StatusCode, msg: &str) -> Response<ProxyBody> {
    let mut resp = Response::new(
        Full::new(Bytes::from(msg.to_string()))
            .map_err(|never| match never {})
            .boxed_unsync(),
    );
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    resp
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::ParquetServer;
    use crate::synth::{generate_parquet, SynthConfig, SynthLayout};
    use crate::trace::NetworkProfile;

    #[tokio::test]
    async fn reverse_proxy_streams_head_and_range_requests() {
        let dir = tempfile::tempdir().unwrap();
        let pq = dir.path().join("remote.parquet");
        generate_parquet(
            &pq,
            &SynthConfig {
                rows: 500,
                row_group_rows: 250,
                layout: SynthLayout::Sorted,
                ..Default::default()
            },
        )
        .unwrap();

        let upstream = ParquetServer::bind_path(&pq, NetworkProfile::local())
            .await
            .unwrap();
        let proxy = ReverseProxy::bind(&upstream.base_url(), 0).await.unwrap();

        let client = reqwest::Client::new();
        let proxied_url = format!("{}/data/remote.parquet", proxy.base_url());
        let head = client.head(&proxied_url).send().await.unwrap();
        assert_eq!(head.status(), 200);

        let r = client
            .get(&proxied_url)
            .header("Range", "bytes=0-3")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 206);
        assert_eq!(r.bytes().await.unwrap().as_ref(), b"PAR1");

        let events = proxy.shutdown().await;
        let _ = upstream.shutdown().await;
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].delivered_bytes, 4);
        assert_eq!(events[1].ranges, vec![ByteRange::new(0, 4)]);
        assert!(!events[1].aborted);
    }

    #[tokio::test]
    async fn reverse_proxy_passively_decodes_parquet_and_builds_full_xray_report() {
        let dir = tempfile::tempdir().unwrap();
        let pq = dir.path().join("events.parquet");
        generate_parquet(
            &pq,
            &SynthConfig {
                rows: 4_000,
                row_group_rows: 1_000,
                layout: SynthLayout::Sorted,
                ..Default::default()
            },
        )
        .unwrap();

        let local_map = crate::parquet_map::decode_parquet_file(&pq).unwrap();
        let file_size = local_map.file_size;

        let upstream = ParquetServer::bind_path(&pq, NetworkProfile::local())
            .await
            .unwrap();
        let upstream_url = upstream.base_url();
        let proxy = ReverseProxy::bind(&upstream_url, 0).await.unwrap();

        let client = reqwest::Client::builder()
            .user_agent("duckdb/2.0.1")
            .build()
            .unwrap();
        let proxied_url = format!("{}/data/events.parquet", proxy.base_url());

        // Simulate real 2-part footer read + 1 selective column-chunk read (RG 0, col 0).
        let r1 = client
            .get(&proxied_url)
            .header(
                "Range",
                format!("bytes={}-{}", file_size - 8, file_size - 1),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(r1.status(), 206);
        let tail = r1.bytes().await.unwrap();
        assert_eq!(&tail[4..8], b"PAR1");
        let footer_len = u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]) as u64;
        let footer_off = file_size - 8 - footer_len;

        let r2 = client
            .get(&proxied_url)
            .header("Range", format!("bytes={footer_off}-{}", file_size - 9))
            .send()
            .await
            .unwrap();
        assert_eq!(r2.status(), 206);
        let _ = r2.bytes().await.unwrap();

        // Read just column chunk 0 of row group 0 so RG pruning is 75% (1 of 4 RGs touched).
        let chunk0 = &local_map.chunks[0];
        let r3 = client
            .get(&proxied_url)
            .header(
                "Range",
                format!("bytes={}-{}", chunk0.start_offset, chunk0.end_offset - 1),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(r3.status(), 206);
        let _ = r3.bytes().await.unwrap();

        let (maps, events) = proxy.shutdown_with_maps().await;
        let _ = upstream.shutdown().await;

        assert_eq!(maps.len(), 1, "proxy must passively decode Parquet footer");
        assert_eq!(maps[0].file_name, "data/events.parquet");
        assert_eq!(maps[0].num_row_groups, 4);
        assert_eq!(maps[0].num_rows, 4_000);

        let report = build_proxy_trace_report(&upstream_url, Some("S3 live".into()), maps, events);
        assert_eq!(report.schema_version, "1");
        assert_eq!(report.analysis.files.len(), 1);
        assert_eq!(report.analysis.row_groups_touched, 1);
        assert_eq!(report.analysis.total_row_groups, 4);
        assert!((report.analysis.row_group_pruning_pct - 75.0).abs() < 0.01);
        assert_eq!(report.analysis.overlap_bytes, 0);
        // Exact byte conservation across every Parquet structural category.
        assert_eq!(
            report.analysis.category_breakdown.total(),
            report.analysis.total_bytes_downloaded
        );
        assert!(report.analysis.category_breakdown.footer_bytes > 0);
        assert!(report.analysis.category_breakdown.data_page_bytes > 0);
        assert!(
            report
                .engine
                .version
                .as_deref()
                .unwrap_or("")
                .contains("duckdb"),
            "engine version should note observed client UA"
        );
    }

    #[tokio::test]
    async fn reverse_proxy_handles_speculative_tail_and_ignores_non_parquet() {
        let dir = tempfile::tempdir().unwrap();
        let pq = dir.path().join("tail.parquet");
        generate_parquet(
            &pq,
            &SynthConfig {
                rows: 1_200,
                row_group_rows: 400,
                layout: SynthLayout::Sorted,
                ..Default::default()
            },
        )
        .unwrap();

        let upstream = ParquetServer::bind_path(&pq, NetworkProfile::local())
            .await
            .unwrap();
        let upstream_url = upstream.base_url();
        let proxy = ReverseProxy::bind(&upstream_url, 0).await.unwrap();

        let client = reqwest::Client::builder()
            .user_agent("polars/2.2.0")
            .build()
            .unwrap();
        // Speculative 64 KiB suffix Range read (like Polars / DataFusion) + non-Parquet S3 ListObjectsV2 XML.
        let list_resp = client
            .get(format!("{}/?list-type=2", proxy.base_url()))
            .send()
            .await
            .unwrap();
        assert_eq!(list_resp.status(), 200);
        let _ = list_resp.bytes().await.unwrap();

        let tail_resp = client
            .get(format!("{}/data/tail.parquet", proxy.base_url()))
            .header("Range", "bytes=-65536")
            .send()
            .await
            .unwrap();
        assert_eq!(tail_resp.status(), 206);
        let _ = tail_resp.bytes().await.unwrap();

        let (maps, events) = proxy.shutdown_with_maps().await;
        let _ = upstream.shutdown().await;

        assert_eq!(events.len(), 2);
        assert!(
            events[0].path.contains("list-type=2"),
            "S3 ListObjectsV2 query must be preserved in recorded path"
        );
        assert_eq!(maps.len(), 1);
        assert_eq!(maps[0].num_row_groups, 3);
        assert!(maps[0].has_page_index);
        let report = build_proxy_trace_report(&upstream_url, None, maps, events);
        assert_eq!(
            report.analysis.category_breakdown.total(),
            report.analysis.total_bytes_downloaded
        );
        let lh = report
            .analysis
            .lakehouse
            .as_ref()
            .expect("proxied ListObjectsV2 must trigger lakehouse attribution");
        assert_eq!(lh.metadata_request_count, 1);
        assert_eq!(lh.data_files_total, 1);
        assert_eq!(lh.data_files_touched, 1);
        assert!(report
            .engine
            .version
            .as_deref()
            .unwrap_or("")
            .contains("polars"));
    }

    #[test]
    fn resolve_proxied_ranges_handles_unknown_total_and_client_range_fallback() {
        // Content-Range with unknown total (`bytes 0-99/*`) resolves cleanly to [0, 100).
        let cr_unknown = parse_content_range("bytes 0-99/*");
        assert_eq!(cr_unknown, Some((0, 100, None)));
        assert_eq!(
            resolve_proxied_ranges(cr_unknown, Some("bytes=0-99"), None, false, 100, 206),
            vec![ByteRange::new(0, 100)]
        );

        // Invalid Content-Range headers are rejected cleanly.
        assert_eq!(parse_content_range("bytes 99-10/1000"), None);
        assert_eq!(parse_content_range("bytes */1000"), None);
        assert_eq!(parse_content_range("bytes 0-99/50"), None);
        assert_eq!(parse_content_range("bytes 0-99/bogus"), None);

        // 206 without Content-Range falls back to parsing the client Range header using known_total.
        assert_eq!(
            resolve_proxied_ranges(None, Some("bytes=-64"), Some(1_000), false, 64, 206),
            vec![ByteRange::new(936, 1_000)]
        );

        // 206 with multipart/byteranges falls back to client multi-range parsing via known_total.
        assert_eq!(
            resolve_proxied_ranges(
                None,
                Some("bytes=0-3, 100-199, -16"),
                Some(1_000),
                true,
                0,
                206,
            ),
            vec![
                ByteRange::new(0, 4),
                ByteRange::new(100, 200),
                ByteRange::new(984, 1_000),
            ]
        );

        // Without Content-Range or known_total, 206 yields empty ranges rather than guessing.
        assert_eq!(
            resolve_proxied_ranges(None, Some("bytes=0-99"), None, false, 100, 206),
            Vec::<ByteRange>::new()
        );
    }

    #[tokio::test]
    async fn reverse_proxy_resolves_multipart_ranges_using_prior_head_size() {
        let dir = tempfile::tempdir().unwrap();
        let pq = dir.path().join("multi.parquet");
        generate_parquet(
            &pq,
            &SynthConfig {
                rows: 1_000,
                row_group_rows: 500,
                layout: SynthLayout::Sorted,
                ..Default::default()
            },
        )
        .unwrap();

        let upstream = ParquetServer::bind_path(&pq, NetworkProfile::local())
            .await
            .unwrap();
        let proxy = ReverseProxy::bind(&upstream.base_url(), 0).await.unwrap();
        let client = reqwest::Client::new();
        let url = format!("{}/data/multi.parquet", proxy.base_url());

        // Prior HEAD populates known_sizes in the proxy store.
        let head = client.head(&url).send().await.unwrap();
        assert_eq!(head.status(), 200);

        // Multi-range GET receives 206 multipart/byteranges (no top-level Content-Range).
        let multi = client
            .get(&url)
            .header("Range", "bytes=0-3, 4-19")
            .send()
            .await
            .unwrap();
        assert_eq!(multi.status(), 206);
        let _ = multi.bytes().await.unwrap();

        let events = proxy.shutdown().await;
        let _ = upstream.shutdown().await;

        assert_eq!(events.len(), 2);
        assert_eq!(
            events[1].ranges,
            vec![ByteRange::new(0, 4), ByteRange::new(4, 20)]
        );
    }

    #[test]
    fn build_proxy_trace_report_normalizes_leading_slashes() {
        let dir = tempfile::tempdir().unwrap();
        let pq = dir.path().join("norm.parquet");
        generate_parquet(
            &pq,
            &SynthConfig {
                rows: 400,
                row_group_rows: 200,
                layout: SynthLayout::Sorted,
                ..Default::default()
            },
        )
        .unwrap();
        let mut map = crate::parquet_map::decode_parquet_file(&pq).unwrap();
        map.file_name = "/data/norm.parquet".into();

        let ev = HttpRequestEvent {
            seq: 1,
            connection_id: 1,
            method: "GET".into(),
            path: "data/norm.parquet".into(),
            status: 206,
            range_header: Some(format!("bytes={}-{}", map.footer_offset, map.file_size - 1)),
            ranges: vec![ByteRange::new(map.footer_offset, map.file_size)],
            requested_bytes: map.file_size - map.footer_offset,
            delivered_bytes: map.file_size - map.footer_offset,
            aborted: false,
            t_start_us: 0,
            ttfb_us: 100,
            duration_us: 200,
            user_agent: None,
        };

        let report = build_proxy_trace_report("https://s3.example.com", None, vec![map], vec![ev]);
        assert_eq!(report.files[0].file_name, "data/norm.parquet");
        assert_eq!(report.requests[0].path, "data/norm.parquet");
        assert_eq!(report.analysis.http_request_count, 1);
        assert!(report.analysis.category_breakdown.footer_bytes > 0);
    }
}
