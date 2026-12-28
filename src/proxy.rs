//! Live HTTPS and S3-compatible reverse proxy (`parqscope proxy`) for tracing
//! remote Parquet files (S3, R2, GCS, public HTTPS URLs) without query rewrites.
//!
//! Streams upstream response bodies directly in constant O(1) memory using
//! `reqwest`'s byte stream + [`InFlightTracker`], preserving exact upstream TTFB
//! and mid-stream client abort accounting.

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use http::{header, HeaderName, HeaderValue, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, oneshot};

use crate::error::{Error, Result};
use crate::server::recorder::{InFlightTracker, TraceRecorder};
use crate::trace::events::{ByteRange, HttpRequestEvent};

type ProxyBody = http_body_util::combinators::UnsyncBoxBody<Bytes, std::io::Error>;

struct ProxyState {
    upstream_base: String,
    client: reqwest::Client,
    recorder: TraceRecorder,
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

        let client = reqwest::Client::builder()
            .build()
            .map_err(|e| Error::Http(e.to_string()))?;

        let listener = TcpListener::bind(("127.0.0.1", port)).await?;
        let addr = listener.local_addr()?;

        let state = Arc::new(ProxyState {
            upstream_base: trimmed,
            client,
            recorder: TraceRecorder::new(),
        });

        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let state_loop = Arc::clone(&state);

        let join_handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        let conn_id = state_loop.recorder.next_connection_id();
                        let st = Arc::clone(&state_loop);
                        tokio::spawn(async move {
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

    /// Stops the proxy and returns all recorded events.
    pub async fn shutdown(mut self) -> Vec<HttpRequestEvent> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.join_handle.take() {
            let _ = handle.await;
        }
        self.state.recorder.snapshot()
    }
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
    let logical_path = req.uri().path().trim_start_matches('/').to_string();
    let target_url = format!("{}{}", state.upstream_base, path_and_query);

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
                | "authorization"
                | "if-none-match"
                | "if-match"
                | "if-modified-since"
                | "if-unmodified-since"
                | "user-agent"
                | "accept"
        ) || lower.starts_with("x-amz-")
            || lower.starts_with("x-goog-")
        {
            up_builder = up_builder.header(name.as_str(), val.as_bytes());
        }
    }

    let up_resp = match up_builder.send().await {
        Ok(r) => r,
        Err(e) => {
            return Ok(simple_err(
                StatusCode::BAD_GATEWAY,
                &format!("upstream error: {e}"),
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
    let content_length = up_resp.content_length();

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

    if method == Method::HEAD {
        let duration_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        state.recorder.record(HttpRequestEvent {
            seq,
            connection_id,
            method: method_str,
            path: logical_path,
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
    let ranges = resolve_proxied_ranges(content_range.as_deref(), expected_bytes, status);
    let tracker = InFlightTracker::start(
        state.recorder.clone(),
        seq,
        connection_id,
        method_str,
        logical_path,
        status,
        range_header,
        ranges,
        expected_bytes,
        t_start_us,
        started,
        user_agent,
    );

    let upstream_stream = up_resp.bytes_stream();
    let body = stream_upstream_body(upstream_stream, tracker);

    Ok(resp_builder
        .body(body)
        .unwrap_or_else(|_| simple_err(StatusCode::INTERNAL_SERVER_ERROR, "response build error")))
}

fn stream_upstream_body<S>(upstream: S, tracker: InFlightTracker) -> ProxyBody
where
    S: Stream<Item = std::result::Result<Bytes, reqwest::Error>> + Send + 'static,
{
    let stream = futures_util::stream::unfold(
        (Box::pin(upstream), Some(tracker)),
        |(mut upstream, mut tracker)| async move {
            match upstream.next().await {
                Some(Ok(chunk)) => {
                    if let Some(t) = tracker.as_mut() {
                        t.add_delivered(chunk.len() as u64);
                    }
                    Some((Ok(chunk), (upstream, tracker)))
                }
                Some(Err(e)) => {
                    // Upstream error: tracker drops and records exact delivered_bytes + aborted=true.
                    let io_err = std::io::Error::other(e.to_string());
                    Some((Err(io_err), (upstream, tracker)))
                }
                None => {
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

fn resolve_proxied_ranges(
    content_range: Option<&str>,
    expected_bytes: u64,
    status: u16,
) -> Vec<ByteRange> {
    if let Some(cr) = content_range {
        // Parse `bytes start-end/total`
        if let Some(rest) = cr.trim().strip_prefix("bytes ") {
            if let Some((span, _total)) = rest.split_once('/') {
                if let Some((s, e)) = span.split_once('-') {
                    if let (Ok(start), Ok(end_incl)) =
                        (s.trim().parse::<u64>(), e.trim().parse::<u64>())
                    {
                        return vec![ByteRange::new(start, end_incl.saturating_add(1))];
                    }
                }
            }
        }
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
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(
            Full::new(Bytes::from(msg.to_string()))
                .map_err(|never| match never {})
                .boxed_unsync(),
        )
        .expect("static proxy error response must build")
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
}
