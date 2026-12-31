//! HTTP/1.1 Range request handler for local Parquet files and directories.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;
use futures_util::Stream;
use http::{header, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::parquet_map::ParquetFileMap;
use crate::server::range::{parse_range_header, RangeParseResult};
use crate::server::recorder::{InFlightTracker, TraceRecorder};
use crate::server::throttle::{apply_request_latency, chunk_transfer_delay};
use crate::trace::events::{ByteRange, HttpRequestEvent, NetworkProfile};

const STREAM_CHUNK_BYTES: usize = 64 * 1024;
const MULTIPART_BOUNDARY: &str = "PARQSCOPE_BYTERANGES_BOUNDARY";
/// Hadoop S3A 3.5 NPEs when HEAD/GET omit Last-Modified.
const S3_LAST_MODIFIED: &str = "Thu, 01 Jan 1970 00:00:00 GMT";

/// Boxed hyper response body type used by the Range server.
pub type BoxBody = http_body_util::combinators::UnsyncBoxBody<Bytes, std::io::Error>;

/// Registered local Parquet file served by the Range server.
#[derive(Debug, Clone)]
pub struct ServedFile {
    /// Logical URL-relative path (e.g. `sales.parquet` or `year=2025/part-0.parquet`).
    pub rel_path: String,
    /// Absolute filesystem path on disk.
    pub disk_path: PathBuf,
    /// Total file size in bytes.
    pub file_size: u64,
    /// ETag derived from file SHA-256.
    pub etag: String,
    /// Decoded structural byte map (`Some` for Parquet files, `None` for Iceberg/Delta metadata).
    pub map: Option<ParquetFileMap>,
}

/// Shared immutable catalog of served Parquet files and recording state.
#[derive(Debug)]
pub struct ServerState {
    /// Map from normalized relative path to served file metadata.
    pub files: BTreeMap<String, ServedFile>,
    /// Recorder capturing every HTTP request.
    pub recorder: TraceRecorder,
    /// Simulated network latency and bandwidth profile.
    pub net_profile: NetworkProfile,
}

/// Handles a single HTTP request on `connection_id`.
pub async fn handle_request(
    req: Request<Incoming>,
    state: Arc<ServerState>,
    connection_id: u64,
) -> std::result::Result<Response<BoxBody>, std::convert::Infallible> {
    let started_at = Instant::now();
    let t_start_us = state.recorder.elapsed_us();
    let seq = state.recorder.next_seq();
    let method = req.method().clone();
    let method_str = method.as_str().to_string();
    let user_agent = req
        .headers()
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned);
    let range_header = req
        .headers()
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned);

    let uri_path = req.uri().path().to_string();
    let uri_query = req.uri().query().unwrap_or("").to_string();

    apply_request_latency(&state.net_profile).await;

    // S3-compatible ListObjects v1/v2 XML for multi-file directory queries.
    // Hadoop S3A may issue either `list-type=2` or legacy `prefix=` listings.
    if method == Method::GET && is_s3_list_query(&uri_query) {
        let prefix = extract_query_param(&uri_query, "prefix").unwrap_or_default();
        let xml = render_s3_list_xml(&state.files, &prefix);
        let xml_len = xml.len() as u64;
        record_instant(
            &state.recorder,
            seq,
            connection_id,
            method_str,
            format!("{uri_path}?{uri_query}"),
            200,
            range_header,
            Vec::new(),
            xml_len,
            xml_len,
            t_start_us,
            started_at,
            user_agent,
        );
        return Ok(simple_response(
            StatusCode::OK,
            "application/xml",
            Bytes::from(xml),
            None,
        ));
    }

    let Some(rel_path) = resolve_rel_path(&uri_path, &state.files) else {
        record_instant(
            &state.recorder,
            seq,
            connection_id,
            method_str,
            uri_path,
            404,
            range_header,
            Vec::new(),
            0,
            0,
            t_start_us,
            started_at,
            user_agent,
        );
        return Ok(simple_response(
            StatusCode::NOT_FOUND,
            "text/plain; charset=utf-8",
            Bytes::from_static(b"not found"),
            None,
        ));
    };

    let served = match state.files.get(&rel_path) {
        Some(f) => f.clone(),
        None => {
            return Ok(simple_response(
                StatusCode::NOT_FOUND,
                "text/plain; charset=utf-8",
                Bytes::from_static(b"not found"),
                None,
            ));
        }
    };

    if method == Method::HEAD {
        record_instant(
            &state.recorder,
            seq,
            connection_id,
            method_str,
            served.rel_path.clone(),
            200,
            range_header,
            Vec::new(),
            0,
            0,
            t_start_us,
            started_at,
            user_agent,
        );
        let resp = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/vnd.apache.parquet")
            .header(header::CONTENT_LENGTH, served.file_size.to_string())
            .header(header::ACCEPT_RANGES, "bytes")
            .header(header::ETAG, format!("\"{}\"", served.etag))
            .header(header::LAST_MODIFIED, S3_LAST_MODIFIED)
            .body(empty_body())
            .unwrap_or_else(|_| fallback_500());
        return Ok(resp);
    }

    if method != Method::GET {
        return Ok(simple_response(
            StatusCode::METHOD_NOT_ALLOWED,
            "text/plain; charset=utf-8",
            Bytes::from_static(b"method not allowed"),
            None,
        ));
    }

    match range_header.as_deref() {
        None => {
            let ranges = if served.file_size > 0 {
                vec![ByteRange::new(0, served.file_size)]
            } else {
                Vec::new()
            };
            let tracker = InFlightTracker::start(
                state.recorder.clone(),
                seq,
                connection_id,
                method_str,
                served.rel_path.clone(),
                200,
                None,
                ranges.clone(),
                served.file_size,
                t_start_us,
                started_at,
                user_agent,
            );
            let body = stream_single_range(
                served.disk_path,
                ByteRange::new(0, served.file_size),
                state.net_profile.clone(),
                tracker,
            );
            let resp = Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/vnd.apache.parquet")
                .header(header::CONTENT_LENGTH, served.file_size.to_string())
                .header(header::ACCEPT_RANGES, "bytes")
                .header(header::ETAG, format!("\"{}\"", served.etag))
                .header(header::LAST_MODIFIED, S3_LAST_MODIFIED)
                .body(body)
                .unwrap_or_else(|_| fallback_500());
            Ok(resp)
        }
        Some(raw_range) => match parse_range_header(raw_range, served.file_size) {
            RangeParseResult::Malformed => {
                record_instant(
                    &state.recorder,
                    seq,
                    connection_id,
                    method_str,
                    served.rel_path.clone(),
                    400,
                    range_header,
                    Vec::new(),
                    0,
                    0,
                    t_start_us,
                    started_at,
                    user_agent,
                );
                Ok(simple_response(
                    StatusCode::BAD_REQUEST,
                    "text/plain; charset=utf-8",
                    Bytes::from_static(b"malformed Range header"),
                    None,
                ))
            }
            RangeParseResult::Unsatisfiable => {
                record_instant(
                    &state.recorder,
                    seq,
                    connection_id,
                    method_str,
                    served.rel_path.clone(),
                    416,
                    range_header,
                    Vec::new(),
                    0,
                    0,
                    t_start_us,
                    started_at,
                    user_agent,
                );
                let resp = Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(
                        header::CONTENT_RANGE,
                        format!("bytes */{}", served.file_size),
                    )
                    .header(header::CONTENT_LENGTH, "0")
                    .body(empty_body())
                    .unwrap_or_else(|_| fallback_500());
                Ok(resp)
            }
            RangeParseResult::Satisfiable(ranges) if ranges.len() == 1 => {
                let r = ranges[0];
                let len = r.len();
                let tracker = InFlightTracker::start(
                    state.recorder.clone(),
                    seq,
                    connection_id,
                    method_str,
                    served.rel_path.clone(),
                    206,
                    range_header,
                    ranges,
                    len,
                    t_start_us,
                    started_at,
                    user_agent,
                );
                let body =
                    stream_single_range(served.disk_path, r, state.net_profile.clone(), tracker);
                let content_range = format!(
                    "bytes {}-{}/{}",
                    r.start,
                    r.end.saturating_sub(1),
                    served.file_size
                );
                let resp = Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(header::CONTENT_TYPE, "application/vnd.apache.parquet")
                    .header(header::CONTENT_LENGTH, len.to_string())
                    .header(header::CONTENT_RANGE, content_range)
                    .header(header::ACCEPT_RANGES, "bytes")
                    .header(header::ETAG, format!("\"{}\"", served.etag))
                    .header(header::LAST_MODIFIED, S3_LAST_MODIFIED)
                    .body(body)
                    .unwrap_or_else(|_| fallback_500());
                Ok(resp)
            }
            RangeParseResult::Satisfiable(ranges) => {
                let requested_bytes: u64 = ranges.iter().map(|r| r.len()).sum();
                let tracker = InFlightTracker::start(
                    state.recorder.clone(),
                    seq,
                    connection_id,
                    method_str,
                    served.rel_path.clone(),
                    206,
                    range_header,
                    ranges.clone(),
                    requested_bytes,
                    t_start_us,
                    started_at,
                    user_agent,
                );
                let body = stream_multi_range(
                    served.disk_path,
                    served.file_size,
                    ranges,
                    state.net_profile.clone(),
                    tracker,
                );
                let resp = Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(
                        header::CONTENT_TYPE,
                        format!("multipart/byteranges; boundary={MULTIPART_BOUNDARY}"),
                    )
                    .header(header::ACCEPT_RANGES, "bytes")
                    .header(header::ETAG, format!("\"{}\"", served.etag))
                    .header(header::LAST_MODIFIED, S3_LAST_MODIFIED)
                    .body(body)
                    .unwrap_or_else(|_| fallback_500());
                Ok(resp)
            }
        },
    }
}

fn resolve_rel_path(uri_path: &str, files: &BTreeMap<String, ServedFile>) -> Option<String> {
    if uri_path.contains('\0') {
        return None;
    }
    let decoded = percent_decode(uri_path);
    let trimmed = decoded.trim_start_matches('/');
    // Strip optional `/data/` or S3 bucket prefix `/parqscope/`
    let candidate = trimmed
        .strip_prefix("data/")
        .or_else(|| trimmed.strip_prefix("parqscope/"))
        .unwrap_or(trimmed);
    if candidate
        .split('/')
        .any(|seg| seg == ".." || seg.is_empty())
    {
        return None;
    }
    if files.contains_key(candidate) {
        return Some(candidate.to_string());
    }
    None
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn is_s3_list_query(query: &str) -> bool {
    query.contains("list-type=2")
        || query.contains("list-type=1")
        || query.contains("prefix=")
        || query.contains("delimiter=")
}

fn extract_query_param(query: &str, key: &str) -> Option<String> {
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == key {
                return Some(percent_decode(v));
            }
        }
    }
    None
}

fn render_s3_list_xml(files: &BTreeMap<String, ServedFile>, prefix: &str) -> String {
    let clean_prefix = prefix.trim_start_matches('/');
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <Name>parqscope</Name>",
    );
    xml.push_str(&format!(
        "<Prefix>{}</Prefix><IsTruncated>false</IsTruncated>",
        escape_xml(clean_prefix)
    ));
    let mut count = 0usize;
    for (rel, f) in files {
        if !clean_prefix.is_empty() && !rel.starts_with(clean_prefix) {
            continue;
        }
        count += 1;
        xml.push_str(&format!(
            "<Contents><Key>{}</Key><LastModified>1970-01-01T00:00:00.000Z</LastModified><Size>{}</Size><ETag>&quot;{}&quot;</ETag><StorageClass>STANDARD</StorageClass></Contents>",
            escape_xml(rel),
            f.file_size,
            escape_xml(&f.etag)
        ));
    }
    xml.push_str(&format!("<KeyCount>{count}</KeyCount></ListBucketResult>"));
    xml
}

fn escape_xml(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn stream_single_range(
    path: PathBuf,
    range: ByteRange,
    profile: NetworkProfile,
    tracker: InFlightTracker,
) -> BoxBody {
    let stream = futures_util::stream::unfold(
        SingleRangeState::Open {
            path,
            offset: range.start,
            remaining: range.len(),
            profile,
            tracker: Some(tracker),
        },
        |state| async move {
            match state {
                SingleRangeState::Done => None,
                SingleRangeState::Open {
                    path,
                    offset,
                    remaining,
                    profile,
                    mut tracker,
                } => {
                    if remaining == 0 {
                        if let Some(mut t) = tracker.take() {
                            t.finish();
                        }
                        return None;
                    }
                    let mut file = match tokio::fs::File::open(&path).await {
                        Ok(f) => f,
                        Err(e) => return Some((Err(e), SingleRangeState::Done)),
                    };
                    if let Err(e) = file.seek(std::io::SeekFrom::Start(offset)).await {
                        return Some((Err(e), SingleRangeState::Done));
                    }
                    read_next_chunk(file, remaining, profile, tracker).await
                }
                SingleRangeState::Reading {
                    file,
                    remaining,
                    profile,
                    tracker,
                } => read_next_chunk(file, remaining, profile, tracker).await,
            }
        },
    );
    StreamBody::new(FrameStream(Box::pin(stream))).boxed_unsync()
}

enum SingleRangeState {
    Open {
        path: PathBuf,
        offset: u64,
        remaining: u64,
        profile: NetworkProfile,
        tracker: Option<InFlightTracker>,
    },
    Reading {
        file: tokio::fs::File,
        remaining: u64,
        profile: NetworkProfile,
        tracker: Option<InFlightTracker>,
    },
    Done,
}

async fn read_next_chunk(
    mut file: tokio::fs::File,
    remaining: u64,
    profile: NetworkProfile,
    mut tracker: Option<InFlightTracker>,
) -> Option<(std::io::Result<Bytes>, SingleRangeState)> {
    if remaining == 0 {
        if let Some(mut t) = tracker.take() {
            t.finish();
        }
        return None;
    }
    let to_read =
        usize::try_from(remaining.min(STREAM_CHUNK_BYTES as u64)).unwrap_or(STREAM_CHUNK_BYTES);
    let mut buf = vec![0_u8; to_read];
    match file.read(&mut buf).await {
        Ok(0) => {
            if let Some(mut t) = tracker.take() {
                t.finish();
            }
            None
        }
        Ok(n) => {
            buf.truncate(n);
            if let Some(delay) = chunk_transfer_delay(&profile, n) {
                tokio::time::sleep(delay).await;
            }
            if let Some(t) = tracker.as_mut() {
                t.add_delivered(n as u64);
            }
            let next_rem = remaining.saturating_sub(n as u64);
            if next_rem == 0 {
                if let Some(mut t) = tracker.take() {
                    t.finish();
                }
                Some((Ok(Bytes::from(buf)), SingleRangeState::Done))
            } else {
                Some((
                    Ok(Bytes::from(buf)),
                    SingleRangeState::Reading {
                        file,
                        remaining: next_rem,
                        profile,
                        tracker,
                    },
                ))
            }
        }
        Err(e) => Some((Err(e), SingleRangeState::Done)),
    }
}

enum MultiRangeState {
    Init {
        path: PathBuf,
        file_size: u64,
        ranges: Vec<ByteRange>,
        profile: NetworkProfile,
        tracker: Option<InFlightTracker>,
    },
    PartHeader {
        file: tokio::fs::File,
        file_size: u64,
        ranges: Vec<ByteRange>,
        idx: usize,
        profile: NetworkProfile,
        tracker: Option<InFlightTracker>,
    },
    PartBody {
        file: tokio::fs::File,
        file_size: u64,
        ranges: Vec<ByteRange>,
        idx: usize,
        remaining: u64,
        profile: NetworkProfile,
        tracker: Option<InFlightTracker>,
    },
    Done,
}

fn stream_multi_range(
    path: PathBuf,
    file_size: u64,
    ranges: Vec<ByteRange>,
    profile: NetworkProfile,
    tracker: InFlightTracker,
) -> BoxBody {
    let init = MultiRangeState::Init {
        path,
        file_size,
        ranges,
        profile,
        tracker: Some(tracker),
    };
    let stream = futures_util::stream::unfold(init, step_multi_range);
    StreamBody::new(FrameStream(Box::pin(stream))).boxed_unsync()
}

async fn step_multi_range(
    state: MultiRangeState,
) -> Option<(std::io::Result<Bytes>, MultiRangeState)> {
    match state {
        MultiRangeState::Done => None,
        MultiRangeState::Init {
            path,
            file_size,
            ranges,
            profile,
            mut tracker,
        } => {
            if ranges.is_empty() {
                if let Some(mut t) = tracker.take() {
                    t.finish();
                }
                let closing = format!("\r\n--{MULTIPART_BOUNDARY}--\r\n");
                return Some((Ok(Bytes::from(closing)), MultiRangeState::Done));
            }
            let file = match tokio::fs::File::open(&path).await {
                Ok(f) => f,
                Err(e) => return Some((Err(e), MultiRangeState::Done)),
            };
            step_multi_part_header(file, file_size, ranges, 0, profile, tracker).await
        }
        MultiRangeState::PartHeader {
            file,
            file_size,
            ranges,
            idx,
            profile,
            tracker,
        } => step_multi_part_header(file, file_size, ranges, idx, profile, tracker).await,
        MultiRangeState::PartBody {
            mut file,
            file_size,
            ranges,
            idx,
            remaining,
            profile,
            mut tracker,
        } => {
            if remaining == 0 {
                return step_multi_part_header(file, file_size, ranges, idx + 1, profile, tracker)
                    .await;
            }
            let to_read = usize::try_from(remaining.min(STREAM_CHUNK_BYTES as u64))
                .unwrap_or(STREAM_CHUNK_BYTES);
            let mut buf = vec![0_u8; to_read];
            match file.read(&mut buf).await {
                Ok(0) => {
                    if let Some(mut t) = tracker.take() {
                        t.finish();
                    }
                    let closing = format!("\r\n--{MULTIPART_BOUNDARY}--\r\n");
                    Some((Ok(Bytes::from(closing)), MultiRangeState::Done))
                }
                Ok(n) => {
                    buf.truncate(n);
                    if let Some(delay) = chunk_transfer_delay(&profile, n) {
                        tokio::time::sleep(delay).await;
                    }
                    if let Some(t) = tracker.as_mut() {
                        t.add_delivered(n as u64);
                    }
                    let next_rem = remaining.saturating_sub(n as u64);
                    let next_state = if next_rem == 0 {
                        MultiRangeState::PartHeader {
                            file,
                            file_size,
                            ranges,
                            idx: idx + 1,
                            profile,
                            tracker,
                        }
                    } else {
                        MultiRangeState::PartBody {
                            file,
                            file_size,
                            ranges,
                            idx,
                            remaining: next_rem,
                            profile,
                            tracker,
                        }
                    };
                    Some((Ok(Bytes::from(buf)), next_state))
                }
                Err(e) => Some((Err(e), MultiRangeState::Done)),
            }
        }
    }
}

async fn step_multi_part_header(
    mut file: tokio::fs::File,
    file_size: u64,
    ranges: Vec<ByteRange>,
    idx: usize,
    profile: NetworkProfile,
    mut tracker: Option<InFlightTracker>,
) -> Option<(std::io::Result<Bytes>, MultiRangeState)> {
    if idx >= ranges.len() {
        if let Some(mut t) = tracker.take() {
            t.finish();
        }
        let closing = format!("\r\n--{MULTIPART_BOUNDARY}--\r\n");
        return Some((Ok(Bytes::from(closing)), MultiRangeState::Done));
    }
    let r = ranges[idx];
    if let Err(e) = file.seek(std::io::SeekFrom::Start(r.start)).await {
        return Some((Err(e), MultiRangeState::Done));
    }
    let part_header = format!(
        "\r\n--{MULTIPART_BOUNDARY}\r\nContent-Type: application/vnd.apache.parquet\r\nContent-Range: bytes {}-{}/{}\r\n\r\n",
        r.start,
        r.end.saturating_sub(1),
        file_size
    );
    Some((
        Ok(Bytes::from(part_header)),
        MultiRangeState::PartBody {
            file,
            file_size,
            ranges,
            idx,
            remaining: r.len(),
            profile,
            tracker,
        },
    ))
}

struct FrameStream(Pin<Box<dyn Stream<Item = std::io::Result<Bytes>> + Send>>);

impl Stream for FrameStream {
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

#[allow(clippy::too_many_arguments)]
fn record_instant(
    recorder: &TraceRecorder,
    seq: u64,
    connection_id: u64,
    method: String,
    path: String,
    status: u16,
    range_header: Option<String>,
    ranges: Vec<ByteRange>,
    requested_bytes: u64,
    delivered_bytes: u64,
    t_start_us: u64,
    started_at: Instant,
    user_agent: Option<String>,
) {
    let duration_us = u64::try_from(started_at.elapsed().as_micros()).unwrap_or(u64::MAX);
    recorder.record(HttpRequestEvent {
        seq,
        connection_id,
        method,
        path,
        status,
        range_header,
        ranges,
        requested_bytes,
        delivered_bytes,
        aborted: false,
        t_start_us,
        ttfb_us: duration_us,
        duration_us,
        user_agent,
    });
}

fn empty_body() -> BoxBody {
    Full::new(Bytes::new())
        .map_err(|never| match never {})
        .boxed_unsync()
}

fn simple_response(
    status: StatusCode,
    content_type: &str,
    body: Bytes,
    extra: Option<(&str, &str)>,
) -> Response<BoxBody> {
    let mut b = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CONTENT_LENGTH, body.len().to_string());
    if let Some((k, v)) = extra {
        b = b.header(k, v);
    }
    b.body(
        Full::new(body)
            .map_err(|never| match never {})
            .boxed_unsync(),
    )
    .unwrap_or_else(|_| fallback_500())
}

fn fallback_500() -> Response<BoxBody> {
    let mut resp = Response::new(empty_body());
    *resp.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
    resp
}
