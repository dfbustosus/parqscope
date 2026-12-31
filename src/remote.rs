//! Remote Parquet access: inspect or trace a public (or presigned) HTTP(S) object
//! without downloading it.
//!
//! [`fetch_remote_map`] reads only the footer and Page Index with HTTP Range requests.
//! [`trace_remote_query`] then runs an engine against a loopback proxy that forwards to
//! that single object, so every engine works unmodified and query strings (which may hold
//! presigned credentials) never reach engine command lines, trace JSON, or share links.

use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use reqwest::header::{CONTENT_RANGE, ETAG, RANGE};
use reqwest::{Client, Response, StatusCode, Url};

use crate::engines::{execute_engine, RunSpec};
use crate::error::{Error, Result};
use crate::parquet_map::{decode_parquet_from_segments, ParquetFileMap, RegionKind};
use crate::proxy::ReverseProxy;
use crate::runner::TraceRunOptions;
use crate::trace::{NetworkProfile, TraceReport};

/// First speculative read; large enough to hold most footers in one request.
const TAIL_BYTES: u64 = 64 * 1024;
/// Largest Thrift footer accepted from a remote object.
const MAX_FOOTER_BYTES: u64 = 64 * 1024 * 1024;
/// Largest Page Index block fetched; bigger indexes fall back to footer-only detail.
const MAX_PAGE_INDEX_BYTES: u64 = 32 * 1024 * 1024;

/// A remote Parquet object addressed by URL.
#[derive(Clone)]
pub struct RemoteParquet {
    url: Url,
    file_name: String,
}

impl std::fmt::Debug for RemoteParquet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteParquet")
            .field("url", &self.display_url())
            .field("file_name", &self.file_name)
            .finish()
    }
}

/// Decoded remote layout plus what it cost to read.
#[derive(Debug, Clone)]
pub struct RemoteMap {
    /// Structural byte map. `sha256` is a footer fingerprint, not a whole-file digest.
    pub map: ParquetFileMap,
    /// Bytes downloaded to decode the layout.
    pub fetched_bytes: u64,
    /// HTTP requests issued to decode the layout.
    pub request_count: usize,
}

impl RemoteParquet {
    /// Parses a CLI target. Returns `Ok(None)` when `target` is not a URL (a local path).
    ///
    /// Accepts `https://` and `http://` URLs, plus public-object shorthands:
    /// `s3://bucket/key`, `gs://bucket/key`, and
    /// `hf://datasets/<owner>/<name>[@revision]/<path>`.
    pub fn parse(target: &str) -> Result<Option<Self>> {
        let Some((scheme, rest)) = target.trim().split_once("://") else {
            return Ok(None);
        };
        let https = match scheme.to_ascii_lowercase().as_str() {
            "http" | "https" => target.trim().to_string(),
            "s3" => {
                let (bucket, key) = split_bucket(target, rest)?;
                if bucket.contains('.') {
                    format!("https://s3.amazonaws.com/{bucket}/{key}")
                } else {
                    format!("https://{bucket}.s3.amazonaws.com/{key}")
                }
            }
            "gs" | "gcs" => {
                let (bucket, key) = split_bucket(target, rest)?;
                format!("https://storage.googleapis.com/{bucket}/{key}")
            }
            "hf" => hugging_face_url(target, rest)?,
            other => {
                return Err(Error::Config(format!(
                    "unsupported URL scheme `{other}://` (expected https, http, s3, gs, or hf)"
                )))
            }
        };
        let url = Url::parse(&https)
            .map_err(|e| Error::Config(format!("invalid URL `{}`: {e}", redact(target))))?;
        if url.host_str().is_none() {
            return Err(Error::Config(format!(
                "URL `{}` has no host",
                redact(target)
            )));
        }
        let segment = url
            .path_segments()
            .and_then(|mut s| s.next_back())
            .unwrap_or("");
        if segment.is_empty() || segment.contains('*') {
            return Err(Error::Config(format!(
                "`{}` must point at a single Parquet file (directories and globs are not supported over HTTP)",
                redact(target)
            )));
        }
        let file_name = local_file_name(segment);
        Ok(Some(Self { url, file_name }))
    }

    /// Clean file name used locally in traces and reports.
    pub fn file_name(&self) -> &str {
        &self.file_name
    }

    /// URL without credentials or query string, safe to print.
    pub fn display_url(&self) -> String {
        redact(self.url.as_str())
    }

    /// Whether the URL carries a query string or user info that must not be echoed.
    pub fn has_secrets(&self) -> bool {
        self.url.query().is_some()
            || !self.url.username().is_empty()
            || self.url.password().is_some()
    }
}

fn split_bucket<'a>(target: &str, rest: &'a str) -> Result<(&'a str, &'a str)> {
    match rest.split_once('/') {
        Some((bucket, key)) if !bucket.is_empty() && !key.is_empty() => Ok((bucket, key)),
        _ => Err(Error::Config(format!(
            "`{target}` must have the form <scheme>://<bucket>/<key>"
        ))),
    }
}

fn hugging_face_url(target: &str, rest: &str) -> Result<String> {
    let parts: Vec<&str> = rest.splitn(4, '/').collect();
    let ["datasets", owner, name, path] = parts[..] else {
        return Err(Error::Config(format!(
            "`{target}` must have the form hf://datasets/<owner>/<name>/<path>"
        )));
    };
    let (name, revision) = name.split_once('@').unwrap_or((name, "main"));
    // `~parquet` is DuckDB's alias for the Hub's auto-converted Parquet branch.
    let revision = match revision {
        "~parquet" => "refs%2Fconvert%2Fparquet",
        other => other,
    };
    Ok(format!(
        "https://huggingface.co/datasets/{owner}/{name}/resolve/{revision}/{path}"
    ))
}

/// Drops the query string, fragment, and user info from a URL-like string.
fn redact(raw: &str) -> String {
    let base = raw.split(['?', '#']).next().unwrap_or(raw);
    match base.split_once("://") {
        Some((scheme, rest)) => {
            let (authority, path) = match rest.find('/') {
                Some(i) => rest.split_at(i),
                None => (rest, ""),
            };
            let host = authority.rsplit('@').next().unwrap_or(authority);
            format!("{scheme}://{host}{path}")
        }
        None => base.to_string(),
    }
}

/// Engines infer the format from the extension, so the local alias always ends in `.parquet`.
fn local_file_name(segment: &str) -> String {
    let mut name: String = segment
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .take(120)
        .collect();
    if !name.to_ascii_lowercase().ends_with(".parquet") {
        name.push_str(".parquet");
    }
    name
}

/// Range reader that accounts for every byte it downloads.
struct RangeFetcher<'a> {
    client: Client,
    remote: &'a RemoteParquet,
    fetched_bytes: u64,
    request_count: usize,
}

struct RangeReply {
    start: u64,
    total: u64,
    etag: Option<String>,
    body: Bytes,
}

impl<'a> RangeFetcher<'a> {
    fn new(remote: &'a RemoteParquet) -> Result<Self> {
        let client = Client::builder()
            .user_agent(concat!("parqscope/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(|e| Error::Http(e.to_string()))?;
        Ok(Self {
            client,
            remote,
            fetched_bytes: 0,
            request_count: 0,
        })
    }

    async fn get(&mut self, range: String, max_bytes: u64) -> Result<RangeReply> {
        self.request_count += 1;
        let resp = self
            .client
            .get(self.remote.url.clone())
            .header(RANGE, range)
            .send()
            .await
            .map_err(|e| self.transport_error(e))?;
        self.check_status(&resp)?;
        let header = |name| {
            resp.headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(ToOwned::to_owned)
        };
        let etag = header(ETAG);
        let (start, total) = header(CONTENT_RANGE)
            .as_deref()
            .and_then(parse_content_range)
            .ok_or_else(|| {
                Error::Http(format!(
                    "{} sent a 206 response without a usable Content-Range header",
                    self.remote.display_url()
                ))
            })?;
        let body = self.read_capped(resp, max_bytes).await?;
        Ok(RangeReply {
            start,
            total,
            etag,
            body,
        })
    }

    async fn read_capped(&mut self, resp: Response, max_bytes: u64) -> Result<Bytes> {
        let mut body = BytesMut::new();
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|e| self.transport_error(e))?;
            self.fetched_bytes += chunk.len() as u64;
            if body.len() as u64 + chunk.len() as u64 > max_bytes {
                return Err(Error::Http(format!(
                    "{} returned more bytes than the requested range",
                    self.remote.display_url()
                )));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body.freeze())
    }

    fn check_status(&self, resp: &Response) -> Result<()> {
        let status = resp.status();
        if status == StatusCode::PARTIAL_CONTENT {
            return Ok(());
        }
        let url = self.remote.display_url();
        let region = resp
            .headers()
            .get("x-amz-bucket-region")
            .and_then(|v| v.to_str().ok());
        Err(Error::Http(match (status, region) {
            (StatusCode::OK, _) => format!(
                "{url} ignores HTTP Range requests, so engines must download the whole file; save it locally and run parqscope on the copy"
            ),
            (StatusCode::NOT_FOUND, _) => format!("{url} was not found (HTTP 404)"),
            (StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN, _) => format!(
                "{url} is missing or not publicly readable (HTTP {}); check the path, pass a presigned URL, or trace your own S3 client with `parqscope proxy`",
                status.as_u16()
            ),
            (s, Some(region)) if s.is_redirection() => format!(
                "bucket is in region {region}; use its regional https URL (https://<bucket>.s3.{region}.amazonaws.com/<key>)"
            ),
            (s, _) => format!("{url} answered HTTP {}", s.as_u16()),
        }))
    }

    /// `reqwest` errors embed the full URL, which may hold presigned credentials.
    fn transport_error(&self, err: reqwest::Error) -> Error {
        let err = err.without_url();
        let mut message = err.to_string();
        let mut source = std::error::Error::source(&err);
        while let Some(cause) = source {
            message = format!("{message}: {cause}");
            source = cause.source();
        }
        Error::Http(format!("{}: {message}", self.remote.display_url()))
    }
}

fn parse_content_range(value: &str) -> Option<(u64, u64)> {
    let (span, total) = value.trim().strip_prefix("bytes ")?.split_once('/')?;
    let (start, _) = span.split_once('-')?;
    Some((start.trim().parse().ok()?, total.trim().parse().ok()?))
}

/// Decodes the layout of a remote Parquet object from its footer and Page Index only.
pub async fn fetch_remote_map(remote: &RemoteParquet) -> Result<RemoteMap> {
    let mut http = RangeFetcher::new(remote)?;
    let tail = http.get(format!("bytes=-{TAIL_BYTES}"), TAIL_BYTES).await?;
    let size = tail.total;
    let trailer = tail
        .body
        .len()
        .checked_sub(8)
        .map(|at| tail.body.slice(at..));
    let Some(trailer) = trailer.filter(|t| t.ends_with(b"PAR1")) else {
        return Err(Error::Http(format!(
            "{} is not a Parquet file (missing PAR1 footer)",
            remote.display_url()
        )));
    };
    let footer_len = u64::from(u32::from_le_bytes([
        trailer[0], trailer[1], trailer[2], trailer[3],
    ])) + 8;
    if footer_len > MAX_FOOTER_BYTES || footer_len > size {
        return Err(Error::Http(format!(
            "{} declares an unsupported {footer_len}-byte footer",
            remote.display_url()
        )));
    }

    let mut captured_from = tail.start;
    let mut segments = vec![(tail.start, tail.body)];
    let footer_start = size - footer_len;
    if footer_start < captured_from {
        fetch_before(&mut http, &mut segments, footer_start, &mut captured_from).await?;
    }
    let decode = |segments: &[(u64, Bytes)]| {
        decode_parquet_from_segments(remote.file_name(), size, tail.etag.as_deref(), segments)
    };
    let mut map = decode(&segments)?;

    let index_start = map
        .regions
        .iter()
        .filter(|r| matches!(r.kind, RegionKind::ColumnIndex | RegionKind::OffsetIndex))
        .map(|r| r.start)
        .min();
    if let Some(start) = index_start {
        if start < captured_from && captured_from - start <= MAX_PAGE_INDEX_BYTES {
            fetch_before(&mut http, &mut segments, start, &mut captured_from).await?;
            map = decode(&segments)?;
        }
    }

    Ok(RemoteMap {
        map,
        fetched_bytes: http.fetched_bytes,
        request_count: http.request_count,
    })
}

/// Fetches `[start, captured_from)` so the captured tail grows backwards without re-reads.
async fn fetch_before(
    http: &mut RangeFetcher<'_>,
    segments: &mut Vec<(u64, Bytes)>,
    start: u64,
    captured_from: &mut u64,
) -> Result<()> {
    let range = format!("bytes={start}-{}", *captured_from - 1);
    let reply = http.get(range, *captured_from - start).await?;
    segments.push((reply.start, reply.body));
    *captured_from = start;
    Ok(())
}

/// Traces a query against a remote Parquet object. `opts.path` and `opts.net_profile` are
/// ignored: the target is `remote`, and latency is the real network's.
///
/// Reading the layout costs a few extra Range requests, which are not part of the trace.
pub async fn trace_remote_query(
    remote: &RemoteParquet,
    opts: &TraceRunOptions,
) -> Result<TraceReport> {
    let RemoteMap { map, .. } = fetch_remote_map(remote).await?;
    let local_path = format!("/data/{}", remote.file_name());
    let proxy = ReverseProxy::bind_object(remote.url.as_str(), &local_path, map.file_size).await?;
    let url = format!("{}{local_path}", proxy.base_url());

    let spec = RunSpec {
        engine: opts.engine,
        query: opts.query.clone(),
        url: url.clone(),
        base_url: proxy.base_url(),
        custom_cmd: opts.custom_cmd.clone(),
        verify_results: opts.verify_results,
        file_map: Some(map.clone()),
        clickhouse_read_method: opts.clickhouse_read_method,
        directory_dataset: false,
        file_urls: vec![url],
    };
    let engine_meta = execute_engine(&spec).await;
    let mut events = proxy.shutdown().await;
    let engine_meta = engine_meta?;

    for event in &mut events {
        if let Some(name) = event.path.strip_prefix("data/") {
            event.path = name.to_string();
        }
    }
    Ok(TraceReport::build(
        opts.label.clone(),
        Some(opts.query.clone()),
        NetworkProfile {
            name: "remote".into(),
            latency_ms: 0,
            bandwidth_mbps: None,
        },
        engine_meta,
        vec![map],
        events,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engines::EngineKind;
    use crate::parquet_map::decode_parquet_file;
    use crate::runner::trace_query;
    use crate::server::ParquetServer;
    use crate::synth::{generate_parquet, SynthConfig, SynthLayout, DEFAULT_DEMO_QUERY};

    fn remote(target: &str) -> RemoteParquet {
        RemoteParquet::parse(target).unwrap().unwrap()
    }

    #[test]
    fn local_paths_are_not_remote() {
        for path in ["data.parquet", "/tmp/a b.parquet", r"C:\data\x.parquet"] {
            assert!(RemoteParquet::parse(path).unwrap().is_none(), "{path}");
        }
    }

    #[test]
    fn expands_public_object_shorthands() {
        for (target, url) in [
            (
                "s3://b/k/x.parquet",
                "https://b.s3.amazonaws.com/k/x.parquet",
            ),
            (
                "s3://b.c/x.parquet",
                "https://s3.amazonaws.com/b.c/x.parquet",
            ),
            (
                "gs://b/x.parquet",
                "https://storage.googleapis.com/b/x.parquet",
            ),
            (
                "hf://datasets/o/n/d/x.parquet",
                "https://huggingface.co/datasets/o/n/resolve/main/d/x.parquet",
            ),
            (
                "hf://datasets/o/n@~parquet/d/x.parquet",
                "https://huggingface.co/datasets/o/n/resolve/refs%2Fconvert%2Fparquet/d/x.parquet",
            ),
        ] {
            assert_eq!(remote(target).url.as_str(), url);
        }
    }

    #[test]
    fn rejects_targets_that_are_not_single_files() {
        for target in [
            "ftp://h/x.parquet",
            "s3://bucket",
            "https://h/dir/",
            "https://h/*.parquet",
            "hf://datasets/o/n",
        ] {
            assert!(RemoteParquet::parse(target).is_err(), "{target}");
        }
    }

    #[test]
    fn credentials_never_reach_display_or_debug_output() {
        let r = remote("https://user:pw@h/d/x.parquet?X-Amz-Signature=sekret");
        assert!(r.has_secrets());
        assert_eq!(r.display_url(), "https://h/d/x.parquet");
        let debug = format!("{r:?}");
        assert!(
            !debug.contains("sekret") && !debug.contains("pw"),
            "{debug}"
        );
        assert_eq!(r.file_name(), "x.parquet");
        assert_eq!(
            remote("https://h/download?id=1").file_name(),
            "download.parquet"
        );
    }

    async fn upstream(rows: usize, row_group_rows: usize) -> (tempfile::TempDir, ParquetServer) {
        let dir = tempfile::tempdir().unwrap();
        generate_parquet(
            &dir.path().join("sales.parquet"),
            &SynthConfig {
                rows,
                row_group_rows,
                layout: SynthLayout::Sorted,
                ..Default::default()
            },
        )
        .unwrap();
        let server =
            ParquetServer::bind_path(&dir.path().join("sales.parquet"), NetworkProfile::local())
                .await
                .unwrap();
        (dir, server)
    }

    #[tokio::test]
    async fn remote_layout_matches_local_decode_without_downloading_the_file() {
        // 400 row groups push the footer and Page Index well past the first 64 KiB tail read.
        let (dir, server) = upstream(40_000, 100).await;
        let local = decode_parquet_file(&dir.path().join("sales.parquet")).unwrap();
        assert!(local.footer_len > TAIL_BYTES);

        let got = fetch_remote_map(&remote(&server.primary_url()))
            .await
            .unwrap();
        assert_eq!(got.map.regions, local.regions);
        assert_eq!(got.map.columns, local.columns);
        let index_start = local
            .regions
            .iter()
            .find(|r| matches!(r.kind, RegionKind::ColumnIndex | RegionKind::OffsetIndex))
            .unwrap()
            .start;
        // Every metadata byte is fetched exactly once and no column data is touched.
        assert_eq!(got.fetched_bytes, local.file_size - index_start);
        assert_eq!(got.request_count, 3);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn remote_trace_measures_the_same_bytes_as_a_local_trace() {
        let (dir, server) = upstream(40_000, 4_000).await;
        let opts = TraceRunOptions {
            path: dir.path().join("sales.parquet"),
            query: DEFAULT_DEMO_QUERY.into(),
            engine: EngineKind::BuiltinProbe,
            custom_cmd: None,
            label: None,
            net_profile: NetworkProfile::local(),
            verify_results: false,
            clickhouse_read_method: None,
        };
        let target = format!("{}?X-Amz-Signature=sekret", server.primary_url());
        let traced = trace_remote_query(&remote(&target), &opts).await.unwrap();
        let local = trace_query(&opts).await.unwrap();
        assert!(traced.analysis.total_bytes_downloaded > 0);
        assert_eq!(
            traced.analysis.total_bytes_downloaded,
            local.analysis.total_bytes_downloaded
        );
        assert_eq!(
            traced.analysis.row_groups_touched,
            local.analysis.row_groups_touched
        );
        let json = serde_json::to_string(&traced).unwrap();
        assert!(!json.contains("sekret"));
        server.shutdown().await;
    }

    #[tokio::test]
    async fn missing_objects_fail_clearly() {
        let (_dir, server) = upstream(100, 100).await;
        let missing = remote(&server.file_url("nope.parquet"));
        let err = fetch_remote_map(&missing).await.unwrap_err().to_string();
        assert!(err.contains("404"), "{err}");
        server.shutdown().await;
    }

    #[tokio::test]
    async fn object_proxy_exposes_one_path_and_answers_head_when_upstream_refuses() {
        let (_dir, server) = upstream(100, 100).await;
        // Upstream answers 404 to HEAD here, like a presigned GET URL answers 403.
        let refused = server.file_url("nope.parquet");
        let proxy = ReverseProxy::bind_object(&refused, "/data/x.parquet", 1234)
            .await
            .unwrap();
        let client = Client::new();
        let head = client
            .head(format!("{}/data/x.parquet", proxy.base_url()))
            .send()
            .await
            .unwrap();
        assert_eq!(head.status(), 200);
        assert_eq!(head.headers()["content-length"], "1234");
        let other = client
            .get(format!("{}/data/sales.parquet", proxy.base_url()))
            .send()
            .await
            .unwrap();
        assert_eq!(other.status(), 404);
        proxy.shutdown().await;
        server.shutdown().await;
    }
}
