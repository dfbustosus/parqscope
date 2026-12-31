//! Ephemeral loopback HTTP/1.1 Range server for tracing Parquet I/O.

pub mod handler;
pub mod range;
pub mod recorder;
pub mod throttle;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, oneshot, Semaphore};

use crate::error::{Error, Result};
use crate::parquet_map::{decode_parquet_file, ParquetFileMap};
use crate::server::handler::{handle_request, ServedFile, ServerState};
use crate::server::recorder::TraceRecorder;
use crate::trace::events::{HttpRequestEvent, NetworkProfile};

/// Maximum concurrent HTTP connections accepted by a [`ParquetServer`].
pub const MAX_CONCURRENT_CONNECTIONS: usize = 128;

/// Maximum directory recursion depth permitted when walking dataset directories.
pub const MAX_WALK_DEPTH: usize = 32;

/// Running loopback HTTP Range server handle.
pub struct ParquetServer {
    addr: SocketAddr,
    state: Arc<ServerState>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join_handle: Option<tokio::task::JoinHandle<()>>,
}

impl ParquetServer {
    /// Binds an ephemeral `127.0.0.1:0` Range server serving a single file or a
    /// directory tree of `.parquet` files.
    pub async fn bind_path(path: &Path, net_profile: NetworkProfile) -> Result<Self> {
        let files = collect_served_files(path)?;
        if files.is_empty() {
            return Err(Error::InvalidPath(path.to_path_buf()));
        }
        Self::bind_files(files, net_profile, 0).await
    }

    /// Binds a Range server on `127.0.0.1:<port>` (`port = 0` chooses an ephemeral port).
    pub async fn bind_path_on_port(
        path: &Path,
        net_profile: NetworkProfile,
        port: u16,
    ) -> Result<Self> {
        let files = collect_served_files(path)?;
        if files.is_empty() {
            return Err(Error::InvalidPath(path.to_path_buf()));
        }
        Self::bind_files(files, net_profile, port).await
    }

    async fn bind_files(
        files: BTreeMap<String, ServedFile>,
        net_profile: NetworkProfile,
        port: u16,
    ) -> Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", port)).await?;
        let addr = listener.local_addr()?;
        let recorder = TraceRecorder::new();
        let state = Arc::new(ServerState {
            files,
            recorder,
            net_profile,
        });

        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let state_loop = Arc::clone(&state);
        let conn_limit = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));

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
                    accept = listener.accept() => {
                        let Ok((stream, _peer)) = accept else {
                            continue;
                        };
                        let conn_id = state_loop.recorder.next_connection_id();
                        let state_conn = Arc::clone(&state_loop);
                        tokio::spawn(async move {
                            let _permit = permit;
                            let io = TokioIo::new(stream);
                            let svc = service_fn(move |req| {
                                handle_request(req, Arc::clone(&state_conn), conn_id)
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

    /// Bound loopback socket address (`127.0.0.1:<port>`).
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Base HTTP URL (`http://127.0.0.1:<port>`).
    pub fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// URL of the primary (first) served Parquet file.
    pub fn primary_url(&self) -> String {
        let rel = self
            .state
            .files
            .values()
            .find(|f| f.map.is_some())
            .map(|f| f.rel_path.as_str())
            .or_else(|| self.state.files.keys().next().map(String::as_str))
            .unwrap_or("");
        format!("{}/data/{rel}", self.base_url())
    }

    /// URL of a specific relative file path served by this server.
    pub fn file_url(&self, rel_path: &str) -> String {
        format!("{}/data/{rel_path}", self.base_url())
    }

    /// All decoded [`ParquetFileMap`]s registered in this server.
    pub fn file_maps(&self) -> Vec<ParquetFileMap> {
        self.state
            .files
            .values()
            .filter_map(|f| f.map.clone())
            .collect()
    }

    /// Snapshot of all HTTP request events recorded so far.
    pub fn snapshot_events(&self) -> Vec<HttpRequestEvent> {
        self.state.recorder.snapshot()
    }

    /// Clears recorded events (for resetting after warmup runs).
    pub fn clear_events(&self) {
        self.state.recorder.clear();
    }

    /// Subscribes to live HTTP request events as they complete.
    pub fn subscribe(&self) -> broadcast::Receiver<HttpRequestEvent> {
        self.state.recorder.subscribe()
    }

    /// Network profile currently enforced by this server.
    pub fn net_profile(&self) -> &NetworkProfile {
        &self.state.net_profile
    }

    /// Gracefully stops accepting new connections and returns all recorded events.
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

impl Drop for ParquetServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

fn collect_served_files(path: &Path) -> Result<BTreeMap<String, ServedFile>> {
    let mut out = BTreeMap::new();
    if path.is_file() {
        let mut map = decode_parquet_file(path)?;
        let rel = map.file_name.clone();
        map.file_name = rel.clone();
        let etag = map.sha256[..16.min(map.sha256.len())].to_string();
        let file_size = map.file_size;
        out.insert(
            rel.clone(),
            ServedFile {
                rel_path: rel,
                disk_path: path.to_path_buf(),
                file_size,
                etag,
                map: Some(map),
            },
        );
        return Ok(out);
    }

    if path.is_dir() {
        let mut found = Vec::new();
        walk_dataset_files(path, path, 0, &mut found)?;
        found.sort();
        for (rel, disk_path, is_parquet) in found {
            if is_parquet {
                let mut map = decode_parquet_file(&disk_path)?;
                map.file_name = rel.clone();
                let etag = map.sha256[..16.min(map.sha256.len())].to_string();
                let file_size = map.file_size;
                out.insert(
                    rel.clone(),
                    ServedFile {
                        rel_path: rel,
                        disk_path,
                        file_size,
                        etag,
                        map: Some(map),
                    },
                );
            } else {
                let file_size = std::fs::metadata(&disk_path)?.len();
                let etag = format!("meta-{file_size:x}");
                out.insert(
                    rel.clone(),
                    ServedFile {
                        rel_path: rel,
                        disk_path,
                        file_size,
                        etag,
                        map: None,
                    },
                );
            }
        }
        return Ok(out);
    }

    Err(Error::InvalidPath(path.to_path_buf()))
}

fn is_lakehouse_metadata_file(path: &Path) -> bool {
    let fname = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    if fname == "_last_checkpoint" || fname == "version-hint.text" {
        return true;
    }
    matches!(
        path.extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase)
            .as_deref(),
        Some("json" | "avro" | "crc")
    )
}

pub(crate) fn walk_dataset_files(
    root: &Path,
    dir: &Path,
    depth: usize,
    out: &mut Vec<(String, PathBuf, bool)>,
) -> Result<()> {
    if depth > MAX_WALK_DEPTH {
        return Ok(());
    }
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let p = entry.path();
        if p.is_dir() {
            walk_dataset_files(root, &p, depth + 1, out)?;
        } else {
            let is_parquet = p.extension().and_then(|e| e.to_str()).is_some_and(|e| {
                e.eq_ignore_ascii_case("parquet") || e.eq_ignore_ascii_case("parq")
            });
            if is_parquet || is_lakehouse_metadata_file(&p) {
                let rel = p
                    .strip_prefix(root)
                    .unwrap_or(&p)
                    .to_string_lossy()
                    .replace('\\', "/");
                out.push((rel, p, is_parquet));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};

    use super::*;
    use crate::synth::{generate_parquet, SynthConfig, SynthLayout};
    use crate::trace::{decode_share_token, encode_share_token, EngineMetadata, TraceReport};

    fn write_test_parquet(path: &Path) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("event_date", DataType::Int64, false),
            Field::new("region", DataType::Utf8, false),
            Field::new("amount", DataType::Int64, false),
        ]));
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(500))
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let file = std::fs::File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props)).unwrap();
        let dates: Vec<i64> = (0..2000).map(|i| 20250101 + (i / 100)).collect();
        let regions: Vec<&str> = (0..2000)
            .map(|i| match i % 4 {
                0 => "us-east",
                1 => "us-west",
                2 => "eu-west",
                _ => "ap-south",
            })
            .collect();
        let amounts: Vec<i64> = (0..2000).map(|i| (i * 17) % 1000).collect();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(dates)),
                Arc::new(StringArray::from(regions)),
                Arc::new(Int64Array::from(amounts)),
            ],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    #[tokio::test]
    async fn serves_ranges_records_events_and_conserves_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let pq_path = dir.path().join("sales.parquet");
        write_test_parquet(&pq_path);

        let server = ParquetServer::bind_path(&pq_path, NetworkProfile::local())
            .await
            .unwrap();
        let url = server.primary_url();
        let maps = server.file_maps();
        assert_eq!(maps.len(), 1);
        let file_size = maps[0].file_size;

        let client = reqwest::Client::new();
        // 1. HEAD
        let head = client.head(&url).send().await.unwrap();
        assert_eq!(head.status(), 200);
        assert_eq!(
            head.headers()
                .get("accept-ranges")
                .unwrap()
                .to_str()
                .unwrap(),
            "bytes"
        );
        assert!(
            head.headers().get("last-modified").is_some(),
            "Hadoop S3A requires Last-Modified on HEAD"
        );
        // 2. Suffix range for trailing 8 bytes
        let tail = client
            .get(&url)
            .header("Range", "bytes=-8")
            .send()
            .await
            .unwrap();
        assert_eq!(tail.status(), 206);
        let tail_bytes = tail.bytes().await.unwrap();
        assert_eq!(&tail_bytes[4..8], b"PAR1");
        // 3. Footer + first column chunk (intentionally overlapping with tail)
        let r2 = client
            .get(&url)
            .header(
                "Range",
                format!("bytes={}-{}", maps[0].footer_offset, file_size - 1),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(r2.status(), 206);
        let _ = r2.bytes().await.unwrap();
        // 4. First chunk
        let chunk0 = &maps[0].chunks[0];
        let r3 = client
            .get(&url)
            .header(
                "Range",
                format!("bytes={}-{}", chunk0.start_offset, chunk0.end_offset - 1),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(r3.status(), 206);
        let _ = r3.bytes().await.unwrap();
        // 5. Out-of-bounds 416
        let r4 = client
            .get(&url)
            .header(
                "Range",
                format!("bytes={}-{}", file_size + 10, file_size + 20),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(r4.status(), 416);
        // 6. S3 ListObjectsV2
        let list = client
            .get(format!("{}/?list-type=2", server.base_url()))
            .send()
            .await
            .unwrap();
        assert_eq!(list.status(), 200);
        let xml = list.text().await.unwrap();
        assert!(xml.contains("<Key>sales.parquet</Key>"));

        let events = server.shutdown().await;
        assert_eq!(events.len(), 6);
        assert!(events[5].path.contains("list-type=2"));

        let report = TraceReport::build(
            Some("test".into()),
            Some("SELECT * FROM data WHERE event_date = 20250101".into()),
            NetworkProfile::local(),
            EngineMetadata {
                name: "test-client".into(),
                version: Some("1.0".into()),
                command: None,
                result_rows: Some(100),
                result_sha256: None,
                exit_code: 0,
                wall_time_ms: 5,
            },
            maps,
            events,
        );

        // Byte conservation check!
        assert_eq!(
            report.analysis.category_breakdown.total(),
            report.analysis.total_bytes_downloaded
        );
        assert_eq!(report.analysis.overlap_bytes, 8);
        assert_eq!(report.analysis.row_groups_touched, 1);
        assert_eq!(report.analysis.total_row_groups, 4);

        // Share token roundtrip check!
        let token = encode_share_token(&report).unwrap();
        let decoded = decode_share_token(&token).unwrap();
        assert_eq!(decoded.trace_id, report.trace_id);
        assert_eq!(
            decoded.analysis.total_bytes_downloaded,
            report.analysis.total_bytes_downloaded
        );
    }

    #[tokio::test]
    async fn streams_large_multipart_byteranges_across_multiple_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let pq = dir.path().join("multi.parquet");
        generate_parquet(
            &pq,
            &SynthConfig {
                rows: 16_384,
                row_group_rows: 4_096,
                layout: SynthLayout::Sorted,
                ..Default::default()
            },
        )
        .unwrap();
        let disk_bytes = std::fs::read(&pq).unwrap();
        assert!(
            disk_bytes.len() > 150_000,
            "test file must span >2 stream chunks"
        );

        let server = ParquetServer::bind_path(&pq, NetworkProfile::local())
            .await
            .unwrap();
        let client = reqwest::Client::new();
        let resp = client
            .get(server.primary_url())
            .header("Range", "bytes=0-3, 4-149999")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 206);
        let ct = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(ct.starts_with("multipart/byteranges; boundary="));
        let body = resp.bytes().await.unwrap();
        assert!(body.windows(4).any(|w| w == b"PAR1"));
        assert!(body.len() > 150_000);

        let events = server.shutdown().await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].delivered_bytes, 150_000);
        assert!(!events[0].aborted);
        assert_eq!(events[0].ranges.len(), 2);
    }

    #[tokio::test]
    async fn serves_and_analyzes_hive_partitioned_directory() {
        let dir = tempfile::tempdir().unwrap();
        let p1 = dir.path().join("year=2025/month=01/part-0.parquet");
        let p2 = dir.path().join("year=2025/month=02/part-0.parquet");
        generate_parquet(
            &p1,
            &SynthConfig {
                rows: 1_000,
                row_group_rows: 500,
                layout: SynthLayout::Sorted,
                ..Default::default()
            },
        )
        .unwrap();
        generate_parquet(
            &p2,
            &SynthConfig {
                rows: 1_000,
                row_group_rows: 500,
                layout: SynthLayout::Shuffled,
                ..Default::default()
            },
        )
        .unwrap();

        let server = ParquetServer::bind_path(dir.path(), NetworkProfile::local())
            .await
            .unwrap();
        let maps = server.file_maps();
        assert_eq!(maps.len(), 2);

        let client = reqwest::Client::new();
        let list_xml = client
            .get(format!("{}/?list-type=2", server.base_url()))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(list_xml.contains("year=2025/month=01/part-0.parquet"));
        assert!(list_xml.contains("year=2025/month=02/part-0.parquet"));
        assert!(
            list_xml.contains("<LastModified>"),
            "Hadoop S3A listing requires LastModified on each object"
        );
        let list_v1 = client
            .get(format!(
                "{}/parqscope/?prefix=year=2025/month=01/",
                server.base_url()
            ))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(list_v1.contains("year=2025/month=01/part-0.parquet"));
        assert!(!list_v1.contains("year=2025/month=02/part-0.parquet"));

        for m in &maps {
            let url = format!("{}/data/{}", server.base_url(), m.file_name);
            let r = client
                .get(&url)
                .header(
                    "Range",
                    format!("bytes={}-{}", m.footer_offset, m.file_size - 1),
                )
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), 206);
            let _ = r.bytes().await.unwrap();
        }

        let events = server.shutdown().await;
        let report = TraceReport::build(
            Some("hive-dir".into()),
            None,
            NetworkProfile::local(),
            EngineMetadata {
                name: "test".into(),
                version: None,
                command: None,
                result_rows: None,
                result_sha256: None,
                exit_code: 0,
                wall_time_ms: 1,
            },
            maps,
            events,
        );
        assert_eq!(report.analysis.files.len(), 2);
        assert_eq!(
            report.analysis.category_breakdown.total(),
            report.analysis.total_bytes_downloaded
        );
        assert!(report.analysis.category_breakdown.footer_bytes > 0);
        let lh = report.analysis.lakehouse.as_ref().unwrap();
        assert_eq!(lh.format, crate::analyze::LakehouseFormat::HivePartitioned);
        assert_eq!(lh.data_files_total, 2);
        assert_eq!(lh.data_files_touched, 2);
    }

    #[tokio::test]
    async fn serves_and_attributes_iceberg_metadata_manifests_and_delete_files() {
        let dir = tempfile::tempdir().unwrap();
        let meta_dir = dir.path().join("metadata");
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&meta_dir).unwrap();
        std::fs::create_dir_all(&data_dir).unwrap();

        std::fs::write(
            meta_dir.join("v1.metadata.json"),
            br#"{"format-version":2}"#,
        )
        .unwrap();
        std::fs::write(
            meta_dir.join("snap-1-manifest.avro"),
            vec![0x4f, 0x62, 0x6a, 0x01, 0x00],
        )
        .unwrap();
        std::fs::write(
            meta_dir.join("abc-m0.avro"),
            vec![0x4f, 0x62, 0x6a, 0x01, 0x01],
        )
        .unwrap();

        let p_data1 = data_dir.join("part-000.parquet");
        let p_data2 = data_dir.join("part-001.parquet");
        let p_del = data_dir.join("0001-pos-deletes.parquet");
        for p in [&p_data1, &p_data2, &p_del] {
            generate_parquet(
                p,
                &SynthConfig {
                    rows: 500,
                    row_group_rows: 250,
                    layout: SynthLayout::Sorted,
                    ..Default::default()
                },
            )
            .unwrap();
        }

        let server = ParquetServer::bind_path(dir.path(), NetworkProfile::local())
            .await
            .unwrap();
        let maps = server.file_maps();
        assert_eq!(maps.len(), 3);

        let client = reqwest::Client::new();
        for meta in [
            "metadata/v1.metadata.json",
            "metadata/snap-1-manifest.avro",
            "metadata/abc-m0.avro",
        ] {
            let resp = client.get(server.file_url(meta)).send().await.unwrap();
            assert_eq!(resp.status(), 200);
            let _ = resp.bytes().await.unwrap();
        }
        // Only touch part-000.parquet (part-001.parquet is pruned -> 50% file pruning!) + delete file.
        for pq in ["data/part-000.parquet", "data/0001-pos-deletes.parquet"] {
            let r = client
                .get(server.file_url(pq))
                .header("Range", "bytes=-64")
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), 206);
            let _ = r.bytes().await.unwrap();
        }

        let events = server.shutdown().await;
        let report = TraceReport::build(
            Some("iceberg-table".into()),
            None,
            NetworkProfile::local(),
            EngineMetadata {
                name: "test".into(),
                version: None,
                command: None,
                result_rows: None,
                result_sha256: None,
                exit_code: 0,
                wall_time_ms: 2,
            },
            maps,
            events,
        );
        let lh = report.analysis.lakehouse.as_ref().unwrap();
        assert_eq!(lh.format, crate::analyze::LakehouseFormat::Iceberg);
        assert_eq!(lh.data_files_total, 2);
        assert_eq!(lh.data_files_touched, 1);
        assert!((lh.file_pruning_pct - 50.0).abs() < 0.01);
        assert_eq!(lh.metadata_request_count, 3);
        assert_eq!(lh.delete_file_request_count, 1);
        assert!(
            report
                .analysis
                .diagnostics
                .iter()
                .any(|d| d.code == "EXCESSIVE_METADATA_IO"),
            "should fire EXCESSIVE_METADATA_IO when 3/5 requests are metadata"
        );
        assert!(
            report
                .analysis
                .diagnostics
                .iter()
                .any(|d| d.code == "ICEBERG_DELETE_AMPLIFICATION"),
            "should fire ICEBERG_DELETE_AMPLIFICATION when delete bytes >= 20%"
        );
    }

    #[test]
    fn walk_dataset_files_enforces_max_walk_depth() {
        let dir = tempfile::tempdir().unwrap();
        let mut cursor = dir.path().to_path_buf();
        for i in 0..=(MAX_WALK_DEPTH + 2) {
            cursor.push(format!("d{i}"));
        }
        std::fs::create_dir_all(&cursor).unwrap();
        // File deeper than MAX_WALK_DEPTH must be skipped safely.
        std::fs::write(cursor.join("too_deep.parquet"), b"PAR1PAR1").unwrap();
        // File at root (depth 0) must be discovered.
        std::fs::write(dir.path().join("shallow.parquet"), b"PAR1PAR1").unwrap();

        let mut found = Vec::new();
        walk_dataset_files(dir.path(), dir.path(), 0, &mut found).unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].0, "shallow.parquet");
    }
}
