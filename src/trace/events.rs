//! Raw HTTP request trace events and metadata structures.

use serde::{Deserialize, Serialize};

/// Half-open byte interval `[start, end)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ByteRange {
    /// Inclusive start byte offset.
    pub start: u64,
    /// Exclusive end byte offset.
    pub end: u64,
}

impl ByteRange {
    /// Creates a new half-open byte range `[start, end)`.
    pub const fn new(start: u64, end: u64) -> Self {
        Self { start, end }
    }

    /// Number of bytes covered by this interval.
    pub const fn len(self) -> u64 {
        self.end.saturating_sub(self.start)
    }

    /// Returns true if the interval is empty (`end <= start`).
    pub const fn is_empty(self) -> bool {
        self.end <= self.start
    }
}

/// Recorded HTTP request made by a query engine against a traced Parquet file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpRequestEvent {
    /// 1-based monotonic request sequence number.
    pub seq: u64,
    /// Monotonic TCP connection identifier (same ID indicates HTTP keep-alive reuse).
    pub connection_id: u64,
    /// HTTP method (`GET`, `HEAD`, etc.).
    pub method: String,
    /// Logical file path requested (relative to dataset root).
    pub path: String,
    /// HTTP status code returned (`200`, `206`, `404`, `416`, etc.).
    pub status: u16,
    /// Raw `Range` header string sent by the client, if present.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub range_header: Option<String>,
    /// Resolved half-open byte ranges served for this request.
    pub ranges: Vec<ByteRange>,
    /// Total bytes requested across all resolved ranges (0 for `HEAD`).
    pub requested_bytes: u64,
    /// Actual bytes delivered to the client before EOF or client abort.
    pub delivered_bytes: u64,
    /// True if the client disconnected before receiving all requested bytes.
    pub aborted: bool,
    /// Request arrival timestamp in microseconds since trace start.
    pub t_start_us: u64,
    /// Time to first response byte in microseconds.
    pub ttfb_us: u64,
    /// Total request duration in microseconds.
    pub duration_us: u64,
    /// Client `User-Agent` header, if present.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_agent: Option<String>,
}

/// Host and tool environment snapshot recorded inside a trace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunEnvironment {
    /// Operating system name (`std::env::consts::OS`).
    pub os: String,
    /// CPU architecture (`std::env::consts::ARCH`).
    pub arch: String,
    /// Available logical CPU parallelism.
    pub cpu_count: usize,
    /// Version of `parqscope` that generated the trace.
    pub parqscope_version: String,
    /// Unix epoch timestamp (UTC seconds) when the trace ran.
    pub timestamp_utc_secs: u64,
}

impl RunEnvironment {
    /// Captures the current host environment.
    pub fn current() -> Self {
        let cpu_count = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        let timestamp_utc_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        Self {
            os: std::env::consts::OS.to_string(),
            arch: std::env::consts::ARCH.to_string(),
            cpu_count,
            parqscope_version: env!("CARGO_PKG_VERSION").to_string(),
            timestamp_utc_secs,
        }
    }
}

/// Metadata describing the query engine execution that produced a trace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineMetadata {
    /// Short engine identifier (e.g. `duckdb`, `polars`, `datafusion`, `pyarrow`, `spark`, `trino`, `custom`).
    pub name: String,
    /// Detected engine version string, if available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Command invocation summary (sanitized), if applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    /// Number of logical output rows returned by the query, if captured.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result_rows: Option<u64>,
    /// Canonical SHA-256 checksum of query results for cross-engine parity verification.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result_sha256: Option<String>,
    /// Process exit code (0 on success).
    pub exit_code: i32,
    /// End-to-end engine wall-clock runtime in milliseconds.
    pub wall_time_ms: u64,
}

/// Simulated or observed network profile applied by the HTTP Range server.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NetworkProfile {
    /// Profile name (`local`, `s3-same-region`, `s3-cross-region`, `wan`, `custom`).
    pub name: String,
    /// Per-request simulated RTT latency in milliseconds.
    pub latency_ms: u64,
    /// Optional bandwidth ceiling in megabits per second.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bandwidth_mbps: Option<f64>,
}

impl Default for NetworkProfile {
    fn default() -> Self {
        Self::local()
    }
}

impl NetworkProfile {
    /// Zero-delay loopback profile.
    pub fn local() -> Self {
        Self {
            name: "local".into(),
            latency_ms: 0,
            bandwidth_mbps: None,
        }
    }

    /// Parses a named network profile preset (`local`, `s3-same-region`, `s3-cross-region`, `wan`).
    pub fn from_preset(preset: &str) -> crate::Result<Self> {
        match preset.trim().to_ascii_lowercase().as_str() {
            "local" | "none" => Ok(Self::local()),
            "s3-same-region" | "s3" => Ok(Self {
                name: "s3-same-region".into(),
                latency_ms: 18,
                bandwidth_mbps: Some(1000.0),
            }),
            "s3-cross-region" => Ok(Self {
                name: "s3-cross-region".into(),
                latency_ms: 75,
                bandwidth_mbps: Some(400.0),
            }),
            "wan" => Ok(Self {
                name: "wan".into(),
                latency_ms: 120,
                bandwidth_mbps: Some(100.0),
            }),
            other => Err(crate::Error::Config(format!(
                "unknown network profile `{other}` (expected: local, s3-same-region, s3-cross-region, wan)"
            ))),
        }
    }
}
