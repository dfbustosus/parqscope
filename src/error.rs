//! Unified error types for `parqscope`.

use std::path::PathBuf;
use thiserror::Error;

/// Top-level error type returned by `parqscope` library APIs.
#[derive(Debug, Error)]
pub enum Error {
    /// Filesystem I/O failure.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Parquet metadata decoding or writing failure.
    #[error("Parquet error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),

    /// Arrow array construction error.
    #[error("Arrow error: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),

    /// JSON serialization or deserialization failure.
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    /// Malformed or unsupported HTTP Range header.
    #[error("invalid HTTP Range header: {0}")]
    InvalidRange(String),

    /// HTTP server or proxy transport error.
    #[error("HTTP error: {0}")]
    Http(String),

    /// Query engine discovery or execution failure.
    #[error("engine `{engine}` error: {message}")]
    Engine {
        /// Engine identifier (e.g. `duckdb`, `polars`, `datafusion`).
        engine: String,
        /// Human-readable error detail.
        message: String,
    },

    /// Missing or invalid Parquet path.
    #[error("path not found or invalid: {}", .0.display())]
    InvalidPath(PathBuf),

    /// Invalid CLI flag, SLO expression, or configuration value.
    #[error("invalid configuration: {0}")]
    Config(String),

    /// CI quality/regression gate failed.
    #[error("CI gate failed: {0}")]
    GateFailed(String),
}

impl Error {
    /// Actionable next step for CLI users, when one is known.
    pub fn hint(&self) -> Option<&'static str> {
        match self {
            Self::InvalidPath(_) => Some(
                "check the path, or generate a sample file with `parqscope synth data.parquet --layout sorted`",
            ),
            Self::Engine { .. } => Some(
                "run `parqscope doctor` to see install commands, or retry with `--engine probe`",
            ),
            Self::Config(_) => Some("run `parqscope --help` or `parqscope doctor` for the next step"),
            Self::GateFailed(_) => Some(
                "inspect the failing SLO with `parqscope view trace.json --ui`, then tighten the layout or query",
            ),
            _ => None,
        }
    }
}

/// Convenience result alias used across `parqscope`.
pub type Result<T> = std::result::Result<T, Error>;
