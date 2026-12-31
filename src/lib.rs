#![forbid(unsafe_code)]
#![deny(missing_docs)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

//! `parqscope` — Visualize, compare, and CI-gate what SQL and dataframe engines
//! actually download from Parquet files over HTTP.
//!
//! # Architecture
//! - [`parquet_map`]: Decodes every byte in `[0, file_size)` into typed Parquet regions
//!   (header, dictionary/data pages via `OffsetIndex`, `ColumnIndex`, Bloom filters, footer).
//! - [`server`]: Ephemeral loopback RFC 9110 HTTP/1.1 Range server (`tokio` + `hyper`)
//!   with streaming reads, simulated S3/WAN throttling, and abort-safe byte recording.
//! - [`analyze`]: Exact sweep-line interval union, overlap detection, region attribution,
//!   diagnostic linter, and trace diffing.
//! - [`engines`]: Zero-config engine discovery and execution adapters for DuckDB, Polars,
//!   DataFusion, PyArrow, ClickHouse, Spark, Trino, custom `--cmd`, and a built-in HTTP Range probe.
//! - [`config`]: Zero-dependency `parqscope.toml` defaults and named profile loader.
//! - [`gates`]: Declarative multi-metric CI SLO & baseline regression gate evaluator.
//! - [`remote`]: Inspects and traces public or presigned `https://` Parquet objects in place.
//! - [`report`]: Terminal block-heatmap, dark/light SVG cards, Markdown, PR comments,
//!   offline HTML, JUnit XML, and SARIF 2.1.0 exporters.
//! - [`workload`]: Finds one physical layout for a whole set of weighted queries.
//! - [`prelude`]: Ergonomic re-exports for Rust library embedders and integration tests.

pub mod analyze;
pub mod config;
pub mod doctor;
pub mod engines;
pub mod error;
pub mod gates;
pub mod mcp;
pub mod optimize;
pub mod parquet_map;
pub mod proxy;
pub mod remote;
pub mod report;
pub mod runner;
pub mod server;
pub mod synth;
pub mod trace;
pub mod ui;
pub mod workload;

#[cfg(feature = "cli")]
pub mod cli;
#[cfg(feature = "cli")]
pub mod tui;

pub use error::{Error, Result};

/// Convenient re-exports for library embedders and `cargo test` SLO assertions.
pub mod prelude {
    pub use crate::config::ParqscopeConfig;
    pub use crate::engines::EngineKind;
    pub use crate::error::{Error, Result};
    pub use crate::gates::{assert_gate_passes, evaluate_gate, GateVerdict, SloPolicy};
    pub use crate::parquet_map::decode_parquet_file;
    pub use crate::runner::{trace_query, TraceRunOptions};
    pub use crate::trace::{load_trace_json, save_trace_json, NetworkProfile};
}
