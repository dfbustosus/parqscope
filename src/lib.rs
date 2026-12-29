#![forbid(unsafe_code)]
#![warn(missing_docs)]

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
//!   DataFusion, PyArrow, ClickHouse, custom `--cmd`, and a built-in HTTP Range probe.
//! - [`gates`]: Declarative multi-metric CI SLO & baseline regression gate evaluator.
//! - [`report`]: Terminal block-heatmap, dark/light SVG cards, Markdown, PR comments,
//!   offline HTML, JUnit XML, and SARIF 2.1.0 exporters.

pub mod analyze;
pub mod doctor;
pub mod engines;
pub mod error;
pub mod gates;
pub mod mcp;
pub mod optimize;
pub mod parquet_map;
pub mod proxy;
pub mod report;
pub mod runner;
pub mod server;
pub mod synth;
pub mod trace;
pub mod ui;

#[cfg(feature = "cli")]
pub mod cli;
#[cfg(feature = "cli")]
pub mod tui;

pub use error::{Error, Result};
