//! Query engine discovery, execution adapters, and cross-engine result verification.

pub mod detect;
pub mod runners;

pub use detect::{
    detect_engines, find_python, ClickHouseReadMethod, DetectedEngine, EngineKind, EngineTransport,
};
pub use runners::{execute_engine, RunSpec};
