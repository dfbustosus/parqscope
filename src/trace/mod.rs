//! Canonical trace event models, schema v1 serialization, and `#share=v1.` encoding.

pub mod events;
pub mod identity;
pub mod io;
pub mod schema;

pub use events::{ByteRange, EngineMetadata, HttpRequestEvent, NetworkProfile, RunEnvironment};
pub use identity::{canonical_result_hash, compute_trace_id, sha256_bytes, sha256_str};
pub use io::{
    decode_share_token, encode_share_token, load_trace_json, save_trace_json, SHARE_PREFIX,
};
pub use schema::{trace_report_json_schema, TraceReport, TRACE_SCHEMA_VERSION};
