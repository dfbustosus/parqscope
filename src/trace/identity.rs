//! Deterministic hashing and trace identity helpers.

use sha2::{Digest, Sha256};

/// Computes lowercase hex SHA-256 of an arbitrary byte slice.
pub fn sha256_bytes(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

/// Computes lowercase hex SHA-256 of a UTF-8 string.
pub fn sha256_str(s: &str) -> String {
    sha256_bytes(s.as_bytes())
}

/// Computes a deterministic short trace identifier from engine, file digests,
/// query digest, and request count.
pub fn compute_trace_id(
    engine_name: &str,
    engine_version: Option<&str>,
    file_sha256s: &[&str],
    query_sha256: Option<&str>,
    request_count: usize,
    total_delivered_bytes: u64,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(engine_name.as_bytes());
    hasher.update(b"|");
    hasher.update(engine_version.unwrap_or("").as_bytes());
    hasher.update(b"|");
    for sha in file_sha256s {
        hasher.update(sha.as_bytes());
        hasher.update(b",");
    }
    hasher.update(b"|");
    hasher.update(query_sha256.unwrap_or("").as_bytes());
    hasher.update(b"|");
    hasher.update(request_count.to_le_bytes());
    hasher.update(total_delivered_bytes.to_le_bytes());
    let full = hex::encode(hasher.finalize());
    full[..16].to_string()
}

/// Computes a canonical SHA-256 over normalized query result lines so engines
/// can be checked for exact result parity.
pub fn canonical_result_hash(lines: &[String]) -> String {
    let mut sorted: Vec<String> = lines
        .iter()
        .map(|l| l.trim().to_string())
        .filter(|l| !l.is_empty())
        .collect();
    sorted.sort();
    let mut hasher = Sha256::new();
    for line in sorted {
        hasher.update(line.as_bytes());
        hasher.update(b"\n");
    }
    hex::encode(hasher.finalize())
}
