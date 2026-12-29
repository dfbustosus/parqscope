//! Persistence and zero-backend `#share=v1.` permalink encoding for [`TraceReport`].

use std::io::{Read, Write};
use std::path::Path;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use flate2::Compression;

use crate::error::{Error, Result};
use crate::trace::schema::TraceReport;

/// Prefix used by zero-backend Web Studio permalinks.
pub const SHARE_PREFIX: &str = "v1.";

/// Maximum accepted byte size of a trace JSON file loaded from disk (64 MiB).
pub const MAX_TRACE_JSON_BYTES: u64 = 64 * 1024 * 1024;

/// Writes a [`TraceReport`] as pretty-printed JSON to `path`.
pub fn save_trace_json(path: &Path, report: &TraceReport) -> Result<()> {
    let json = serde_json::to_string_pretty(report)?;
    std::fs::write(path, json)?;
    Ok(())
}

/// Loads a [`TraceReport`] from a JSON file on disk, enforcing [`MAX_TRACE_JSON_BYTES`].
pub fn load_trace_json(path: &Path) -> Result<TraceReport> {
    let meta = std::fs::metadata(path)?;
    if meta.len() > MAX_TRACE_JSON_BYTES {
        return Err(Error::Config(format!(
            "trace JSON file `{}` is {} bytes, exceeding maximum allowed size of {} bytes",
            path.display(),
            meta.len(),
            MAX_TRACE_JSON_BYTES
        )));
    }
    let text = std::fs::read_to_string(path)?;
    let report: TraceReport = serde_json::from_str(&text)?;
    Ok(report)
}

/// Encodes a [`TraceReport`] into a compressed, URL-safe `#share=v1.<payload>` token.
pub fn encode_share_token(report: &TraceReport) -> Result<String> {
    let raw = serde_json::to_vec(report)?;
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::best());
    encoder.write_all(&raw)?;
    let compressed = encoder.finish()?;
    Ok(format!(
        "{SHARE_PREFIX}{}",
        URL_SAFE_NO_PAD.encode(compressed)
    ))
}

/// Decodes a `#share=v1.<payload>` (or raw `v1.<payload>`) token back into a [`TraceReport`].
pub fn decode_share_token(token: &str) -> Result<TraceReport> {
    let trimmed = token
        .trim()
        .trim_start_matches("#share=")
        .trim_start_matches("share=");
    let payload = trimmed
        .strip_prefix(SHARE_PREFIX)
        .ok_or_else(|| Error::Config("share token must start with `v1.`".into()))?;
    let compressed = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|e| Error::Config(format!("invalid base64url share payload: {e}")))?;
    let mut decoder = ZlibDecoder::new(&compressed[..]);
    let mut raw = Vec::new();
    // Guard against zip bombs (cap at 32 MiB decompressed).
    let mut limited = decoder.by_ref().take(32 * 1024 * 1024);
    limited.read_to_end(&mut raw)?;
    let report: TraceReport = serde_json::from_slice(&raw)?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_trace_json_rejects_files_exceeding_max_size() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("oversized.json");
        let file = std::fs::File::create(&path).unwrap();
        file.set_len(MAX_TRACE_JSON_BYTES + 1).unwrap();
        drop(file);

        let err = load_trace_json(&path).unwrap_err();
        assert!(matches!(err, Error::Config(_)));
        assert!(err.to_string().contains("exceeding maximum allowed size"));
    }
}
