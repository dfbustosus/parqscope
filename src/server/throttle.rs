//! Simulated cloud/WAN network latency and bandwidth pacing for the Range server.

use std::time::Duration;

use crate::trace::events::NetworkProfile;

/// Sleeps for the configured per-request RTT latency if non-zero.
pub async fn apply_request_latency(profile: &NetworkProfile) {
    if profile.latency_ms > 0 {
        tokio::time::sleep(Duration::from_millis(profile.latency_ms)).await;
    }
}

/// Computes the pacing delay for delivering `chunk_bytes` under `bandwidth_mbps`.
pub fn chunk_transfer_delay(profile: &NetworkProfile, chunk_bytes: usize) -> Option<Duration> {
    let mbps = profile.bandwidth_mbps?;
    if !mbps.is_finite() || mbps <= 0.0 || chunk_bytes == 0 {
        return None;
    }
    let bytes_per_sec = mbps * 125_000.0;
    let secs = (chunk_bytes as f64) / bytes_per_sec;
    if secs <= 0.0 {
        None
    } else {
        Some(Duration::from_secs_f64(secs))
    }
}
