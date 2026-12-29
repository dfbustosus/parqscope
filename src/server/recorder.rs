//! Thread-safe HTTP Range request recorder with live broadcast streaming and
//! accurate delivered-byte accounting (including mid-stream client aborts).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::sync::broadcast;

use crate::trace::events::{ByteRange, HttpRequestEvent};

/// Maximum number of HTTP request events retained in memory per [`TraceRecorder`].
pub const MAX_RECORDED_EVENTS: usize = 100_000;

/// Records every HTTP request served by a [`crate::server::ParquetServer`].
#[derive(Debug, Clone)]
pub struct TraceRecorder {
    inner: Arc<RecorderInner>,
}

#[derive(Debug)]
struct RecorderInner {
    origin: Instant,
    next_seq: AtomicU64,
    next_conn: AtomicU64,
    dropped_events: AtomicU64,
    events: Mutex<Vec<HttpRequestEvent>>,
    live_tx: broadcast::Sender<HttpRequestEvent>,
}

impl Default for TraceRecorder {
    fn default() -> Self {
        Self::new()
    }
}

impl TraceRecorder {
    /// Creates a new recorder anchored at `Instant::now()`.
    pub fn new() -> Self {
        let (live_tx, _) = broadcast::channel(512);
        Self {
            inner: Arc::new(RecorderInner {
                origin: Instant::now(),
                next_seq: AtomicU64::new(1),
                next_conn: AtomicU64::new(1),
                dropped_events: AtomicU64::new(0),
                events: Mutex::new(Vec::new()),
                live_tx,
            }),
        }
    }

    /// Allocates a monotonic TCP connection identifier.
    pub fn next_connection_id(&self) -> u64 {
        self.inner.next_conn.fetch_add(1, Ordering::Relaxed)
    }

    /// Allocates a monotonic 1-based request sequence number.
    pub fn next_seq(&self) -> u64 {
        self.inner.next_seq.fetch_add(1, Ordering::Relaxed)
    }

    /// Microseconds elapsed since recorder creation.
    pub fn elapsed_us(&self) -> u64 {
        u64::try_from(self.inner.origin.elapsed().as_micros()).unwrap_or(u64::MAX)
    }

    /// Appends a completed request event (up to [`MAX_RECORDED_EVENTS`]) and broadcasts it
    /// to live subscribers.
    pub fn record(&self, event: HttpRequestEvent) {
        if self.inner.live_tx.receiver_count() > 0 {
            let _ = self.inner.live_tx.send(event.clone());
        }
        if let Ok(mut guard) = self.inner.events.lock() {
            if guard.len() < MAX_RECORDED_EVENTS {
                guard.push(event);
            } else {
                self.inner.dropped_events.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Returns the number of events dropped after reaching [`MAX_RECORDED_EVENTS`].
    pub fn dropped_events(&self) -> u64 {
        self.inner.dropped_events.load(Ordering::Relaxed)
    }

    /// Subscribes to live request events as they finish.
    pub fn subscribe(&self) -> broadcast::Receiver<HttpRequestEvent> {
        self.inner.live_tx.subscribe()
    }

    /// Returns a sorted snapshot of all recorded events.
    pub fn snapshot(&self) -> Vec<HttpRequestEvent> {
        let mut events = self
            .inner
            .events
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        events.sort_by_key(|e| e.seq);
        events
    }

    /// Clears recorded events and resets the dropped-event counter (useful between warmup
    /// and measured runs).
    pub fn clear(&self) {
        if let Ok(mut guard) = self.inner.events.lock() {
            guard.clear();
        }
        self.inner.dropped_events.store(0, Ordering::Relaxed);
    }
}

/// Drop-safe finalized event tracker for streaming HTTP responses.
///
/// Ensures that even if a query engine drops the TCP connection mid-stream
/// (for example after satisfying `LIMIT 10`), the exact `delivered_bytes` and
/// `aborted: true` flag are recorded.
pub struct InFlightTracker {
    recorder: TraceRecorder,
    seq: u64,
    connection_id: u64,
    method: String,
    path: String,
    status: u16,
    range_header: Option<String>,
    ranges: Vec<ByteRange>,
    requested_bytes: u64,
    delivered_bytes: u64,
    t_start_us: u64,
    ttfb_us: Option<u64>,
    started_at: Instant,
    user_agent: Option<String>,
    finished: bool,
}

impl InFlightTracker {
    /// Starts tracking a streaming response.
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        recorder: TraceRecorder,
        seq: u64,
        connection_id: u64,
        method: String,
        path: String,
        status: u16,
        range_header: Option<String>,
        ranges: Vec<ByteRange>,
        requested_bytes: u64,
        t_start_us: u64,
        started_at: Instant,
        user_agent: Option<String>,
    ) -> Self {
        Self {
            recorder,
            seq,
            connection_id,
            method,
            path,
            status,
            range_header,
            ranges,
            requested_bytes,
            delivered_bytes: 0,
            t_start_us,
            ttfb_us: None,
            started_at,
            user_agent,
            finished: false,
        }
    }

    /// Records a delivered payload chunk.
    pub fn add_delivered(&mut self, n: u64) {
        if self.ttfb_us.is_none() {
            self.ttfb_us =
                Some(u64::try_from(self.started_at.elapsed().as_micros()).unwrap_or(u64::MAX));
        }
        self.delivered_bytes = self.delivered_bytes.saturating_add(n);
    }

    /// Marks the stream as completed cleanly and commits the event.
    pub fn finish(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        let duration_us = u64::try_from(self.started_at.elapsed().as_micros()).unwrap_or(u64::MAX);
        let ttfb_us = self.ttfb_us.unwrap_or(duration_us);
        let aborted = self.delivered_bytes < self.requested_bytes;
        self.recorder.record(HttpRequestEvent {
            seq: self.seq,
            connection_id: self.connection_id,
            method: self.method.clone(),
            path: self.path.clone(),
            status: self.status,
            range_header: self.range_header.clone(),
            ranges: self.ranges.clone(),
            requested_bytes: self.requested_bytes,
            delivered_bytes: self.delivered_bytes,
            aborted,
            t_start_us: self.t_start_us,
            ttfb_us,
            duration_us,
            user_agent: self.user_agent.clone(),
        });
    }
}

impl Drop for InFlightTracker {
    fn drop(&mut self) {
        self.finish();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dummy_event(seq: u64) -> HttpRequestEvent {
        HttpRequestEvent {
            seq,
            connection_id: 1,
            method: String::new(),
            path: String::new(),
            status: 206,
            range_header: None,
            ranges: Vec::new(),
            requested_bytes: 0,
            delivered_bytes: 0,
            aborted: false,
            t_start_us: 0,
            ttfb_us: 0,
            duration_us: 0,
            user_agent: None,
        }
    }

    #[test]
    fn caps_recorded_events_and_counts_drops() {
        let recorder = TraceRecorder::new();
        for seq in 1..=(MAX_RECORDED_EVENTS as u64 + 7) {
            recorder.record(dummy_event(seq));
        }
        assert_eq!(recorder.snapshot().len(), MAX_RECORDED_EVENTS);
        assert_eq!(recorder.dropped_events(), 7);

        recorder.clear();
        assert!(recorder.snapshot().is_empty());
        assert_eq!(recorder.dropped_events(), 0);
    }
}
