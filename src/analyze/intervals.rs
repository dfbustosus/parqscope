//! Exact sweep-line interval union, overlap detection, and Parquet region attribution.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::parquet_map::ByteRegion;
use crate::trace::events::{ByteRange, HttpRequestEvent};

/// A contiguous byte segment downloaded two or more times.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverlapSegment {
    /// Inclusive start byte offset.
    pub start: u64,
    /// Exclusive end byte offset.
    pub end: u64,
    /// Total number of requests that covered this segment (>= 2).
    pub hit_count: usize,
    /// Request sequence numbers that fetched this segment.
    pub request_seqs: Vec<u64>,
}

impl OverlapSegment {
    /// Byte length of this overlapping segment.
    pub const fn len(&self) -> u64 {
        self.end.saturating_sub(self.start)
    }

    /// Returns true if the segment is empty.
    pub const fn is_empty(&self) -> bool {
        self.end <= self.start
    }
}

/// Summary of total, unique, and overlapping bytes across a set of requests.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OverlapSummary {
    /// Sum of delivered interval lengths across all requests.
    pub total_bytes: u64,
    /// Union length of all delivered byte intervals.
    pub unique_bytes: u64,
    /// Redundant bytes (`total_bytes - unique_bytes`).
    pub overlap_bytes: u64,
    /// Count of exact `(start, end)` ranges requested more than once.
    pub duplicate_range_count: usize,
    /// Contiguous byte segments downloaded `>= 2` times.
    pub overlapping_segments: Vec<OverlapSegment>,
}

/// Byte attribution accumulated for a single [`ByteRegion`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RegionHit {
    /// Index into [`crate::parquet_map::ParquetFileMap::regions`].
    pub region_index: usize,
    /// Total bytes delivered inside this region (counting overlaps).
    pub bytes_downloaded: u64,
    /// Unique bytes delivered inside this region.
    pub unique_bytes: u64,
    /// Redundant overlapping bytes inside this region.
    pub overlap_bytes: u64,
    /// Number of distinct HTTP requests that touched this region.
    pub request_count: usize,
    /// Sorted unique sequence numbers of requests that touched this region.
    pub request_seqs: Vec<u64>,
}

/// Clips an [`HttpRequestEvent`]'s requested ranges down to actual `delivered_bytes`.
pub fn effective_delivered_ranges(event: &HttpRequestEvent) -> Vec<ByteRange> {
    if event.delivered_bytes == 0 || event.ranges.is_empty() {
        return Vec::new();
    }
    let mut rem = event.delivered_bytes;
    let mut out = Vec::with_capacity(event.ranges.len());
    for r in &event.ranges {
        if rem == 0 {
            break;
        }
        let len = r.len();
        if len == 0 {
            continue;
        }
        let take = len.min(rem);
        out.push(ByteRange::new(r.start, r.start.saturating_add(take)));
        rem = rem.saturating_sub(take);
    }
    out
}

/// Computes the exact union length of arbitrary half-open byte ranges in `O(n log n)`.
pub fn union_bytes(ranges: &[ByteRange]) -> u64 {
    let mut sorted: Vec<ByteRange> = ranges.iter().copied().filter(|r| !r.is_empty()).collect();
    if sorted.is_empty() {
        return 0;
    }
    sorted.sort_by_key(|r| (r.start, r.end));
    let mut total = 0_u64;
    let mut cur_start = sorted[0].start;
    let mut cur_end = sorted[0].end;

    for r in sorted.into_iter().skip(1) {
        if r.start <= cur_end {
            cur_end = cur_end.max(r.end);
        } else {
            total = total.saturating_add(cur_end.saturating_sub(cur_start));
            cur_start = r.start;
            cur_end = r.end;
        }
    }
    total.saturating_add(cur_end.saturating_sub(cur_start))
}

/// Runs a sweep-line over `(request_seq, ByteRange)` pairs to compute total,
/// unique, and overlapping bytes plus exact overlapping segments.
pub fn analyze_overlaps(items: &[(u64, ByteRange)]) -> OverlapSummary {
    let valid: Vec<(u64, ByteRange)> = items
        .iter()
        .copied()
        .filter(|(_, r)| !r.is_empty())
        .collect();
    if valid.is_empty() {
        return OverlapSummary::default();
    }

    let total_bytes: u64 = valid.iter().map(|(_, r)| r.len()).sum();

    let mut exact_counts: BTreeMap<ByteRange, usize> = BTreeMap::new();
    for (_, r) in &valid {
        *exact_counts.entry(*r).or_insert(0) += 1;
    }
    let duplicate_range_count = exact_counts
        .values()
        .filter(|&&c| c > 1)
        .map(|&c| c - 1)
        .sum();

    // Sweep-line events: (offset, is_start, seq)
    // Process ends (false) before starts (true) at the same offset.
    let mut events: Vec<(u64, bool, u64)> = Vec::with_capacity(valid.len() * 2);
    for &(seq, r) in &valid {
        events.push((r.start, true, seq));
        events.push((r.end, false, seq));
    }
    events.sort_by_key(|&(pos, is_start, seq)| (pos, is_start, seq));

    let mut active: BTreeMap<u64, usize> = BTreeMap::new();
    let mut active_count: usize = 0;
    let mut prev_pos: Option<u64> = None;
    let mut unique_bytes = 0_u64;
    let mut segments: Vec<OverlapSegment> = Vec::new();

    let mut i = 0;
    while i < events.len() {
        let pos = events[i].0;
        if let Some(prev) = prev_pos {
            if pos > prev && active_count > 0 {
                let seg_len = pos - prev;
                unique_bytes = unique_bytes.saturating_add(seg_len);
                if active_count >= 2 {
                    let seqs: Vec<u64> = active.keys().copied().collect();
                    if let Some(last) = segments.last_mut() {
                        if last.end == prev
                            && last.hit_count == active_count
                            && last.request_seqs == seqs
                        {
                            last.end = pos;
                        } else {
                            segments.push(OverlapSegment {
                                start: prev,
                                end: pos,
                                hit_count: active_count,
                                request_seqs: seqs,
                            });
                        }
                    } else {
                        segments.push(OverlapSegment {
                            start: prev,
                            end: pos,
                            hit_count: active_count,
                            request_seqs: seqs,
                        });
                    }
                }
            }
        }

        while i < events.len() && events[i].0 == pos {
            let (_, is_start, seq) = events[i];
            if is_start {
                *active.entry(seq).or_insert(0) += 1;
                active_count += 1;
            } else if let Some(cnt) = active.get_mut(&seq) {
                *cnt = cnt.saturating_sub(1);
                active_count = active_count.saturating_sub(1);
                if *cnt == 0 {
                    active.remove(&seq);
                }
            }
            i += 1;
        }
        prev_pos = Some(pos);
    }

    let overlap_bytes = total_bytes.saturating_sub(unique_bytes);
    OverlapSummary {
        total_bytes,
        unique_bytes,
        overlap_bytes,
        duplicate_range_count,
        overlapping_segments: segments,
    }
}

/// Attributes every delivered byte range against a sorted, non-overlapping
/// [`ByteRegion`] partition in `O((R + M) log M)`.
///
/// Guarantees exact byte conservation for all bytes within `[0, file_size)`.
pub fn attribute_to_regions(
    regions: &[ByteRegion],
    items: &[(u64, ByteRange)],
) -> (Vec<RegionHit>, u64) {
    if regions.is_empty() || items.is_empty() {
        let out_of_bounds: u64 = items.iter().map(|(_, r)| r.len()).sum();
        return (Vec::new(), out_of_bounds);
    }

    let mut per_region_ranges: Vec<Vec<ByteRange>> = vec![Vec::new(); regions.len()];
    let mut per_region_seqs: Vec<BTreeSet<u64>> = vec![BTreeSet::new(); regions.len()];
    let mut per_region_total: Vec<u64> = vec![0; regions.len()];
    let mut out_of_bounds_bytes = 0_u64;

    let file_end = regions.last().map(|r| r.end).unwrap_or(0);

    for &(seq, range) in items {
        if range.is_empty() {
            continue;
        }
        if range.start >= file_end {
            out_of_bounds_bytes = out_of_bounds_bytes.saturating_add(range.len());
            continue;
        }
        let clipped_end = range.end.min(file_end);
        if range.end > file_end {
            out_of_bounds_bytes = out_of_bounds_bytes.saturating_add(range.end - file_end);
        }

        // Binary search first region whose end > range.start
        let mut idx = regions.partition_point(|reg| reg.end <= range.start);
        while idx < regions.len() {
            let reg = &regions[idx];
            if reg.start >= clipped_end {
                break;
            }
            let ov_start = reg.start.max(range.start);
            let ov_end = reg.end.min(clipped_end);
            if ov_end > ov_start {
                let len = ov_end - ov_start;
                per_region_total[idx] = per_region_total[idx].saturating_add(len);
                per_region_ranges[idx].push(ByteRange::new(ov_start, ov_end));
                per_region_seqs[idx].insert(seq);
            }
            idx += 1;
        }
    }

    let mut hits = Vec::new();
    for idx in 0..regions.len() {
        let total = per_region_total[idx];
        if total == 0 {
            continue;
        }
        let unique = union_bytes(&per_region_ranges[idx]);
        let seqs: Vec<u64> = per_region_seqs[idx].iter().copied().collect();
        hits.push(RegionHit {
            region_index: idx,
            bytes_downloaded: total,
            unique_bytes: unique,
            overlap_bytes: total.saturating_sub(unique),
            request_count: seqs.len(),
            request_seqs: seqs,
        });
    }

    (hits, out_of_bounds_bytes)
}

/// Computes maximum concurrent in-flight HTTP requests from `(t_start_us, duration_us)`.
pub fn max_concurrency(events: &[HttpRequestEvent]) -> usize {
    let mut sweep: Vec<(u64, i32)> = Vec::with_capacity(events.len() * 2);
    for e in events {
        let start = e.t_start_us;
        let end = e.t_start_us.saturating_add(e.duration_us.max(1));
        sweep.push((start, 1));
        sweep.push((end, -1));
    }
    // Ends (-1) before starts (+1) at identical timestamps.
    sweep.sort_by_key(|&(t, delta)| (t, delta));
    let mut cur = 0_i32;
    let mut max_c = 0_i32;
    for (_, delta) in sweep {
        cur += delta;
        if cur > max_c {
            max_c = cur;
        }
    }
    usize::try_from(max_c).unwrap_or(0)
}

/// Computes the exact number of causally sequential HTTP round-trip waves via
/// earliest-finish-time interval-graph chain decomposition (`O(n log n)`).
///
/// By Dilworth/Mirsky's theorem on interval orders, the maximum set of mutually
/// non-overlapping `[t_start_us, t_end_us)` intervals equals the exact minimum
/// number of sequential round-trip waves on the query's critical path (unlike
/// naive `ceil(N / max_concurrency)`, which under-counts serial metadata probes
/// followed by a wide parallel data wave).
pub fn causal_serial_waves(events: &[HttpRequestEvent]) -> usize {
    if events.is_empty() {
        return 0;
    }
    let mut intervals: Vec<(u64, u64)> = events
        .iter()
        .map(|e| {
            let start = e.t_start_us;
            let end = e.t_start_us.saturating_add(e.duration_us.max(1));
            (start, end)
        })
        .collect();
    // Sort by earliest finish time, then earliest start time.
    intervals.sort_by_key(|&(start, end)| (end, start));

    let mut waves = 0usize;
    let mut last_end = 0_u64;
    for (start, end) in intervals {
        if waves == 0 || start >= last_end {
            waves += 1;
            last_end = end;
        }
    }
    waves
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_map::RegionKind;

    fn mk_region(start: u64, end: u64, kind: RegionKind) -> ByteRegion {
        ByteRegion {
            start,
            end,
            kind,
            row_group: None,
            column_index: None,
            column_name: None,
            page_index: None,
            compression: None,
            uncompressed_bytes: None,
            row_count: None,
            min_value: None,
            max_value: None,
            null_count: None,
            is_null_page: None,
        }
    }

    fn mk_time_event(seq: u64, t_start_us: u64, duration_us: u64) -> HttpRequestEvent {
        HttpRequestEvent {
            seq,
            connection_id: 1,
            method: "GET".into(),
            path: "a.parquet".into(),
            status: 206,
            range_header: None,
            ranges: Vec::new(),
            requested_bytes: 0,
            delivered_bytes: 0,
            aborted: false,
            t_start_us,
            ttfb_us: duration_us,
            duration_us,
            user_agent: None,
        }
    }

    #[test]
    fn causal_serial_waves_captures_serial_metadata_plus_parallel_data_wave() {
        // 3 serial metadata probes (HEAD, footer, page index) + 16 concurrent data GETs
        let mut evs = vec![
            mk_time_event(1, 0, 100),
            mk_time_event(2, 100, 100),
            mk_time_event(3, 200, 100),
        ];
        for i in 0..16_u64 {
            evs.push(mk_time_event(4 + i, 300 + i, 500));
        }
        assert_eq!(max_concurrency(&evs), 16);
        // Naive ceil(19/16) would wrongly say 2; exact critical path is 4 waves!
        assert_eq!(causal_serial_waves(&evs), 4);
    }

    #[test]
    fn causal_serial_waves_handles_empty_and_strictly_serial_traces() {
        assert_eq!(causal_serial_waves(&[]), 0);
        let serial = vec![
            mk_time_event(1, 0, 50),
            mk_time_event(2, 50, 50),
            mk_time_event(3, 120, 10),
        ];
        assert_eq!(causal_serial_waves(&serial), 3);
    }

    #[test]
    fn sweep_line_detects_exact_overlaps_and_duplicates() {
        let items = vec![
            (1, ByteRange::new(0, 100)),
            (2, ByteRange::new(50, 150)),
            (3, ByteRange::new(0, 100)),
        ];
        let ov = analyze_overlaps(&items);
        assert_eq!(ov.total_bytes, 300);
        assert_eq!(ov.unique_bytes, 150);
        assert_eq!(ov.overlap_bytes, 150);
        assert_eq!(ov.duplicate_range_count, 1);
        assert_eq!(ov.overlapping_segments.len(), 2);
        assert_eq!(ov.overlapping_segments[0].start, 0);
        assert_eq!(ov.overlapping_segments[0].end, 50);
        assert_eq!(ov.overlapping_segments[0].hit_count, 2);
        assert_eq!(ov.overlapping_segments[1].start, 50);
        assert_eq!(ov.overlapping_segments[1].end, 100);
        assert_eq!(ov.overlapping_segments[1].hit_count, 3);
    }

    #[test]
    fn region_attribution_conserves_every_delivered_byte() {
        let regions = vec![
            mk_region(0, 4, RegionKind::MagicHeader),
            mk_region(4, 100, RegionKind::DataPage),
            mk_region(100, 180, RegionKind::FooterMetadata),
            mk_region(180, 188, RegionKind::FooterLengthAndMagic),
        ];
        let items = vec![
            (1, ByteRange::new(120, 188)),
            (2, ByteRange::new(0, 60)),
            (3, ByteRange::new(40, 140)),
        ];
        let expected_total: u64 = items.iter().map(|(_, r)| r.len()).sum();
        let (hits, oob) = attribute_to_regions(&regions, &items);
        let attributed_total: u64 = hits.iter().map(|h| h.bytes_downloaded).sum();
        assert_eq!(oob, 0);
        assert_eq!(attributed_total, expected_total);
    }
}
