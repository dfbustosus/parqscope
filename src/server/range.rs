//! Strict RFC 9110 HTTP `Range` header parser.
//!
//! Supports `bytes=start-end`, `bytes=start-`, `bytes=-suffix`, and
//! comma-separated multi-range specs without panicking on untrusted input.

use crate::trace::events::ByteRange;

/// Maximum number of sub-ranges accepted in a single `Range` header.
pub const MAX_SUBRANGES: usize = 256;

/// Outcome of parsing an HTTP `Range` header against a known resource size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RangeParseResult {
    /// One or more valid, non-empty half-open byte ranges `[start, end)`.
    Satisfiable(Vec<ByteRange>),
    /// Syntax was valid `bytes=...` but no requested byte exists in `[0, file_size)` (HTTP 416).
    Unsatisfiable,
    /// Malformed header or unsupported unit (ignore Range or return 400).
    Malformed,
}

/// Parses an RFC 9110 `Range` header value against `file_size`.
pub fn parse_range_header(header: &str, file_size: u64) -> RangeParseResult {
    let trimmed = header.trim();
    let Some((unit, spec_list)) = trimmed.split_once('=') else {
        return RangeParseResult::Malformed;
    };
    if !unit.trim().eq_ignore_ascii_case("bytes") {
        return RangeParseResult::Malformed;
    }

    let spec_list = spec_list.trim();
    if spec_list.is_empty() {
        return RangeParseResult::Malformed;
    }

    let mut ranges = Vec::new();
    let mut saw_any_valid_syntax = false;

    for raw_spec in spec_list.split(',') {
        if ranges.len() >= MAX_SUBRANGES {
            return RangeParseResult::Malformed;
        }
        let spec = raw_spec.trim();
        let Some((start_str, end_str)) = spec.split_once('-') else {
            return RangeParseResult::Malformed;
        };
        let start_str = start_str.trim();
        let end_str = end_str.trim();

        match (start_str.is_empty(), end_str.is_empty()) {
            // Invalid "-"
            (true, true) => return RangeParseResult::Malformed,
            // Suffix range: "bytes=-N"
            (true, false) => {
                let Ok(suffix_len) = end_str.parse::<u64>() else {
                    return RangeParseResult::Malformed;
                };
                saw_any_valid_syntax = true;
                if suffix_len == 0 || file_size == 0 {
                    continue;
                }
                let start = file_size.saturating_sub(suffix_len);
                ranges.push(ByteRange::new(start, file_size));
            }
            // Open-ended range: "bytes=N-"
            (false, true) => {
                let Ok(start) = start_str.parse::<u64>() else {
                    return RangeParseResult::Malformed;
                };
                saw_any_valid_syntax = true;
                if start >= file_size {
                    continue;
                }
                ranges.push(ByteRange::new(start, file_size));
            }
            // Closed range: "bytes=start-end" (inclusive in RFC 9110)
            (false, false) => {
                let Ok(start) = start_str.parse::<u64>() else {
                    return RangeParseResult::Malformed;
                };
                let Ok(end_inclusive) = end_str.parse::<u64>() else {
                    return RangeParseResult::Malformed;
                };
                if start > end_inclusive {
                    return RangeParseResult::Malformed;
                }
                saw_any_valid_syntax = true;
                if file_size == 0 || start >= file_size {
                    continue;
                }
                let end_exclusive = end_inclusive.saturating_add(1).min(file_size);
                if end_exclusive > start {
                    ranges.push(ByteRange::new(start, end_exclusive));
                }
            }
        }
    }

    if !saw_any_valid_syntax {
        return RangeParseResult::Malformed;
    }
    if ranges.is_empty() {
        return RangeParseResult::Unsatisfiable;
    }
    RangeParseResult::Satisfiable(ranges)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_closed_open_suffix_and_multi_ranges() {
        assert_eq!(
            parse_range_header("bytes=0-99", 1000),
            RangeParseResult::Satisfiable(vec![ByteRange::new(0, 100)])
        );
        assert_eq!(
            parse_range_header("bytes=900-5000", 1000),
            RangeParseResult::Satisfiable(vec![ByteRange::new(900, 1000)])
        );
        assert_eq!(
            parse_range_header("bytes=500-", 1000),
            RangeParseResult::Satisfiable(vec![ByteRange::new(500, 1000)])
        );
        assert_eq!(
            parse_range_header("bytes=-8", 1000),
            RangeParseResult::Satisfiable(vec![ByteRange::new(992, 1000)])
        );
        assert_eq!(
            parse_range_header("bytes=-5000", 1000),
            RangeParseResult::Satisfiable(vec![ByteRange::new(0, 1000)])
        );
        assert_eq!(
            parse_range_header("BYTES=0-3, 10-19, -4", 100),
            RangeParseResult::Satisfiable(vec![
                ByteRange::new(0, 4),
                ByteRange::new(10, 20),
                ByteRange::new(96, 100),
            ])
        );
    }

    #[test]
    fn detects_unsatisfiable_and_malformed_ranges() {
        assert_eq!(
            parse_range_header("bytes=1000-1005", 1000),
            RangeParseResult::Unsatisfiable
        );
        assert_eq!(
            parse_range_header("bytes=-0", 1000),
            RangeParseResult::Unsatisfiable
        );
        assert_eq!(
            parse_range_header("bytes=0-0", 0),
            RangeParseResult::Unsatisfiable
        );
        assert_eq!(
            parse_range_header("items=0-10", 1000),
            RangeParseResult::Malformed
        );
        assert_eq!(
            parse_range_header("bytes=50-10", 1000),
            RangeParseResult::Malformed
        );
        assert_eq!(
            parse_range_header("bytes=-", 1000),
            RangeParseResult::Malformed
        );
        assert_eq!(
            parse_range_header("garbage", 1000),
            RangeParseResult::Malformed
        );
    }
}
