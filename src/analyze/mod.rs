//! Sweep-line interval attribution, overlap analysis, diagnostics, and trace diffing.

pub mod diagnostics;
pub mod diff;
pub mod intervals;
pub mod lakehouse;
pub mod metrics;

pub use diagnostics::{
    evaluate_diagnostics, evaluate_diagnostics_with_query, evaluate_lakehouse_diagnostics,
    evaluate_lakehouse_diagnostics_with_query, Diagnostic, DiagnosticSeverity,
};
pub use diff::{diff_analyses, ColumnDiff, TraceDiff};
pub use intervals::{
    analyze_overlaps, attribute_to_regions, effective_delivered_ranges, max_concurrency,
    union_bytes, OverlapSegment, OverlapSummary, RegionHit,
};
pub use lakehouse::{
    analyze_lakehouse, classify_request_path, LakehouseCategoryStats, LakehouseFormat,
    LakehouseRequestCategory, LakehouseSummary,
};
pub use metrics::{
    analyze_trace, analyze_trace_with_query, ColumnAccessSummary, FileTraceAnalysis,
    RegionCategoryBreakdown, RequestSizeStats, RowGroupAccessSummary, TraceAnalysis,
};
