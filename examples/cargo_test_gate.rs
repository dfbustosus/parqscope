//! Self-contained Rust library & `cargo test` Parquet HTTP egress SLO gate example.
//!
//! Run directly with:
//!   cargo run --example cargo_test_gate
//!
//! Or copy the `#[tokio::test]` pattern into your own integration test suite
//! using `parqscope = { version = "0.2", default-features = false }`.

use parqscope::prelude::*;
use parqscope::synth::{generate_parquet, SynthConfig, SynthLayout, DEFAULT_DEMO_QUERY};

#[tokio::main]
async fn main() -> Result<()> {
    // 1. Create a deterministic sorted Parquet fixture in a temporary workspace.
    let tmp = std::env::temp_dir().join(format!(
        "parqscope-cargo-gate-example-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&tmp)?;
    let parquet_path = tmp.join("sales_sorted.parquet");

    generate_parquet(
        &parquet_path,
        &SynthConfig {
            rows: 32_768,
            row_group_rows: 2_048,
            layout: SynthLayout::Sorted,
            compression: "snappy".into(),
            seed: 42,
        },
    )?;

    // 2. Decode static byte layout and confirm Page Index + sort order metadata.
    let map = decode_parquet_file(&parquet_path)?;
    assert!(map.has_page_index, "expected Page Index metadata");

    // 3. Trace a selective SQL query over loopback HTTP Range requests.
    //    Uses BuiltinProbe so this example runs anywhere with zero external engines;
    //    switch to EngineKind::DuckDb / EngineKind::Polars / EngineKind::DataFusion in CI.
    let report = trace_query(&TraceRunOptions {
        path: parquet_path.clone(),
        query: DEFAULT_DEMO_QUERY.to_string(),
        engine: EngineKind::BuiltinProbe,
        custom_cmd: None,
        label: Some("sorted-gate-check".into()),
        net_profile: NetworkProfile::from_preset("local")?,
        verify_results: true,
        clickhouse_read_method: None,
    })
    .await?;

    // 4. Verify the exact byte-conservation invariant.
    assert_eq!(
        report.analysis.category_breakdown.total(),
        report.analysis.total_bytes_downloaded
    );

    // 5. Enforce declarative SLOs with one-line `assert_gate_passes`.
    let policy = SloPolicy::parse(
        "max_bytes_mib=1.0,max_http_requests=15,max_overlap_pct=0,min_pruning_pct=85,max_full_scans=0,max_serial_waves=8,max_coalescing_gap_pct=10",
    )?;
    let verdict = evaluate_gate(&report, None, &policy);
    assert_gate_passes(&verdict)?;

    println!(
        "PASS: {} downloaded {} B across {} HTTP reqs ({} causal waves, {:.1}% pruned).",
        report.display_label(),
        report.analysis.total_bytes_downloaded,
        report.analysis.http_request_count,
        report.analysis.serial_waves,
        report.analysis.row_group_pruning_pct,
    );

    let _ = std::fs::remove_dir_all(&tmp);
    Ok(())
}
