//! Terminal Unicode block-heatmap, static file audit, and comparison renderers.

use crate::analyze::{analyze_trace, Diagnostic, DiagnosticSeverity, TraceDiff};
use crate::gates::GateVerdict;
use crate::parquet_map::ParquetFileMap;
use crate::remote::RemoteMap;
use crate::trace::TraceReport;

/// Formats a byte count cleanly (`B`, `KiB`, `MiB`, `GiB`).
pub fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.3} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.3} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.2} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

/// Converts a per-row-group coverage array (`0..=100`) into a crisp Unicode
/// block sparkline (e.g. `...█............................`).
pub fn render_block_bar(coverage: &[u8], max_width: usize) -> String {
    if coverage.is_empty() {
        return String::new();
    }
    let buckets: Vec<u8> = if coverage.len() <= max_width {
        coverage.to_vec()
    } else {
        let mut out = Vec::with_capacity(max_width);
        for i in 0..max_width {
            let start = (i * coverage.len()) / max_width;
            let end = (((i + 1) * coverage.len()) / max_width).max(start + 1);
            let peak = coverage[start..end.min(coverage.len())]
                .iter()
                .copied()
                .max()
                .unwrap_or(0);
            out.push(peak);
        }
        out
    };
    buckets.into_iter().map(coverage_char).collect()
}

fn coverage_char(pct: u8) -> char {
    match pct {
        0 => '.',
        1..=25 => '░',
        26..=60 => '▒',
        61..=90 => '▓',
        _ => '█',
    }
}

/// Renders a single [`TraceReport`] for terminal output.
pub fn render_trace_terminal(report: &TraceReport) -> String {
    let a = &report.analysis;
    let mut out = String::new();

    out.push_str(&format!(
        "parqscope trace [{}] — {}\n",
        report.trace_id,
        report.display_label()
    ));
    if let Some(q) = &report.query {
        out.push_str(&format!("Query: {q}\n"));
    }
    out.push_str("========================================================================\n");
    out.push_str(&format!(
        "  Downloaded : {:<14} (unique {}, overlap {} / {:.2}%)\n",
        format_bytes(a.total_bytes_downloaded),
        format_bytes(a.unique_bytes_downloaded),
        format_bytes(a.overlap_bytes),
        a.overlap_pct
    ));
    out.push_str(&format!(
        "  Dataset    : {:<14} ({:.2}% uniquely fetched)\n",
        format_bytes(a.total_file_bytes),
        a.dataset_coverage_pct
    ));
    out.push_str(&format!(
        "  HTTP Reqs  : {:<14} ({} causal waves | wall {} ms | proj. 20ms S3 RTT: ~{} ms)\n",
        a.http_request_count, a.serial_waves, report.engine.wall_time_ms, a.projected_s3_rtt_ms
    ));
    out.push_str(&format!(
        "  Row Groups : {}/{} touched ({:.1}% pruned)\n",
        a.row_groups_touched, a.total_row_groups, a.row_group_pruning_pct
    ));
    if a.coalescing_gap_bytes > 0 {
        out.push_str(&format!(
            "  Coalescing : {} swept across inter-chunk / bystander gaps\n",
            format_bytes(a.coalescing_gap_bytes)
        ));
    }

    let b = &a.category_breakdown;
    out.push_str(&format!(
        "  Breakdown  : data {} | dict {} | footer {} | page_idx {} | bloom {} | pad {}\n",
        format_bytes(b.data_page_bytes),
        format_bytes(b.dictionary_bytes),
        format_bytes(b.footer_bytes),
        format_bytes(b.page_index_bytes),
        format_bytes(b.bloom_filter_bytes),
        format_bytes(b.padding_bytes),
    ));
    if let Some(lh) = &a.lakehouse {
        out.push_str(&format!(
            "  Lakehouse  : {} | files {}/{} touched ({:.1}% pruned)",
            lh.format.label(),
            lh.data_files_touched,
            lh.data_files_total,
            lh.file_pruning_pct
        ));
        if lh.metadata_request_count > 0 {
            out.push_str(&format!(
                " | meta {} reqs ({}, {}w, {:.1}%)",
                lh.metadata_request_count,
                format_bytes(lh.metadata_bytes_downloaded),
                lh.metadata_waves,
                lh.metadata_request_pct
            ));
        }
        if lh.delete_file_request_count > 0 {
            out.push_str(&format!(
                " | deletes {} reqs ({})",
                lh.delete_file_request_count,
                format_bytes(lh.delete_file_bytes_downloaded)
            ));
        }
        out.push('\n');
        if lh.metadata_request_count > 0 || lh.delete_file_request_count > 0 {
            let parts: Vec<String> = lh
                .categories
                .iter()
                .map(|c| {
                    format!(
                        "{}: {} reqs ({}, {}w)",
                        c.category.label(),
                        c.request_count,
                        format_bytes(c.bytes_downloaded),
                        c.causal_waves
                    )
                })
                .collect();
            out.push_str(&format!("  Control-Pl : {}\n", parts.join(" | ")));
        }
    }

    for fa in &a.files {
        out.push_str(&format!(
            "\nFile: {} ({}, {} row groups, {} columns)\n",
            fa.file_name,
            format_bytes(fa.file_size),
            fa.total_row_groups,
            fa.columns.len()
        ));
        out.push_str(&format!(
            "  Req sizes: min {} | median {} | p95 {} | max {} | conns {} | max_conc {} | waves {}\n",
            format_bytes(fa.request_sizes.min_bytes),
            format_bytes(fa.request_sizes.median_bytes),
            format_bytes(fa.request_sizes.p95_bytes),
            format_bytes(fa.request_sizes.max_bytes),
            fa.unique_connections,
            fa.max_concurrency,
            fa.serial_waves
        ));
        out.push_str(
            "  Column Access Map ('.'=0%, '░'=1-25%, '▒'=26-60%, '▓'=61-90%, '█'=91-100%):\n",
        );
        let name_width = fa
            .columns
            .iter()
            .map(|c| c.column_name.len())
            .max()
            .unwrap_or(10)
            .clamp(10, 24);
        for col in &fa.columns {
            let bar = render_block_bar(&col.row_group_coverage, 48);
            out.push_str(&format!(
                "    {:<width$}  {}  {:>11}  ({:>2}/{:<2} RGs, {:>5.1}%)\n",
                truncate_label(&col.column_name, name_width),
                bar,
                format_bytes(col.bytes_downloaded),
                col.row_groups_touched,
                col.total_row_groups,
                col.coverage_pct,
                width = name_width
            ));
        }
    }

    if !a.diagnostics.is_empty() {
        out.push_str("\nDiagnostics:\n");
        push_diagnostics(&mut out, &a.diagnostics);
    }

    out
}

fn push_diagnostics(out: &mut String, diagnostics: &[Diagnostic]) {
    for diag in diagnostics {
        let tag = match diag.severity {
            DiagnosticSeverity::Critical => "CRIT",
            DiagnosticSeverity::Warning => "WARN",
            DiagnosticSeverity::Info => "INFO",
        };
        out.push_str(&format!("  [{tag}] {}: {}\n", diag.code, diag.title));
        out.push_str(&format!("         {}\n", diag.detail));
        out.push_str(&format!("         Fix: {}\n", diag.remediation));
    }
}

/// Renders a multi-trace comparison block-heatmap (ideal for `parqscope demo` and matrix runs).
pub fn render_comparison_terminal(reports: &[TraceReport], focus_column: Option<&str>) -> String {
    if reports.is_empty() {
        return String::new();
    }
    let mut out = String::new();
    out.push_str("parqscope comparison\n");
    out.push_str("========================================================================\n");

    let label_width = reports
        .iter()
        .map(|r| r.display_label().len())
        .max()
        .unwrap_or(16)
        .clamp(16, 30);

    out.push_str(&format!(
        "  {:<width$}  {:>12}  {:>6}  {:>8}  {:>8}  {:>8}\n",
        "Run",
        "Downloaded",
        "Reqs",
        "Overlap",
        "Pruned",
        "Wall ms",
        width = label_width
    ));
    out.push_str(&format!("  {}\n", "-".repeat(label_width + 52)));

    for r in reports {
        let a = &r.analysis;
        out.push_str(&format!(
            "  {:<width$}  {:>12}  {:>6}  {:>7.1}%  {:>7.1}%  {:>8}\n",
            truncate_label(&r.display_label(), label_width),
            format_bytes(a.total_bytes_downloaded),
            a.http_request_count,
            a.overlap_pct,
            a.row_group_pruning_pct,
            r.engine.wall_time_ms,
            width = label_width
        ));
    }

    // Choose focus column (explicit, or most-downloaded column in the heaviest trace).
    let col_name = focus_column
        .map(ToOwned::to_owned)
        .or_else(|| pick_focus_column(reports));

    if let Some(col_name) = col_name {
        out.push_str(&format!("\nRequested portions of column `{col_name}`:\n"));
        for r in reports {
            if let Some(col) = r
                .analysis
                .files
                .first()
                .and_then(|f| f.columns.iter().find(|c| c.column_name == col_name))
            {
                let bar = render_block_bar(&col.row_group_coverage, 48);
                out.push_str(&format!(
                    "  {:<width$}  {}  {:>11}  ({} reqs)\n",
                    truncate_label(&r.display_label(), label_width),
                    bar,
                    format_bytes(r.analysis.total_bytes_downloaded),
                    r.analysis.http_request_count,
                    width = label_width
                ));
            }
        }
    }

    // Headline multiplier if 2+ runs exist.
    if let (Some(best), Some(worst)) = (
        reports
            .iter()
            .min_by_key(|r| r.analysis.total_bytes_downloaded),
        reports
            .iter()
            .max_by_key(|r| r.analysis.total_bytes_downloaded),
    ) {
        if best.analysis.total_bytes_downloaded > 0
            && worst.analysis.total_bytes_downloaded > best.analysis.total_bytes_downloaded
        {
            let ratio = worst.analysis.total_bytes_downloaded as f64
                / best.analysis.total_bytes_downloaded as f64;
            out.push_str(&format!(
                "\nSpread: `{}` downloaded {:.1}x less data than `{}` ({} vs {}).\n",
                best.display_label(),
                ratio,
                worst.display_label(),
                format_bytes(best.analysis.total_bytes_downloaded),
                format_bytes(worst.analysis.total_bytes_downloaded)
            ));
        }
    }

    if let Some(note) = clickhouse_read_method_note(reports) {
        out.push('\n');
        out.push_str(&note);
        out.push('\n');
    }

    out
}

fn clickhouse_read_method_note(reports: &[TraceReport]) -> Option<String> {
    let read = reports
        .iter()
        .find(|r| r.engine.name == "clickhouse-read")?;
    let threadpool = reports
        .iter()
        .find(|r| r.engine.name == "clickhouse-threadpool")?;
    Some(format!(
        "ClickHouse read-method comparison: `read` downloaded {} in {} request(s); `threadpool` downloaded {} in {} request(s).",
        format_bytes(read.analysis.total_bytes_downloaded),
        read.analysis.http_request_count,
        format_bytes(threadpool.analysis.total_bytes_downloaded),
        threadpool.analysis.http_request_count
    ))
}

/// Renders a two-trace [`TraceDiff`] and optional CI [`GateVerdict`].
pub fn render_diff_terminal(diff: &TraceDiff, verdict: Option<&GateVerdict>) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "parqscope diff: `{}` -> `{}`\n",
        diff.baseline_label, diff.candidate_label
    ));
    out.push_str("========================================================================\n");
    out.push_str(&format!(
        "  Bytes Downloaded : {} -> {} ({:+.2}%, {:.2}x)\n",
        format_bytes(diff.baseline_bytes),
        format_bytes(diff.candidate_bytes),
        diff.bytes_change_pct,
        diff.bytes_ratio
    ));
    out.push_str(&format!(
        "  HTTP Requests    : {} -> {} ({:+.2}%, {:.2}x)\n",
        diff.baseline_requests,
        diff.candidate_requests,
        diff.requests_change_pct,
        diff.requests_ratio
    ));
    out.push_str(&format!(
        "  Overlap          : {:.2}% -> {:.2}% ({:+.2} pp)\n",
        diff.baseline_overlap_pct, diff.candidate_overlap_pct, diff.overlap_pct_delta
    ));
    out.push_str(&format!(
        "  RG Pruning       : {:.1}% -> {:.1}% ({:+.1} pp)\n",
        diff.baseline_pruning_pct, diff.candidate_pruning_pct, diff.pruning_pct_delta
    ));
    if let Some(eq) = diff.results_match {
        out.push_str(&format!(
            "  Result Parity    : {}\n",
            if eq { "IDENTICAL" } else { "MISMATCH" }
        ));
    }

    if !diff.columns.is_empty() {
        out.push_str("\nPer-column comparison:\n");
        for col in &diff.columns {
            if col.baseline_bytes == 0 && col.candidate_bytes == 0 {
                continue;
            }
            out.push_str(&format!(
                "  {:<20}  base {:>11} {}  |  cand {:>11} {}\n",
                truncate_label(&col.column_name, 20),
                format_bytes(col.baseline_bytes),
                render_block_bar(&col.baseline_bitmap, 24),
                format_bytes(col.candidate_bytes),
                render_block_bar(&col.candidate_bitmap, 24),
            ));
        }
    }

    if let Some(v) = verdict {
        out.push_str(&format!(
            "\nCI Gate Verdict: {}\n",
            if v.passed { "PASSED" } else { "FAILED" }
        ));
        for c in &v.checks {
            let mark = if c.passed { "PASS" } else { "FAIL" };
            out.push_str(&format!("  [{mark}] {}: {}\n", c.rule, c.message));
        }
    }
    out
}

/// Renders a static Parquet layout audit (`parqscope inspect file.parquet`).
pub fn render_inspect_terminal(map: &ParquetFileMap) -> String {
    render_inspect("SHA-256", map)
}

/// Renders a layout audit for an object read over HTTP, stating what the audit downloaded.
pub fn render_remote_inspect_terminal(remote: &RemoteMap, url: &str) -> String {
    let map = &remote.map;
    // Only the footer was read, so the digest identifies the footer rather than the file.
    let mut out = render_inspect("Fingerprint", map);
    out.push_str(&format!(
        "\nSource: {url}\nRead {} of {} in {} HTTP request(s); no column data was downloaded.\n",
        format_bytes(remote.fetched_bytes),
        format_bytes(map.file_size),
        remote.request_count
    ));
    out
}

/// Renders layout problems visible without running a query, plus a runnable next command.
///
/// `target` is the path or URL to repeat in the suggested command.
pub fn render_inspect_findings(map: &ParquetFileMap, target: &str) -> String {
    let mut out = String::new();
    // With zero requests only the rules about the file itself can fire.
    let findings = analyze_trace(std::slice::from_ref(map), &[]).diagnostics;
    if findings.is_empty() {
        out.push_str("\nLayout findings: none\n");
    } else {
        out.push_str("\nLayout findings:\n");
        push_diagnostics(&mut out, &findings);
    }
    out.push_str(&format!(
        "\nNext: see what a query downloads from this file\n  parqscope run {} --query \"{}\"\n",
        shell_quote(target),
        suggest_query(map)
    ));
    out
}

/// Builds a query that is valid for this schema and exercises row-group pruning when possible.
fn suggest_query(map: &ParquetFileMap) -> String {
    // Engines disagree on the case of unquoted identifiers, so only suggest lowercase names.
    let portable = |name: &str| {
        name.starts_with(|c: char| c.is_ascii_lowercase())
            && name
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    };
    let columns = || map.columns.iter().filter(|c| portable(&c.name));
    let filter = columns().find_map(|col| {
        let plain_integer = matches!(col.physical_type.as_str(), "INT32" | "INT64")
            && col
                .logical_type
                .as_deref()
                .is_none_or(|t| t.starts_with("Integer"));
        let value = map
            .chunks
            .iter()
            .find(|ch| ch.column_index == col.index)?
            .min_value
            .as_deref()?;
        plain_integer.then(|| format!("SELECT COUNT(*) FROM data WHERE {} = {value}", col.name))
    });
    filter
        .or_else(|| {
            columns()
                .next()
                .map(|c| format!("SELECT MAX({}) FROM data", c.name))
        })
        .unwrap_or_else(|| "SELECT COUNT(*) FROM data".into())
}

fn shell_quote(arg: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || "/._-:=@%+~".contains(c);
    if !arg.is_empty() && arg.chars().all(plain) {
        arg.to_string()
    } else {
        format!("'{}'", arg.replace('\'', r"'\''"))
    }
}

fn render_inspect(digest_label: &str, map: &ParquetFileMap) -> String {
    let mut out = String::new();
    out.push_str(&format!("Parquet Layout Inspection: {}\n", map.file_name));
    out.push_str("========================================================================\n");
    out.push_str(&format!(
        "  Size          : {} ({} bytes)\n",
        format_bytes(map.file_size),
        map.file_size
    ));
    out.push_str(&format!("  {digest_label:<14}: {}\n", map.sha256));
    out.push_str(&format!(
        "  Rows / Groups : {} rows across {} row groups ({} leaf columns)\n",
        map.num_rows, map.num_row_groups, map.num_columns
    ));
    out.push_str(&format!(
        "  Footer        : offset {} ({})\n",
        map.footer_offset,
        format_bytes(map.footer_len)
    ));
    out.push_str(&format!(
        "  Indexes       : PageIndex={} | BloomFilters={} | Format v{}\n",
        if map.has_page_index { "yes" } else { "no" },
        if map.has_bloom_filters { "yes" } else { "no" },
        map.format_version
    ));
    if let Some(created) = &map.created_by {
        out.push_str(&format!("  Writer        : {created}\n"));
    }

    out.push_str("\nColumns:\n");
    for col in &map.columns {
        let ratio = if col.total_compressed_bytes > 0 {
            col.total_uncompressed_bytes as f64 / col.total_compressed_bytes as f64
        } else {
            1.0
        };
        let order_tag = match col.boundary_order.as_deref() {
            Some("ASCENDING") => "ASC",
            Some("DESCENDING") => "DESC",
            Some("UNORDERED") => "UNORD",
            _ => "-",
        };
        out.push_str(&format!(
            "  [{:>2}] {:<22} {:<10} comp {:>10}  uncomp {:>10} ({:.2}x)  order={:<5} page_idx={} bloom={}\n",
            col.index,
            truncate_label(&col.name, 22),
            col.physical_type,
            format_bytes(col.total_compressed_bytes),
            format_bytes(col.total_uncompressed_bytes),
            ratio,
            order_tag,
            if col.has_page_index { "y" } else { "n" },
            if col.has_bloom_filter { "y" } else { "n" },
        ));
    }

    out.push_str("\nRow Groups:\n");
    for rg in map.row_groups.iter().take(16) {
        out.push_str(&format!(
            "  RG {:>3}: {:>9} rows | bytes [{}..{}) ({})\n",
            rg.index,
            rg.num_rows,
            rg.start_offset,
            rg.end_offset,
            format_bytes(rg.total_compressed_bytes)
        ));
    }
    if map.row_groups.len() > 16 {
        out.push_str(&format!(
            "  ... ({} more row groups)\n",
            map.row_groups.len() - 16
        ));
    }

    out
}

fn truncate_label(s: &str, max_len: usize) -> String {
    if s.chars().count() <= max_len {
        return s.to_string();
    }
    let cut: String = s.chars().take(max_len.saturating_sub(1)).collect();
    format!("{cut}…")
}

/// Picks the best focus column for multi-run comparison strips: prefers the
/// highest-downloaded column that is explicitly referenced in the SQL query
/// (so speculative footer tail overreads into trailing unprojected columns like
/// `payload` never hijack the comparison heatmap).
pub(crate) fn pick_focus_column(reports: &[TraceReport]) -> Option<String> {
    let query_lower = reports
        .iter()
        .find_map(|r| r.query.as_deref())
        .map(str::to_ascii_lowercase);

    let all_cols = || {
        reports
            .iter()
            .filter_map(|r| r.analysis.files.first())
            .flat_map(|f| f.columns.iter())
    };

    if let Some(q) = &query_lower {
        if let Some(best_queried) = all_cols()
            .filter(|c| {
                c.bytes_downloaded > 0 && contains_word(q, &c.column_name.to_ascii_lowercase())
            })
            .max_by_key(|c| c.bytes_downloaded)
        {
            return Some(best_queried.column_name.clone());
        }
    }

    all_cols()
        .max_by_key(|c| c.bytes_downloaded)
        .map(|c| c.column_name.clone())
}

fn contains_word(haystack: &str, word: &str) -> bool {
    let hb = haystack.as_bytes();
    let wb = word.as_bytes();
    if wb.is_empty() || wb.len() > hb.len() {
        return false;
    }
    let is_id = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    for i in 0..=(hb.len() - wb.len()) {
        if &hb[i..i + wb.len()] == wb {
            let before_ok = i == 0 || !is_id(hb[i - 1]);
            let after_ok = i + wb.len() == hb.len() || !is_id(hb[i + wb.len()]);
            if before_ok && after_ok {
                return true;
            }
        }
    }
    false
}
