//! Report renderers: terminal block-heatmap, SVG cards, Markdown, PR comments,
//! offline HTML, JUnit XML, SARIF 2.1.0, and CSV/JSONL summaries.

pub mod html;
pub mod junit;
pub mod markdown;
pub mod sarif;
pub mod summary;
pub mod svg;
pub mod terminal;

pub use html::render_html_report;
pub use junit::render_junit_xml;
pub use markdown::{render_markdown_report, render_pr_comment, PR_COMMENT_MARKER};
pub use sarif::render_sarif_json;
pub use summary::{render_summary_csv, render_summary_jsonl};
pub use svg::{render_svg_card, CardTheme};
pub use terminal::{
    format_bytes, render_block_bar, render_comparison_terminal, render_diff_terminal,
    render_inspect_findings, render_inspect_terminal, render_remote_inspect_terminal,
    render_trace_terminal,
};
