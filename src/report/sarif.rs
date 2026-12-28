//! SARIF 2.1.0 export (`--sarif`) for GitHub Code Scanning and CI security/quality tabs.

use std::collections::HashSet;

use serde_json::{json, Value};

use crate::analyze::DiagnosticSeverity;
use crate::gates::GateVerdict;
use crate::trace::TraceReport;

/// Builds a SARIF 2.1.0 JSON document from trace diagnostics and optional CI gate checks.
pub fn render_sarif_json(report: &TraceReport, verdict: Option<&GateVerdict>) -> Value {
    let mut results = Vec::new();
    let mut rules = Vec::new();
    let mut seen_rule_ids: HashSet<String> = HashSet::new();

    for diag in &report.analysis.diagnostics {
        let level = match diag.severity {
            DiagnosticSeverity::Critical => "error",
            DiagnosticSeverity::Warning => "warning",
            DiagnosticSeverity::Info => "note",
        };
        if seen_rule_ids.insert(diag.code.clone()) {
            rules.push(json!({
                "id": diag.code,
                "shortDescription": { "text": diag.title },
                "help": { "text": diag.remediation }
            }));
        }
        results.push(json!({
            "ruleId": diag.code,
            "level": level,
            "message": { "text": format!("{} — {}", diag.detail, diag.remediation) },
            "locations": [{
                "physicalLocation": {
                    "artifactLocation": {
                        "uri": diag.file_name.as_deref().unwrap_or("parquet")
                    }
                }
            }]
        }));
    }

    if let Some(v) = verdict {
        for check in &v.checks {
            if !check.passed {
                if seen_rule_ids.insert(check.rule.clone()) {
                    rules.push(json!({
                        "id": check.rule,
                        "shortDescription": { "text": format!("CI gate violation: {}", check.rule) }
                    }));
                }
                results.push(json!({
                    "ruleId": check.rule,
                    "level": "error",
                    "message": { "text": check.message }
                }));
            }
        }
    }

    json!({
        "$schema": "https://json.schemastore.org/sarif-2.1.0.json",
        "version": "2.1.0",
        "runs": [{
            "tool": {
                "driver": {
                    "name": "parqscope",
                    "version": env!("CARGO_PKG_VERSION"),
                    "informationUri": "https://dfbustosus.github.io/parqscope/",
                    "rules": rules
                }
            },
            "results": results
        }]
    })
}
