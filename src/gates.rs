//! Declarative CI SLO and baseline regression gate evaluator.

use serde::{Deserialize, Serialize};

use crate::analyze::{diff_analyses, TraceDiff};
use crate::error::{Error, Result};
use crate::trace::TraceReport;

/// Declarative multi-metric SLO thresholds (`--slo key=value,...`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SloPolicy {
    /// Maximum allowed total bytes downloaded (in MiB).
    pub max_bytes_mib: Option<f64>,
    /// Maximum allowed HTTP request count.
    pub max_http_requests: Option<usize>,
    /// Maximum allowed overlap percentage (`0..100`).
    pub max_overlap_pct: Option<f64>,
    /// Minimum required row-group pruning percentage (`0..100`).
    pub min_pruning_pct: Option<f64>,
    /// Maximum allowed unranged full-file GET scans (commonly `0`).
    pub max_full_scans: Option<usize>,
    /// Maximum allowed byte regression percentage vs baseline.
    pub max_bytes_regression_pct: Option<f64>,
    /// Maximum allowed HTTP request regression percentage vs baseline.
    pub max_requests_regression_pct: Option<f64>,
}

impl SloPolicy {
    /// Parses a comma-separated `--slo` policy string (e.g.
    /// `max_bytes_mib=2.0,max_http_requests=25,max_overlap_pct=5,min_pruning_pct=80,max_full_scans=0`).
    pub fn parse(expr: &str) -> Result<Self> {
        let mut policy = Self::default();
        for item in expr.split(',') {
            let trimmed = item.trim();
            if trimmed.is_empty() {
                continue;
            }
            let (key, val) = trimmed.split_once('=').ok_or_else(|| {
                Error::Config(format!(
                    "invalid SLO clause `{trimmed}` (expected key=value)"
                ))
            })?;
            let k = key.trim().to_ascii_lowercase();
            let v = val.trim();
            match k.as_str() {
                "max_bytes_mib" => {
                    policy.max_bytes_mib = Some(parse_f64(&k, v)?);
                }
                "max_http_requests" | "max_requests" => {
                    policy.max_http_requests = Some(parse_usize(&k, v)?);
                }
                "max_overlap_pct" => {
                    policy.max_overlap_pct = Some(parse_f64(&k, v)?);
                }
                "min_pruning_pct" | "min_row_group_pruning_pct" => {
                    policy.min_pruning_pct = Some(parse_f64(&k, v)?);
                }
                "max_full_scans" | "max_full_file_scans" => {
                    policy.max_full_scans = Some(parse_usize(&k, v)?);
                }
                "max_bytes_regression_pct" => {
                    policy.max_bytes_regression_pct = Some(parse_f64(&k, v)?);
                }
                "max_requests_regression_pct" => {
                    policy.max_requests_regression_pct = Some(parse_f64(&k, v)?);
                }
                other => {
                    return Err(Error::Config(format!(
                        "unknown SLO key `{other}` (expected: max_bytes_mib, max_http_requests, max_overlap_pct, min_pruning_pct, max_full_scans, max_bytes_regression_pct, max_requests_regression_pct)"
                    )));
                }
            }
        }
        Ok(policy)
    }

    /// Returns true if no threshold is configured.
    pub fn is_empty(&self) -> bool {
        self.max_bytes_mib.is_none()
            && self.max_http_requests.is_none()
            && self.max_overlap_pct.is_none()
            && self.min_pruning_pct.is_none()
            && self.max_full_scans.is_none()
            && self.max_bytes_regression_pct.is_none()
            && self.max_requests_regression_pct.is_none()
    }
}

/// Single evaluated CI gate rule outcome.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GateCheck {
    /// Stable rule identifier (e.g. `slo.max_bytes_mib`).
    pub rule: String,
    /// True if the check passed.
    pub passed: bool,
    /// Human-readable summary of actual vs threshold.
    pub message: String,
}

/// Complete CI gate evaluation verdict.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GateVerdict {
    /// True if every configured check passed.
    pub passed: bool,
    /// Individual check outcomes.
    pub checks: Vec<GateCheck>,
    /// Optional diff against baseline trace.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub diff: Option<TraceDiff>,
}

/// Evaluates `policy` against `candidate` and optional `baseline`.
pub fn evaluate_gate(
    candidate: &TraceReport,
    baseline: Option<&TraceReport>,
    policy: &SloPolicy,
) -> GateVerdict {
    let mut checks = Vec::new();
    let a = &candidate.analysis;
    let mib = a.total_bytes_downloaded as f64 / (1024.0 * 1024.0);

    if let Some(limit) = policy.max_bytes_mib {
        let passed = mib <= limit;
        checks.push(GateCheck {
            rule: "slo.max_bytes_mib".into(),
            passed,
            message: format!("downloaded {mib:.3} MiB (limit <= {limit:.3} MiB)"),
        });
    }

    if let Some(limit) = policy.max_http_requests {
        let passed = a.http_request_count <= limit;
        checks.push(GateCheck {
            rule: "slo.max_http_requests".into(),
            passed,
            message: format!("{} HTTP requests (limit <= {limit})", a.http_request_count),
        });
    }

    if let Some(limit) = policy.max_overlap_pct {
        let passed = a.overlap_pct <= limit;
        checks.push(GateCheck {
            rule: "slo.max_overlap_pct".into(),
            passed,
            message: format!("overlap {:.2}% (limit <= {limit:.2}%)", a.overlap_pct),
        });
    }

    if let Some(min_prune) = policy.min_pruning_pct {
        let passed = a.row_group_pruning_pct >= min_prune;
        checks.push(GateCheck {
            rule: "slo.min_pruning_pct".into(),
            passed,
            message: format!(
                "row-group pruning {:.1}% (limit >= {min_prune:.1}%)",
                a.row_group_pruning_pct
            ),
        });
    }

    if let Some(max_full) = policy.max_full_scans {
        let passed = a.full_get_count <= max_full;
        checks.push(GateCheck {
            rule: "slo.max_full_scans".into(),
            passed,
            message: format!(
                "{} full-file GET scan(s) (limit <= {max_full})",
                a.full_get_count
            ),
        });
    }

    let diff = baseline.map(|base| {
        diff_analyses(
            base.display_label(),
            &base.engine,
            &base.analysis,
            candidate.display_label(),
            &candidate.engine,
            &candidate.analysis,
        )
    });

    if let Some(d) = &diff {
        if let Some(max_reg) = policy.max_bytes_regression_pct {
            let passed = d.bytes_change_pct <= max_reg;
            checks.push(GateCheck {
                rule: "baseline.max_bytes_regression_pct".into(),
                passed,
                message: format!(
                    "bytes delta {:+.2}% ({} -> {} B, limit <= +{max_reg:.2}%)",
                    d.bytes_change_pct, d.baseline_bytes, d.candidate_bytes
                ),
            });
        }
        if let Some(max_reg) = policy.max_requests_regression_pct {
            let passed = d.requests_change_pct <= max_reg;
            checks.push(GateCheck {
                rule: "baseline.max_requests_regression_pct".into(),
                passed,
                message: format!(
                    "HTTP requests delta {:+.2}% ({} -> {}, limit <= +{max_reg:.2}%)",
                    d.requests_change_pct, d.baseline_requests, d.candidate_requests
                ),
            });
        }
        if d.results_match == Some(false) {
            checks.push(GateCheck {
                rule: "baseline.result_parity".into(),
                passed: false,
                message: "query result SHA-256 diverged from baseline".into(),
            });
        }
    }

    let passed = checks.iter().all(|c| c.passed);
    GateVerdict {
        passed,
        checks,
        diff,
    }
}

fn parse_f64(k: &str, v: &str) -> Result<f64> {
    v.parse::<f64>()
        .map_err(|_| Error::Config(format!("invalid float for `{k}`: `{v}`")))
}

fn parse_usize(k: &str, v: &str) -> Result<usize> {
    v.parse::<usize>()
        .map_err(|_| Error::Config(format!("invalid integer for `{k}`: `{v}`")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_slo_policy() {
        let p = SloPolicy::parse(
            "max_bytes_mib=1.5,max_http_requests=20,max_overlap_pct=5,min_pruning_pct=85,max_full_scans=0",
        )
        .unwrap();
        assert_eq!(p.max_bytes_mib, Some(1.5));
        assert_eq!(p.max_http_requests, Some(20));
        assert_eq!(p.max_overlap_pct, Some(5.0));
        assert_eq!(p.min_pruning_pct, Some(85.0));
        assert_eq!(p.max_full_scans, Some(0));
    }
}
