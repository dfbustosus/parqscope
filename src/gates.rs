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
    /// Maximum allowed causal serial HTTP round-trip waves.
    pub max_serial_waves: Option<usize>,
    /// Maximum allowed coalescing gap waste percentage (`0..=100`).
    pub max_coalescing_gap_pct: Option<f64>,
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
                "max_serial_waves" => {
                    policy.max_serial_waves = Some(parse_usize(&k, v)?);
                }
                "max_coalescing_gap_pct" => {
                    let pct = parse_f64(&k, v)?;
                    if !pct.is_finite() || !(0.0..=100.0).contains(&pct) {
                        return Err(Error::Config(format!(
                            "invalid percentage for `{k}`: `{v}` (expected 0..=100)"
                        )));
                    }
                    policy.max_coalescing_gap_pct = Some(pct);
                }
                "max_bytes_regression_pct" => {
                    policy.max_bytes_regression_pct = Some(parse_f64(&k, v)?);
                }
                "max_requests_regression_pct" => {
                    policy.max_requests_regression_pct = Some(parse_f64(&k, v)?);
                }
                other => {
                    return Err(Error::Config(format!(
                        "unknown SLO key `{other}` (expected: max_bytes_mib, max_http_requests, max_overlap_pct, min_pruning_pct, max_full_scans, max_serial_waves, max_coalescing_gap_pct, max_bytes_regression_pct, max_requests_regression_pct)"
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
            && self.max_serial_waves.is_none()
            && self.max_coalescing_gap_pct.is_none()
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

    if let Some(max_waves) = policy.max_serial_waves {
        let passed = a.serial_waves <= max_waves;
        checks.push(GateCheck {
            rule: "slo.max_serial_waves".into(),
            passed,
            message: format!(
                "{} causal serial wave(s) (limit <= {max_waves})",
                a.serial_waves
            ),
        });
    }

    if let Some(max_gap_pct) = policy.max_coalescing_gap_pct {
        let gap_pct = if a.total_bytes_downloaded == 0 {
            0.0
        } else {
            (a.coalescing_gap_bytes as f64 / a.total_bytes_downloaded as f64) * 100.0
        };
        let passed = gap_pct <= max_gap_pct;
        checks.push(GateCheck {
            rule: "slo.max_coalescing_gap_pct".into(),
            passed,
            message: format!(
                "coalescing gap waste {gap_pct:.2}% ({} / {} B, limit <= {max_gap_pct:.2}%)",
                a.coalescing_gap_bytes, a.total_bytes_downloaded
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

/// Asserts that a [`GateVerdict`] passed all configured checks, returning
/// `Err(Error::GateFailed(...))` with a formatted summary of every failure otherwise.
///
/// Designed for ergonomic one-line SLO enforcement inside `cargo test` suites.
pub fn assert_gate_passes(verdict: &GateVerdict) -> Result<()> {
    if verdict.passed {
        return Ok(());
    }
    let failures: Vec<String> = verdict
        .checks
        .iter()
        .filter(|c| !c.passed)
        .map(|c| format!("{}: {}", c.rule, c.message))
        .collect();
    let summary = if failures.is_empty() {
        "SLO gate failed".to_string()
    } else {
        format!(
            "{} gate check(s) failed: {}",
            failures.len(),
            failures.join("; ")
        )
    };
    Err(Error::GateFailed(summary))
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
    use crate::analyze::{RegionCategoryBreakdown, TraceAnalysis};
    use crate::trace::{EngineMetadata, NetworkProfile, RunEnvironment, TRACE_SCHEMA_VERSION};

    fn sample_report(
        serial_waves: usize,
        total_bytes: u64,
        coalescing_gap_bytes: u64,
    ) -> TraceReport {
        TraceReport {
            schema_version: TRACE_SCHEMA_VERSION.to_string(),
            trace_id: "0123456789abcdef".to_string(),
            label: Some("sample".to_string()),
            query: None,
            query_sha256: None,
            environment: RunEnvironment::current(),
            network_profile: NetworkProfile::local(),
            engine: EngineMetadata {
                name: "test".to_string(),
                version: None,
                command: None,
                result_rows: None,
                result_sha256: None,
                exit_code: 0,
                wall_time_ms: 10,
            },
            files: Vec::new(),
            requests: Vec::new(),
            analysis: TraceAnalysis {
                total_file_bytes: 1_000_000,
                total_bytes_downloaded: total_bytes,
                unique_bytes_downloaded: total_bytes,
                overlap_bytes: 0,
                overlap_pct: 0.0,
                dataset_coverage_pct: 10.0,
                http_request_count: 4,
                full_get_count: 0,
                aborted_request_count: 0,
                row_groups_touched: 1,
                total_row_groups: 10,
                row_group_pruning_pct: 90.0,
                category_breakdown: RegionCategoryBreakdown::default(),
                serial_waves,
                coalescing_gap_bytes,
                projected_s3_rtt_ms: (serial_waves as u64) * 20,
                files: Vec::new(),
                lakehouse: None,
                diagnostics: Vec::new(),
            },
        }
    }

    #[test]
    fn parses_slo_policy() {
        let p = SloPolicy::parse(
            "max_bytes_mib=1.5,max_http_requests=20,max_overlap_pct=5,min_pruning_pct=85,max_full_scans=0,max_serial_waves=3,max_coalescing_gap_pct=12.5",
        )
        .unwrap();
        assert_eq!(p.max_bytes_mib, Some(1.5));
        assert_eq!(p.max_http_requests, Some(20));
        assert_eq!(p.max_overlap_pct, Some(5.0));
        assert_eq!(p.min_pruning_pct, Some(85.0));
        assert_eq!(p.max_full_scans, Some(0));
        assert_eq!(p.max_serial_waves, Some(3));
        assert_eq!(p.max_coalescing_gap_pct, Some(12.5));
        assert!(!p.is_empty());

        // Out-of-range coalescing gap percentage must be rejected.
        assert!(SloPolicy::parse("max_coalescing_gap_pct=-1").is_err());
        assert!(SloPolicy::parse("max_coalescing_gap_pct=100.1").is_err());
        assert!(SloPolicy::parse("max_coalescing_gap_pct=NaN").is_err());
    }

    #[test]
    fn evaluates_serial_waves_coalescing_gap_and_assert_gate_passes() {
        let report = sample_report(4, 100_000, 15_000); // 15% coalescing gap waste

        let passing_policy =
            SloPolicy::parse("max_serial_waves=4,max_coalescing_gap_pct=15").unwrap();
        let passing_verdict = evaluate_gate(&report, None, &passing_policy);
        assert!(passing_verdict.passed);
        assert_gate_passes(&passing_verdict).unwrap();

        let failing_policy =
            SloPolicy::parse("max_serial_waves=2,max_coalescing_gap_pct=10").unwrap();
        let failing_verdict = evaluate_gate(&report, None, &failing_policy);
        assert!(!failing_verdict.passed);
        let err = assert_gate_passes(&failing_verdict).unwrap_err();
        assert!(matches!(err, Error::GateFailed(_)));
        let msg = err.to_string();
        assert!(msg.contains("slo.max_serial_waves"));
        assert!(msg.contains("slo.max_coalescing_gap_pct"));
    }
}
