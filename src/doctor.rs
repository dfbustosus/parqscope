//! Environment diagnostics (`parqscope doctor`) reporting detected engines and install hints.

use crate::engines::{detect_engines, DetectedEngine};

/// Formatted host & engine diagnostic summary.
#[derive(Debug, Clone)]
pub struct DoctorReport {
    /// Host operating system.
    pub os: String,
    /// Host CPU architecture.
    pub arch: String,
    /// Detected query engines.
    pub engines: Vec<DetectedEngine>,
}

/// Runs environment and engine discovery.
pub fn run_doctor() -> DoctorReport {
    DoctorReport {
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        engines: detect_engines(),
    }
}

/// Renders a human-readable terminal summary of [`DoctorReport`].
pub fn format_doctor_report(report: &DoctorReport) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "parqscope {} doctor ({} / {})\n",
        env!("CARGO_PKG_VERSION"),
        report.os,
        report.arch
    ));
    out.push_str("----------------------------------------------------------------\n");
    for eng in &report.engines {
        let status = if eng.available { "OK     " } else { "MISSING" };
        let ver = eng.version.as_deref().unwrap_or("-");
        out.push_str(&format!(
            "  [{status}] {:<14} version: {:<12}",
            eng.kind.as_str(),
            ver
        ));
        if !eng.available {
            out.push_str(&format!("  -> {}", eng.install_hint));
        }
        out.push('\n');
    }
    out
}
