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

/// Guided first-run screen shown when `parqscope` is invoked with no subcommand.
pub fn format_first_run(report: &DoctorReport) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "parqscope {} — see every byte SQL engines download from Parquet over HTTP\n\n",
        env!("CARGO_PKG_VERSION")
    ));
    out.push_str("Start here:\n");
    out.push_str(
        "  parqscope demo --ui          see the sorted-vs-shuffled experiment, no files needed\n",
    );
    out.push_str("  parqscope data.parquet       audit a file's layout (also https://, s3://, gs://, hf:// URLs)\n");
    out.push_str(
        "  parqscope run data.parquet --query \"SELECT ...\"   trace what a query downloads\n\n",
    );
    out.push_str(&format_doctor_report(report));
    out.push_str("\nFull command list: parqscope --help\n");
    out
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
    let external_ready = report
        .engines
        .iter()
        .any(|eng| eng.available && eng.kind != crate::engines::EngineKind::BuiltinProbe);
    out.push_str("----------------------------------------------------------------\n");
    if external_ready {
        out.push_str("Next: parqscope demo --ui\n");
    } else {
        out.push_str(
            "No external query engine detected. The built-in probe still works:\n  parqscope demo --ui\n",
        );
    }
    out.push_str("Then: parqscope run data.parquet --query query.sql --engine auto --ui\n");
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engines::EngineKind;

    fn engine(kind: EngineKind, available: bool) -> DetectedEngine {
        DetectedEngine {
            kind,
            available,
            version: available.then(|| "1.0.0".to_string()),
            transport: None,
            install_hint: "install hint".into(),
        }
    }

    #[test]
    fn doctor_report_points_new_users_to_demo_ui() {
        let report = DoctorReport {
            os: "macos".into(),
            arch: "aarch64".into(),
            engines: vec![
                engine(EngineKind::BuiltinProbe, true),
                engine(EngineKind::DuckDb, false),
            ],
        };
        let text = format_doctor_report(&report);
        assert!(text.contains("No external query engine detected"));
        assert!(text.contains("parqscope demo --ui"));
        assert!(text.contains("parqscope run data.parquet"));
    }

    #[test]
    fn doctor_report_skips_missing_engine_banner_when_duckdb_is_ready() {
        let report = DoctorReport {
            os: "linux".into(),
            arch: "x86_64".into(),
            engines: vec![
                engine(EngineKind::BuiltinProbe, true),
                engine(EngineKind::DuckDb, true),
            ],
        };
        let text = format_doctor_report(&report);
        assert!(text.contains("Next: parqscope demo --ui"));
        assert!(!text.contains("No external query engine detected"));
    }

    #[test]
    fn first_run_screen_points_new_users_to_demo_and_help() {
        let report = DoctorReport {
            os: "macos".into(),
            arch: "aarch64".into(),
            engines: vec![
                engine(EngineKind::BuiltinProbe, true),
                engine(EngineKind::DuckDb, false),
            ],
        };
        let text = format_first_run(&report);
        assert!(text.contains("Start here:"));
        assert!(text.contains("parqscope demo --ui"));
        assert!(text.contains("parqscope --help"));
        assert!(text.contains("builtin-probe"));
    }
}
