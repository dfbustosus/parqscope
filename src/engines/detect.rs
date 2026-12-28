//! Zero-config local query engine discovery (`parqscope doctor` and `--engines auto`).

use std::process::Command;

use serde::{Deserialize, Serialize};

/// Supported query engine adapter kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EngineKind {
    /// DuckDB (`duckdb` CLI or Python `duckdb` package).
    DuckDb,
    /// Polars (Python `polars` package).
    Polars,
    /// Apache DataFusion (`datafusion-cli` or Python `datafusion` package).
    DataFusion,
    /// Apache PyArrow (Python `pyarrow` package).
    PyArrow,
    /// ClickHouse Local (`clickhouse local`).
    ClickHouse,
    /// Built-in Rust HTTP Range Parquet probe (works with zero external engines).
    BuiltinProbe,
    /// User-supplied shell command (`--cmd`).
    Custom,
}

impl EngineKind {
    /// Parses an engine name from CLI input.
    pub fn parse(s: &str) -> crate::Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "duckdb" => Ok(Self::DuckDb),
            "polars" => Ok(Self::Polars),
            "datafusion" => Ok(Self::DataFusion),
            "pyarrow" | "arrow" => Ok(Self::PyArrow),
            "clickhouse" | "clickhouse-local" => Ok(Self::ClickHouse),
            "probe" | "builtin" | "builtin-probe" => Ok(Self::BuiltinProbe),
            "custom" => Ok(Self::Custom),
            other => Err(crate::Error::Config(format!(
                "unknown engine `{other}` (expected: duckdb, polars, datafusion, pyarrow, clickhouse, probe, custom)"
            ))),
        }
    }

    /// Canonical lowercase engine identifier.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DuckDb => "duckdb",
            Self::Polars => "polars",
            Self::DataFusion => "datafusion",
            Self::PyArrow => "pyarrow",
            Self::ClickHouse => "clickhouse",
            Self::BuiltinProbe => "builtin-probe",
            Self::Custom => "custom",
        }
    }
}

/// How an external engine is invoked on the local host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EngineTransport {
    /// Native CLI binary on `PATH`.
    CliBinary(String),
    /// Python interpreter + module.
    PythonModule(String),
    /// Built-in in-process Rust HTTP Range probe.
    Builtin,
}

/// A discovered engine available on the current machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DetectedEngine {
    /// Engine family.
    pub kind: EngineKind,
    /// Whether the engine is installed and runnable.
    pub available: bool,
    /// Detected version string, if available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Invocation transport.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport: Option<EngineTransport>,
    /// Helpful installation hint when unavailable.
    pub install_hint: String,
}

/// Discovers all supported query engines installed on the host.
pub fn detect_engines() -> Vec<DetectedEngine> {
    let py = find_python();
    vec![
        detect_duckdb(py.as_deref()),
        detect_polars(py.as_deref()),
        detect_datafusion(py.as_deref()),
        detect_pyarrow(py.as_deref()),
        detect_clickhouse(),
        DetectedEngine {
            kind: EngineKind::BuiltinProbe,
            available: true,
            version: Some(env!("CARGO_PKG_VERSION").to_string()),
            transport: Some(EngineTransport::Builtin),
            install_hint: "always built-in".into(),
        },
    ]
}

/// Finds a usable `python3` or `python` executable on `PATH`.
pub fn find_python() -> Option<String> {
    for bin in ["python3", "python"] {
        if let Ok(out) = Command::new(bin).arg("--version").output() {
            if out.status.success() {
                return Some(bin.to_string());
            }
        }
    }
    None
}

fn detect_duckdb(py: Option<&str>) -> DetectedEngine {
    if let Some(ver) = probe_cmd("duckdb", &["--version"]) {
        return DetectedEngine {
            kind: EngineKind::DuckDb,
            available: true,
            version: Some(clean_version(&ver)),
            transport: Some(EngineTransport::CliBinary("duckdb".into())),
            install_hint: "brew install duckdb  # or: uv pip install duckdb".into(),
        };
    }
    if let Some(py_bin) = py {
        if let Some(ver) = probe_python_pkg(py_bin, "duckdb") {
            return DetectedEngine {
                kind: EngineKind::DuckDb,
                available: true,
                version: Some(ver),
                transport: Some(EngineTransport::PythonModule(py_bin.to_string())),
                install_hint: "brew install duckdb  # or: uv pip install duckdb".into(),
            };
        }
    }
    DetectedEngine {
        kind: EngineKind::DuckDb,
        available: false,
        version: None,
        transport: None,
        install_hint: "brew install duckdb  # or: uv pip install duckdb".into(),
    }
}

fn detect_polars(py: Option<&str>) -> DetectedEngine {
    if let Some(py_bin) = py {
        if let Some(ver) = probe_python_pkg(py_bin, "polars") {
            return DetectedEngine {
                kind: EngineKind::Polars,
                available: true,
                version: Some(ver),
                transport: Some(EngineTransport::PythonModule(py_bin.to_string())),
                install_hint: "uv pip install polars".into(),
            };
        }
    }
    DetectedEngine {
        kind: EngineKind::Polars,
        available: false,
        version: None,
        transport: None,
        install_hint: "uv pip install polars".into(),
    }
}

fn detect_datafusion(py: Option<&str>) -> DetectedEngine {
    if let Some(ver) = probe_cmd("datafusion-cli", &["--version"]) {
        return DetectedEngine {
            kind: EngineKind::DataFusion,
            available: true,
            version: Some(clean_version(&ver)),
            transport: Some(EngineTransport::CliBinary("datafusion-cli".into())),
            install_hint: "brew install datafusion  # or: uv pip install datafusion".into(),
        };
    }
    if let Some(py_bin) = py {
        if let Some(ver) = probe_python_pkg(py_bin, "datafusion") {
            return DetectedEngine {
                kind: EngineKind::DataFusion,
                available: true,
                version: Some(ver),
                transport: Some(EngineTransport::PythonModule(py_bin.to_string())),
                install_hint: "brew install datafusion  # or: uv pip install datafusion".into(),
            };
        }
    }
    DetectedEngine {
        kind: EngineKind::DataFusion,
        available: false,
        version: None,
        transport: None,
        install_hint: "brew install datafusion  # or: uv pip install datafusion".into(),
    }
}

fn detect_pyarrow(py: Option<&str>) -> DetectedEngine {
    if let Some(py_bin) = py {
        if let Some(ver) = probe_python_pkg(py_bin, "pyarrow") {
            return DetectedEngine {
                kind: EngineKind::PyArrow,
                available: true,
                version: Some(ver),
                transport: Some(EngineTransport::PythonModule(py_bin.to_string())),
                install_hint: "uv pip install pyarrow".into(),
            };
        }
    }
    DetectedEngine {
        kind: EngineKind::PyArrow,
        available: false,
        version: None,
        transport: None,
        install_hint: "uv pip install pyarrow".into(),
    }
}

fn detect_clickhouse() -> DetectedEngine {
    if let Some(ver) = probe_cmd("clickhouse", &["local", "--version"]) {
        return DetectedEngine {
            kind: EngineKind::ClickHouse,
            available: true,
            version: Some(clean_version(&ver)),
            transport: Some(EngineTransport::CliBinary("clickhouse".into())),
            install_hint: "curl https://clickhouse.com/ | sh".into(),
        };
    }
    DetectedEngine {
        kind: EngineKind::ClickHouse,
        available: false,
        version: None,
        transport: None,
        install_hint: "curl https://clickhouse.com/ | sh".into(),
    }
}

fn probe_cmd(bin: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(bin).args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let first = text.lines().next().unwrap_or("").trim();
    if first.is_empty() {
        let err = String::from_utf8_lossy(&out.stderr);
        let efirst = err.lines().next().unwrap_or("").trim();
        if efirst.is_empty() {
            None
        } else {
            Some(efirst.to_string())
        }
    } else {
        Some(first.to_string())
    }
}

fn probe_python_pkg(py_bin: &str, pkg: &str) -> Option<String> {
    let code = format!("import {pkg}; print(getattr({pkg}, '__version__', 'unknown'))");
    probe_cmd(py_bin, &["-c", &code])
}

fn clean_version(raw: &str) -> String {
    raw.split_whitespace()
        .find(|tok| {
            tok.starts_with('v') && tok.chars().nth(1).is_some_and(|c| c.is_ascii_digit())
                || tok.chars().next().is_some_and(|c| c.is_ascii_digit())
        })
        .unwrap_or(raw)
        .trim_start_matches('v')
        .to_string()
}
