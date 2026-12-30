//! Zero-config local query engine discovery (`parqscope doctor` and `--engines auto`).

use std::process::Command;

use serde::{Deserialize, Serialize};

/// ClickHouse `remote_filesystem_read_method` preset used for HTTP Parquet reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClickHouseReadMethod {
    /// Single-threaded `read` method (`pread` / HTTP Range).
    Read,
    /// Parallel `threadpool` method (ClickHouse default on many builds).
    Threadpool,
}

impl ClickHouseReadMethod {
    /// Parses a ClickHouse read-method name from CLI or engine-alias input.
    pub fn parse(s: &str) -> crate::Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "read" | "pread" => Ok(Self::Read),
            "threadpool" | "thread-pool" | "thread_pool" => Ok(Self::Threadpool),
            other => Err(crate::Error::Config(format!(
                "unknown ClickHouse read method `{other}` (expected: read, threadpool)"
            ))),
        }
    }

    /// Canonical ClickHouse setting value.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Threadpool => "threadpool",
        }
    }

    /// Engine identifier stamped onto traces for this preset.
    pub const fn engine_name(self) -> &'static str {
        match self {
            Self::Read => "clickhouse-read",
            Self::Threadpool => "clickhouse-threadpool",
        }
    }

    /// Extracts a preset from engine aliases such as `clickhouse-read`.
    pub fn from_engine_alias(engine: &str) -> Option<Self> {
        match engine.trim().to_ascii_lowercase().as_str() {
            "clickhouse-read" | "clickhouse_read" => Some(Self::Read),
            "clickhouse-threadpool" | "clickhouse_threadpool" | "clickhouse-thread-pool" => {
                Some(Self::Threadpool)
            }
            _ => None,
        }
    }
}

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
    /// Apache Spark (`spark-sql` CLI or Python `pyspark` package).
    Spark,
    /// Trino CLI (`trino` / `trino-cli`) against a running coordinator.
    Trino,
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
            "clickhouse" | "clickhouse-local" | "clickhouse-read" | "clickhouse_read"
            | "clickhouse-threadpool" | "clickhouse_threadpool" | "clickhouse-thread-pool" => {
                Ok(Self::ClickHouse)
            }
            "spark" | "pyspark" | "spark-sql" | "sparksql" => Ok(Self::Spark),
            "trino" | "trino-cli" | "presto" => Ok(Self::Trino),
            "probe" | "builtin" | "builtin-probe" => Ok(Self::BuiltinProbe),
            "custom" => Ok(Self::Custom),
            other => Err(crate::Error::Config(format!(
                "unknown engine `{other}` (expected: duckdb, polars, datafusion, pyarrow, clickhouse, clickhouse-read, clickhouse-threadpool, spark, trino, probe, custom)"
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
            Self::Spark => "spark",
            Self::Trino => "trino",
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
        detect_spark(py.as_deref()),
        detect_trino(),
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

fn detect_spark(py: Option<&str>) -> DetectedEngine {
    const HINT: &str =
        "uv pip install pyspark  # or install Apache Spark and put spark-sql on PATH";
    if let Some(py_bin) = py {
        if let Some(ver) = probe_python_pkg(py_bin, "pyspark") {
            return DetectedEngine {
                kind: EngineKind::Spark,
                available: true,
                version: Some(ver),
                transport: Some(EngineTransport::PythonModule(py_bin.to_string())),
                install_hint: HINT.into(),
            };
        }
    }
    if let Some(ver) = probe_cmd("spark-sql", &["--version"]) {
        return DetectedEngine {
            kind: EngineKind::Spark,
            available: true,
            version: Some(clean_version(&ver)),
            transport: Some(EngineTransport::CliBinary("spark-sql".into())),
            install_hint: HINT.into(),
        };
    }
    DetectedEngine {
        kind: EngineKind::Spark,
        available: false,
        version: None,
        transport: None,
        install_hint: HINT.into(),
    }
}

fn detect_trino() -> DetectedEngine {
    const HINT: &str =
        "install the Trino CLI and start a coordinator (default http://127.0.0.1:8080; override PARQSCOPE_TRINO_SERVER)";
    for bin in ["trino", "trino-cli"] {
        if let Some(ver) = probe_cmd(bin, &["--version"]) {
            return DetectedEngine {
                kind: EngineKind::Trino,
                available: true,
                version: Some(clean_version(&ver)),
                transport: Some(EngineTransport::CliBinary(bin.into())),
                install_hint: HINT.into(),
            };
        }
    }
    DetectedEngine {
        kind: EngineKind::Trino,
        available: false,
        version: None,
        transport: None,
        install_hint: HINT.into(),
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
        let efirst = err
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())
            .unwrap_or("");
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

#[cfg(test)]
mod tests {
    use super::EngineKind;

    #[test]
    fn parse_accepts_spark_and_trino_aliases() {
        assert_eq!(EngineKind::parse("spark").unwrap(), EngineKind::Spark);
        assert_eq!(EngineKind::parse("pyspark").unwrap(), EngineKind::Spark);
        assert_eq!(EngineKind::parse("spark-sql").unwrap(), EngineKind::Spark);
        assert_eq!(EngineKind::parse("trino").unwrap(), EngineKind::Trino);
        assert_eq!(EngineKind::parse("trino-cli").unwrap(), EngineKind::Trino);
        assert_eq!(EngineKind::parse("presto").unwrap(), EngineKind::Trino);
        assert_eq!(EngineKind::Spark.as_str(), "spark");
        assert_eq!(EngineKind::Trino.as_str(), "trino");
        assert_eq!(
            EngineKind::parse("clickhouse-read").unwrap(),
            EngineKind::ClickHouse
        );
        assert_eq!(
            EngineKind::parse("clickhouse-threadpool").unwrap(),
            EngineKind::ClickHouse
        );
        assert_eq!(
            super::ClickHouseReadMethod::from_engine_alias("clickhouse-read"),
            Some(super::ClickHouseReadMethod::Read)
        );
        assert_eq!(
            super::ClickHouseReadMethod::parse("threadpool").unwrap(),
            super::ClickHouseReadMethod::Threadpool
        );
    }
}
