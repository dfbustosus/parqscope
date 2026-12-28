//! Query engine execution adapters (DuckDB, Polars, DataFusion, PyArrow,
//! ClickHouse, custom `--cmd`, and built-in real HTTP Range probe).

use std::time::Instant;

use tokio::process::Command;

use crate::engines::detect::{detect_engines, EngineKind, EngineTransport};
use crate::error::{Error, Result};
use crate::parquet_map::ParquetFileMap;
use crate::trace::events::EngineMetadata;
use crate::trace::identity::canonical_result_hash;

/// Options controlling a single traced engine run.
#[derive(Debug, Clone)]
pub struct RunSpec {
    /// Engine adapter to invoke.
    pub engine: EngineKind,
    /// SQL query string (may reference table `data` or `{{url}}`).
    pub query: String,
    /// Traced HTTP URL of the Parquet file served by [`crate::server::ParquetServer`].
    pub url: String,
    /// Base HTTP URL (`http://127.0.0.1:<port>`).
    pub base_url: String,
    /// Optional custom command template (`--cmd`) when `engine == EngineKind::Custom`.
    pub custom_cmd: Option<String>,
    /// Whether to capture normalized query output rows and compute `result_sha256`.
    pub verify_results: bool,
    /// Optional pre-decoded file map used by [`EngineKind::BuiltinProbe`].
    pub file_map: Option<ParquetFileMap>,
}

/// Executes the configured query engine against `spec.url` and returns [`EngineMetadata`].
pub async fn execute_engine(spec: &RunSpec) -> Result<EngineMetadata> {
    if spec.engine == EngineKind::BuiltinProbe {
        return run_builtin_probe(spec).await;
    }
    if spec.engine == EngineKind::Custom {
        let cmd = spec
            .custom_cmd
            .as_deref()
            .ok_or_else(|| Error::Config("`custom` engine requires `--cmd <command>`".into()))?;
        return run_custom_command(cmd, spec).await;
    }

    let detected = detect_engines()
        .into_iter()
        .find(|d| d.kind == spec.engine)
        .ok_or_else(|| Error::Engine {
            engine: spec.engine.as_str().into(),
            message: "unsupported engine".into(),
        })?;

    if !detected.available {
        return Err(Error::Engine {
            engine: spec.engine.as_str().into(),
            message: format!(
                "engine not installed on this machine (hint: {})",
                detected.install_hint
            ),
        });
    }

    let transport = detected.transport.ok_or_else(|| Error::Engine {
        engine: spec.engine.as_str().into(),
        message: "missing transport".into(),
    })?;

    match (spec.engine, transport) {
        (EngineKind::DuckDb, EngineTransport::CliBinary(bin)) => {
            run_duckdb_cli(&bin, detected.version, spec).await
        }
        (EngineKind::DuckDb, EngineTransport::PythonModule(py)) => {
            run_duckdb_python(&py, detected.version, spec).await
        }
        (EngineKind::Polars, EngineTransport::PythonModule(py)) => {
            run_polars_python(&py, detected.version, spec).await
        }
        (EngineKind::DataFusion, EngineTransport::CliBinary(bin)) => {
            run_datafusion_cli(&bin, detected.version, spec).await
        }
        (EngineKind::DataFusion, EngineTransport::PythonModule(py)) => {
            run_datafusion_python(&py, detected.version, spec).await
        }
        (EngineKind::PyArrow, EngineTransport::PythonModule(py)) => {
            run_pyarrow_python(&py, detected.version, spec).await
        }
        (EngineKind::ClickHouse, EngineTransport::CliBinary(bin)) => {
            run_clickhouse_cli(&bin, detected.version, spec).await
        }
        _ => Err(Error::Engine {
            engine: spec.engine.as_str().into(),
            message: "no compatible invocation transport found".into(),
        }),
    }
}

async fn run_duckdb_cli(
    bin: &str,
    version: Option<String>,
    spec: &RunSpec,
) -> Result<EngineMetadata> {
    let query = resolve_sql_url(&spec.query, &spec.url);
    let script = format!(
        "SET enable_object_cache=false;\n\
         CREATE OR REPLACE VIEW data AS SELECT * FROM read_parquet('{}');\n\
         {query};",
        escape_sql_single(&spec.url)
    );
    let started = Instant::now();
    let out = Command::new(bin)
        .args(["-csv", "-noheader", "-c", &script])
        .output()
        .await
        .map_err(|e| Error::Engine {
            engine: "duckdb".into(),
            message: e.to_string(),
        })?;
    finalize_subprocess(
        "duckdb",
        version,
        Some(format!("{bin} -csv")),
        started,
        out,
        spec.verify_results,
    )
}

async fn run_duckdb_python(
    py: &str,
    version: Option<String>,
    spec: &RunSpec,
) -> Result<EngineMetadata> {
    let py_script = r#"
import sys, duckdb
url, query = sys.argv[1], sys.argv[2]
con = duckdb.connect()
con.execute("SET enable_object_cache=false")
con.execute(f"CREATE VIEW data AS SELECT * FROM read_parquet('{url}')")
rows = con.execute(query).fetchall()
for r in rows:
    print(",".join("" if v is None else str(v) for v in r))
"#;
    let query = resolve_sql_url(&spec.query, &spec.url);
    let started = Instant::now();
    let out = Command::new(py)
        .args(["-c", py_script, &spec.url, &query])
        .output()
        .await
        .map_err(|e| Error::Engine {
            engine: "duckdb".into(),
            message: e.to_string(),
        })?;
    finalize_subprocess(
        "duckdb",
        version,
        Some(format!("{py} -m duckdb")),
        started,
        out,
        spec.verify_results,
    )
}

async fn run_polars_python(
    py: &str,
    version: Option<String>,
    spec: &RunSpec,
) -> Result<EngineMetadata> {
    let py_script = r#"
import sys, polars as pl
url, query = sys.argv[1], sys.argv[2]
lf = pl.scan_parquet(url)
ctx = pl.SQLContext(data=lf)
df = ctx.execute(query).collect()
for row in df.iter_rows():
    print(",".join("" if v is None else str(v) for v in row))
"#;
    let query = resolve_sql_url(&spec.query, &spec.url);
    let started = Instant::now();
    let out = Command::new(py)
        .args(["-c", py_script, &spec.url, &query])
        .output()
        .await
        .map_err(|e| Error::Engine {
            engine: "polars".into(),
            message: e.to_string(),
        })?;
    finalize_subprocess(
        "polars",
        version,
        Some(format!("{py} -m polars")),
        started,
        out,
        spec.verify_results,
    )
}

async fn run_datafusion_cli(
    bin: &str,
    version: Option<String>,
    spec: &RunSpec,
) -> Result<EngineMetadata> {
    let query = resolve_sql_url(&spec.query, &spec.url);
    let script = format!(
        "CREATE EXTERNAL TABLE data STORED AS PARQUET LOCATION '{}';\n{query};",
        escape_sql_single(&spec.url)
    );
    let started = Instant::now();
    let out = Command::new(bin)
        .args(["--format", "csv", "-q", "-c", &script])
        .output()
        .await
        .map_err(|e| Error::Engine {
            engine: "datafusion".into(),
            message: e.to_string(),
        })?;
    finalize_subprocess(
        "datafusion",
        version,
        Some(format!("{bin} -c")),
        started,
        out,
        spec.verify_results,
    )
}

async fn run_datafusion_python(
    py: &str,
    version: Option<String>,
    spec: &RunSpec,
) -> Result<EngineMetadata> {
    let py_script = r#"
import sys, datafusion
url, query = sys.argv[1], sys.argv[2]
ctx = datafusion.SessionContext()
ctx.register_parquet("data", url)
batches = ctx.sql(query).collect()
for b in batches:
    for row in b.to_pylist():
        print(",".join("" if v is None else str(v) for v in row.values()))
"#;
    let query = resolve_sql_url(&spec.query, &spec.url);
    let started = Instant::now();
    let out = Command::new(py)
        .args(["-c", py_script, &spec.url, &query])
        .output()
        .await
        .map_err(|e| Error::Engine {
            engine: "datafusion".into(),
            message: e.to_string(),
        })?;
    finalize_subprocess(
        "datafusion",
        version,
        Some(format!("{py} -m datafusion")),
        started,
        out,
        spec.verify_results,
    )
}

async fn run_pyarrow_python(
    py: &str,
    version: Option<String>,
    spec: &RunSpec,
) -> Result<EngineMetadata> {
    let py_script = r#"
import sys, urllib.request, pyarrow.parquet as pq
url = sys.argv[1]
class HttpRangeFile:
    def __init__(self, u):
        self.u = u
        req = urllib.request.Request(u, method="HEAD")
        with urllib.request.urlopen(req) as resp:
            self.size = int(resp.headers["Content-Length"])
        self.pos = 0
    def seek(self, offset, whence=0):
        if whence == 0: self.pos = offset
        elif whence == 1: self.pos += offset
        elif whence == 2: self.pos = self.size + offset
        return self.pos
    def tell(self): return self.pos
    def readable(self): return True
    def seekable(self): return True
    def read(self, n=-1):
        if self.pos >= self.size: return b""
        end = self.size - 1 if n < 0 else min(self.size - 1, self.pos + n - 1)
        req = urllib.request.Request(self.u, headers={"Range": f"bytes={self.pos}-{end}"})
        with urllib.request.urlopen(req) as resp:
            data = resp.read()
        self.pos += len(data)
        return data
pf = pq.ParquetFile(HttpRangeFile(url))
print(pf.metadata.num_rows)
"#;
    let started = Instant::now();
    let out = Command::new(py)
        .args(["-c", py_script, &spec.url])
        .output()
        .await
        .map_err(|e| Error::Engine {
            engine: "pyarrow".into(),
            message: e.to_string(),
        })?;
    finalize_subprocess(
        "pyarrow",
        version,
        Some(format!("{py} -m pyarrow")),
        started,
        out,
        spec.verify_results,
    )
}

async fn run_clickhouse_cli(
    bin: &str,
    version: Option<String>,
    spec: &RunSpec,
) -> Result<EngineMetadata> {
    let query = spec
        .query
        .replace(
            "{{url}}",
            &format!("url('{}', 'Parquet')", escape_sql_single(&spec.url)),
        )
        .replace(
            "FROM data",
            &format!("FROM url('{}', 'Parquet')", escape_sql_single(&spec.url)),
        );
    let started = Instant::now();
    let out = Command::new(bin)
        .args(["local", "--format", "CSV", "--query", &query])
        .output()
        .await
        .map_err(|e| Error::Engine {
            engine: "clickhouse".into(),
            message: e.to_string(),
        })?;
    finalize_subprocess(
        "clickhouse",
        version,
        Some(format!("{bin} local")),
        started,
        out,
        spec.verify_results,
    )
}

async fn run_custom_command(cmd_template: &str, spec: &RunSpec) -> Result<EngineMetadata> {
    let resolved = cmd_template
        .replace("{{url}}", &spec.url)
        .replace("$PARQSCOPE_URL", &spec.url);
    let started = Instant::now();
    let out = if cfg!(windows) {
        Command::new("cmd")
            .args(["/C", &resolved])
            .env("PARQSCOPE_URL", &spec.url)
            .env("PARQSCOPE_BASE_URL", &spec.base_url)
            .env("PARQSCOPE_QUERY", &spec.query)
            .output()
            .await
    } else {
        Command::new("sh")
            .args(["-c", &resolved])
            .env("PARQSCOPE_URL", &spec.url)
            .env("PARQSCOPE_BASE_URL", &spec.base_url)
            .env("PARQSCOPE_QUERY", &spec.query)
            .output()
            .await
    }
    .map_err(|e| Error::Engine {
        engine: "custom".into(),
        message: e.to_string(),
    })?;
    finalize_subprocess(
        "custom",
        None,
        Some(cmd_template.to_string()),
        started,
        out,
        spec.verify_results,
    )
}

/// Built-in zero-dependency Rust Parquet HTTP Range reader that performs real
/// `HEAD`, tail footer fetch, column projection, and row-group min/max pruning
/// against the live loopback Range server.
async fn run_builtin_probe(spec: &RunSpec) -> Result<EngineMetadata> {
    let started = Instant::now();
    let client = reqwest::Client::builder()
        .user_agent(format!("parqscope-probe/{}", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|e| Error::Http(e.to_string()))?;

    // 1. HEAD to discover file size
    let head = client
        .head(&spec.url)
        .send()
        .await
        .map_err(|e| Error::Http(e.to_string()))?;
    let file_size: u64 = head
        .headers()
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    // 2. Speculative 64 KiB tail fetch for footer + magic (matching DuckDB/Polars behavior)
    let tail_size = 64 * 1024_u64.min(file_size);
    if tail_size > 0 {
        let tail_start = file_size - tail_size;
        let resp = client
            .get(&spec.url)
            .header("Range", format!("bytes={tail_start}-{}", file_size - 1))
            .send()
            .await
            .map_err(|e| Error::Http(e.to_string()))?;
        let _ = resp.bytes().await.map_err(|e| Error::Http(e.to_string()))?;
    }

    // 3. Parse simple projected columns & equality predicate from SQL query
    let mut rows_matched_estimate = 0_u64;
    if let Some(map) = &spec.file_map {
        // Ensure full footer is fetched if footer > 64 KiB
        if map.footer_offset < file_size.saturating_sub(tail_size) {
            let resp = client
                .get(&spec.url)
                .header(
                    "Range",
                    format!(
                        "bytes={}-{}",
                        map.footer_offset,
                        file_size.saturating_sub(tail_size + 1)
                    ),
                )
                .send()
                .await
                .map_err(|e| Error::Http(e.to_string()))?;
            let _ = resp.bytes().await.map_err(|e| Error::Http(e.to_string()))?;
        }

        let q_lower = spec.query.to_ascii_lowercase();
        let wanted_cols: Vec<usize> = map
            .columns
            .iter()
            .filter(|c| {
                q_lower.contains(&c.name.to_ascii_lowercase()) || q_lower.contains("select *")
            })
            .map(|c| c.index)
            .collect();
        let active_cols = if wanted_cols.is_empty() {
            (0..map.num_columns.min(2)).collect::<Vec<_>>()
        } else {
            wanted_cols
        };

        let eq_filter = extract_simple_int_equality(&spec.query);

        for rg in 0..map.num_row_groups {
            // Evaluate row-group min/max pruning if a simple `col = N` predicate is present
            if let Some((ref pred_col, pred_val)) = eq_filter {
                if let Some(chunk) = map
                    .chunks
                    .iter()
                    .find(|c| c.row_group == rg && c.column_name.eq_ignore_ascii_case(pred_col))
                {
                    let min_i = chunk
                        .min_value
                        .as_deref()
                        .and_then(|s| s.parse::<i64>().ok());
                    let max_i = chunk
                        .max_value
                        .as_deref()
                        .and_then(|s| s.parse::<i64>().ok());
                    if let (Some(lo), Some(hi)) = (min_i, max_i) {
                        if pred_val < lo || pred_val > hi {
                            continue; // Pruned!
                        }
                    }
                }
            }

            if let Some(rg_info) = map.row_groups.get(rg) {
                rows_matched_estimate = rows_matched_estimate.saturating_add(rg_info.num_rows);
            }

            for &col_idx in &active_cols {
                if let Some(chunk) = map
                    .chunks
                    .iter()
                    .find(|c| c.row_group == rg && c.column_index == col_idx)
                {
                    if chunk.end_offset > chunk.start_offset {
                        let resp = client
                            .get(&spec.url)
                            .header(
                                "Range",
                                format!("bytes={}-{}", chunk.start_offset, chunk.end_offset - 1),
                            )
                            .send()
                            .await
                            .map_err(|e| Error::Http(e.to_string()))?;
                        let _ = resp.bytes().await.map_err(|e| Error::Http(e.to_string()))?;
                    }
                }
            }
        }
    }

    let wall_time_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    Ok(EngineMetadata {
        name: "builtin-probe".into(),
        version: Some(env!("CARGO_PKG_VERSION").to_string()),
        command: Some("parqscope builtin HTTP Range probe".into()),
        result_rows: Some(rows_matched_estimate),
        result_sha256: None,
        exit_code: 0,
        wall_time_ms,
    })
}

fn extract_simple_int_equality(sql: &str) -> Option<(String, i64)> {
    let lower = sql.to_ascii_lowercase();
    let idx = lower.find("where ")?;
    let rest = &sql[idx + 6..];
    let eq_pos = rest.find('=')?;
    let lhs = rest[..eq_pos].split_whitespace().last()?.trim();
    let rhs = rest[eq_pos + 1..]
        .trim()
        .split(|c: char| !c.is_ascii_digit() && c != '-')
        .next()?;
    let val = rhs.parse::<i64>().ok()?;
    Some((lhs.to_string(), val))
}

fn finalize_subprocess(
    engine: &str,
    version: Option<String>,
    command: Option<String>,
    started: Instant,
    out: std::process::Output,
    verify_results: bool,
) -> Result<EngineMetadata> {
    let wall_time_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let exit_code = out.status.code().unwrap_or(-1);
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        return Err(Error::Engine {
            engine: engine.into(),
            message: if stderr.is_empty() {
                format!("exited with code {exit_code}")
            } else {
                stderr
            },
        });
    }

    let stdout = String::from_utf8_lossy(&out.stdout);
    let lines: Vec<String> = stdout
        .lines()
        .map(|l| l.trim().to_string())
        .filter(|l| !l.is_empty())
        .collect();
    let result_rows = Some(lines.len() as u64);
    let result_sha256 = if verify_results {
        Some(canonical_result_hash(&lines))
    } else {
        None
    };

    Ok(EngineMetadata {
        name: engine.into(),
        version,
        command,
        result_rows,
        result_sha256,
        exit_code,
        wall_time_ms,
    })
}

fn resolve_sql_url(query: &str, url: &str) -> String {
    query.replace("{{url}}", &format!("'{}'", escape_sql_single(url)))
}

fn escape_sql_single(s: &str) -> String {
    s.replace('\'', "''")
}
