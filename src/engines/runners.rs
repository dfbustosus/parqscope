//! Query engine execution adapters (DuckDB, Polars, DataFusion, PyArrow,
//! ClickHouse, Spark, Trino, custom `--cmd`, and built-in real HTTP Range probe).

use std::time::Instant;

use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::statistics::Statistics;
use tokio::process::Command;

use crate::engines::detect::{detect_engines, ClickHouseReadMethod, EngineKind, EngineTransport};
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
    /// Optional pre-decoded file map (retained for API compatibility; `builtin-probe`
    /// decodes Parquet Thrift metadata strictly from HTTP wire bytes).
    pub file_map: Option<ParquetFileMap>,
    /// Optional ClickHouse `remote_filesystem_read_method` preset.
    pub clickhouse_read_method: Option<ClickHouseReadMethod>,
    /// True when the traced path is a directory dataset rather than a single file.
    pub directory_dataset: bool,
    /// HTTP URLs of every Parquet object in a directory dataset.
    pub file_urls: Vec<String>,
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
                "engine not installed on this machine (hint: {}; or use --engine probe)",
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
        (EngineKind::Spark, EngineTransport::CliBinary(bin)) => {
            run_spark_sql_cli(&bin, detected.version, spec).await
        }
        (EngineKind::Spark, EngineTransport::PythonModule(py)) => {
            run_spark_python(&py, detected.version, spec).await
        }
        (EngineKind::Trino, EngineTransport::CliBinary(bin)) => {
            run_trino_cli(&bin, detected.version, spec).await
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
    let source = duckdb_parquet_source(spec);
    let script = format!(
        "SET enable_object_cache=false;\n\
         SET enable_http_metadata_cache=false;\n\
         CREATE OR REPLACE VIEW data AS SELECT * FROM read_parquet({source});\n\
         {query};"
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
import json, sys, duckdb
url, query, urls_json = sys.argv[1], sys.argv[2], sys.argv[3]
urls = json.loads(urls_json) or [url]
con = duckdb.connect()
for pragma in ("LOAD httpfs", "SET enable_object_cache=false", "SET enable_http_metadata_cache=false"):
    try:
        con.execute(pragma)
    except Exception:
        if pragma == "LOAD httpfs":
            try:
                con.execute("INSTALL httpfs; LOAD httpfs;")
            except Exception:
                pass
if len(urls) == 1:
    escaped = urls[0].replace("'", "''")
    con.execute(f"CREATE VIEW data AS SELECT * FROM read_parquet('{escaped}')")
else:
    listed = ", ".join("'" + u.replace("'", "''") + "'" for u in urls)
    con.execute(f"CREATE VIEW data AS SELECT * FROM read_parquet([{listed}])")
rows = con.execute(query).fetchall()
for r in rows:
    print(",".join("" if v is None else str(v) for v in r))
"#;
    let query = resolve_sql_url(&spec.query, &spec.url);
    let urls_json = dataset_urls_json(spec)?;
    let started = Instant::now();
    let out = Command::new(py)
        .args(["-c", py_script, &spec.url, &query, &urls_json])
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
import json, sys, polars as pl
url, query, urls_json = sys.argv[1], sys.argv[2], sys.argv[3]
urls = json.loads(urls_json) or [url]
lf = pl.scan_parquet(urls if len(urls) > 1 else urls[0])
ctx = pl.SQLContext(data=lf)
df = ctx.execute(query).collect()
for row in df.iter_rows():
    print(",".join("" if v is None else str(v) for v in row))
"#;
    let query = resolve_sql_url(&spec.query, &spec.url);
    let urls_json = dataset_urls_json(spec)?;
    let started = Instant::now();
    let out = Command::new(py)
        .args(["-c", py_script, &spec.url, &query, &urls_json])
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
    let py_script = r##"
import sys, urllib.parse, datafusion
from datafusion.object_store import AmazonS3
url, query = sys.argv[1], sys.argv[2]
parsed = urllib.parse.urlparse(url)
origin = f"{parsed.scheme}://{parsed.netloc}"
raw_path = parsed.path + (f"#{parsed.fragment}" if parsed.fragment else "")
parts = raw_path.lstrip("/").split("/", 1)
if len(parts) == 2 and parts[0]:
    bucket, raw_key = parts[0], parts[1].lstrip("/")
else:
    bucket, raw_key = "data", (parts[0] if parts else "")
key = "/".join(
    urllib.parse.quote(urllib.parse.unquote(seg), safe="=@:+-._~")
    for seg in raw_key.split("/")
    if seg
)
s3_url = f"s3://{bucket}/{key}" if key else f"s3://{bucket}/"
store = AmazonS3(
    bucket_name=bucket,
    region="us-east-1",
    access_key_id="parqscope",
    secret_access_key="parqscope",
    endpoint=origin,
    allow_http=True,
)
ctx = datafusion.SessionContext()
ctx.register_object_store("s3://", store, bucket)
ctx.register_parquet("data", s3_url)
batches = ctx.sql(query).collect()
for b in batches:
    for row in b.to_pylist():
        print(",".join("" if v is None else str(v) for v in row.values()))
"##;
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
    // Persistent HTTP/1.1 keep-alive seekable reader with single ParquetFile metadata open
    // (zero duplicate footer downloads), row-group min/max pruning, column projection,
    // and row-level pyarrow.compute evaluation for COUNT(*)/SUM/MIN/MAX parity.
    let py_script = r#"
import http.client, io, json, re, sys, urllib.parse
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

url, sql = sys.argv[1], sys.argv[2]
urls = json.loads(sys.argv[3]) if len(sys.argv) > 3 else [url]
if not urls:
    urls = [url]

class KeepAliveHttpRangeFile(io.RawIOBase):
    def __init__(self, parsed_url, req_path):
        self.parsed = parsed_url
        self.req_path = req_path
        self.conn = self._open_conn()
        self.conn.request("HEAD", self.req_path, headers={"Connection": "keep-alive"})
        resp = self.conn.getresponse()
        resp.read()
        self.size = int(resp.getheader("Content-Length", "0"))
        self.pos = 0

    def _open_conn(self):
        if self.parsed.scheme == "https":
            return http.client.HTTPSConnection(self.parsed.hostname, self.parsed.port or 443)
        return http.client.HTTPConnection(self.parsed.hostname, self.parsed.port or 80)

    def readable(self): return True
    def seekable(self): return True
    def tell(self): return self.pos

    def seek(self, offset, whence=0):
        if whence == 0: self.pos = offset
        elif whence == 1: self.pos += offset
        elif whence == 2: self.pos = self.size + offset
        self.pos = max(0, min(self.size, self.pos))
        return self.pos

    def read(self, n=-1):
        if self.pos >= self.size:
            return b""
        end = self.size - 1 if (n is None or n < 0) else min(self.size - 1, self.pos + n - 1)
        if end < self.pos:
            return b""
        for attempt in range(2):
            try:
                self.conn.request(
                    "GET",
                    self.req_path,
                    headers={"Range": f"bytes={self.pos}-{end}", "Connection": "keep-alive"},
                )
                resp = self.conn.getresponse()
                data = resp.read()
                self.pos += len(data)
                return data
            except http.client.HTTPException:
                if attempt == 1:
                    raise
                self.conn.close()
                self.conn = self._open_conn()
        return b""

    def readinto(self, b):
        data = self.read(len(b))
        b[:len(data)] = data
        return len(data)

    def close(self):
        try:
            self.conn.close()
        except Exception:
            pass
        super().close()

def stats_may_match(lo, hi, op, val):
    if lo is None or hi is None:
        return True
    if op == "=": return lo <= val <= hi
    if op == "!=": return not (lo == hi == val)
    if op == "<": return lo < val
    if op == "<=": return lo <= val
    if op == ">": return hi > val
    if op == ">=": return hi >= val
    return True

def read_filtered_table(file_url):
    parsed = urllib.parse.urlparse(file_url)
    path_q = parsed.path + (("?" + parsed.query) if parsed.query else "")
    f = KeepAliveHttpRangeFile(parsed, path_q)
    try:
        pf = pq.ParquetFile(f)
        schema_cols = [pf.schema_arrow.field(i).name for i in range(len(pf.schema_arrow))]
        col_to_idx = {c: i for i, c in enumerate(schema_cols)}
        sql_low = sql.lower()
        if "select *" in sql_low:
            cols = schema_cols
        else:
            cols = [c for c in schema_cols if re.search(rf"\b{re.escape(c.lower())}\b", sql_low)]
            if not cols:
                cols = None

        filters = []
        m_where = re.search(r"\bwhere\b(.+?)(?:\bgroup\s+by\b|\border\s+by\b|\blimit\b|$)", sql, re.I | re.S)
        if m_where:
            for clause in re.split(r"\band\b", m_where.group(1), flags=re.I):
                mb = re.search(r"\b([A-Za-z_][A-Za-z0-9_]*)\s+between\s+(-?\d+)\s+and\s+(-?\d+)", clause, re.I)
                if mb:
                    c, lo, hi = mb.group(1), int(mb.group(2)), int(mb.group(3))
                    if c in col_to_idx:
                        filters.append((c, ">=", lo))
                        filters.append((c, "<=", hi))
                    continue
                mc = re.search(r"\b([A-Za-z_][A-Za-z0-9_]*)\s*(=|!=|<=|>=|<|>)\s*(?:'([^']*)'|(-?\d+(?:\.\d+)?))", clause)
                if mc:
                    c, op, sval, nval = mc.group(1), mc.group(2), mc.group(3), mc.group(4)
                    if c in col_to_idx:
                        val = sval if sval is not None else (float(nval) if "." in nval else int(nval))
                        filters.append((c, op, val))

        if cols is None and not filters and "count(" in sql_low:
            return None, pf.metadata.num_rows, cols, filters, schema_cols

        surviving_rgs = []
        for rg_i in range(pf.metadata.num_row_groups):
            rg = pf.metadata.row_group(rg_i)
            keep = True
            for c, op, val in filters:
                st = rg.column(col_to_idx[c]).statistics
                if st is not None and st.has_min_max and not stats_may_match(st.min, st.max, op, val):
                    keep = False
                    break
            if keep:
                surviving_rgs.append(rg_i)

        tbl = pf.read_row_groups(surviving_rgs, columns=cols) if surviving_rgs else pf.schema_arrow.empty_table().select(cols or schema_cols)
        if filters and tbl.num_rows > 0:
            mask = None
            op_map = {"=": pc.equal, "!=": pc.not_equal, "<": pc.less, "<=": pc.less_equal, ">": pc.greater, ">=": pc.greater_equal}
            for c, op, val in filters:
                m = op_map[op](tbl[c], val)
                mask = m if mask is None else pc.and_(mask, m)
            tbl = tbl.filter(mask)
        return tbl, pf.metadata.num_rows, cols, filters, schema_cols
    finally:
        f.close()

tables = []
meta_rows = 0
cols = None
filters = []
schema_cols = []
for file_url in urls:
    tbl, n, cols, filters, schema_cols = read_filtered_table(file_url)
    meta_rows += n
    if tbl is not None:
        tables.append(tbl)

sql_low = sql.lower()
if not tables and not filters and "count(" in sql_low:
    print(meta_rows)
else:
    tbl = pa.concat_tables(tables) if tables else pa.table({})
    m_sel = re.search(r"\bselect\b(.+?)\bfrom\b", sql, re.I | re.S)
    if m_sel and "group by" not in sql_low and any(fn in m_sel.group(1).lower() for fn in ("count(", "sum(", "min(", "max(", "avg(")):
        out_vals = []
        for expr in m_sel.group(1).split(","):
            el = expr.strip().lower()
            if el.startswith("count("):
                out_vals.append(str(tbl.num_rows))
            elif el.startswith("sum("):
                cname = re.sub(r"^sum\(\s*|\s*\)$", "", expr.strip(), flags=re.I)
                out_vals.append(str(pc.sum(tbl[cname]).as_py()))
            elif el.startswith("min("):
                cname = re.sub(r"^min\(\s*|\s*\)$", "", expr.strip(), flags=re.I)
                out_vals.append(str(pc.min(tbl[cname]).as_py()))
            elif el.startswith("max("):
                cname = re.sub(r"^max\(\s*|\s*\)$", "", expr.strip(), flags=re.I)
                out_vals.append(str(pc.max(tbl[cname]).as_py()))
            elif el.startswith("avg("):
                cname = re.sub(r"^avg\(\s*|\s*\)$", "", expr.strip(), flags=re.I)
                out_vals.append(str(pc.mean(tbl[cname]).as_py()))
        print(",".join(out_vals))
    else:
        m_lim = re.search(r"\blimit\s+(\d+)", sql, re.I)
        if m_lim:
            tbl = tbl.slice(0, int(m_lim.group(1)))
        for row in tbl.to_pylist():
            print(",".join("" if v is None else str(v) for v in row.values()))
"#;
    let urls_json = dataset_urls_json(spec)?;
    let started = Instant::now();
    let out = Command::new(py)
        .args(["-c", py_script, &spec.url, &spec.query, &urls_json])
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
    let url_expr = clickhouse_parquet_source(spec);
    let mut query =
        rewrite_clickhouse_from_data(&spec.query.replace("{{url}}", &url_expr), &url_expr);
    if let Some(method) = spec.clickhouse_read_method {
        query = apply_clickhouse_read_method(&query, method);
    }
    let engine_name = spec
        .clickhouse_read_method
        .map(ClickHouseReadMethod::engine_name)
        .unwrap_or("clickhouse");
    let started = Instant::now();
    let out = Command::new(bin)
        .args(["local", "--format", "CSV", "--query", &query])
        .output()
        .await
        .map_err(|e| Error::Engine {
            engine: engine_name.into(),
            message: e.to_string(),
        })?;
    finalize_subprocess(
        engine_name,
        version,
        Some(format!("{bin} local --query {query}")),
        started,
        out,
        spec.verify_results,
    )
}

/// Appends `SETTINGS remote_filesystem_read_method=...` unless the query already sets it.
fn apply_clickhouse_read_method(sql: &str, method: ClickHouseReadMethod) -> String {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if trimmed
        .to_ascii_lowercase()
        .contains("remote_filesystem_read_method")
    {
        return trimmed.to_string();
    }
    if contains_sql_identifier(&trimmed.to_ascii_lowercase(), "settings") {
        format!(
            "{trimmed}, remote_filesystem_read_method='{}'",
            method.as_str()
        )
    } else {
        format!(
            "{trimmed} SETTINGS remote_filesystem_read_method='{}'",
            method.as_str()
        )
    }
}

async fn run_spark_python(
    py: &str,
    version: Option<String>,
    spec: &RunSpec,
) -> Result<EngineMetadata> {
    let py_script = r#"
import os, sys, pathlib, urllib.parse
import pyspark
from pyspark.sql import SparkSession

url, query, out_path, directory = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
# Prefer the pip-installed Spark distribution when SPARK_HOME points at a broken install.
spark_home = pathlib.Path(pyspark.__file__).resolve().parent
os.environ["SPARK_HOME"] = str(spark_home)
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
hadoop_ver = "3.3.4"
for jar in (spark_home / "jars").glob("hadoop-client-api-*.jar"):
    hadoop_ver = jar.name.removeprefix("hadoop-client-api-").removesuffix(".jar")
    break
aws_bundle = "1.12.367" if hadoop_ver >= "3.4.0" else "1.12.262"
parsed = urllib.parse.urlparse(url)
endpoint = f"{parsed.scheme}://{parsed.netloc}"
key = parsed.path.lstrip("/")
if key.startswith("data/"):
    key = key[5:]
elif key.startswith("parqscope/"):
    key = key[10:]
s3a = "s3a://parqscope/" if directory == "1" else f"s3a://parqscope/{key}"
spark = (
    SparkSession.builder.master("local[1]")
    .appName("parqscope")
    .config("spark.ui.enabled", "false")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.jars.packages", f"org.apache.hadoop:hadoop-aws:{hadoop_ver},com.amazonaws:aws-java-sdk-bundle:{aws_bundle}")
    .config("spark.hadoop.fs.s3a.endpoint", endpoint)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.access.key", "parqscope")
    .config("spark.hadoop.fs.s3a.secret.key", "parqscope")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.change.detection.mode", "none")
    .config("spark.hadoop.fs.s3a.change.detection.version.required", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.mapreduce.input.fileinputformat.input.dir.recursive", "true")
    .config("spark.sql.sources.partitionColumnTypeInference.enabled", "true")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
try:
    reader = spark.read.option("recursiveFileLookup", "false" if directory == "1" else "true")
    reader.parquet(s3a).createOrReplaceTempView("data")
    rows = spark.sql(query).collect()
    with open(out_path, "w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(",".join("" if v is None else str(v) for v in row) + "\n")
finally:
    spark.stop()
"#;
    let query = resolve_sql_url(&spec.query, &spec.url);
    let result_path =
        std::env::temp_dir().join(format!("parqscope-spark-{}-{}.csv", std::process::id(), {
            use std::time::{SystemTime, UNIX_EPOCH};
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        }));
    let started = Instant::now();
    let out = Command::new(py)
        .args([
            "-c",
            py_script,
            &spec.url,
            &query,
            &result_path.to_string_lossy(),
            if spec.directory_dataset { "1" } else { "0" },
        ])
        .env("PYSPARK_SUBMIT_ARGS", "--master local[1] pyspark-shell")
        .env("SPARK_LOCAL_IP", "127.0.0.1")
        .output()
        .await
        .map_err(|e| Error::Engine {
            engine: "spark".into(),
            message: e.to_string(),
        })?;
    let mut out = out;
    if out.status.success() {
        match std::fs::read(&result_path) {
            Ok(bytes) => out.stdout = bytes,
            Err(e) => {
                let _ = std::fs::remove_file(&result_path);
                return Err(Error::Engine {
                    engine: "spark".into(),
                    message: format!("spark query succeeded but result file was unreadable: {e}"),
                });
            }
        }
    }
    let _ = std::fs::remove_file(&result_path);
    finalize_subprocess(
        "spark",
        version,
        Some(format!("{py} -m pyspark")),
        started,
        out,
        spec.verify_results,
    )
}

async fn run_spark_sql_cli(
    bin: &str,
    version: Option<String>,
    spec: &RunSpec,
) -> Result<EngineMetadata> {
    let query = resolve_sql_url(&spec.query, &spec.url);
    let s3a = spark_s3a_read_path(&spec.url, spec.directory_dataset);
    let endpoint = spark_http_endpoint(&spec.url);
    let script = format!(
        "CREATE OR REPLACE TEMPORARY VIEW data USING parquet OPTIONS (path '{}');\n{query};",
        escape_sql_single(&s3a)
    );
    let packages = spark_s3a_packages();
    let started = Instant::now();
    let out = Command::new(bin)
        .args([
            "--master",
            "local[1]",
            "--packages",
            &packages,
            "--conf",
            "spark.ui.enabled=false",
            "--conf",
            &format!("spark.hadoop.fs.s3a.endpoint={endpoint}"),
            "--conf",
            "spark.hadoop.fs.s3a.path.style.access=true",
            "--conf",
            "spark.hadoop.fs.s3a.connection.ssl.enabled=false",
            "--conf",
            "spark.hadoop.fs.s3a.access.key=parqscope",
            "--conf",
            "spark.hadoop.fs.s3a.secret.key=parqscope",
            "--conf",
            "spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            "--conf",
            "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
            "--conf",
            "spark.hadoop.mapreduce.input.fileinputformat.input.dir.recursive=true",
            "-S",
            "-e",
            &script,
        ])
        .env("SPARK_LOCAL_IP", "127.0.0.1")
        .output()
        .await
        .map_err(|e| Error::Engine {
            engine: "spark".into(),
            message: e.to_string(),
        })?;
    finalize_subprocess(
        "spark",
        version,
        Some(format!("{bin} -e")),
        started,
        out,
        spec.verify_results,
    )
}

async fn run_trino_cli(
    bin: &str,
    version: Option<String>,
    spec: &RunSpec,
) -> Result<EngineMetadata> {
    let server = std::env::var("PARQSCOPE_TRINO_SERVER")
        .unwrap_or_else(|_| "http://127.0.0.1:8080".to_string());
    let query = rewrite_trino_query(&spec.query, &spec.url);
    let mut args = vec![
        "--server".to_string(),
        server,
        "--output-format".to_string(),
        "CSV_UNQUOTED".to_string(),
        "--execute".to_string(),
        query,
    ];
    if let Ok(catalog) = std::env::var("PARQSCOPE_TRINO_CATALOG") {
        if !catalog.trim().is_empty() {
            args.push("--catalog".into());
            args.push(catalog);
        }
    }
    if let Ok(schema) = std::env::var("PARQSCOPE_TRINO_SCHEMA") {
        if !schema.trim().is_empty() {
            args.push("--schema".into());
            args.push(schema);
        }
    }
    let started = Instant::now();
    let out = Command::new(bin)
        .args(&args)
        .env("PARQSCOPE_URL", &spec.url)
        .env("PARQSCOPE_BASE_URL", &spec.base_url)
        .output()
        .await
        .map_err(|e| Error::Engine {
            engine: "trino".into(),
            message: e.to_string(),
        })?;
    finalize_subprocess(
        "trino",
        version,
        Some(format!("{bin} --execute")),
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

/// Built-in zero-dependency Rust Parquet HTTP Range reader that operates
/// strictly over the live HTTP wire (never peeking at local disk):
///
/// 1. `HEAD` to discover `Content-Length`.
/// 2. Speculative 64 KiB tail `GET` (`(64 * 1024).min(file_size)`), cached in memory.
/// 3. Parses trailing `[footer_len: u32 LE][PAR1]` from the HTTP tail bytes;
///    fetches the remainder of the Thrift footer only if `footer_len + 8 > tail_size`.
/// 4. Decodes real Parquet `FileMetaData` directly from HTTP wire bytes via
///    [`ParquetMetaDataReader::decode_metadata`].
/// 5. Evaluates SQL column projection and row-group min/max pruning (`=`, `!=`,
///    `<`, `<=`, `>`, `>=`, `BETWEEN`, and compound `AND` predicates).
/// 6. Fetches only surviving projected column chunks whose byte range is not
///    already satisfied by the in-memory tail buffer (zero redundant overlap).
async fn run_builtin_probe(spec: &RunSpec) -> Result<EngineMetadata> {
    let started = Instant::now();
    let client = reqwest::Client::builder()
        .user_agent(format!("parqscope-probe/{}", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|e| Error::Http(e.to_string()))?;

    let mut rows_matched_estimate = 0_u64;
    for probe_url in dataset_urls(spec) {
        rows_matched_estimate = rows_matched_estimate
            .saturating_add(probe_single_parquet_url(&client, &probe_url, &spec.query).await?);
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

async fn probe_single_parquet_url(
    client: &reqwest::Client,
    probe_url: &str,
    query: &str,
) -> Result<u64> {
    // 1. HEAD to discover file size
    let head = client
        .head(probe_url)
        .send()
        .await
        .map_err(|e| Error::Http(e.to_string()))?;
    let file_size: u64 = head
        .headers()
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    if file_size < 12 {
        return Err(Error::Http(format!(
            "remote Parquet object too small ({file_size} bytes)"
        )));
    }

    // 2. Speculative 64 KiB tail fetch for footer + magic (matching DuckDB/Polars behavior)
    let tail_size = (64 * 1024_u64).min(file_size);
    let mut cached_start = file_size - tail_size;
    let tail_resp = client
        .get(probe_url)
        .header("Range", format!("bytes={cached_start}-{}", file_size - 1))
        .send()
        .await
        .map_err(|e| Error::Http(e.to_string()))?;
    let mut cached_tail = tail_resp
        .bytes()
        .await
        .map_err(|e| Error::Http(e.to_string()))?
        .to_vec();

    if cached_tail.len() < 8 || &cached_tail[cached_tail.len() - 4..] != b"PAR1" {
        return Err(Error::Http(
            "invalid trailing PAR1 magic in HTTP tail response".into(),
        ));
    }
    let len_pos = cached_tail.len() - 8;
    let footer_len = u32::from_le_bytes([
        cached_tail[len_pos],
        cached_tail[len_pos + 1],
        cached_tail[len_pos + 2],
        cached_tail[len_pos + 3],
    ]) as u64;
    let footer_offset = file_size.saturating_sub(8 + footer_len);

    // 3. If Thrift footer extends earlier than the 64 KiB speculative tail, fetch the exact missing prefix
    if footer_offset < cached_start {
        let prefix_resp = client
            .get(probe_url)
            .header(
                "Range",
                format!("bytes={footer_offset}-{}", cached_start - 1),
            )
            .send()
            .await
            .map_err(|e| Error::Http(e.to_string()))?;
        let prefix = prefix_resp
            .bytes()
            .await
            .map_err(|e| Error::Http(e.to_string()))?;
        let mut combined = Vec::with_capacity(prefix.len() + cached_tail.len());
        combined.extend_from_slice(&prefix);
        combined.extend_from_slice(&cached_tail);
        cached_tail = combined;
        cached_start = footer_offset;
    }

    // 4. Decode real Parquet Thrift FileMetaData strictly from HTTP bytes
    let footer_rel_start = usize::try_from(footer_offset.saturating_sub(cached_start))
        .map_err(|_| Error::Http("footer offset overflow".into()))?;
    let footer_rel_end = cached_tail.len().saturating_sub(8);
    let metadata =
        ParquetMetaDataReader::decode_metadata(&cached_tail[footer_rel_start..footer_rel_end])?;

    let schema = metadata.file_metadata().schema_descr();
    let col_names: Vec<String> = (0..schema.num_columns())
        .map(|i| schema.column(i).path().string())
        .collect();

    let predicates = parse_sql_predicates(query);
    let q_lower = query.to_ascii_lowercase();
    let is_metadata_only_count = q_lower.contains("count(*)")
        && !q_lower.contains(" where ")
        && !q_lower.contains(" group by ");

    let mut rows_matched_estimate = 0_u64;

    if is_metadata_only_count {
        rows_matched_estimate = u64::try_from(metadata.file_metadata().num_rows()).unwrap_or(0);
    } else {
        let active_cols: Vec<usize> = if q_lower.contains("select *") {
            (0..col_names.len()).collect()
        } else {
            let matched: Vec<usize> = col_names
                .iter()
                .enumerate()
                .filter(|(_, name)| contains_sql_identifier(&q_lower, &name.to_ascii_lowercase()))
                .map(|(idx, _)| idx)
                .collect();
            if matched.is_empty() {
                (0..col_names.len().min(1)).collect()
            } else {
                matched
            }
        };

        for rg in metadata.row_groups() {
            if !row_group_matches_predicates(rg, &col_names, &predicates) {
                continue;
            }
            rows_matched_estimate =
                rows_matched_estimate.saturating_add(u64::try_from(rg.num_rows()).unwrap_or(0));

            for &col_idx in &active_cols {
                let chunk = rg.column(col_idx);
                let (chunk_start, chunk_len) = chunk.byte_range();
                if chunk_len == 0 {
                    continue;
                }
                let chunk_end = chunk_start.saturating_add(chunk_len).min(file_size);
                // Serve from already-downloaded in-memory tail buffer when fully covered,
                // or clip to the uncached prefix [chunk_start, cached_start) to avoid overlap!
                if chunk_start >= cached_start {
                    continue;
                }
                let fetch_end = chunk_end.min(cached_start);
                if fetch_end <= chunk_start {
                    continue;
                }
                let resp = client
                    .get(probe_url)
                    .header("Range", format!("bytes={chunk_start}-{}", fetch_end - 1))
                    .send()
                    .await
                    .map_err(|e| Error::Http(e.to_string()))?;
                let _ = resp.bytes().await.map_err(|e| Error::Http(e.to_string()))?;
            }
        }
    }

    Ok(rows_matched_estimate)
}

#[derive(Debug, Clone, PartialEq)]
enum PredOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone, PartialEq)]
enum PredVal {
    Int(i64),
    Float(f64),
    Str(String),
}

#[derive(Debug, Clone, PartialEq)]
struct SqlPredicate {
    column: String,
    op: PredOp,
    value: PredVal,
}

/// Extracts conjunctive (`AND`) scalar filter predicates from a SQL `WHERE` clause
/// (`=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, and `BETWEEN lo AND hi`).
fn parse_sql_predicates(sql: &str) -> Vec<SqlPredicate> {
    let lower = sql.to_ascii_lowercase();
    let Some(where_idx) = find_keyword(&lower, "where") else {
        return Vec::new();
    };
    let after_where = &sql[where_idx + 5..];
    let after_lower = &lower[where_idx + 5..];

    // Cut at GROUP BY / ORDER BY / LIMIT / HAVING / semicolon
    let end_idx = ["group by", "order by", "limit", "having", ";"]
        .iter()
        .filter_map(|kw| find_keyword(after_lower, kw))
        .min()
        .unwrap_or(after_where.len());
    let clause = after_where[..end_idx].trim();

    // Split on top-level `AND`, preserving `BETWEEN x AND y` pairs.
    let tokens: Vec<&str> = clause.split_whitespace().collect();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < tokens.len() {
        if tokens[i].eq_ignore_ascii_case("and") {
            i += 1;
            continue;
        }
        // Pattern: `col BETWEEN lo AND hi`
        if i + 4 < tokens.len()
            && tokens[i + 1].eq_ignore_ascii_case("between")
            && tokens[i + 3].eq_ignore_ascii_case("and")
        {
            let col = clean_ident(tokens[i]);
            if let (Some(lo), Some(hi)) =
                (parse_literal(tokens[i + 2]), parse_literal(tokens[i + 4]))
            {
                out.push(SqlPredicate {
                    column: col.clone(),
                    op: PredOp::Ge,
                    value: lo,
                });
                out.push(SqlPredicate {
                    column: col,
                    op: PredOp::Le,
                    value: hi,
                });
                i += 5;
                continue;
            }
        }
        // Collect tokens until next `AND`
        let start = i;
        while i < tokens.len() && !tokens[i].eq_ignore_ascii_case("and") {
            i += 1;
        }
        let expr = tokens[start..i].join(" ");
        if let Some(p) = parse_binary_predicate(&expr) {
            out.push(p);
        }
    }
    out
}

fn parse_binary_predicate(expr: &str) -> Option<SqlPredicate> {
    let ops = [
        ("<=", PredOp::Le),
        (">=", PredOp::Ge),
        ("!=", PredOp::Ne),
        ("<>", PredOp::Ne),
        ("=", PredOp::Eq),
        ("<", PredOp::Lt),
        (">", PredOp::Gt),
    ];
    for (sym, op) in ops {
        if let Some(pos) = expr.find(sym) {
            let lhs = clean_ident(expr[..pos].trim());
            let rhs = expr[pos + sym.len()..].trim().trim_end_matches(')');
            if lhs.is_empty() {
                return None;
            }
            let val = parse_literal(rhs)?;
            return Some(SqlPredicate {
                column: lhs,
                op,
                value: val,
            });
        }
    }
    None
}

fn clean_ident(tok: &str) -> String {
    tok.trim_matches(|c: char| matches!(c, '(' | ')' | '"' | '`' | ','))
        .to_string()
}

fn parse_literal(raw: &str) -> Option<PredVal> {
    let s = raw.trim().trim_matches(|c: char| c == ')' || c == ',');
    if s.len() >= 2 && s.starts_with('\'') && s.ends_with('\'') {
        return Some(PredVal::Str(s[1..s.len() - 1].to_string()));
    }
    if let Ok(iv) = s.parse::<i64>() {
        return Some(PredVal::Int(iv));
    }
    if let Ok(fv) = s.parse::<f64>() {
        return Some(PredVal::Float(fv));
    }
    None
}

fn row_group_matches_predicates(
    rg: &parquet::file::metadata::RowGroupMetaData,
    col_names: &[String],
    predicates: &[SqlPredicate],
) -> bool {
    for pred in predicates {
        let Some(col_idx) = col_names
            .iter()
            .position(|c| c.eq_ignore_ascii_case(&pred.column))
        else {
            continue;
        };
        let Some(stats) = rg.column(col_idx).statistics() else {
            continue;
        };
        if !stats_may_match(stats, &pred.op, &pred.value) {
            return false;
        }
    }
    true
}

fn stats_may_match(stats: &Statistics, op: &PredOp, val: &PredVal) -> bool {
    match (stats, val) {
        (Statistics::Int32(s), PredVal::Int(v)) => {
            if let (Some(&lo), Some(&hi)) = (s.min_opt(), s.max_opt()) {
                return range_may_match_ord(i64::from(lo), i64::from(hi), op, *v);
            }
        }
        (Statistics::Int64(s), PredVal::Int(v)) => {
            if let (Some(&lo), Some(&hi)) = (s.min_opt(), s.max_opt()) {
                return range_may_match_ord(lo, hi, op, *v);
            }
        }
        (Statistics::Float(s), PredVal::Float(v)) => {
            if let (Some(&lo), Some(&hi)) = (s.min_opt(), s.max_opt()) {
                return range_may_match_f64(f64::from(lo), f64::from(hi), op, *v);
            }
        }
        (Statistics::Float(s), PredVal::Int(v)) => {
            if let (Some(&lo), Some(&hi)) = (s.min_opt(), s.max_opt()) {
                return range_may_match_f64(f64::from(lo), f64::from(hi), op, *v as f64);
            }
        }
        (Statistics::Double(s), PredVal::Float(v)) => {
            if let (Some(&lo), Some(&hi)) = (s.min_opt(), s.max_opt()) {
                return range_may_match_f64(lo, hi, op, *v);
            }
        }
        (Statistics::Double(s), PredVal::Int(v)) => {
            if let (Some(&lo), Some(&hi)) = (s.min_opt(), s.max_opt()) {
                return range_may_match_f64(lo, hi, op, *v as f64);
            }
        }
        (Statistics::ByteArray(s), PredVal::Str(v)) => {
            if let (Some(lo), Some(hi)) = (s.min_opt(), s.max_opt()) {
                return range_may_match_ord(lo.data(), hi.data(), op, v.as_bytes());
            }
        }
        _ => {}
    }
    true
}

fn range_may_match_ord<T: Ord>(lo: T, hi: T, op: &PredOp, v: T) -> bool {
    match op {
        PredOp::Eq => v >= lo && v <= hi,
        PredOp::Ne => !(lo == hi && lo == v),
        PredOp::Lt => lo < v,
        PredOp::Le => lo <= v,
        PredOp::Gt => hi > v,
        PredOp::Ge => hi >= v,
    }
}

fn range_may_match_f64(lo: f64, hi: f64, op: &PredOp, v: f64) -> bool {
    if lo.is_nan() || hi.is_nan() || v.is_nan() {
        return true;
    }
    match op {
        PredOp::Eq => v >= lo && v <= hi,
        PredOp::Ne => !(lo == hi && lo == v),
        PredOp::Lt => lo < v,
        PredOp::Le => lo <= v,
        PredOp::Gt => hi > v,
        PredOp::Ge => hi >= v,
    }
}

fn find_keyword(haystack_lower: &str, keyword: &str) -> Option<usize> {
    if keyword == ";" {
        return haystack_lower.find(';');
    }
    let bytes = haystack_lower.as_bytes();
    let kw_bytes = keyword.as_bytes();
    if kw_bytes.len() > bytes.len() {
        return None;
    }
    for i in 0..=(bytes.len() - kw_bytes.len()) {
        if &bytes[i..i + kw_bytes.len()] == kw_bytes {
            let before_ok = i == 0 || !is_ident_byte(bytes[i - 1]);
            let after_idx = i + kw_bytes.len();
            let after_ok = after_idx == bytes.len() || !is_ident_byte(bytes[after_idx]);
            if before_ok && after_ok {
                return Some(i);
            }
        }
    }
    None
}

fn contains_sql_identifier(haystack_lower: &str, ident_lower: &str) -> bool {
    find_keyword(haystack_lower, ident_lower).is_some()
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// Replaces `FROM data` (case-insensitive, arbitrary whitespace, strict word boundary)
/// with `FROM <url_expr>` without corrupting identifiers like `FROM dataset`.
fn rewrite_clickhouse_from_data(sql: &str, url_expr: &str) -> String {
    let lower = sql.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut out = String::with_capacity(sql.len() + url_expr.len());
    let mut pos = 0usize;

    while pos < bytes.len() {
        let rem = &lower[pos..];
        let Some(rel_from) = find_keyword(rem, "from") else {
            out.push_str(&sql[pos..]);
            break;
        };
        let from_idx = pos + rel_from;
        let after_from = from_idx + 4;
        let ws_len = lower[after_from..]
            .bytes()
            .take_while(|b| b.is_ascii_whitespace())
            .count();
        let table_start = after_from + ws_len;
        if ws_len > 0
            && lower[table_start..].starts_with("data")
            && (table_start + 4 == bytes.len() || !is_ident_byte(bytes[table_start + 4]))
        {
            out.push_str(&sql[pos..table_start]);
            out.push_str(url_expr);
            pos = table_start + 4;
        } else {
            out.push_str(&sql[pos..after_from]);
            pos = after_from;
        }
    }
    out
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

fn dataset_urls(spec: &RunSpec) -> Vec<String> {
    if spec.directory_dataset && !spec.file_urls.is_empty() {
        spec.file_urls.clone()
    } else {
        vec![spec.url.clone()]
    }
}

fn dataset_urls_json(spec: &RunSpec) -> Result<String> {
    serde_json::to_string(&dataset_urls(spec)).map_err(|e| Error::Engine {
        engine: spec.engine.as_str().into(),
        message: format!("failed to encode dataset URLs: {e}"),
    })
}

fn duckdb_parquet_source(spec: &RunSpec) -> String {
    let urls = dataset_urls(spec);
    if urls.len() == 1 {
        format!("'{}'", escape_sql_single(&urls[0]))
    } else {
        let list = urls
            .iter()
            .map(|u| format!("'{}'", escape_sql_single(u)))
            .collect::<Vec<_>>()
            .join(", ");
        format!("[{list}]")
    }
}

fn clickhouse_parquet_source(spec: &RunSpec) -> String {
    let urls = dataset_urls(spec);
    if urls.len() == 1 {
        format!("url('{}', 'Parquet')", escape_sql_single(&urls[0]))
    } else {
        let union = urls
            .iter()
            .map(|u| format!("SELECT * FROM url('{}', 'Parquet')", escape_sql_single(u)))
            .collect::<Vec<_>>()
            .join(" UNION ALL ");
        format!("({union})")
    }
}

fn spark_http_endpoint(url: &str) -> String {
    if let Some(idx) = url.find("://") {
        let rest = &url[idx + 3..];
        let host = rest.split('/').next().unwrap_or(rest);
        format!("{}://{host}", &url[..idx])
    } else {
        url.to_string()
    }
}

fn spark_s3a_url(url: &str) -> String {
    let path = url
        .split("://")
        .nth(1)
        .and_then(|rest| rest.split_once('/').map(|(_, p)| p))
        .unwrap_or("");
    let key = path
        .strip_prefix("data/")
        .or_else(|| path.strip_prefix("parqscope/"))
        .unwrap_or(path);
    format!("s3a://parqscope/{key}")
}

/// S3A path Spark should read: a single object, or the dataset root for directories.
fn spark_s3a_read_path(url: &str, directory_dataset: bool) -> String {
    if directory_dataset {
        "s3a://parqscope/".into()
    } else {
        spark_s3a_url(url)
    }
}

/// Maven coordinates for Hadoop S3A jars matching the local Spark Hadoop client.
fn spark_s3a_packages() -> String {
    let hadoop_ver = spark_hadoop_version().unwrap_or_else(|| "3.3.4".into());
    let aws_bundle = if hadoop_ver.as_str() >= "3.4.0" {
        "1.12.367"
    } else {
        "1.12.262"
    };
    format!(
        "org.apache.hadoop:hadoop-aws:{hadoop_ver},com.amazonaws:aws-java-sdk-bundle:{aws_bundle}"
    )
}

fn spark_hadoop_version() -> Option<String> {
    let mut roots = Vec::new();
    if let Ok(home) = std::env::var("SPARK_HOME") {
        roots.push(std::path::PathBuf::from(home));
    }
    for root in roots {
        let jars = root.join("jars");
        let Ok(entries) = std::fs::read_dir(jars) else {
            continue;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(ver) = name
                .strip_prefix("hadoop-client-api-")
                .and_then(|s| s.strip_suffix(".jar"))
            {
                return Some(ver.to_string());
            }
        }
    }
    None
}

fn rewrite_trino_query(query: &str, url: &str) -> String {
    let mut sql = resolve_sql_url(query, url);
    if let Ok(table) = std::env::var("PARQSCOPE_TRINO_TABLE") {
        let table = table.trim();
        if !table.is_empty() {
            sql = rewrite_clickhouse_from_data(&sql, table);
        }
    }
    sql
}

fn escape_sql_single(s: &str) -> String {
    s.replace('\'', "''")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analyze::analyze_trace;
    use crate::parquet_map::decode_parquet_file;
    use crate::server::ParquetServer;
    use crate::synth::{generate_parquet, SynthConfig, SynthLayout};
    use crate::trace::NetworkProfile;

    #[test]
    fn parses_compound_and_between_sql_predicates() {
        let preds = parse_sql_predicates(
            "SELECT user_id, amount FROM data WHERE event_date BETWEEN 20250110 AND 20250115 AND region = 'us-east' AND amount >= 100.5 ORDER BY amount LIMIT 10",
        );
        assert_eq!(preds.len(), 4);
        assert_eq!(preds[0].column, "event_date");
        assert_eq!(preds[0].op, PredOp::Ge);
        assert_eq!(preds[0].value, PredVal::Int(20250110));
        assert_eq!(preds[1].op, PredOp::Le);
        assert_eq!(preds[1].value, PredVal::Int(20250115));
        assert_eq!(preds[2].column, "region");
        assert_eq!(preds[2].value, PredVal::Str("us-east".into()));
        assert_eq!(preds[3].column, "amount");
        assert_eq!(preds[3].value, PredVal::Float(100.5));
    }

    #[test]
    fn clickhouse_rewrite_respects_word_boundaries_and_case() {
        let u = "url('http://127.0.0.1:80/a.parquet', 'Parquet')";
        assert_eq!(
            rewrite_clickhouse_from_data("select * from   data where x = 1", u),
            format!("select * from   {u} where x = 1")
        );
        assert_eq!(
            rewrite_clickhouse_from_data("SELECT * FROM dataset WHERE x = 1", u),
            "SELECT * FROM dataset WHERE x = 1"
        );
        assert_eq!(
            apply_clickhouse_read_method(
                "SELECT COUNT(*) FROM data WHERE event_date = 20250115;",
                ClickHouseReadMethod::Read
            ),
            "SELECT COUNT(*) FROM data WHERE event_date = 20250115 SETTINGS remote_filesystem_read_method='read'"
        );
        assert_eq!(
            apply_clickhouse_read_method(
                "SELECT 1 SETTINGS max_threads=1",
                ClickHouseReadMethod::Threadpool
            ),
            "SELECT 1 SETTINGS max_threads=1, remote_filesystem_read_method='threadpool'"
        );
        assert_eq!(
            apply_clickhouse_read_method(
                "SELECT 1 SETTINGS remote_filesystem_read_method='read'",
                ClickHouseReadMethod::Threadpool
            ),
            "SELECT 1 SETTINGS remote_filesystem_read_method='read'"
        );
    }

    #[test]
    fn spark_rewrites_loopback_http_url_to_s3a() {
        let http = "http://127.0.0.1:9000/data/sales.parquet";
        assert_eq!(spark_http_endpoint(http), "http://127.0.0.1:9000");
        assert_eq!(spark_s3a_url(http), "s3a://parqscope/sales.parquet");
        assert_eq!(
            spark_s3a_read_path(http, false),
            "s3a://parqscope/sales.parquet"
        );
        assert_eq!(spark_s3a_read_path(http, true), "s3a://parqscope/");
        let hive = "http://127.0.0.1:9000/data/year=2025/month=01/part-0.parquet";
        assert_eq!(
            spark_s3a_read_path(hive, true),
            "s3a://parqscope/",
            "Hive directories must be read from the dataset root so partition discovery can list every object"
        );
        let packages = spark_s3a_packages();
        assert!(packages.contains("org.apache.hadoop:hadoop-aws:"));
        assert!(packages.contains("com.amazonaws:aws-java-sdk-bundle:"));
    }

    #[test]
    fn trino_query_rewrites_url_placeholder() {
        let sql = rewrite_trino_query(
            "SELECT COUNT(*) FROM data WHERE path = {{url}}",
            "http://127.0.0.1:9/data/a.parquet",
        );
        assert!(sql.contains("'http://127.0.0.1:9/data/a.parquet'"));
        assert!(!sql.contains("{{url}}"));
    }

    #[tokio::test]
    async fn builtin_probe_handles_tiny_file_without_panic_or_overlap() {
        // File smaller than 64 KiB: previously panicked due to `64 * 1024_u64.min(file_size)`
        // AND previously re-downloaded chunks already covered by the 64 KiB tail fetch!
        let dir = tempfile::tempdir().unwrap();
        let pq = dir.path().join("tiny.parquet");
        generate_parquet(
            &pq,
            &SynthConfig {
                rows: 50,
                row_group_rows: 25,
                layout: SynthLayout::Sorted,
                ..Default::default()
            },
        )
        .unwrap();
        let map = decode_parquet_file(&pq).unwrap();
        assert!(map.file_size < 64 * 1024);

        let server = ParquetServer::bind_path(&pq, NetworkProfile::local())
            .await
            .unwrap();
        let spec = RunSpec {
            engine: EngineKind::BuiltinProbe,
            query: "SELECT amount FROM data WHERE event_date = 20250115".into(),
            url: server.primary_url(),
            base_url: server.base_url(),
            custom_cmd: None,
            verify_results: false,
            file_map: None, // Prove zero reliance on local file_map!
            clickhouse_read_method: None,
            directory_dataset: false,
            file_urls: vec![server.primary_url()],
        };
        let meta = execute_engine(&spec).await.unwrap();
        assert_eq!(meta.exit_code, 0);
        let events = server.shutdown().await;
        let analysis = analyze_trace(&[map], &events);
        assert_eq!(
            analysis.overlap_bytes, 0,
            "tail buffer must prevent redundant overlap"
        );
        assert_eq!(
            analysis.category_breakdown.total(),
            analysis.total_bytes_downloaded
        );
    }
}
