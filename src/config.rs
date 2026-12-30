//! Zero-dependency `parqscope.toml` configuration loader with `[defaults]` and named `[profiles.<name>]`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// Default configuration filename searched by [`ParqscopeConfig::discover`].
pub const CONFIG_FILE_NAME: &str = "parqscope.toml";

/// Maximum accepted byte size of a `parqscope.toml` file (1 MiB).
pub const MAX_CONFIG_BYTES: u64 = 1024 * 1024;

/// Parsed `parqscope.toml` configuration containing `[defaults]` and named `[profiles.<name>]`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ParqscopeConfig {
    /// Default settings applied to every run unless overridden by a named profile or CLI flag.
    pub defaults: ProfileConfig,
    /// Named configuration profiles defined under `[profiles.<name>]`.
    pub profiles: BTreeMap<String, ProfileConfig>,
}

/// Configurable trace, SLO gate, and optimizer settings for `[defaults]` or `[profiles.<name>]`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ProfileConfig {
    /// Default query engine (`"auto"`, `"duckdb"`, `"polars"`, `"datafusion"`, `"pyarrow"`, `"clickhouse"`, `"spark"`, `"trino"`, `"probe"`).
    pub engine: Option<String>,
    /// Simulated network profile preset (`"local"`, `"s3-same-region"`, `"s3-cross-region"`, `"wan"`).
    pub net_profile: Option<String>,
    /// Declarative comma-separated SLO expression evaluated against traces.
    pub slo: Option<String>,
    /// Number of repeated measured runs.
    pub repeat: Option<u32>,
    /// Whether to fail CI gates when overlapping byte ranges are observed.
    pub fail_on_overlap: Option<bool>,
    /// Whether to compute canonical SHA-256 query result verification hashes.
    pub verify_results: Option<bool>,
    /// Maximum allowed byte regression percentage vs a baseline trace.
    pub max_bytes_regression: Option<f64>,
    /// Maximum allowed HTTP request regression percentage vs a baseline trace.
    pub max_requests_regression: Option<f64>,
    /// Estimated daily query volume used for monthly S3/R2/GCS cost projections.
    pub queries_per_day: Option<u64>,
    /// Compression codecs to benchmark during counterfactual optimization.
    pub codecs: Option<Vec<String>>,
    /// Target row count per Parquet row group.
    pub row_group_rows: Option<usize>,
    /// Whether to benchmark split-block Bloom filters during optimization.
    pub bloom: Option<bool>,
}

impl ProfileConfig {
    /// Returns a new [`ProfileConfig`] where every `Some` field in `overlay` overrides `self`.
    pub fn merge_with(&self, overlay: &Self) -> Self {
        Self {
            engine: overlay.engine.clone().or_else(|| self.engine.clone()),
            net_profile: overlay
                .net_profile
                .clone()
                .or_else(|| self.net_profile.clone()),
            slo: overlay.slo.clone().or_else(|| self.slo.clone()),
            repeat: overlay.repeat.or(self.repeat),
            fail_on_overlap: overlay.fail_on_overlap.or(self.fail_on_overlap),
            verify_results: overlay.verify_results.or(self.verify_results),
            max_bytes_regression: overlay.max_bytes_regression.or(self.max_bytes_regression),
            max_requests_regression: overlay
                .max_requests_regression
                .or(self.max_requests_regression),
            queries_per_day: overlay.queries_per_day.or(self.queries_per_day),
            codecs: overlay.codecs.clone().or_else(|| self.codecs.clone()),
            row_group_rows: overlay.row_group_rows.or(self.row_group_rows),
            bloom: overlay.bloom.or(self.bloom),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Section {
    Defaults,
    Profile(String),
}

impl ParqscopeConfig {
    /// Parses a `parqscope.toml` document supporting top-level keys, `[defaults]`,
    /// `[profiles.<name>]`, `#` comments, quoted strings, booleans, numbers, and string arrays.
    pub fn parse(toml_str: &str) -> Result<Self> {
        let mut config = Self::default();
        let mut section = Section::Defaults;
        let lines: Vec<&str> = toml_str.lines().collect();
        let mut idx = 0usize;

        while idx < lines.len() {
            let line_no = idx + 1;
            let cleaned = strip_toml_comment(lines[idx]).trim();
            idx += 1;

            if cleaned.is_empty() {
                continue;
            }

            if cleaned.starts_with('[') {
                section = parse_section_header(cleaned, line_no)?;
                if let Section::Profile(ref name) = section {
                    config.profiles.entry(name.clone()).or_default();
                }
                continue;
            }

            let Some((raw_key, raw_val)) = cleaned.split_once('=') else {
                return Err(Error::Config(format!(
                    "parqscope.toml:{line_no}: expected `key = value`, found `{cleaned}`"
                )));
            };
            let key = raw_key.trim();
            if key.is_empty() {
                return Err(Error::Config(format!(
                    "parqscope.toml:{line_no}: missing key before `=`"
                )));
            }

            let mut val_buf = raw_val.trim().to_string();
            if val_buf.is_empty() {
                return Err(Error::Config(format!(
                    "parqscope.toml:{line_no}: missing value for key `{key}`"
                )));
            }

            if val_buf.starts_with('[') && !array_bracket_closed(&val_buf) {
                while idx < lines.len() && !array_bracket_closed(&val_buf) {
                    let cont = strip_toml_comment(lines[idx]).trim();
                    idx += 1;
                    if !cont.is_empty() {
                        val_buf.push(' ');
                        val_buf.push_str(cont);
                    }
                }
                if !array_bracket_closed(&val_buf) {
                    return Err(Error::Config(format!(
                        "parqscope.toml:{line_no}: unterminated array for key `{key}`"
                    )));
                }
            }

            let target = match &section {
                Section::Defaults => &mut config.defaults,
                Section::Profile(name) => config.profiles.entry(name.clone()).or_default(),
            };
            apply_key_value(target, key, &val_buf, line_no)?;
        }

        Ok(config)
    }

    /// Loads and parses a `parqscope.toml` file from `path`, enforcing [`MAX_CONFIG_BYTES`].
    pub fn load(path: &Path) -> Result<Self> {
        let meta = std::fs::metadata(path)?;
        if meta.len() > MAX_CONFIG_BYTES {
            return Err(Error::Config(format!(
                "configuration file `{}` is {} bytes, exceeding maximum allowed size of {} bytes",
                path.display(),
                meta.len(),
                MAX_CONFIG_BYTES
            )));
        }
        let text = std::fs::read_to_string(path)?;
        Self::parse(&text)
    }

    /// Checks for `parqscope.toml` inside `start_dir` and loads it if present.
    pub fn discover(start_dir: &Path) -> Result<Option<(PathBuf, Self)>> {
        let candidate = start_dir.join(CONFIG_FILE_NAME);
        if candidate.is_file() {
            let cfg = Self::load(&candidate)?;
            Ok(Some((candidate, cfg)))
        } else {
            Ok(None)
        }
    }

    /// Resolves effective settings by merging `[defaults]` with an optional named `[profiles.<name>]`.
    ///
    /// Returns an error if `profile` is `Some(name)` and no `[profiles.<name>]` section exists.
    pub fn resolve_profile(&self, profile: Option<&str>) -> Result<ProfileConfig> {
        let Some(name) = profile else {
            return Ok(self.defaults.clone());
        };
        let Some(overlay) = self.profiles.get(name) else {
            let available = if self.profiles.is_empty() {
                "none".to_string()
            } else {
                self.profiles.keys().cloned().collect::<Vec<_>>().join(", ")
            };
            return Err(Error::Config(format!(
                "unknown profile `{name}` in parqscope.toml (available profiles: {available})"
            )));
        };
        Ok(self.defaults.merge_with(overlay))
    }
}

fn strip_toml_comment(line: &str) -> &str {
    let mut in_double = false;
    let mut in_single = false;
    let mut escaped = false;

    for (byte_idx, ch) in line.char_indices() {
        if in_double {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_double = false;
            }
        } else if in_single {
            if ch == '\'' {
                in_single = false;
            }
        } else {
            match ch {
                '"' => in_double = true,
                '\'' => in_single = true,
                '#' => return &line[..byte_idx],
                _ => {}
            }
        }
    }
    line
}

fn array_bracket_closed(s: &str) -> bool {
    let mut in_double = false;
    let mut in_single = false;
    let mut escaped = false;
    let mut depth = 0usize;

    for ch in s.chars() {
        if in_double {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_double = false;
            }
        } else if in_single {
            if ch == '\'' {
                in_single = false;
            }
        } else {
            match ch {
                '"' => in_double = true,
                '\'' => in_single = true,
                '[' => depth += 1,
                ']' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        return true;
                    }
                }
                _ => {}
            }
        }
    }
    false
}

fn parse_section_header(trimmed: &str, line_no: usize) -> Result<Section> {
    if trimmed.starts_with("[[") {
        return Err(Error::Config(format!(
            "parqscope.toml:{line_no}: array-of-tables syntax `{trimmed}` is not supported"
        )));
    }
    if !trimmed.ends_with(']') {
        return Err(Error::Config(format!(
            "parqscope.toml:{line_no}: unterminated section header `{trimmed}`"
        )));
    }
    let inner = trimmed[1..trimmed.len() - 1].trim();
    if inner == "defaults" {
        return Ok(Section::Defaults);
    }
    if let Some(rest) = inner.strip_prefix("profiles.") {
        let rest = rest.trim();
        if rest.is_empty() {
            return Err(Error::Config(format!(
                "parqscope.toml:{line_no}: profile name cannot be empty in `[{inner}]`"
            )));
        }
        let name = if rest.starts_with('"') || rest.starts_with('\'') {
            let parsed = parse_toml_string(rest, line_no)?;
            if parsed.is_empty() {
                return Err(Error::Config(format!(
                    "parqscope.toml:{line_no}: profile name cannot be empty"
                )));
            }
            parsed
        } else {
            if !rest
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
            {
                return Err(Error::Config(format!(
                    "parqscope.toml:{line_no}: invalid profile name `{rest}` (use ASCII letters, digits, `_`, `-`, or quote it)"
                )));
            }
            rest.to_string()
        };
        return Ok(Section::Profile(name));
    }
    Err(Error::Config(format!(
        "parqscope.toml:{line_no}: unknown section `[{inner}]` (expected `[defaults]` or `[profiles.<name>]`)"
    )))
}

fn apply_key_value(target: &mut ProfileConfig, key: &str, val: &str, line_no: usize) -> Result<()> {
    match key {
        "engine" => target.engine = Some(parse_toml_string(val, line_no)?),
        "net_profile" => target.net_profile = Some(parse_toml_string(val, line_no)?),
        "slo" => target.slo = Some(parse_toml_string(val, line_no)?),
        "repeat" => target.repeat = Some(parse_toml_u32(val, line_no)?),
        "fail_on_overlap" => target.fail_on_overlap = Some(parse_toml_bool(val, line_no)?),
        "verify_results" => target.verify_results = Some(parse_toml_bool(val, line_no)?),
        "max_bytes_regression" => {
            target.max_bytes_regression = Some(parse_toml_f64(val, line_no)?);
        }
        "max_requests_regression" => {
            target.max_requests_regression = Some(parse_toml_f64(val, line_no)?);
        }
        "queries_per_day" => target.queries_per_day = Some(parse_toml_u64(val, line_no)?),
        "codecs" => target.codecs = Some(parse_toml_string_array(val, line_no)?),
        "row_group_rows" => target.row_group_rows = Some(parse_toml_usize(val, line_no)?),
        "bloom" => target.bloom = Some(parse_toml_bool(val, line_no)?),
        other => {
            return Err(Error::Config(format!(
                "parqscope.toml:{line_no}: unknown key `{other}`"
            )));
        }
    }
    Ok(())
}

fn parse_toml_string(raw: &str, line_no: usize) -> Result<String> {
    let s = raw.trim();
    if let Some(rest) = s.strip_prefix('"') {
        let mut out = String::with_capacity(rest.len());
        let mut escaped = false;
        let mut chars = rest.chars();
        while let Some(ch) = chars.next() {
            if escaped {
                match ch {
                    '"' => out.push('"'),
                    '\\' => out.push('\\'),
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    't' => out.push('\t'),
                    other => {
                        return Err(Error::Config(format!(
                            "parqscope.toml:{line_no}: unsupported escape sequence `\\{other}`"
                        )));
                    }
                }
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                if !chars.as_str().trim().is_empty() {
                    return Err(Error::Config(format!(
                        "parqscope.toml:{line_no}: unexpected trailing characters after string literal"
                    )));
                }
                return Ok(out);
            } else {
                out.push(ch);
            }
        }
        return Err(Error::Config(format!(
            "parqscope.toml:{line_no}: unterminated double-quoted string"
        )));
    }
    if let Some(rest) = s.strip_prefix('\'') {
        let Some(end) = rest.find('\'') else {
            return Err(Error::Config(format!(
                "parqscope.toml:{line_no}: unterminated single-quoted string"
            )));
        };
        if !rest[end + 1..].trim().is_empty() {
            return Err(Error::Config(format!(
                "parqscope.toml:{line_no}: unexpected trailing characters after string literal"
            )));
        }
        return Ok(rest[..end].to_string());
    }
    Err(Error::Config(format!(
        "parqscope.toml:{line_no}: expected quoted string, found `{s}`"
    )))
}

fn parse_toml_bool(raw: &str, line_no: usize) -> Result<bool> {
    match raw.trim() {
        "true" => Ok(true),
        "false" => Ok(false),
        other => Err(Error::Config(format!(
            "parqscope.toml:{line_no}: expected boolean (`true` or `false`), found `{other}`"
        ))),
    }
}

fn normalize_toml_number(raw: &str, line_no: usize) -> Result<String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(Error::Config(format!(
            "parqscope.toml:{line_no}: expected numeric value"
        )));
    }
    if s.starts_with('_')
        || s.ends_with('_')
        || s.contains("__")
        || s.contains("_.")
        || s.contains("._")
        || s.contains("+_")
        || s.contains("-_")
    {
        return Err(Error::Config(format!(
            "parqscope.toml:{line_no}: invalid underscore placement in number `{s}`"
        )));
    }
    Ok(s.replace('_', ""))
}

fn parse_toml_u32(raw: &str, line_no: usize) -> Result<u32> {
    let norm = normalize_toml_number(raw, line_no)?;
    norm.parse::<u32>().map_err(|_| {
        Error::Config(format!(
            "parqscope.toml:{line_no}: invalid unsigned 32-bit integer `{}`",
            raw.trim()
        ))
    })
}

fn parse_toml_u64(raw: &str, line_no: usize) -> Result<u64> {
    let norm = normalize_toml_number(raw, line_no)?;
    norm.parse::<u64>().map_err(|_| {
        Error::Config(format!(
            "parqscope.toml:{line_no}: invalid unsigned 64-bit integer `{}`",
            raw.trim()
        ))
    })
}

fn parse_toml_usize(raw: &str, line_no: usize) -> Result<usize> {
    let norm = normalize_toml_number(raw, line_no)?;
    norm.parse::<usize>().map_err(|_| {
        Error::Config(format!(
            "parqscope.toml:{line_no}: invalid non-negative integer `{}`",
            raw.trim()
        ))
    })
}

fn parse_toml_f64(raw: &str, line_no: usize) -> Result<f64> {
    let norm = normalize_toml_number(raw, line_no)?;
    let parsed = norm.parse::<f64>().map_err(|_| {
        Error::Config(format!(
            "parqscope.toml:{line_no}: invalid float `{}`",
            raw.trim()
        ))
    })?;
    if !parsed.is_finite() {
        return Err(Error::Config(format!(
            "parqscope.toml:{line_no}: numeric value `{}` must be finite",
            raw.trim()
        )));
    }
    Ok(parsed)
}

fn parse_toml_string_array(raw: &str, line_no: usize) -> Result<Vec<String>> {
    let s = raw.trim();
    if !s.starts_with('[') || !s.ends_with(']') {
        return Err(Error::Config(format!(
            "parqscope.toml:{line_no}: expected array `[...]`, found `{s}`"
        )));
    }
    let inner = s[1..s.len() - 1].trim();
    if inner.is_empty() {
        return Ok(Vec::new());
    }

    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut in_double = false;
    let mut in_single = false;
    let mut escaped = false;

    for (byte_idx, ch) in inner.char_indices() {
        if in_double {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_double = false;
            }
        } else if in_single {
            if ch == '\'' {
                in_single = false;
            }
        } else {
            match ch {
                '"' => in_double = true,
                '\'' => in_single = true,
                ',' => {
                    parts.push(&inner[start..byte_idx]);
                    start = byte_idx + 1;
                }
                _ => {}
            }
        }
    }
    parts.push(&inner[start..]);

    // Allow a single trailing comma (e.g. `["snappy", "lz4",]`).
    if parts.last().is_some_and(|p| p.trim().is_empty()) {
        parts.pop();
    }
    if parts.is_empty() {
        return Err(Error::Config(format!(
            "parqscope.toml:{line_no}: malformed array `{s}`"
        )));
    }

    let mut out = Vec::with_capacity(parts.len());
    for part in parts {
        let item = part.trim();
        if item.is_empty() {
            return Err(Error::Config(format!(
                "parqscope.toml:{line_no}: empty element in array `{s}`"
            )));
        }
        out.push(parse_toml_string(item, line_no)?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_top_level_defaults_and_named_profiles() {
        let raw = r#"
# Top-level defaults
engine = "duckdb" # inline comment
net_profile = 's3-same-region'
repeat = 3
fail_on_overlap = true
verify_results = false
max_bytes_regression = 12.5
max_requests_regression = 20.0
queries_per_day = 25_000
codecs = ["snappy", "lz4", 'zstd']
row_group_rows = 65_536
bloom = true

[defaults]
slo = "max_overlap_pct=5,max_full_scans=0"

[profiles.ci]
engine = "datafusion"
repeat = 1
fail_on_overlap = false
codecs = ["snappy", "zstd",]

[profiles."prod-wan"]
net_profile = "wan"
max_bytes_regression = 5.0
"#;

        let cfg = ParqscopeConfig::parse(raw).unwrap();
        assert_eq!(cfg.defaults.engine.as_deref(), Some("duckdb"));
        assert_eq!(cfg.defaults.net_profile.as_deref(), Some("s3-same-region"));
        assert_eq!(
            cfg.defaults.slo.as_deref(),
            Some("max_overlap_pct=5,max_full_scans=0")
        );
        assert_eq!(cfg.defaults.repeat, Some(3));
        assert_eq!(cfg.defaults.fail_on_overlap, Some(true));
        assert_eq!(cfg.defaults.verify_results, Some(false));
        assert_eq!(cfg.defaults.max_bytes_regression, Some(12.5));
        assert_eq!(cfg.defaults.max_requests_regression, Some(20.0));
        assert_eq!(cfg.defaults.queries_per_day, Some(25_000));
        assert_eq!(
            cfg.defaults.codecs,
            Some(vec!["snappy".into(), "lz4".into(), "zstd".into()])
        );
        assert_eq!(cfg.defaults.row_group_rows, Some(65_536));
        assert_eq!(cfg.defaults.bloom, Some(true));

        let ci = cfg.resolve_profile(Some("ci")).unwrap();
        assert_eq!(ci.engine.as_deref(), Some("datafusion"));
        assert_eq!(ci.net_profile.as_deref(), Some("s3-same-region"));
        assert_eq!(ci.repeat, Some(1));
        assert_eq!(ci.fail_on_overlap, Some(false));
        assert_eq!(ci.codecs, Some(vec!["snappy".into(), "zstd".into()]));
        assert_eq!(ci.row_group_rows, Some(65_536));

        let wan = cfg.resolve_profile(Some("prod-wan")).unwrap();
        assert_eq!(wan.engine.as_deref(), Some("duckdb"));
        assert_eq!(wan.net_profile.as_deref(), Some("wan"));
        assert_eq!(wan.max_bytes_regression, Some(5.0));

        let def = cfg.resolve_profile(None).unwrap();
        assert_eq!(def, cfg.defaults);
    }

    #[test]
    fn preserves_hash_inside_quoted_strings_and_parses_multiline_arrays() {
        let raw = r#"
[defaults]
slo = "max_bytes_mib=1.5 # not a comment" # actual comment
codecs = [
    "snappy", # inline comment
    "lz4",
]
"#;
        let cfg = ParqscopeConfig::parse(raw).unwrap();
        assert_eq!(
            cfg.defaults.slo.as_deref(),
            Some("max_bytes_mib=1.5 # not a comment")
        );
        assert_eq!(
            cfg.defaults.codecs,
            Some(vec!["snappy".into(), "lz4".into()])
        );
    }

    #[test]
    fn rejects_unknown_keys_sections_and_malformed_syntax_with_line_numbers() {
        let err = ParqscopeConfig::parse("\n\nunknown_flag = true\n").unwrap_err();
        assert!(err.to_string().contains("parqscope.toml:3:"));
        assert!(err.to_string().contains("unknown key `unknown_flag`"));

        let err = ParqscopeConfig::parse("[weird]\nengine = \"duckdb\"").unwrap_err();
        assert!(err.to_string().contains("parqscope.toml:1:"));
        assert!(err.to_string().contains("unknown section"));

        let err = ParqscopeConfig::parse("repeat = \"three\"").unwrap_err();
        assert!(err.to_string().contains("parqscope.toml:1:"));

        let err = ParqscopeConfig::parse("codecs = [\"snappy\" \"lz4\"]").unwrap_err();
        assert!(err.to_string().contains("parqscope.toml:1:"));

        let err = ParqscopeConfig::parse("engine = unquoted").unwrap_err();
        assert!(err.to_string().contains("parqscope.toml:1:"));
    }

    #[test]
    fn rejects_missing_profile() {
        let cfg = ParqscopeConfig::parse("[profiles.ci]\nengine = \"duckdb\"\n").unwrap();
        let err = cfg.resolve_profile(Some("staging")).unwrap_err();
        assert!(err.to_string().contains("unknown profile `staging`"));
        assert!(err.to_string().contains("ci"));
    }

    #[test]
    fn discovers_and_loads_config_with_size_cap() {
        let dir = tempfile::tempdir().unwrap();
        assert!(ParqscopeConfig::discover(dir.path()).unwrap().is_none());

        let cfg_path = dir.path().join(CONFIG_FILE_NAME);
        std::fs::write(&cfg_path, "[defaults]\nengine = \"polars\"\n").unwrap();
        let (found_path, cfg) = ParqscopeConfig::discover(dir.path()).unwrap().unwrap();
        assert_eq!(found_path, cfg_path);
        assert_eq!(cfg.defaults.engine.as_deref(), Some("polars"));

        // Oversized config (> 1 MiB) is rejected before reading into memory.
        let big_path = dir.path().join("huge.toml");
        let file = std::fs::File::create(&big_path).unwrap();
        file.set_len(MAX_CONFIG_BYTES + 1).unwrap();
        drop(file);
        let err = ParqscopeConfig::load(&big_path).unwrap_err();
        assert!(err.to_string().contains("exceeding maximum allowed size"));
    }
}
