# Security Policy

## Supported Versions

| Version | Supported |
| :--- | :---: |
| `0.2.x` / `main` | Yes |
| `0.1.x` | Security fixes |

## Security Architecture

`parqscope` is engineered for safe local and CI inspection of untrusted Parquet files and HTTP traffic:

- **Memory Safety:** `#![forbid(unsafe_code)]` is enforced crate-wide across library and binary targets.
- **Loopback-Only Web Studio (`--ui`):** Strictly binds to `127.0.0.1` (never `0.0.0.0`), enforces strict `Content-Security-Policy` (`default-src 'self'`, zero external CDNs), requires a per-session constant-time verified CSRF token (`X-Parqscope-Token`) on every `POST /api/*` route, and caps API request bodies at 64 KiB.
- **Constant `O(1)`-Memory Streaming:** Both the loopback RFC 9110 Range server (`multipart/byteranges` included) and `parqscope proxy` stream responses in 64 KiB chunks without buffering whole Parquet files or upstream payloads in RAM. Passive proxy footer capture is strictly bounded to 4 MiB per object across at most 64 tracked objects.
- **Reverse Proxy Header Hygiene:** `parqscope proxy` forwards signed S3/GCS/R2 headers (including AWS SigV4 `Authorization`, `x-amz-*`, and `x-goog-*`) transparently to the configured upstream without logging credential values into trace files.
- **Verified Prebuilt Releases:** `install.sh`, `install.ps1`, and the Python SDK auto-downloader validate every downloaded archive against the release `SHA256SUMS` manifest before extracting or executing the binary.
- **Continuous Fuzzing & Dependency Auditing:** Fuzz targets (`fuzz/`) exercise RFC 9110 `Range` header parsing, untrusted Parquet byte-map decoding, and `#share=v1.` token decoding (capped at 32 MiB decompressed to prevent zip bombs); `cargo-deny` audits licenses and RustSec advisories on every push.

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities.

Instead, report vulnerabilities privately via [GitHub Security Advisories](https://github.com/dfbustosus/parqscope/security/advisories/new) on `dfbustosus/parqscope`. Include:

1. A clear description of the issue and affected component (`server`, `proxy`, `ui`, `parquet_map`, `mcp`, `action.yml`, or installer).
2. Minimal reproduction steps or proof-of-concept payload.
3. Affected `parqscope --version` and OS/architecture.

We aim to acknowledge reports within 48 hours and provide a coordinated remediation timeline.
