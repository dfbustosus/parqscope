#!/usr/bin/env bash
# Demonstrate the JSON-RPC 2.0 stdio Model Context Protocol (MCP) server exposed by
# `parqscope --mcp`: sends `initialize`, `tools/list`, and `parqscope_doctor`.
#
# Usage:
#   ./examples/mcp-demo.sh
#   PARQSCOPE_BIN=./target/release/parqscope ./examples/mcp-demo.sh
set -euo pipefail

if [ -n "${PARQSCOPE_BIN:-}" ]; then
  CMD=("$PARQSCOPE_BIN" --mcp)
elif command -v parqscope >/dev/null 2>&1; then
  CMD=(parqscope --mcp)
elif command -v uvx >/dev/null 2>&1; then
  CMD=(uvx parqscope --mcp)
else
  echo "error: parqscope not found on PATH (set PARQSCOPE_BIN or install via brew/cargo/uvx)" >&2
  exit 1
fi

REQUESTS=$(cat <<'EOF'
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"parqscope-mcp-demo","version":"1.0"}}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
{"jsonrpc":"2.0","id":2,"method":"tools/list"}
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"parqscope_doctor","arguments":{}}}
EOF
)

echo ">>> Invoking: ${CMD[*]}" >&2
RESPONSE=$(printf '%s\n' "$REQUESTS" | "${CMD[@]}")

if command -v python3 >/dev/null 2>&1; then
  printf '%s\n' "$RESPONSE" | python3 -c '
import json, sys
for idx, line in enumerate(sys.stdin, start=1):
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    req_id = msg.get("id")
    print(f"--- JSON-RPC Response #{idx} (id={req_id}) ---")
    print(json.dumps(msg, indent=2))
'
else
  printf '%s\n' "$RESPONSE"
fi
