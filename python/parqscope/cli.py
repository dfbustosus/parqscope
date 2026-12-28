"""Thin console_scripts entrypoint for `uvx parqscope` / `pip install parqscope`."""

from __future__ import annotations

import subprocess
import sys

from .api import ParqscopeError, find_binary


def main() -> int:
    try:
        binary = find_binary()
    except ParqscopeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    proc = subprocess.run([binary, *sys.argv[1:]], check=False)
    return int(proc.returncode)


if __name__ == "__main__":
    raise SystemExit(main())
