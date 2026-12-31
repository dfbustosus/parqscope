#!/usr/bin/env python3
"""Bumps the version everywhere it is written, optionally with one commit per file.

Usage: scripts/bump_version.py 0.4.0 [--commit]

After the release is published, set `hash` in packaging/scoop/parqscope.json to the new
Windows archive's checksum.
"""

from __future__ import annotations

import datetime
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# Every occurrence of the version in these files is parqscope's own.
WHOLE_FILES = [
    ".pre-commit-hooks.yaml",
    "README.md",
    "action.yml",
    "docs/guide/ci-gates.md",
    "docs/guide/mcp-and-sdks.md",
    "docs/site/studio/app.js",
    "flake.nix",
    "install.sh",
    "packaging/scoop/parqscope.json",
    "python/parqscope/__init__.py",
    "python/parqscope/api.py",
    "python/pyproject.toml",
    "server.json",
    "src/ui/assets/app.js",
    "web/package.json",
    "web/src/lib/shareCard.ts",
]


def main() -> int:
    args = [a for a in sys.argv[1:] if a != "--commit"]
    if len(args) != 1 or not re.fullmatch(r"\d+\.\d+\.\d+", args[0]):
        print(__doc__, file=sys.stderr)
        return 2
    new = args[0]
    cargo = (ROOT / "Cargo.toml").read_text(encoding="utf-8")
    match = re.search(r'^version = "(\d+\.\d+\.\d+)"$', cargo, re.MULTILINE)
    if match is None:
        raise SystemExit("Cargo.toml has no version")
    old = match[1]
    if old == new:
        raise SystemExit(f"already at {new}")

    today = datetime.date.today().isoformat()
    # file -> (text to find, replacement, how many times it is replaced; 0 means all)
    edits = {name: (old, new, 0) for name in WHOLE_FILES}
    package = 'name = "parqscope"\nversion = "{}"'
    edits["Cargo.toml"] = (package.format(old), package.format(new), 1)
    edits["Cargo.lock"] = (package.format(old), package.format(new), 1)
    edits["web/package-lock.json"] = (f'"version": "{old}"', f'"version": "{new}"', 2)
    edits["CHANGELOG.md"] = ("## [Unreleased]\n", f"## [Unreleased]\n\n## [{new}] - {today}\n", 1)

    # Check every file before changing any.
    texts = {name: (ROOT / name).read_bytes().decode("utf-8") for name in edits}
    missing = [name for name, (find, _, _) in edits.items() if find not in texts[name]]
    if missing:
        raise SystemExit(f"{old} not found where expected: {', '.join(missing)}")

    for name, (find, replacement, count) in sorted(edits.items()):
        text = texts[name].replace(find, replacement, count or -1)
        (ROOT / name).write_bytes(text.encode("utf-8"))
        if "--commit" in sys.argv:
            message = f"chore(release): bump {Path(name).name} to {new}"
            subprocess.run(["git", "commit", "-q", "-m", message, "--", name], cwd=ROOT, check=True)
        print(f"{old} -> {new}  {name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
