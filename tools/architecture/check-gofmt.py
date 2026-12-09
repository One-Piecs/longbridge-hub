#!/usr/bin/env python3
"""Require canonical gofmt output for every tracked Go file."""
from pathlib import Path
import os
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]


def main():
    raw = subprocess.check_output(
        ["git", "ls-files", "-z", "--", "*.go"], cwd=ROOT
    )
    files = [os.fsdecode(p) for p in raw.split(b"\0") if p]
    if not files:
        raise SystemExit("no tracked Go files")
    changed = []
    # Keep the Windows process command line bounded.
    for i in range(0, len(files), 32):
        out = subprocess.check_output(
            ["gofmt", "-l", *files[i:i + 32]], cwd=ROOT, text=True
        )
        changed.extend(out.splitlines())
    if changed:
        print("Run gofmt -w on these tracked Go files:", file=sys.stderr)
        print("\n".join(changed), file=sys.stderr)
        return 1
    print(f"gofmt clean: {len(files)} tracked Go files")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
