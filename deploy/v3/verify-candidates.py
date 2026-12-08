#!/usr/bin/env python3
"""Verify the exact unsigned V3 candidate set without executing any binary."""
import hashlib
import re
import subprocess
import sys
from pathlib import Path

TARGETS = {
    "longbridge-hub-v3-linux-amd64": ("linux", "amd64"),
    "longbridge-hub-v3-linux-arm64": ("linux", "arm64"),
    "longbridge-hub-v3-darwin-arm64": ("darwin", "arm64"),
    "longbridge-hub-v3-windows-amd64.exe": ("windows", "amd64"),
}
MODULE = "github.com/One-Piecs/longbridge-hub/v3/live"


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def verify(directory, commit):
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError("expected full source commit")
    expected = set(TARGETS) | {"BUILD-INFO", "SHA256SUMS"}
    if {p.name for p in directory.iterdir()} != expected:
        raise ValueError("unexpected candidate file set")
    for p in directory.iterdir():
        if p.is_symlink() or not p.is_file() or p.stat().st_size <= 0:
            raise ValueError("candidate must be a nonempty regular file")
    info = (directory / "BUILD-INFO").read_text().splitlines()
    if len(info) != 3 or info[:2] != ["channel=alpha-candidate", "commit=" + commit] or not info[2].startswith("go version go"):
        raise ValueError("wrong candidate build identity")
    checksums = {}
    for line in (directory / "SHA256SUMS").read_text().splitlines():
        m = re.fullmatch(r"([0-9a-f]{64})  ([A-Za-z0-9._-]+)", line)
        if not m or m[2] in checksums:
            raise ValueError("invalid or duplicate checksum entry")
        checksums[m[2]] = m[1]
    if set(checksums) != expected - {"SHA256SUMS"}:
        raise ValueError("incomplete checksum set")
    for name, checksum in checksums.items():
        if digest(directory / name) != checksum:
            raise ValueError("checksum mismatch: " + name)
    for name, (os_name, arch) in TARGETS.items():
        build = subprocess.check_output(["go", "version", "-m", str(directory / name)], text=True)
        lines = set(build.splitlines()[1:])
        for line in (
            "\tpath\t" + MODULE, "\tbuild\tGOOS=" + os_name,
            "\tbuild\tGOARCH=" + arch, "\tbuild\tCGO_ENABLED=0",
            "\tbuild\tvcs.revision=" + commit, "\tbuild\tvcs.modified=false",
        ):
            if line not in lines:
                raise ValueError("unexpected embedded build identity: " + name)
    print("Verified unsigned V3 candidate set; no production approval or signature.")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("usage: verify-candidates.py DIRECTORY FULL_SOURCE_COMMIT")
    verify(Path(sys.argv[1]), sys.argv[2])
