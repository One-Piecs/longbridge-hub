#!/usr/bin/env python3
"""Check the single-module boundary and emit the actual internal package graph."""
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]
MODULE = "github.com/One-Piecs/longbridge-hub/v3"


def run(*args):
    return subprocess.check_output(args, cwd=ROOT, env=dict(os.environ, GOWORK="off", GOFLAGS=""), text=True)


def main():
    tracked = run("git", "ls-files").splitlines()
    mods = sorted(p for p in tracked if Path(p).name == "go.mod")
    if mods != ["go.mod"]:
        raise SystemExit("expected one tracked Go module: " + repr(mods))
    mod = json.loads(run("go", "mod", "edit", "-json"))
    if mod["Module"]["Path"] != MODULE or mod.get("Replace"):
        raise SystemExit("unexpected module or tracked replacements")
    raw = run("go", "list", "-json", "./...")
    decoder = json.JSONDecoder()
    packages = {}
    while raw.strip():
        obj, end = decoder.raw_decode(raw.lstrip())
        raw = raw.lstrip()[end:]
        path = obj["ImportPath"]
        if obj.get("Module", {}).get("Path") != MODULE:
            raise SystemExit("non-root package module: " + path)
        packages[path] = sorted(p for p in obj.get("Imports", []) if p.startswith(MODULE+"/"))
    required = ("hub", "live", "live/runtime", "persist", "historyapi", "realtime", "adjustment")
    for p in required:
        if MODULE+"/"+p not in packages:
            raise SystemExit("missing production package: " + p)
    for p, deps in packages.items():
        for dep in deps:
            if dep not in packages:
                raise SystemExit("internal dependency outside inventory: " + dep)
    print(json.dumps({"module": MODULE, "packages": packages}, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
