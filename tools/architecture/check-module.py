#!/usr/bin/env python3
"""Check the single-module boundary and emit/compare actual package graphs."""
import argparse
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]
MODULE = "github.com/One-Piecs/longbridge-hub/v3"


def run(*args, cwd=ROOT):
    return subprocess.check_output(args, cwd=cwd, env=dict(os.environ, GOWORK="off", GOFLAGS=""), text=True)


def inventory(root, module_dirs):
    packages = {}
    for directory in module_dirs:
        raw = run("go", "list", "-json", "./...", cwd=root / directory)
        decoder = json.JSONDecoder()
        while raw.strip():
            obj, end = decoder.raw_decode(raw.lstrip())
            raw = raw.lstrip()[end:]
            path = obj["ImportPath"]
            expected = MODULE if directory == "." else MODULE+"/"+directory
            if obj.get("Module", {}).get("Path") != expected or path in packages:
                raise SystemExit("unexpected package/module identity: " + path)
            packages[path] = {key: sorted(p for p in obj.get(key, []) if p.startswith(MODULE+"/"))
                              for key in ("Imports", "TestImports", "XTestImports")}
    for p, edges in packages.items():
        for deps in edges.values():
            for dep in deps:
                if dep not in packages:
                    raise SystemExit("internal dependency outside inventory: " + dep)
    return packages


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path)
    args = parser.parse_args()
    tracked = run("git", "ls-files").splitlines()
    mods = sorted(p for p in tracked if Path(p).name == "go.mod")
    if mods != ["go.mod"]:
        raise SystemExit("expected one tracked Go module: " + repr(mods))
    mod = json.loads(run("go", "mod", "edit", "-json"))
    if mod["Module"]["Path"] != MODULE or mod.get("Replace"):
        raise SystemExit("unexpected module or tracked replacements")
    packages = inventory(ROOT, ["."])
    required = ("hub", "live", "live/runtime", "persist", "historyapi", "realtime", "adjustment")
    for p in required:
        if MODULE+"/"+p not in packages:
            raise SystemExit("missing production package: " + p)
    report = {"module": MODULE, "source_commit": run("git", "rev-parse", "HEAD").strip(),
              "package_count": len(packages), "packages": packages}
    if args.baseline:
        old = inventory(args.baseline.resolve(), [".", "live", "persist"])
        if old != packages:
            raise SystemExit("P1 changed package set or internal import graph: " +
                             repr(sorted(p for p in set(old)|set(packages) if old.get(p)!=packages.get(p))))
        report["baseline_commit"] = run("git", "rev-parse", "HEAD", cwd=args.baseline).strip()
        report["baseline_graph_equal"] = True
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
