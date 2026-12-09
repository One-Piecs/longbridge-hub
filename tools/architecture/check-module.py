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
            relative = path.removeprefix(MODULE + "/")
            # Native composition and shared Engine must not start child
            # processes or directly create network listeners. Provider
            # transport legitimately imports net/http and net for outbound I/O.
            direct = set(obj.get("Imports", []))
            if relative == "native" or relative.startswith(("native/", "internal/engine")):
                forbidden = direct & {"os/exec", "net", "net/http", "net/http/httptest"}
                if forbidden:
                    raise SystemExit("forbidden native assembly imports: " + path + " -> " + repr(sorted(forbidden)))
            if relative.startswith("internal/provider/") and "os/exec" in direct:
                raise SystemExit("provider must not spawn a process: " + path)
            packages[path] = {key: sorted(p for p in obj.get(key, []) if p.startswith(MODULE+"/"))
                              for key in ("Imports", "TestImports", "XTestImports")}
    for p, edges in packages.items():
        for deps in edges.values():
            for dep in deps:
                if dep not in packages:
                    raise SystemExit("internal dependency outside inventory: " + dep)
    return packages


def check_layers(packages):
    # Direct production imports; tests may exercise cross-layer contracts.
    core = ("hub", "storage", "persist", "adjustment", "calendar", "historysync", "realtime", "owner", "researchview")
    def under(path, prefix):
        return path == prefix or path.startswith(prefix + "/")
    for full, edges in packages.items():
        p = full.removeprefix(MODULE + "/")
        for dep in edges["Imports"]:
            d = dep.removeprefix(MODULE + "/")
            if any(under(p, x) for x in ("internal/authpolicy","internal/entitlement","internal/cli")):
                raise SystemExit("extracted leaf imports repository package: " + p + " -> " + d)
            if under(p, "internal/config") and d not in ("calendar","hub","historysync","storage","internal/authpolicy"):
                raise SystemExit("unexpected config dependency: " + p + " -> " + d)
            if under(p, "internal/provider/longbridge") and d not in ("internal/entitlement", "internal/config", "calendar", "hub", "storage", "historysync"):
                raise SystemExit("unexpected provider dependency: " + p + " -> " + d)
            if under(p, "internal/engine") and d not in ("adjustment","historysync","persist","storage","hub","owner","internal/entitlement"):
                raise SystemExit("unexpected engine dependency: " + p + " -> " + d)
            if under(p, "internal/marketcontract") and d not in ("hub","storage","adjustment","calendar","historysync","compat"):
                raise SystemExit("unexpected market contract dependency: " + p + " -> " + d)
            if under(p, "native") and d not in ("calendar","internal/marketcontract","internal/engine","internal/config","internal/entitlement","hub","owner","historysync","storage","adjustment","internal/provider/longbridge"):
                raise SystemExit("unexpected native dependency: " + p + " -> " + d)
            if under(p, "internal/transport/httpapi") and d not in ("internal/entitlement","internal/engine","historyapi"):
                raise SystemExit("unexpected transport dependency: " + p + " -> " + d)
            if under(p, "internal/diagnostics") and d not in ("internal/entitlement","internal/marketcontract"):
                raise SystemExit("unexpected adapter dependency: " + p + " -> " + d)
            if any(under(p, x) for x in core) and not "/cmd/" in p and any(under(d, x) for x in ("live", "cmd", "internal/transport", "internal/provider", "internal/cli", "internal/diagnostics")):
                raise SystemExit("forbidden core dependency: " + p + " -> " + d)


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
    required = ("hub", "native", "live", "live/runtime", "persist", "historyapi", "realtime", "adjustment")
    for p in required:
        if MODULE+"/"+p not in packages:
            raise SystemExit("missing production package: " + p)
    check_layers(packages)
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
