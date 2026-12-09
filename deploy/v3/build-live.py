#!/usr/bin/env python3
"""Default V3 deployment builder. Patch only an isolated verified SDK copy."""
import argparse
import hashlib
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
PATCH = HERE / "sdk-profile-candidate"
TARGETS = ("linux/amd64", "linux/arm64", "darwin/arm64", "windows/amd64")
SDK = "github.com/longbridge/openapi-go@v0.33.0"
PROTOCOL = "github.com/longbridge/openapi-protocol/go@v0.5.0"
ENV = dict(os.environ, GOWORK="off", GOFLAGS="")
# Ignore persistent user GOENV settings (e.g. alternate build flags or target).
ENV["GOENV"] = "off"
for key in ("GOOS", "GOARCH", "CGO_ENABLED", "GOEXPERIMENT", "GOAMD64", "GOARM64"):
    ENV.pop(key, None)


def run(*args, env=None, capture=False):
    return subprocess.run([str(a) for a in args], cwd=ROOT, env=env or ENV,
                          check=True, stdout=subprocess.PIPE if capture else None).stdout


def patch_digest():
    value = run(sys.executable, PATCH / "patch-digest.py", capture=True).decode().strip()
    if not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError("invalid patch digest")
    return value


def prepare(work):
    meta = work / "sdk.json"
    meta.write_bytes(run("go", "mod", "download", "-json", SDK, capture=True))
    proto_meta = work / "protocol.json"
    proto_meta.write_bytes(run("go", "mod", "download", "-json", PROTOCOL, capture=True))
    run("go", "mod", "verify")
    proto = work / "protocol"
    run(sys.executable, PATCH / "prepare-protocol.py", proto_meta, proto)
    sdk = work / "sdk"
    run(sys.executable, PATCH / "prepare.py", meta, sdk)
    mod = work / "profile.mod"
    shutil.copyfile(ROOT / "go.mod", mod)
    shutil.copyfile(ROOT / "go.sum", work / "profile.sum")
    run("go", "mod", "edit", "-modfile=" + str(mod),
        "-replace=github.com/longbridge/openapi-go=" + sdk.as_posix(),
        "-replace=github.com/longbridge/openapi-protocol/go=" + proto.as_posix())
    run("gofmt", "-w", sdk / "quote/core.go", sdk / "quote/hub_profile_extension.go",
        sdk / "quote/hub_profile_extension_test.go", sdk / "oauth/oauth.go",
        sdk / "oauth/hub_isolated.go", sdk / "oauth/hub_isolated_test.go", sdk / "config/config.go", sdk / "quote/options.go", sdk / "quote/transport.go",
        sdk / "quote/hub_native.go", sdk / "quote/hub_native_test.go",
        proto / "client/options.go", proto / "client/ws_conn.go", proto / "client/hub_isolated_test.go",
        proto / "client/client.go", proto / "client/hub_lifecycle.go", proto / "client/hub_lifecycle_test.go",
        proto / "client/hub_ws.go", proto / "client/hub_ws_test.go",
        sdk / "http/options.go", sdk / "http/client.go", sdk / "http/hub_isolated_test.go")
    return mod


def new_path(path):
    if not path.is_absolute() or os.path.lexists(path) or not path.parent.is_dir():
        raise ValueError("absolute new output path with existing parent required")
    return path


def build(mod, target, out, digest, vcs):
    goos, arch = target.split("/")
    env = dict(ENV, CGO_ENABLED="0", GOOS=goos, GOARCH=arch)
    # Build inside the private output parent. No partial destination is
    # installed; callers must supply a trusted output parent.
    with tempfile.TemporaryDirectory(prefix=".v3-build-", dir=out.parent) as temp:
        binary = Path(temp) / ("hub.exe" if goos == "windows" else "hub")
        run("go", "build", "-modfile=" + str(mod), "-buildvcs=" + vcs, "-mod=readonly",
            "-tags=hub_native_sdk", "-trimpath", "-ldflags=-X github.com/One-Piecs/longbridge-hub/v3/live/runtime.profilePatchSHA256=" + digest, "-o", binary, "./live", env=env)
        if os.path.lexists(out):
            raise ValueError("output appeared during build")
        os.link(binary, out)


def sha256(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    single = sub.add_parser("build")
    single.add_argument("output", type=Path)
    single.add_argument("--target", choices=TARGETS, required=True)
    matrix = sub.add_parser("candidates")
    matrix.add_argument("output", type=Path)
    sub.add_parser("test")
    args = parser.parse_args()
    os.umask(0o077)
    if args.command != "test":
        new_path(args.output)
    if args.command == "candidates":
        if run("git", "status", "--porcelain", capture=True).strip():
            raise ValueError("clean checkout required")
        commit = run("git", "rev-parse", "HEAD", capture=True).decode().strip()
        if not re.fullmatch("[0-9a-f]{40}", commit):
            raise ValueError("invalid source revision")
        # Output inside the checkout would change VCS provenance.
        if ROOT == args.output.resolve() or ROOT in args.output.resolve().parents:
            raise ValueError("candidate output must be outside checkout")
    digest = patch_digest()
    with tempfile.TemporaryDirectory(prefix="lbh-v3-sdk-") as tmp:
        mod = prepare(Path(tmp))
        if args.command == "test":
            run("go", "test", "-modfile=" + str(mod), "-mod=readonly", "-race", "-count=1",
                "github.com/longbridge/openapi-go/quote", "-run", "^TestHub(RawProfileCandidate|NativeOTPCancellation|NativeQuotePreflight|NativeAuthenticatedReconnect)$")
            run("go", "test", "-modfile=" + str(mod), "-mod=readonly", "-race", "-count=1",
                "github.com/longbridge/openapi-go/oauth", "-run", "^TestHub(CachedOAuthIsolation|FreshOAuthAuthorization|ExpiredOAuthRefresh)$")
            run("go", "test", "-modfile=" + str(mod), "-mod=readonly", "-race", "-count=1",
                "github.com/longbridge/openapi-protocol/go/client", "-run", "^TestHub(WSProxyIsolation|ReconnectLifecycle|ReconnectRetryCancellation|WSSocketDrain|WSImmediateResponse)$")
            run("go", "test", "-modfile=" + str(mod), "-mod=readonly", "-race", "-count=1",
                "github.com/longbridge/openapi-go/http", "-run", "^TestHubHTTPInstanceIsolation$")
            run("go", "test", "-modfile=" + str(mod), "-mod=readonly", "-race", "-count=1", "-tags=hub_native_sdk", "./live/runtime", "./internal/...", "./native")
        elif args.command == "build":
            build(mod, args.target, args.output, digest, "auto")
        else:
            out = args.output
            out.mkdir(mode=0o700)
            files = []
            for target in TARGETS:
                name = "longbridge-hub-v3-" + target.replace("/", "-")
                if target.startswith("windows/"):
                    name += ".exe"
                build(mod, target, out / name, digest, "true")
                files.append(name)
            info = ("channel=alpha-candidate\ncommit=" + commit + "\nsdk=" + SDK +
                    "\nprofile_patch_sha256=" + digest + "\n" +
                    run("go", "version", capture=True).decode().strip() + "\n")
            (out / "BUILD-INFO").write_bytes(info.encode("utf-8"))
            (out / "SHA256SUMS").write_bytes("".join(sha256(out / n) + "  " + n + "\n"
                    for n in ["BUILD-INFO", *files]).encode("ascii"))
            print("Default profile-enabled unsigned V3 candidates built; no publication.")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError):
        raise SystemExit("V3 verified SDK build failed; no stock SDK fallback")
