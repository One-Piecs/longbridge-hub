# Verified raw quote profile SDK extension

The public v0.33.0 SDK loses provider package names, descriptions, validity
dates and market warnings. Its nested Limit/Burst fields do not exist in
the upstream package protobuf. The default V3 **deployment build** now uses
the audited extension from this directory. No fork, new SDK version, or
network-sourced patch is required.

`deploy/v3/build-live.py` materializes a checksum-verified copy of the
pinned SDK, checks exact source anchors, and adds explicit profile mapping
and two methods: RawQuoteProfile (no I/O, detached original startup
response) and RefreshQuoteProfile (existing WS client only; no lazy dial).
The temporary modfile uses absolute local replacements and the source
patch digest is recorded in the executable's version output.

Build and test from a trusted checkout with Go 1.24 and Python 3:

```sh
python3 deploy/v3/build-live.py test
python3 deploy/v3/build-live.py build /absolute/new-hub --target linux/amd64
bash deploy/v3/build-candidates.sh /absolute/new-output-directory
python3 deploy/v3/verify-candidates.py /absolute/new-output-directory "$(git rev-parse HEAD)"
```

The legacy build.sh/test.sh entry points here delegate to the same builder.
All three platform source installers use this builder; the ordinary
longbridge-hub-v3-alpha-candidates artifact contains the four enhanced
executables. The separate profile artifact is no longer generated.
Build errors never fall back to the stock SDK. The original module cache
and tracked go.mod/go.sum are not patched. Raw go build/go run from live
remain unpatched developer-only compatibility paths; stock binaries report
profile_extension=false and cannot refresh. Previously trusted stock
binaries remain eligible for explicit compatible rollback.

This is still a development dependency integration, not a stable release
or signature. Real provider, native scheduler, and mandatory native macOS
release gates remain. Re-evaluate or remove the extension if the official
SDK exposes equivalent methods. Do not change the SDK checksum or patch
anchors independently of an audited SDK update.
