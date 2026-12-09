# V3 alpha deployment release gate

This branch is a deployment candidate, not a production release or a drop-in
V2 upgrade. Do not modify main, reuse V2 artifact names or tags, or publish
a stable release from this branch.

## Build evidence

Build from a clean source checkout with embedded VCS stamping. The candidate
set consists of exactly four live executables, BUILD-INFO and SHA256SUMS.
The verifier checks the expected full source commit, exact file set, checksum
set, nonempty regular files, embedded main package, GOOS, GOARCH, CGO setting,
VCS revision and clean status, pinned SDK version, replacement build
metadata and exact patch input digest. CI verifies the actual Linux
executable's profile_extension=true and profile_patch_sha256 against the
source, then uploads one normal unsigned candidate artifact. Native Windows
and formal macOS jobs build and inspect the same patched dependency path.
The previous stock SDK artifact is not part of the new candidate set.
No direct go build of live may substitute for this deployment build.
Checksums and build metadata are not signatures, reproducibility proof, or
test attestation. No GitHub Release, signing or updater integration.

```sh
bash deploy/v3/build-candidates.sh /absolute/new-candidate-directory
python3 deploy/v3/verify-candidates.py /absolute/new-candidate-directory "$(git rev-parse HEAD)"
```

## Required integration before any combined OpenBar candidate

- Reconcile feat/v3-factor-export (registered factors, explicit live quote
  budget, native daily pinned snapshots up to 730 days) with this deployment
  branch. Resolve overlapping live/main.go, auth, owner, listener, startup
  and configuration changes; retain existing wire pins until a new exact
  integrated commit has passed tests.
- Advertise registered_factors only if the read-only factor registry and
  explicit source are actually mounted. Advertise period-specific snapshot
  bounds; a schema number alone does not establish 730-day support.
- Extend managed configuration and deployment diagnostics for the factor
  source and quote budget; no inherited or implicit provider permissions.
- Verify native raw snapshots, factor digest and source/scope identity,
  revision resume and quote budget using actual Hub handlers in OpenBar CI.
  No raw or V2 fallback, automatic owner creation or default-feed switch.

## Release acceptance still pending

Native macOS/Windows install, ACL and shutdown; real Linux service lifecycle
and owner cutover; SDK credential isolation and OAuth reauthorization;
cross-host owner exclusion; backup/restore of factors and research stores
and disk-full/fault injection; explicit cross-schema migration and recovery;
account permissions, retention rights, data quality and provider quota
validation. These require independent evidence. A passed Linux job or
four successful cross-builds cannot substitute for any of these checks.

Use the existing acceptance checklist for stable v3.0.0 P0 gates. A future
alpha publication needs a separately reviewed integrated commit, explicit
release tag/name, reviewed unsigned/signed policy, and a rollback runbook.
Do not auto-publish from push or PR CI.

Native embedding is not production-approved until the authorized SDK
factory isolates transport and OAuth state from host globals, verifies
cancellation/reconnect and passes real account and desktop lifecycle tests.
The runtime package is importable now; no alternate market implementation.
Moved live tests run as `cd live && go test ./runtime`; standalone binary
build path and module identity remain unchanged.

P1 source uses a single root Go module. Existing /live executable path and
version identity remain compatible; the production builder's temporary
modfile replaces only the verified third-party SDKs. No tracked replacement
or separate Hub submodule is required.
