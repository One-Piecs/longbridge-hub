#!/usr/bin/env bash
# Build a V3-only unsigned alpha candidate; never publish or install it.
set -euo pipefail
umask 077
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
[[ $# == 1 && $1 == /* ]] || { echo 'usage: bash deploy/v3/build-candidates.sh /absolute/new-output-directory' >&2; exit 1; }
out=$1
[[ ! -e "$out" && ! -L "$out" ]] || { echo 'output already exists' >&2; exit 1; }
grep -qx 'module github.com/One-Piecs/longbridge-hub/v3/live' "$root/live/go.mod"
# Require a clean tracked and untracked tree so source provenance is meaningful.
[[ -z $(git -C "$root" status --porcelain) ]] || { echo 'clean source checkout required' >&2; exit 1; }
commit=$(git -C "$root" rev-parse HEAD)
mkdir -m 700 -- "$out"
out=$(cd "$out" && pwd -P)
for target in linux/amd64 linux/arm64 darwin/arm64 windows/amd64; do
  os=${target%/*}; arch=${target#*/}
  name="longbridge-hub-v3-$os-$arch"
  if [[ $os == windows ]]; then name+=.exe; fi
  (cd "$root/live" && CGO_ENABLED=0 GOOS="$os" GOARCH="$arch" go build -buildvcs=true -mod=readonly -trimpath -o "$out/$name" .)
done
printf 'channel=alpha-candidate\ncommit=%s\n' "$commit" > "$out/BUILD-INFO"
go version >> "$out/BUILD-INFO"
# No signing or release promotion. The manifest detects accidental corruption.
(cd "$out" && if command -v sha256sum >/dev/null; then sha256sum BUILD-INFO longbridge-hub-v3-* > SHA256SUMS; else shasum -a 256 BUILD-INFO longbridge-hub-v3-* > SHA256SUMS; fi)
echo 'V3 candidates built; verify SHA256SUMS. No publication or installation performed.'
