#!/usr/bin/env bash
# Explicit profile-enabled alpha artifacts, without modifying the source tree.
set -euo pipefail
umask 077
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../../.." && pwd)
[[ $# == 1 && $1 == /* && ! -e $1 && ! -L $1 ]] || { echo 'absolute new output directory required' >&2; exit 1; }
out=$1
[[ -z $(git -C "$root" status --porcelain) ]] || { echo 'clean checkout required' >&2; exit 1; }
commit=$(git -C "$root" rev-parse HEAD)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$root/live"
export GOWORK=off GOFLAGS=
go mod download -json github.com/longbridge/openapi-go@v0.33.0 > "$work/sdk.json"
go mod verify
python3 "$here/prepare.py" "$work/sdk.json" "$work/sdk"
cp go.mod "$work/profile.mod"; cp go.sum "$work/profile.sum"
go mod edit -modfile="$work/profile.mod" \
  -replace="github.com/longbridge/openapi-go=$work/sdk" \
  -replace="github.com/One-Piecs/longbridge-hub/v3=$root" \
  -replace="github.com/One-Piecs/longbridge-hub/v3/persist=$root/persist"
gofmt -w "$work/sdk/quote/core.go" "$work/sdk/quote/hub_profile_extension.go" "$work/sdk/quote/hub_profile_extension_test.go"
patch=$(python3 "$here/patch-digest.py")
mkdir -m 700 -- "$out"
out=$(cd "$out" && pwd -P)
for target in linux/amd64 linux/arm64 darwin/arm64 windows/amd64; do
  os=${target%/*}; arch=${target#*/}
  name="longbridge-hub-v3-$os-$arch"
  if [[ $os == windows ]]; then name+=.exe; fi
  CGO_ENABLED=0 GOOS="$os" GOARCH="$arch" go build -modfile="$work/profile.mod" -buildvcs=true -mod=readonly -trimpath -ldflags="-X main.profilePatchSHA256=$patch" -o "$out/$name" .
done
printf 'channel=alpha-profile-candidate\ncommit=%s\nsdk=github.com/longbridge/openapi-go@v0.33.0\nprofile_patch_sha256=%s\n' "$commit" "$patch" > "$out/BUILD-INFO"
go version >> "$out/BUILD-INFO"
(cd "$out" && if command -v sha256sum >/dev/null; then sha256sum BUILD-INFO longbridge-hub-v3-* > SHA256SUMS; else shasum -a 256 BUILD-INFO longbridge-hub-v3-* > SHA256SUMS; fi)
echo 'Profile-enabled unsigned candidates built; not published or approved for production.'
