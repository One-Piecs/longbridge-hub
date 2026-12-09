#!/usr/bin/env bash
# Isolated CI-only candidate; stock builds and release manifests unchanged.
set -euo pipefail
umask 077
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../../.." && pwd)
cd "$root/live"
export GOWORK=off
work=$(mktemp -d)
mod=$(mktemp "$PWD/.sdk-profile-XXXXXXXX.mod")
sum="${mod%.mod}.sum"
trap 'rm -rf "$work"; rm -f "$mod" "$sum"' EXIT
go mod download -json github.com/longbridge/openapi-go@v0.33.0 > "$work/sdk.json"
go mod verify
python3 "$here/prepare.py" "$work/sdk.json" "$work/sdk"
cp go.mod "$mod"; cp go.sum "$sum"
go mod edit -modfile="$mod" -replace="github.com/longbridge/openapi-go=$work/sdk"
gofmt -w "$work/sdk/quote/hub_profile_extension.go" "$work/sdk/quote/hub_profile_extension_test.go" "$work/sdk/quote/core.go"
go test -modfile="$mod" -mod=readonly -race -count=1 github.com/longbridge/openapi-go/quote -run '^TestHubRawProfileCandidate$'
go test -modfile="$mod" -mod=readonly -race -count=1 .
go build -modfile="$mod" -mod=readonly -o "$work/hub-profile-candidate" .
