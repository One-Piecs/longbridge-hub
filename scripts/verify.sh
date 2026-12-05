#!/usr/bin/env bash
# Local release gate: what can be checked without a CI runner, artifact signing
# or a rollback drill. Everything here is dependency-free so the same command can
# be pasted into any runner.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

unformatted="$(gofmt -l hub cmd)"
if [ -n "$unformatted" ]; then
  echo "gofmt needed:" >&2
  echo "$unformatted" >&2
  exit 1
fi
echo "gofmt: clean"

go mod verify
echo "go mod verify: ok"

go vet ./...
echo "go vet: ok"

go test -race -count=1 ./...
echo "go test -race: ok"

targets=("windows/amd64" "darwin/amd64" "darwin/arm64" "linux/amd64" "linux/arm64")
for target in "${targets[@]}"; do
  GOOS="${target%/*}" GOARCH="${target#*/}" CGO_ENABLED=0 go build -trimpath -o /dev/null ./...
  echo "pure-Go build ok: ${target}"
done

git diff --check
echo "git diff --check: clean"

echo "verify: ok"
