#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

version="${VERSION:-$(git describe --tags --always --dirty 2>/dev/null || echo dev)}"
commit="${COMMIT:-$(git rev-parse --short HEAD 2>/dev/null || echo none)}"
build_date="${BUILD_DATE:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}"
ldflags="-s -w -X main.version=${version} -X main.commit=${commit} -X main.buildDate=${build_date}"

rm -rf dist
mkdir -p dist

targets=(
  "linux/arm64"
  "linux/amd64"
  "darwin/arm64"
  "darwin/amd64"
  "windows/amd64"
)

for target in "${targets[@]}"; do
  goos="${target%/*}"
  goarch="${target#*/}"
  out="dist/longbridge-hub-${goos}-${goarch}"
  if [[ "$goos" == "windows" ]]; then
    out="${out}.exe"
  fi
  echo "Building ${out} (${goos}/${goarch}, CGO_ENABLED=0)..."
  CGO_ENABLED=0 GOOS="$goos" GOARCH="$goarch" go build -trimpath -ldflags="$ldflags" -o "$out" ./cmd/longbridge-hub
done

(
  cd dist
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum longbridge-hub-* > SHA256SUMS
  else
    shasum -a 256 longbridge-hub-* > SHA256SUMS
  fi
)

echo "Release artifacts written to ${root}/dist:"
ls -lh dist/
cat dist/SHA256SUMS
