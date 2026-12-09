#!/usr/bin/env bash
# Offline baseline for the unified root module. Never calls Longbridge.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
go mod tidy -diff
python3 tools/architecture/check-module.py
go vet ./...
go test -race -count=1 ./...
go build ./cmd/hub-demo ./live ./persist/cmd/...
python3 scripts/check-schema.py
git diff --check
echo "verify: OK"
