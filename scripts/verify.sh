#!/usr/bin/env bash
# Offline baseline for all three modules. Never calls Longbridge.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
for m in . persist live; do
	echo "== $m"
	(
		cd "$m"
		go mod tidy -diff
		go vet ./...
		go test -race -count=1 ./...
	)
done
go build -o /dev/null ./cmd/hub-demo
(cd persist && go build -o /dev/null ./cmd/hub-cache-demo)
(cd live && go build -o /dev/null .)
python3 scripts/check-schema.py
git diff --check
echo "verify: OK"
