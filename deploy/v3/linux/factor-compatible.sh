#!/usr/bin/env bash
# Offline compatibility check: caller must supply trusted executable copies.
set -euo pipefail
[[ $# == 2 ]] || exit 1
for bin in "$@"; do
  info=$(timeout 5 env -i PATH=/usr/bin:/bin "$bin" version)
  python3 - "$info" <<'PY'
import json,sys
v=json.loads(sys.argv[1])
if (v.get("module")!="github.com/One-Piecs/longbridge-hub/v3/live"
    or type(v.get("schema")) is not int or v["schema"]!=6
    or type(v.get("factor_schema")) is not int or v["factor_schema"]!=1):
    raise SystemExit("both binaries must explicitly declare market V6 and factor V1")
PY
done
