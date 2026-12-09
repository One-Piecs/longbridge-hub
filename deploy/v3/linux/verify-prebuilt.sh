#!/usr/bin/env bash
# Internal helper: a trusted digest MUST be obtained out of band. The
# verified binary is executed only for its offline version command.
set -euo pipefail
umask 077
fail(){ echo "V3 prebuilt: $*" >&2; exit 1; }
[[ $# == 3 && $1 =~ ^[0-9a-f]{64}$ ]] || fail 'expected digest, source, fresh destination'
digest=$1
src=$2
dst=$3
[[ -f "$src" && ! -L "$src" && -s "$src" && ! -e "$dst" && ! -L "$dst" ]] || fail 'invalid candidate or destination'
case $(uname -m) in x86_64) arch=amd64;; aarch64|arm64) arch=arm64;; *) fail 'unsupported architecture';; esac
for cmd in sha256sum timeout python3 install; do command -v "$cmd" >/dev/null || fail "missing $cmd"; done
install -m 600 -- "$src" "$dst"
actual=$(sha256sum < "$dst")
[[ ${actual%% *} == "$digest" ]] || fail 'SHA-256 mismatch'
chmod 700 "$dst"
# Execute only the private digest-verified copy without provider credentials.
info=$(timeout 5 env -i PATH=/usr/bin:/bin "$dst" version) || fail 'offline version command failed'
chmod 600 "$dst"
python3 - "$arch" "$info" <<'PY'
import json, sys
v=json.loads(sys.argv[2])
if not isinstance(v,dict) or v.get("module")!="github.com/One-Piecs/longbridge-hub/v3/live" or v.get("goos")!="linux" or v.get("goarch")!=sys.argv[1] or v.get("cgo")!="0" or v.get("schema")!=6:
    raise SystemExit("candidate identity or schema mismatch")
PY
actual=$(sha256sum < "$dst")
[[ ${actual%% *} == "$digest" ]] || fail 'candidate changed during verification'
