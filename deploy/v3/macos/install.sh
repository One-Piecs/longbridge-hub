#!/usr/bin/env bash
# Stage an independent macOS arm64 V3 alpha LaunchAgent; never load it.
set -euo pipefail
umask 077
fail() { printf 'V3 macOS install: %s\n' "$*" >&2; exit 1; }
candidate= digest=
if [[ $# == 4 && $1 == --binary && $3 == --sha256 && $4 =~ ^[0-9a-f]{64}$ ]]; then candidate=$2; digest=$4; shift 4; fi
[[ $# == 0 ]] || fail 'first install only; use --binary FILE --sha256 DIGEST'
[[ $(uname -s) == Darwin && $(uname -m) == arm64 && $(id -u) != 0 ]] || fail 'non-root macOS arm64 only'
[[ ${HOME:-} == /* && "$HOME" != / ]] || fail 'absolute HOME required'
for cmd in python3 openssl plutil; do command -v "$cmd" >/dev/null || fail "missing $cmd"; done
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
app="$HOME/Library/Application Support/longbridge-hub-v3"
data="$HOME/.longbridge-hub-v3"
agents="$HOME/Library/LaunchAgents"
plist="$agents/com.one-piecs.longbridge-hub-v3.plist"
for p in "$HOME/Library" "$HOME/Library/Application Support" "$agents"; do
  [[ ! -L "$p" ]] || fail 'symlinked parent directory'
done
for p in "$app" "$data" "$plist"; do
  [[ ! -e "$p" && ! -L "$p" ]] || fail "destination exists: $p"
done
grep -qx 'module github.com/One-Piecs/longbridge-hub/v3/live' "$root/live/go.mod" || fail 'not the V3 live module'
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
if [[ -n "$candidate" ]]; then
  python3 "$root/deploy/v3/macos/verify-prebuilt.py" "$candidate" "$digest" "$stage/longbridge-hub-v3"
else
  command -v go >/dev/null || fail 'Go required for source build'
  (cd "$root/live" && CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build -mod=readonly -trimpath -o "$stage/longbridge-hub-v3" .)
fi
token=$(openssl rand -hex 32)
[[ $token =~ ^[0-9a-f]{64}$ ]] || fail 'token generation failed'
cat > "$stage/hub.env" <<EOF
LB_CLIENT_ID=
LB_HUB_TOKEN=$token
LB_HUB_DATA=$data
LB_HUB_PERSIST=0
LB_HUB_PERSIST_ALLOWED=0
EOF
unset token
python3 - "$app" "$stage/agent.plist" <<'PY'
import plistlib,sys
from pathlib import Path
app, out = map(Path,sys.argv[1:])
with out.open("wb") as f:
    plistlib.dump({"Label":"com.one-piecs.longbridge-hub-v3",
                   "ProgramArguments":[str(app/"longbridge-hub-v3"),"serve-config",str(app/"hub.env")],
                   "WorkingDirectory":str(app),"RunAtLoad":False,"KeepAlive":False,
                   "Umask":0o77,"StandardOutPath":str(app/"stdout.log"),
                   "StandardErrorPath":str(app/"stderr.log")}, f)
PY
plutil -lint "$stage/agent.plist"
mkdir -p "$(dirname "$app")" "$agents"
mkdir -m 700 "$app"
mkdir -m 700 "$data"
install -m 700 "$stage/longbridge-hub-v3" "$app/longbridge-hub-v3"
install -m 600 "$stage/hub.env" "$app/hub.env"
# macOS ln without -T: destination checked, trusted private home required.
tmp=$(mktemp "$agents/.longbridge-hub-v3.XXXXXXXX")
trap 'rm -f -- "$tmp"; rm -rf -- "$stage"' EXIT
install -m 600 "$stage/agent.plist" "$tmp"
[[ ! -e "$plist" && ! -L "$plist" ]] || fail 'agent destination appeared'
ln "$tmp" "$plist"
printf '%s\n' 'V3 alpha installed. LaunchAgent not loaded or started; no OAuth or provider call.' 'Edit private hub.env and read deploy/v3/macos/README.md before manual activation.'
