#!/usr/bin/env bash
# First installation of the V3 development live server; never upgrades V2.
set -euo pipefail
umask 077
fail() { printf 'V3 install: %s\n' "$*" >&2; exit 1; }
if [[ ${1:-} == --help && $# == 1 ]]; then
  printf '%s\n' 'Usage: bash deploy/v3/linux/install.sh' 'Use --adopt-existing-data only after stopping all owners and verifying data rights.' 'Does not start or enable any service.'
  exit 0
fi
adopt=0
candidate= digest=
if [[ ${1:-} == --adopt-existing-data ]]; then adopt=1; shift; fi
if [[ $# == 4 && $1 == --binary && $3 == --sha256 && $4 =~ ^[0-9a-f]{64}$ ]]; then
  candidate=$2; digest=$4; shift 4
fi
[[ $# == 0 ]] || fail 'use [--adopt-existing-data] [--binary FILE --sha256 TRUSTED_DIGEST]'
[[ $(uname -s) == Linux ]] || fail 'Linux only'
[[ $(id -u) != 0 ]] || fail 'run as the intended unprivileged user'
[[ ${HOME:-} == /* && "$HOME" != / ]] || fail 'absolute non-root HOME required'
[[ ${XDG_CONFIG_HOME:-"$HOME/.config"} == "$HOME/.config" ]] || fail 'custom XDG_CONFIG_HOME not supported by this installer'
for cmd in openssl install mktemp ln; do
  command -v "$cmd" >/dev/null || fail "missing $cmd"
done
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
app="$HOME/.local/lib/longbridge-hub-v3"
cfg="$HOME/.config/longbridge-hub-v3"
data="$HOME/.longbridge-hub-v3"
units="$HOME/.config/systemd/user"
unit="$units/longbridge-hub-v3.service"
# Existing installation paths are never reused; existing data requires opt-in.
for p in "$app" "$cfg" "$unit" "$unit.d"; do
  [[ ! -e "$p" && ! -L "$p" ]] || fail "destination already exists: $p"
done
if (( adopt )); then
  command -v flock >/dev/null || fail 'missing flock'
  [[ -d "$data" && ! -L "$data" && -O "$data" && $(stat -c %a "$data") == 700 ]] || fail 'adoption requires an owned, private, non-symlink V3 data directory'
  for p in "$data/owner.lock" "$data/market.db" "$data/market.db-wal" "$data/market.db-shm"; do
    [[ ! -L "$p" ]] || fail "symlinked data file: $p"
    if [[ -e "$p" ]]; then
      [[ -f "$p" && -O "$p" && $(stat -c %h "$p") == 1 && $(stat -c %a "$p") == 600 ]] || fail "not a private owned regular data file: $p"
    fi
  done
  [[ -s "$data/market.db" ]] || fail 'adoption requires an existing nonempty market.db'
  # Same flock protocol as owner/lock_unix.go; append-open never truncates.
  exec 9>>"$data/owner.lock"
  flock -n 9 || fail 'V3 owner lock is held'
else
  [[ ! -e "$data" && ! -L "$data" ]] || fail "destination already exists: $data"
fi
# Refuse symlinked parent directories rather than writing through an alias.
for p in "$HOME/.local" "$HOME/.local/lib" "$HOME/.config" "$HOME/.config/systemd" "$units"; do
  [[ ! -L "$p" ]] || fail "symlinked parent: $p"
done
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
if [[ -n "$candidate" ]]; then
  bash "$root/deploy/v3/linux/verify-prebuilt.sh" "$digest" "$candidate" "$stage/longbridge-hub-v3"
else
  command -v go >/dev/null || fail 'Go required for source build; use --binary with a trusted digest'
  grep -qx 'module github.com/One-Piecs/longbridge-hub/v3/live' "$root/live/go.mod" || fail 'not the V3 live module'
  (cd "$root/live" && CGO_ENABLED=0 go build -trimpath -o "$stage/longbridge-hub-v3" .)
fi
token=$(openssl rand -hex 32)
[[ $token =~ ^[0-9a-f]{64}$ ]] || fail 'failed to generate a token'
cat > "$stage/hub.env" <<EOF
# V3 alpha only. Do not copy V2 credentials/configuration blindly.
LB_CLIENT_ID=
LB_HUB_TOKEN=$token
# Data path is set by the unit. Persistence remains opt-in.
LB_HUB_PERSIST=0
LB_HUB_PERSIST_ALLOWED=0
EOF
unset token
cat > "$stage/longbridge-hub-v3.service" <<'EOF'
[Unit]
Description=Longbridge Hub V3 (development live server)

[Service]
Type=simple
UMask=0077
WorkingDirectory=%h/.local/lib/longbridge-hub-v3
Environment=LB_HUB_DATA=%h/.longbridge-hub-v3
EnvironmentFile=%h/.config/longbridge-hub-v3/hub.env
ExecStartPre=/bin/bash %h/.local/lib/longbridge-hub-v3/check-v2-stopped.sh
ExecStart=%h/.local/lib/longbridge-hub-v3/longbridge-hub-v3
Restart=no
TimeoutStopSec=30
KillSignal=SIGTERM
EOF
cat > "$stage/check-v2-stopped.sh" <<'EOF'
#!/usr/bin/env bash
# Local default user-unit check only; cannot detect remote/manual owners.
set -euo pipefail
state=$(systemctl --user show longbridge-hub.service --property=ActiveState --value)
case "$state" in
  inactive|failed) ;;
  *) printf 'Refusing V3 start: V2 unit state is %s\n' "$state" >&2; exit 1 ;;
esac
EOF
mkdir -p -- "$(dirname "$app")" "$(dirname "$cfg")" "$units"
# Atomic mkdir reserves the private destinations; never replace existing files.
# On partial failure preserve the created paths for operator inspection.
mkdir -m 700 -- "$app"
mkdir -m 700 -- "$cfg"
if (( ! adopt )); then mkdir -m 700 -- "$data"; fi
install -m 700 "$stage/longbridge-hub-v3" "$app/longbridge-hub-v3"
install -m 700 "$stage/check-v2-stopped.sh" "$app/check-v2-stopped.sh"
install -m 600 "$stage/hub.env" "$cfg/hub.env"
# A hard link in the same directory installs the unit without overwriting.
unit_stage=$(mktemp "$units/.longbridge-hub-v3.XXXXXXXX")
trap 'rm -f -- "$unit_stage"; rm -rf -- "$stage"' EXIT
install -m 644 "$stage/longbridge-hub-v3.service" "$unit_stage"
ln -T -- "$unit_stage" "$unit" || fail 'unit already exists or link failed'
printf '%s\n' 'V3 files installed; no daemon reload, service start, enable, OAuth or provider call performed.' \
  'Read deploy/v3/linux/README.md before starting. Stop all other owners of the same account first.'
if (( adopt )); then printf '%s\n' 'Existing database left untouched; persistence remains disabled. Verify schema, backup, scope and data rights before enabling it.'; fi
