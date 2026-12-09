#!/usr/bin/env bash
# Offline same-schema binary switch. Previous binary is retained as a candidate.
set -euo pipefail
umask 077
fail() { printf 'V3 switch: %s\n' "$*" >&2; exit 1; }
[[ $# -ge 2 ]] || fail 'usage: switch-binary.sh --sha256 DIGEST [--backup NEW_ABSOLUTE_DIR] [--expect-market HASH|absent]'
[[ $1 == --sha256 && $2 =~ ^[0-9a-f]{64}$ ]] || fail 'trusted SHA-256 required'
digest=$2
backup=; expected=; expected_factor=
shift 2
while (( $# )); do
  [[ $# -ge 2 ]] || fail 'missing switch argument'
  case "$1" in
    --backup) [[ -z "$backup" && $2 == /* ]] || fail 'absolute new backup directory required'; backup=$2;;
    --expect-factor) [[ -z "$expected_factor" && $2 =~ ^[0-9a-f]{64}$ ]] || fail 'invalid expected factor hash'; expected_factor=$2;;
    --expect-market) [[ -z "$expected" && ( $2 == absent || $2 =~ ^[0-9a-f]{64}$ ) ]] || fail 'invalid expected market hash'; expected=$2;;
    *) fail 'unexpected switch argument';;
  esac
  shift 2
done
[[ $(uname -s) == Linux && $(id -u) != 0 ]] || fail 'non-root Linux only'
[[ ${HOME:-} == /* && "$HOME" != / ]] || fail 'absolute non-root HOME required'
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
app="$HOME/.local/lib/longbridge-hub-v3"
data="$HOME/.longbridge-hub-v3"
cfg="$HOME/.config/longbridge-hub-v3/hub.env"
unit="$HOME/.config/systemd/user/longbridge-hub-v3.service"
active="$app/longbridge-hub-v3"
candidate="$app/candidate-$digest"
private_file() { [[ -f "$1" && ! -L "$1" && -O "$1" && $(stat -c %h "$1") == 1 && $(stat -c %a "$1") == "$2" ]]; }
for p in "$HOME/.local" "$HOME/.local/lib" "$HOME/.config" "$HOME/.config/longbridge-hub-v3" "$HOME/.config/systemd" "$HOME/.config/systemd/user" "$app" "$data"; do
  [[ ! -L "$p" ]] || fail "symlinked path: $p"
done
for p in "$app" "$data"; do
  [[ -d "$p" && -O "$p" && $(stat -c %a "$p") == 700 ]] || fail 'private installed V3 directories required'
done
private_file "$active" 700 && private_file "$candidate" 600 && private_file "$cfg" 600 || fail 'private installed binary, staged candidate and config required'
[[ -f "$unit" && ! -L "$unit" && ! -e "$unit.d" && ! -L "$unit.d" ]] || fail 'expected standard unit without local drop-ins'
grep -Fxq 'Environment=LB_HUB_DATA=%h/.longbridge-hub-v3' "$unit" || fail 'unexpected data path in unit'
# Deliberately refuse arbitrary systemd environment syntax and path overrides.
# The standard installer emits unquoted, one-line values.
awk '/^[[:space:]]*#/ || /^[[:space:]]*$/ {next}
     !/^[A-Z][A-Z0-9_]*=[A-Za-z0-9._:@+\/-]*$/ {bad=1}
     /^LB_HUB_DATA=/ {bad=1}
     END {exit bad}' "$cfg" || fail 'nonstandard config or LB_HUB_DATA override'
stopped() {
  local state
  state=$(systemctl --user show longbridge-hub-v3.service --property=ActiveState --value) || return 1
  [[ $state == inactive || $state == failed ]]
}
stopped || fail 'stop V3 service explicitly before switching'
for cmd in flock python3 sha256sum timeout; do command -v "$cmd" >/dev/null || fail "missing $cmd"; done
hash() { local h; h=$(sha256sum < "$1") || return 1; printf '%s' "${h%% *}"; }
old=$(hash "$active")
[[ $old != "$digest" && $(hash "$candidate") == "$digest" ]] || fail 'candidate checksum mismatch or already active'
# No unverified executable is launched. Trust in the staged candidate/digest is
# an operator requirement; metadata alone is not authentication.
tmp=$(mktemp "$app/.switch.XXXXXXXX")
trap 'rm -f -- "$tmp"' EXIT
install -m 700 -- "$candidate" "$tmp"
[[ $(hash "$tmp") == "$digest" ]] || fail 'staged copy checksum mismatch'
schema() { timeout 5 env -i PATH=/usr/bin:/bin "$1" schema-version; }
[[ $(schema "$active") == 6 && $(schema "$tmp") == 6 ]] || fail 'both binaries must explicitly report schema V6'
db="$data/market.db"
no_sidecars() {
  local p
  for p in "$db-wal" "$db-shm" "$db-journal"; do
    [[ ! -e "$p" && ! -L "$p" ]] || return 1
  done
}
no_sidecars || fail 'SQLite sidecars present; require clean offline state'
factor="$data/factors.db"
factor_state(){
  local p
  for p in "$factor-wal" "$factor-shm" "$factor-journal"; do
    [[ ! -e "$p" && ! -L "$p" ]] || return 1
  done
  if [[ -n "$expected_factor" ]]; then
    private_file "$factor" 600 && [[ $(hash "$factor") == "$expected_factor" ]]
  else
    [[ ! -e "$factor" && ! -L "$factor" ]]
  fi
}
factor_state || fail 'unexpected factor database or sidecars'
if [[ -n "$expected_factor" ]]; then
  [[ "$expected" =~ ^[0-9a-f]{64}$ && -n "$backup" ]] || fail 'paired snapshot and backup required'
  bash "$here/factor-compatible.sh" "$active" "$tmp" || fail 'factor schema incompatible'
fi
dbhash=
if [[ -e "$db" || -L "$db" ]]; then
  private_file "$db" 600 || fail 'invalid private market.db'
  [[ -n "$backup" ]] || fail 'existing market.db requires --backup and permission to retain a copy'
  dbhash=$(hash "$db")
  if [[ -n "$expected_factor" ]]; then
    python3 "$here/paired-backup.py" backup --permit-backup "$backup"
  else
    bash "$here/backup-market.sh" --permit-backup "$backup"
  fi
else
  [[ -z "$backup" ]] || fail 'no market.db to back up'
fi
if [[ -e "$data/owner.lock" || -L "$data/owner.lock" ]]; then
  private_file "$data/owner.lock" 600 || fail 'invalid owner lock file'
fi
exec 9>>"$data/owner.lock"
flock -n 9 || fail 'V3 owner lock held'
stopped || fail 'service state changed'
no_sidecars || fail 'database sidecars appeared'
factor_state || fail 'factor database changed since backup'
[[ -z "$expected" || "$expected" == "${dbhash:-absent}" ]] || fail 'market database differs from transaction snapshot'
if [[ -n "$dbhash" ]]; then
  private_file "$db" 600 && [[ $(hash "$db") == "$dbhash" ]] || fail 'database changed since backup'
  if [[ -n "$expected_factor" ]]; then
    python3 "$here/paired-backup.py" verify "$backup"
  else
  python3 - "$db" "$backup" <<'PY'
import json, sqlite3, sys
from contextlib import closing
from pathlib import Path
db, backup = map(Path, sys.argv[1:])
with closing(sqlite3.connect(db.as_uri()+"?mode=ro&immutable=1", uri=True)) as c:
    if c.execute("PRAGMA user_version").fetchone() != (6,):
        raise SystemExit("exact schema V6 required")
    if c.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
        raise SystemExit("database integrity check failed")
    identity = c.execute("SELECT database_id FROM store_identity WHERE singleton=1").fetchone()
    if not identity or len(identity[0]) != 32 or any(x not in "0123456789abcdef" for x in identity[0]):
        raise SystemExit("invalid database identity")
if json.loads((backup/"MANIFEST.json").read_text()).get("schema_version") != 6:
    raise SystemExit("backup schema mismatch")
PY
  fi
else
  [[ ! -e "$db" && ! -L "$db" ]] || fail 'database appeared'
fi
[[ $(hash "$active") == "$old" && $(hash "$tmp") == "$digest" ]] || fail 'binary changed during preflight'
previous="$app/candidate-$old"
if [[ -e "$previous" || -L "$previous" ]]; then
  private_file "$previous" 600 && [[ $(hash "$previous") == "$old" ]] || fail 'existing rollback candidate is invalid'
else
  saved=$(mktemp "$app/.previous.XXXXXXXX")
  trap 'rm -f -- "$tmp" "$saved"' EXIT
  install -m 600 -- "$active" "$saved"
  [[ $(hash "$saved") == "$old" ]] || fail 'previous binary checksum mismatch'
  ln -T -- "$saved" "$previous" || fail 'cannot reserve rollback candidate'
  rm -- "$saved"
fi
# Same-directory rename is atomic; the old candidate is preserved.
python3 - "$tmp" "$app" "$previous" <<'PY'
import os,sys
for p in (sys.argv[1],sys.argv[3]):
    with open(p,"rb") as f: os.fsync(f.fileno())
fd=os.open(sys.argv[2],os.O_RDONLY|os.O_DIRECTORY)
try: os.fsync(fd)
finally: os.close(fd)
PY
mv -T -- "$tmp" "$active"
python3 - "$app" <<'PY'
import os,sys
fd=os.open(sys.argv[1],os.O_RDONLY|os.O_DIRECTORY)
try: os.fsync(fd)
finally: os.close(fd)
PY
printf 'Offline binary switch complete. Previous SHA-256: %s\n' "$old"
printf '%s\n' 'No service started; verify config, owner, and readiness before explicit start. Same-schema rollback uses the same command and a fresh backup.'
