#!/usr/bin/env bash
# Explicit user-service orchestration, never touches V2 or other owners.
set -euo pipefail
umask 077
fail(){ echo "V3 service: $*" >&2; exit 1; }
[[ $# -ge 1 ]] || fail 'service operation required'
op=$1; shift
case "$op" in
  switch) [[ $# == 3 && $1 =~ ^[0-9a-f]{64}$ && $3 =~ ^[01]$ ]] || fail 'invalid switch arguments';;
  start|stop|restart|enable|disable|auth|uninstall|recover-upgrade) [[ $# == 0 ]] || fail 'unexpected arguments';;
  *) fail 'invalid operation';;
esac
[[ $(uname -s) == Linux && $(id -u) != 0 && ${HOME:-} == /* && "$HOME" != / ]] || fail 'non-root Linux required'
[[ ${XDG_CONFIG_HOME:-"$HOME/.config"} == "$HOME/.config" ]] || fail 'standard config location required'
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
app="$HOME/.local/lib/longbridge-hub-v3"
data="$HOME/.longbridge-hub-v3"
cfg="$HOME/.config/longbridge-hub-v3/hub.env"
unit="$HOME/.config/systemd/user/longbridge-hub-v3.service"
name=longbridge-hub-v3.service
bin="$app/longbridge-hub-v3"
for p in "$HOME/.local" "$HOME/.local/lib" "$app" "$data" "$HOME/.config" "$HOME/.config/longbridge-hub-v3" "$HOME/.config/systemd" "$HOME/.config/systemd/user" "$unit" "$unit.d" "$cfg" "$bin"; do
  [[ ! -L "$p" ]] || fail 'symlinked V3 path refused'
done
for p in "$app" "$data" "$(dirname "$cfg")"; do
  [[ -d "$p" && -O "$p" && $(stat -c %a "$p") == 700 ]] || fail 'private installed directories required'
done
private(){ [[ -f "$1" && -O "$1" && $(stat -c %h "$1") == 1 && $(stat -c %a "$1") == "$2" ]]; }
private "$bin" 700 && private "$cfg" 600 && private "$unit" 644 || fail 'invalid installed files'
[[ ! -e "$unit.d" ]] || fail 'local unit drop-ins refused'
# Permit the exact previous static unit or the new installable unit only.
legacy=0
if ! cmp -s "$unit" "$here/longbridge-hub-v3.service"; then
  if ! cmp -s "$unit" "$here/longbridge-hub-v3.legacy.service"; then
    cmp -s "$unit" <(sed '/^\[Install\]/,$d' "$here/longbridge-hub-v3.legacy.service" | head -n -1) || fail 'custom unit refused'
    legacy=1
  fi
fi
ctl(){ timeout 40 systemctl --user "$@"; }
# Serialize wrapper service operations. The runtime/maintenance owner lock
# remains the independent protection for actual DB/provider ownership.
guard="$app/service-operation.lock"
if [[ -e "$guard" || -L "$guard" ]]; then
  [[ ! -L "$guard" ]] && private "$guard" 600 || fail 'invalid operation lock'
fi
exec 8>>"$guard"
flock -n 8 || fail 'another service operation is active'
journal="$app/upgrade.pending"
if [[ -e "$journal" || -L "$journal" ]]; then
  [[ "$op" == recover-upgrade || "$op" == stop ]] || fail 'pending upgrade; use --recover-upgrade'
fi
ctl daemon-reload || fail 'user service manager unavailable'
fragment=$(ctl show "$name" --property=FragmentPath --value) || fail 'cannot inspect effective unit'
[[ "$fragment" == "$unit" ]] || fail 'unexpected effective unit path'
dropins=$(ctl show "$name" --property=DropInPaths --value) || fail 'cannot inspect effective drop-ins'
[[ -z "$dropins" ]] || fail 'effective unit has drop-ins'
# Upgrade the exact old installer-owned pre-start guard in place. Never
# overwrite a customized file. Both legacy and current units invoke it.
startup_guard="$app/check-v2-stopped.sh"
if [[ "$op" == switch || "$op" == recover-upgrade ]]; then
  [[ ! -L "$startup_guard" ]] && private "$startup_guard" 700 || fail 'invalid installed startup guard'
  if ! cmp -s "$startup_guard" "$here/check-v2-stopped.sh"; then
    cmp -s "$startup_guard" "$here/check-v2-stopped.legacy.sh" || fail 'custom startup guard refused'
    python3 - "$here/check-v2-stopped.sh" "$startup_guard" <<'PY'
import os, pathlib, sys, tempfile
src,dst=map(pathlib.Path,sys.argv[1:])
fd,tmp=tempfile.mkstemp(prefix=".guard.",dir=dst.parent)
try:
    with os.fdopen(fd,"wb") as f:
        f.write(src.read_bytes())
        os.fchmod(f.fileno(),0o700)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp,dst)
    fd=os.open(dst.parent,os.O_RDONLY|os.O_DIRECTORY)
    try: os.fsync(fd)
    finally: os.close(fd)
finally:
    if os.path.exists(tmp): os.unlink(tmp)
PY
  fi
fi
state(){ ctl show "$name" --property=ActiveState --value; }
stopped(){ local s; s=$(state) || return 1; [[ "$s" == inactive || "$s" == failed ]]; }
stop_service(){
  ctl stop "$name" || return 1
  stopped
}
v2_stopped(){
  local s; s=$(ctl show longbridge-hub.service --property=ActiveState --value) || return 1
  [[ "$s" == inactive || "$s" == failed ]]
}
preflight(){
  v2_stopped || fail 'stop V2 and every other account owner before starting V3'
  # Match the existing unit's simple EnvironmentFile grammar. Never source
  # it, and reject path overrides/escaping before handing it to systemd.
  awk '/^[[:space:]]*#/ || /^[[:space:]]*$/ {next}
       !/^[A-Z][A-Z0-9_]*=[A-Za-z0-9._:@+\/-]*$/ {bad=1}
       /^LB_HUB_DATA=/ {bad=1}
       END {exit bad}' "$cfg" || fail 'nonstandard installed configuration'
  # Offline doctor uses immutable reads; call it only while stopped.
  if [[ -e "$data/owner.lock" || -L "$data/owner.lock" ]]; then
    [[ ! -L "$data/owner.lock" ]] && private "$data/owner.lock" 600 || fail 'invalid owner lock'
  fi
  (
    exec 9>>"$data/owner.lock"
    flock -n 9 || fail 'V3 owner lock held'
    "$bin" doctor --env-file "$cfg" >/dev/null
  ) || fail 'offline configuration or schema check failed'
}
ready(){
  local out rc
  if out=$(bash "$here/check-service.sh" 2>/dev/null); then
    printf '%s\n' "$out"; return 0
  else rc=$?; fi
  if [[ "${1:-}" != require-auth ]] && [[ "$rc" == 2 ]] && python3 -c 'import json,sys; v=json.load(sys.stdin); sys.exit(0 if v.get("authenticated_status")=="auth_required" and v.get("process_liveness") is True else 1)' <<<"$out"; then
    printf '%s\n' "$out"; return 0
  fi
  return 1
}
controlled_start(){
  local permit="$app/upgrade.start-permit" rc=0
  if [[ ! -e "$journal" && ! -L "$journal" ]]; then ctl start "$name"; return; fi
  # Only the actual managed transaction can issue a start permit. It is
  # invalid after a reboot, PID exit/reuse, journal change or lock release.
  python3 - "$journal" "$permit" "$$" <<'PY' || return 1
import hashlib,os,pathlib,sys,tempfile
journal,permit=map(pathlib.Path,sys.argv[1:3])
pid=sys.argv[3]
boot=pathlib.Path("/proc/sys/kernel/random/boot_id").read_text().strip()
ticks=pathlib.Path(f"/proc/{pid}/stat").read_text().rsplit(")",1)[1].split()[19]
digest=hashlib.sha256(journal.read_bytes()).hexdigest()
fd,tmp=tempfile.mkstemp(prefix=".permit.",dir=permit.parent)
try:
    with os.fdopen(fd,"w") as f:
        f.write(f"{boot} {pid} {ticks} {digest}\n")
    os.replace(tmp,permit)
finally:
    if os.path.exists(tmp): os.unlink(tmp)
PY
  ctl start "$name" || rc=$?
  rm -f -- "$permit" || return 1
  return "$rc"
}
start_service(){
  local s
  s=$(state) || fail 'cannot inspect V3 state'
  if [[ "$s" == active ]]; then ready "${1:-}" || fail 'already active but authenticated check failed'; return; fi
  stopped || fail 'V3 service transitioning'
  preflight
  if ! controlled_start; then stop_service || fail 'start failed and stop not confirmed'; fail 'service start failed; left stopped'; fi
  # Total readiness window bounded separately from command timeout.
  local deadline=$((SECONDS+25))
  while (( SECONDS < deadline )); do
    s=$(state) || break
    if [[ "$s" == active ]] && ready "${1:-}" && [[ $(state) == active ]]; then return 0; fi
    [[ "$s" == active || "$s" == activating ]] || break
    sleep 1
  done
  stop_service || fail 'readiness failed and stop not confirmed'
  fail 'authenticated readiness failed; service left stopped'
}
source "$here/managed-upgrade.sh"
case "$op" in
  switch) managed_switch "$@";;
  recover-upgrade) recover_upgrade;;
  start) start_service;;
  stop) stop_service || fail 'stop not confirmed';;
  restart)
    v2_stopped || fail 'stop V2 and every other account owner before restarting V3'
    stop_service || fail 'stop not confirmed'
    start_service;;
  enable)
    if (( legacy )); then
      ctl add-wants default.target "$name" || fail 'cannot enable legacy user unit'
    else ctl enable "$name" || fail 'cannot enable user unit'; fi
    ;;
  disable) ctl disable "$name" || fail 'cannot disable user unit';;
  auth)
    v2_stopped || fail 'stop V2 and all other account owners before authorization'
    grep -Eq '^LB_CLIENT_ID=[A-Za-z0-9][A-Za-z0-9._-]{0,127}$' "$cfg" || fail 'configure a registered client ID first'
    stop_service || fail 'stop not confirmed'
    preflight
    if ! "$bin" auth --env-file "$cfg"; then fail 'authorization failed; service left stopped'; fi
    start_service require-auth;;
  uninstall)
    stop_service || fail 'stop not confirmed'
    ctl disable "$name" || fail 'cannot disable user unit'
    bash "$here/retire-service.sh" --keep-data;;
esac
