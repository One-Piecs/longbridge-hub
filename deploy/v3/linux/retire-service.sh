#!/usr/bin/env bash
# Decommission the V3 user unit only. No deletion of market data or config.
set -euo pipefail
umask 077
fail() { printf 'V3 retire: %s\n' "$*" >&2; exit 1; }
[[ $# == 1 && $1 == --keep-data ]] || fail 'usage: bash deploy/v3/linux/retire-service.sh --keep-data'
[[ $(uname -s) == Linux && $(id -u) != 0 ]] || fail 'non-root Linux only'
[[ ${HOME:-} == /* && "$HOME" != / ]] || fail 'absolute non-root HOME required'
app="$HOME/.local/lib/longbridge-hub-v3"
data="$HOME/.longbridge-hub-v3"
units="$HOME/.config/systemd/user"
unit="$units/longbridge-hub-v3.service"
retired="$units/longbridge-hub-v3.service.retired"
for p in "$HOME/.local" "$HOME/.local/lib" "$HOME/.config" "$HOME/.config/systemd" "$units" "$app" "$data"; do
  [[ ! -L "$p" ]] || fail "symlinked path: $p"
done
[[ -d "$data" && -O "$data" && $(stat -c %a "$data") == 700 ]] || fail 'expected private V3 data directory'
[[ -f "$unit" && ! -L "$unit" && -O "$unit" && $(stat -c %h "$unit") == 1 ]] || fail 'expected installed V3 unit'
[[ ! -e "$retired" && ! -L "$retired" && ! -e "$unit.d" && ! -L "$unit.d" ]] || fail 'existing retired unit or drop-ins'
grep -Fxq 'ExecStart=%h/.local/lib/longbridge-hub-v3/longbridge-hub-v3' "$unit" ||
  grep -Fxq 'ExecStart=%h/.local/lib/longbridge-hub-v3/longbridge-hub-v3 serve --env-file %h/.config/longbridge-hub-v3/hub.env' "$unit" || fail 'unexpected V3 unit'
stopped() {
  local state
  state=$(systemctl --user show longbridge-hub-v3.service --property=ActiveState --value) || return 1
  [[ $state == inactive || $state == failed ]]
}
stopped || fail 'stop V3 explicitly first'
if [[ -e "$data/owner.lock" || -L "$data/owner.lock" ]]; then
  [[ -f "$data/owner.lock" && ! -L "$data/owner.lock" && -O "$data/owner.lock" && $(stat -c %a "$data/owner.lock") == 600 && $(stat -c %h "$data/owner.lock") == 1 ]] || fail 'invalid owner lock'
fi
exec 9>>"$data/owner.lock"
flock -n 9 || fail 'V3 owner lock held'
stopped || fail 'service state changed'
# Preserve exact unit without overwriting an existing archive.
ln -T -- "$unit" "$retired" || fail 'cannot preserve service unit'
rm -- "$unit"
if ! systemctl --user daemon-reload; then
  echo "Unit retired on disk; daemon reload failed. Do not start either owner until operator reconciles systemd. Preserved unit: $retired" >&2
  exit 1
fi
printf '%s\n' 'V3 user unit retired; binary, configuration, database and credentials retained.' "Retained unit: $retired" 'No V2 service or configuration was changed.'
