#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export HOME="$tmp/home"
data="$HOME/.longbridge-hub-v3"
units="$HOME/.config/systemd/user"
mkdir -p "$data" "$units" "$tmp/bin" "$HOME/.config/longbridge-hub-v3"
printf 'market sentinel\n' > "$data/market.db"
printf 'config sentinel\n' > "$HOME/.config/longbridge-hub-v3/hub.env"
printf 'v2 unit sentinel\n' > "$units/longbridge-hub.service"
printf 'ExecStart=%%h/.local/lib/longbridge-hub-v3/longbridge-hub-v3\n' > "$units/longbridge-hub-v3.service"
cat > "$tmp/bin/systemctl" <<'EOF'
#!/usr/bin/env bash
case "$*" in
  '--user show longbridge-hub-v3.service --property=ActiveState --value') printf '%s\n' "${MOCK_STATE:-inactive}";;
  '--user daemon-reload') [[ ${MOCK_RELOAD_FAIL:-0} == 0 ]];;
  *) exit 1;;
esac
EOF
chmod 700 "$tmp/bin/systemctl"
export PATH="$tmp/bin:$PATH"
script="$here/retire-service.sh"
deny() { if "$@" >/dev/null 2>&1; then echo "unexpected success: $*" >&2; exit 1; fi; }
deny bash "$script"
deny env MOCK_STATE=active bash "$script" --keep-data
exec 8>>"$data/owner.lock"
flock -n 8
deny bash "$script" --keep-data
flock -u 8
exec 8>&-
bash "$script" --keep-data
[[ ! -e "$units/longbridge-hub-v3.service" && -f "$units/longbridge-hub-v3.service.retired" ]]
grep -qx 'v2 unit sentinel' "$units/longbridge-hub.service"
grep -qx 'market sentinel' "$data/market.db"
grep -qx 'config sentinel' "$HOME/.config/longbridge-hub-v3/hub.env"
deny bash "$script" --keep-data
echo 'offline service retirement tests PASS'
