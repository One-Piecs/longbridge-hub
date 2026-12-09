#!/usr/bin/env bash
# Offline test: fake Go build and systemctl. Run as a non-root Linux user.
set -euo pipefail
[[ $(uname -s) == Linux && $(id -u) != 0 ]] || { echo 'requires non-root Linux'; exit 1; }
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export HOME="$tmp/home" XDG_CONFIG_HOME="$tmp/home/.config"
mkdir -p "$HOME/.config/longbridge-hub" "$HOME/.config/systemd/user" "$tmp/bin"
printf 'v2 config sentinel\n' > "$HOME/.config/longbridge-hub/hub.env"
printf 'v2 unit sentinel\n' > "$HOME/.config/systemd/user/longbridge-hub.service"
cat > "$tmp/bin/go" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
exit 99
EOF
cat > "$tmp/bin/python3" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
[[ $# == 5 && $1 == */deploy/v3/build-live.py && $2 == build && $4 == --target && $5 == linux/* ]]
printf 'fake v3 binary\n' > "$3"
EOF
cat > "$tmp/bin/systemctl" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> "$HOME/systemctl.log"
[[ "$*" == '--user show longbridge-hub.service --property=ActiveState --value' ]]
[[ ${MOCK_FAILURE:-0} == 0 ]] || exit 1
printf '%s\n' "${MOCK_V2_STATE:-inactive}"
EOF
chmod +x "$tmp/bin/"*
export PATH="$tmp/bin:$PATH"
installer="$here/install.sh"
app="$HOME/.local/lib/longbridge-hub-v3"
cfg="$HOME/.config/longbridge-hub-v3"
data="$HOME/.longbridge-hub-v3"
unit="$HOME/.config/systemd/user/longbridge-hub-v3.service"
deny() { if "$@" >/dev/null 2>&1; then echo "unexpected success: $*" >&2; exit 1; fi; }
deny bash "$installer" --update-service
mkdir "$data"
printf 'existing data\n' > "$data/market.db"
deny bash "$installer"
grep -qx 'existing data' "$data/market.db"
[[ ! -e "$app" && ! -e "$unit" ]]
rm "$data/market.db"
rmdir "$data"
ln -s "$tmp/nonexistent" "$cfg"
deny bash "$installer"
[[ -L "$cfg" && ! -e "$app" ]]
rm "$cfg"
bash "$installer"
[[ ! -e "$HOME/systemctl.log" ]]
[[ $(stat -c %a "$app") == 700 && $(stat -c %a "$data") == 700 ]]
[[ $(stat -c %a "$cfg/hub.env") == 600 ]]
grep -qx 'LB_CLIENT_ID=' "$cfg/hub.env"
grep -Eq '^LB_HUB_TOKEN=[0-9a-f]{64}$' "$cfg/hub.env"
grep -qx 'LB_HUB_PERSIST=0' "$cfg/hub.env"
grep -qx 'LB_HUB_PERSIST_ALLOWED=0' "$cfg/hub.env"
grep -qx 'Restart=on-failure' "$unit"
grep -qx 'StartLimitBurst=3' "$unit"
grep -qx 'StartLimitIntervalSec=120' "$unit"
grep -qx 'WantedBy=default.target' "$unit"
grep -qx 'Environment=LB_HUB_DATA=%h/.longbridge-hub-v3' "$unit"
grep -qx 'v2 config sentinel' "$HOME/.config/longbridge-hub/hub.env"
grep -qx 'v2 unit sentinel' "$HOME/.config/systemd/user/longbridge-hub.service"
before=$(sha256sum "$cfg/hub.env")
deny bash "$installer"
[[ $(sha256sum "$cfg/hub.env") == "$before" ]]
guard="$app/check-v2-stopped.sh"
for state in active activating deactivating reloading unknown; do
  deny env MOCK_V2_STATE="$state" bash "$guard"
done
deny env MOCK_FAILURE=1 bash "$guard"
MOCK_V2_STATE=inactive bash "$guard"
MOCK_V2_STATE=failed bash "$guard"
# A pending transaction blocks raw startup even if V2 is stopped.
touch "$app/upgrade.pending"
deny bash "$guard"
printf 'invalid stale permit\n' > "$app/upgrade.start-permit"
deny bash "$guard"
rm "$app/upgrade.pending" "$app/upgrade.start-permit"
bash "$guard"
# Explicit adoption in a fresh HOME: held lock rejects, successful adoption
# preserves the existing market and WAL bytes and leaves persistence off.
export HOME="$tmp/adopt" XDG_CONFIG_HOME="$tmp/adopt/.config"
mkdir -p "$HOME"
data="$HOME/.longbridge-hub-v3"
mkdir -m 700 "$data"
(umask 077; printf 'existing market\n' > "$data/market.db"; printf 'existing WAL\n' > "$data/market.db-wal"; printf 'owner sentinel\n' > "$data/owner.lock")
before=$(sha256sum "$data/"*)
deny bash "$installer"
exec 8>>"$data/owner.lock"
flock -n 8
deny bash "$installer" --adopt-existing-data
[[ ! -e "$HOME/.local/lib/longbridge-hub-v3" ]]
flock -u 8
exec 8>&-
chmod 644 "$data/market.db"
deny bash "$installer" --adopt-existing-data
chmod 600 "$data/market.db"
ln -s "$tmp/nonexistent" "$data/market.db-shm"
deny bash "$installer" --adopt-existing-data
rm "$data/market.db-shm"
bash "$installer" --adopt-existing-data
[[ $(sha256sum "$data/"*) == "$before" ]]
grep -qx 'LB_HUB_PERSIST=0' "$HOME/.config/longbridge-hub-v3/hub.env"
[[ ! -e "$HOME/systemctl.log" ]]
deny bash "$installer" --adopt-existing-data
echo 'offline installer tests PASS'
