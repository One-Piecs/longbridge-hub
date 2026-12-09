#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export HOME="$tmp/home" XDG_CONFIG_HOME="$tmp/home/.config"
mkdir -p "$HOME" "$tmp/bin"
case $(uname -m) in x86_64) arch=amd64;; aarch64|arm64) arch=arm64;; *) exit 1;; esac
cat > "$tmp/bin/go" <<'EOF'
#!/bin/sh
exit 99
EOF
cat > "$tmp/bin/systemctl" <<'EOF'
#!/bin/sh
case "$*" in
  '--user show longbridge-hub-v3.service --property=ActiveState --value') echo "${MOCK_STATE:-inactive}";;
  '--user daemon-reload') :;;
  *) exit 1;;
esac
EOF
chmod 700 "$tmp/bin/"*
export PATH="$tmp/bin:$PATH"
makebin(){
  cat > "$1" <<EOF
#!/bin/sh
case "\$1" in
version) echo '{"module":"github.com/One-Piecs/longbridge-hub/v3/live","goos":"linux","goarch":"$arch","cgo":"0","schema":6}';;
schema-version) echo 6;;
*) exit 1;;
esac
# $2
EOF
}
makebin "$tmp/old" old
makebin "$tmp/new" new
hash(){ local h;h=$(sha256sum < "$1");printf '%s' "${h%% *}"; }
old=$(hash "$tmp/old")
new=$(hash "$tmp/new")
deploy="$here/../../linux/deploy.sh"
deny(){ if "$@" >/dev/null 2>&1;then echo "unexpected success: $*" >&2;exit 1;fi; }
deny bash "$deploy" --version v3 --binary "$tmp/old" --sha256 "$(printf '%064d' 0)"
[[ ! -e "$HOME/.local/lib/longbridge-hub-v3" ]]
bash "$deploy" --version v3 --binary "$tmp/old" --sha256 "$old" --offline
app="$HOME/.local/lib/longbridge-hub-v3"
data="$HOME/.longbridge-hub-v3"
active="$app/longbridge-hub-v3"
cmp "$active" "$tmp/old"
deny env MOCK_STATE=active bash "$deploy" --upgrade --binary "$tmp/new" --sha256 "$new" --offline
cmp "$active" "$tmp/old"
bash "$deploy" --upgrade --binary "$tmp/new" --sha256 "$new" --offline
cmp "$active" "$tmp/new"
bash "$deploy" --rollback --sha256 "$old" --offline
cmp "$active" "$tmp/old"
# Existing DB requires explicit permission even before staging.
touch "$data/market.db"
deny bash "$deploy" --upgrade --binary "$tmp/new" --sha256 "$new" --offline
rm "$data/market.db"
printf 'data sentinel\n' > "$data/keep"
bash "$deploy" --uninstall --offline
grep -qx 'data sentinel' "$data/keep"
[[ -f "$active" && -f "$HOME/.config/longbridge-hub-v3/hub.env" ]]
echo 'unified prebuilt offline deployment PASS'
