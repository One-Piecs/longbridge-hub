#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export HOME="$tmp/home"
app="$HOME/.local/lib/longbridge-hub-v3"
data="$HOME/.longbridge-hub-v3"
cfg="$HOME/.config/longbridge-hub-v3"
units="$HOME/.config/systemd/user"
mkdir -p "$app" "$data" "$cfg" "$units" "$tmp/bin"
printf 'Environment=LB_HUB_DATA=%%h/.longbridge-hub-v3\n' > "$units/longbridge-hub-v3.service"
printf 'LB_CLIENT_ID=test\nLB_HUB_PERSIST=0\n' > "$cfg/hub.env"
cat > "$tmp/bin/systemctl" <<'EOF'
#!/usr/bin/env bash
[[ "$*" == '--user show longbridge-hub-v3.service --property=ActiveState --value' ]] || exit 1
printf '%s\n' "${MOCK_STATE:-inactive}"
EOF
chmod 700 "$tmp/bin/systemctl"
export PATH="$tmp/bin:$PATH"
bin="$app/longbridge-hub-v3"
cat > "$bin" <<'EOF'
#!/bin/sh
[ "$1" = schema-version ] || exit 1
echo 6
# old
EOF
chmod 700 "$bin"
old=$(sha256sum < "$bin"); old=${old%% *}
cat > "$tmp/new" <<'EOF'
#!/bin/sh
[ "$1" = schema-version ] || exit 1
echo 6
# new
EOF
new=$(sha256sum < "$tmp/new"); new=${new%% *}
install -m 600 "$tmp/new" "$app/candidate-$new"
switch="$here/switch-binary.sh"
deny() { if "$@" >/dev/null 2>&1; then echo "unexpected success: $*" >&2; exit 1; fi; }
deny env MOCK_STATE=active bash "$switch" --sha256 "$new"
exec 8>>"$data/owner.lock"
flock -n 8
deny bash "$switch" --sha256 "$new"
flock -u 8
exec 8>&-
printf 'LB_HUB_DATA=/tmp/unexpected\n' >> "$cfg/hub.env"
deny bash "$switch" --sha256 "$new"
sed -i '/^LB_HUB_DATA=/d' "$cfg/hub.env"
[[ $(sha256sum < "$bin") == "$old  -" ]]
bash "$switch" --sha256 "$new"
cmp "$bin" "$tmp/new"
[[ $(stat -c %a "$app/candidate-$old") == 600 ]]
bash "$switch" --sha256 "$old"
[[ $(sha256sum < "$bin") == "$old  -" ]]
# Persistent path: exercise a real V6 SQLite backup before switching.
root=$(cd "$here/../../.." && pwd)
python3 - "$root" "$data/market.db" <<'PY'
from pathlib import Path
import sqlite3, sys
root, path = map(Path, sys.argv[1:])
with sqlite3.connect(path) as c:
    c.executescript((root/"storage/schema.sql").read_text())
    for n in range(2,7):
        c.executescript((root/f"storage/migration_{n}.sql").read_text())
    c.execute("INSERT INTO commits(observed_at) VALUES(42)")
PY
chmod 600 "$data/market.db"
before=$(sha256sum "$data/market.db")
deny bash "$switch" --sha256 "$new"
touch "$data/market.db-wal"
deny bash "$switch" --sha256 "$new" --backup "$tmp/sidecar-rejected"
rm "$data/market.db-wal"
deny bash "$switch" --sha256 "$new" --backup "$tmp/wrong-snapshot" --expect-market "$(printf '%064d' 0)"
[[ $(sha256sum < "$bin") == "$old  -" && $(sha256sum "$data/market.db") == "$before" ]]
dbhash=$(sha256sum < "$data/market.db"); dbhash=${dbhash%% *}
bash "$switch" --sha256 "$new" --backup "$tmp/backup" --expect-market "$dbhash"
cmp "$bin" "$tmp/new"
[[ $(sha256sum "$data/market.db") == "$before" ]]
[[ -s "$tmp/backup/MANIFEST.json" ]]
bash "$switch" --sha256 "$old" --backup "$tmp/rollback-backup"
[[ $(sha256sum "$data/market.db") == "$before" ]]
[[ $(sha256sum < "$bin") == "$old  -" ]]
echo 'offline binary switch and rollback tests PASS'
