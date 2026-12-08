#!/usr/bin/env bash
# Real SQLite schema and real Go identity maintenance; no Longbridge.
set -euo pipefail
umask 077
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../../.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
# Preserve Go's cache location before switching HOME for isolated operator paths.
export GOCACHE="$(go env GOCACHE)" GOMODCACHE="$(go env GOMODCACHE)" GOPATH="$(go env GOPATH)"
export HOME="$tmp/home"
mkdir -p "$HOME/.longbridge-hub-v3"
data="$HOME/.longbridge-hub-v3"
python3 - "$root" "$data/market.db" <<'PY'
from pathlib import Path
import sqlite3, sys
root, path = map(Path, sys.argv[1:])
with sqlite3.connect(path) as c:
    c.executescript((root / "storage/schema.sql").read_text())
    for version in range(2, 7):
        c.executescript((root / f"storage/migration_{version}.sql").read_text())
    c.execute("INSERT INTO commits(observed_at) VALUES(123456)")
PY
chmod 600 "$data/market.db"
bash "$here/backup-market.sh" --permit-backup "$tmp/backup"
before=$(sha256sum "$tmp/backup/market.db" "$tmp/backup/MANIFEST.json")
live_before=$(sha256sum "$data/market.db")
restore="$here/restore-market.sh"
deny() { if "$@" >/dev/null 2>&1; then echo "unexpected success: $*" >&2; exit 1; fi; }
deny bash "$restore" "$tmp/backup" "$tmp/restored"
deny bash "$restore" --permit-restore "$tmp/backup" "$data"
deny bash "$restore" --permit-restore "$tmp/backup" "$data/new"
cp -a "$tmp/backup" "$tmp/corrupt"
printf 'bad' >> "$tmp/corrupt/market.db"
deny bash "$restore" --permit-restore "$tmp/corrupt" "$tmp/rejected"
[[ ! -e "$tmp/rejected" ]]
bash "$restore" --permit-restore "$tmp/backup" "$tmp/restored"
[[ $(sha256sum "$tmp/backup/market.db" "$tmp/backup/MANIFEST.json") == "$before" ]]
[[ $(sha256sum "$data/market.db") == "$live_before" ]]
deny bash "$restore" --permit-restore "$tmp/backup" "$tmp/restored"
python3 - "$tmp/backup" "$tmp/restored" <<'PY'
import json, sqlite3, sys
from pathlib import Path
src, dst = map(Path, sys.argv[1:])
def state(p):
    with sqlite3.connect(p / "market.db") as c:
        return (c.execute("SELECT database_id FROM store_identity").fetchone()[0],
                c.execute("SELECT observed_at FROM commits").fetchall(),
                c.execute("PRAGMA user_version").fetchone()[0])
old, new = state(src), state(dst)
assert old[0] != new[0]
assert old[1:] == new[1:] == ([(123456,)], 6)
r = json.loads((dst / "RESTORED.json").read_text())
assert r["database_id"] == new[0] and r["previous_database_id"] == old[0]
assert r["resync_required"] and r["offline_only"]
PY
echo 'offline market restore tests PASS'
