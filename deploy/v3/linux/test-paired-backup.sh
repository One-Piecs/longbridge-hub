#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../../.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export GOCACHE="$(go env GOCACHE)" GOMODCACHE="$(go env GOMODCACHE)" GOPATH="$(go env GOPATH)"
export HOME="$tmp/home"
mkdir -p "$HOME/.longbridge-hub-v3"
data="$HOME/.longbridge-hub-v3"
pair="$here/paired-backup.py"
deny() { if "$@" >/dev/null 2>&1; then echo 'unexpected success' >&2; exit 1; fi; }
python3 - "$root" "$data" <<'PY'
from pathlib import Path
import sqlite3, sys
root, data = map(Path, sys.argv[1:])
with sqlite3.connect(data/"market.db") as c:
    c.executescript((root/"storage/schema.sql").read_text())
    for n in range(2,7):
        c.executescript((root/f"storage/migration_{n}.sql").read_text())
    c.execute("INSERT INTO commits(observed_at) VALUES(42)")
# Exact registry schema from Go, with synthetic payload preservation sentinels.
schema = (root/"adjustment/registry.go").read_text().split("const registrySchema = "+chr(96),1)[1].split(chr(96),1)[0]
with sqlite3.connect(data/"factors.db") as c:
    c.executescript(schema)
    for n in (1,2):
        c.execute("INSERT INTO factor_versions VALUES(?,?,?,?,?,?,?)",
                  (n, f"synthetic-{n}", "dataset", "fixture", n, n+10, b"synthetic"))
PY
deny bash "$here/backup-market.sh" --permit-backup "$tmp/legacy"
[[ ! -e "$tmp/legacy" ]]
exec 8>>"$data/owner.lock"
flock -n 8
deny python3 "$pair" backup --permit-backup "$tmp/locked"
flock -u 8
exec 8>&-
touch "$data/factors.db-wal"
deny python3 "$pair" backup --permit-backup "$tmp/sidecar"
rm "$data/factors.db-wal"
before=$(sha256sum "$data/market.db" "$data/factors.db")
python3 "$pair" backup --permit-backup "$tmp/backup"
backup=$(sha256sum "$tmp/backup/"*)
deny python3 "$pair" restore --permit-restore "$tmp/backup" "$data/new"
cp -a "$tmp/backup" "$tmp/corrupt"
printf 'bad' >> "$tmp/corrupt/factors.db"
deny python3 "$pair" restore --permit-restore "$tmp/corrupt" "$tmp/rejected"
[[ ! -e "$tmp/rejected" ]]
python3 "$pair" restore --permit-restore "$tmp/backup" "$tmp/restored"
[[ $(sha256sum "$data/market.db" "$data/factors.db") == "$before" ]]
[[ $(sha256sum "$tmp/backup/"*) == "$backup" ]]
cmp "$tmp/backup/factors.db" "$tmp/restored/factors.db"
deny python3 "$pair" restore --permit-restore "$tmp/backup" "$tmp/restored"
python3 - "$tmp/backup" "$tmp/restored" <<'PY'
import json, sqlite3, sys
from pathlib import Path
a,b = map(Path,sys.argv[1:])
def state(p):
    with sqlite3.connect(p/"market.db") as c:
        return c.execute("SELECT database_id FROM store_identity").fetchone()[0], c.execute("SELECT observed_at FROM commits").fetchall()
old,new = state(a),state(b)
assert old[0]!=new[0] and old[1]==new[1]==[(42,)]
r=json.loads((b/"RESTORED.json").read_text())
assert r["resync_required"] and r["offline_only"] and r["database_id"]==new[0]
with sqlite3.connect(b/"factors.db") as c:
    assert c.execute("SELECT id,basis,registered_at FROM factor_versions ORDER BY id").fetchall()==[(1,"synthetic-1",11),(2,"synthetic-2",12)]
PY
echo 'paired offline backup/restore PASS'
