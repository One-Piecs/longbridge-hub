#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export HOME="$tmp/home"
umask 077
mkdir -p "$HOME/.longbridge-hub-v3"
data="$HOME/.longbridge-hub-v3"
backup="$here/backup-market.sh"
deny() { if "$@" >/dev/null 2>&1; then echo "unexpected success: $*" >&2; exit 1; fi; }
# Minimal schema-shaped SQLite fixture, not a real production market database.
python3 - "$data/market.db" <<'PY'
import sqlite3, sys
with sqlite3.connect(sys.argv[1]) as c:
    for table in ("datasets", "bars", "bar_versions", "event_outbox", "commits"):
        c.execute(f"CREATE TABLE {table} (value TEXT)")
    c.execute("INSERT INTO bars VALUES ('sentinel')")
    c.execute("PRAGMA user_version=6")
PY
chmod 600 "$data/market.db"
deny bash "$backup" "$tmp/backup"
exec 8>>"$data/owner.lock"
flock -n 8
deny bash "$backup" --permit-backup "$tmp/backup"
[[ ! -e "$tmp/backup" ]]
flock -u 8
exec 8>&-
# A second connection without owner lock simulates a retained committed WAL.
# Keep it open until backup has finished; real operators must stop all writers.
python3 - "$data/market.db" "$backup" "$tmp/backup" <<'PY'
import hashlib, json, os, sqlite3, subprocess, sys
from pathlib import Path
db, script, dest = sys.argv[1:]
c = sqlite3.connect(db)
c.execute("PRAGMA journal_mode=WAL")
c.execute("INSERT INTO bars VALUES ('committed WAL')")
c.commit()
for suffix in ("-wal", "-shm"):
    os.chmod(db + suffix, 0o600)
subprocess.run(["bash", script, "--permit-backup", dest], check=True)
p = Path(dest)
manifest = json.loads((p / "MANIFEST.json").read_text())
assert manifest["schema_version"] == 6
assert manifest["sha256"] == hashlib.sha256((p / "market.db").read_bytes()).hexdigest()
assert manifest["restore_requires_identity_rotation"]
with sqlite3.connect(p / "market.db") as copy:
    assert copy.execute("SELECT value FROM bars ORDER BY rowid").fetchall() == [("sentinel",), ("committed WAL",)]
    assert copy.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
assert c.execute("SELECT count(*) FROM bars").fetchone()[0] == 2
c.close()
PY
deny bash "$backup" --permit-backup "$tmp/backup"
python3 - "$data/market.db" <<'PY'
import sqlite3, sys
with sqlite3.connect(sys.argv[1]) as c:
    c.execute("PRAGMA user_version=999")
PY
deny bash "$backup" --permit-backup "$tmp/unknown"
[[ ! -e "$tmp/unknown/MANIFEST.json" ]]
echo 'offline market backup tests PASS'
