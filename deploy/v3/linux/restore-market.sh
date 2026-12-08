#!/usr/bin/env bash
# Restore a verified V6 market-only backup into a NEW offline directory.
set -euo pipefail
umask 077
fail() { printf 'V3 restore: %s\n' "$*" >&2; exit 1; }
[[ $# == 3 && $1 == --permit-restore && $2 == /* && $3 == /* ]] || fail 'usage: bash deploy/v3/linux/restore-market.sh --permit-restore /absolute/backup /absolute/new-offline-directory'
[[ $(uname -s) == Linux && $(id -u) != 0 ]] || fail 'non-root Linux only'
[[ ${HOME:-} == /* && "$HOME" != / ]] || fail 'absolute non-root HOME required'
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
command -v python3 >/dev/null || fail 'missing Python 3'
command -v go >/dev/null || fail 'missing Go'
src=$2
dst=$3
[[ -d "$src" && ! -L "$src" && -O "$src" && $(stat -c %a "$src") == 700 ]] || fail 'private owned backup directory required'
for f in "$src/market.db" "$src/MANIFEST.json"; do
  [[ -f "$f" && ! -L "$f" && -O "$f" && $(stat -c %a "$f") == 600 && $(stat -c %h "$f") == 1 ]] || fail 'private regular backup files required'
done
[[ ! -e "$dst" && ! -L "$dst" ]] || fail 'destination exists'
# Canonicalize the parent and reject active installation paths and source nesting.
parent=$(cd "$(dirname "$dst")" && pwd -P)
dst="$parent/$(basename "$dst")"
src=$(cd "$src" && pwd -P)
home=$(cd "$HOME" && pwd -P)
for p in "$home/.longbridge-hub-v3" "$home/.config/longbridge-hub-v3" "$home/.local/lib/longbridge-hub-v3" "$home/.config/longbridge-hub" "$src"; do
  case "$dst/" in "$p/"*) fail 'destination is inside a reserved or source path';; esac
done
# Check before creating any destination; then verify the copied bytes again.
python3 - "$src" <<'PY'
import hashlib, json, sqlite3, sys
from contextlib import closing
from pathlib import Path
src = Path(sys.argv[1])
def digest(p):
    with p.open("rb") as f:
        h = hashlib.sha256()
        for b in iter(lambda: f.read(1024*1024), b""):
            h.update(b)
        return h.hexdigest()
p = src / "market.db"
m = json.loads((src / "MANIFEST.json").read_text())
if (m.get("format") != 1 or m.get("database") != "market.db"
        or m.get("schema_version") != 6 or m.get("restore_requires_identity_rotation") is not True
        or p.stat().st_size != m.get("bytes") or digest(p) != m.get("sha256")):
    raise SystemExit("invalid backup manifest or checksum; exact schema V6 required")
for suffix in ("-wal", "-shm", "-journal"):
    if Path(str(p) + suffix).exists() or Path(str(p) + suffix).is_symlink():
        raise SystemExit("backup has unexpected sidecar")
with closing(sqlite3.connect(p.as_uri()+"?mode=ro&immutable=1", uri=True)) as c:
    if c.execute("PRAGMA user_version").fetchone() != (6,) or c.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
        raise SystemExit("backup schema or integrity check failed")
    row = c.execute("SELECT database_id FROM store_identity WHERE singleton=1").fetchone()
    if not row or len(row[0]) != 32 or any(ch not in "0123456789abcdef" for ch in row[0]):
        raise SystemExit("invalid database identity")
PY
mkdir -m 700 -- "$dst"
install -m 600 -- "$src/market.db" "$dst/market.db"
# Source provenance must be trusted. This protects against accidental corruption, not a malicious manifest.
python3 - "$src" "$dst" <<'PY'
import hashlib, json, sys
from pathlib import Path
src, dst = map(Path, sys.argv[1:])
m = json.loads((src / "MANIFEST.json").read_text())
h = hashlib.sha256()
with (dst / "market.db").open("rb") as f:
    for b in iter(lambda: f.read(1024*1024), b""):
        h.update(b)
if h.hexdigest() != m["sha256"]:
    raise SystemExit("copied database checksum mismatch")
PY
# Existing maintenance implementation owns the destination lock and rotates identity.
# V6 only: no forward schema migration is authorized by this restore path.
(cd "$root/persist" && go run -mod=readonly ./cmd/hub-maintain -data "$dst" -rotate-identity) > "$dst/.rotation.json"
python3 - "$src" "$dst" <<'PY'
import json, os, sqlite3, sys
from contextlib import closing
from pathlib import Path
src, dst = map(Path, sys.argv[1:])
def identity(path, immutable=False):
    uri = path.as_uri() + "?mode=ro" + ("&immutable=1" if immutable else "")
    with closing(sqlite3.connect(uri, uri=True)) as c:
        if c.execute("PRAGMA user_version").fetchone() != (6,) or c.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise SystemExit("restored database integrity or schema check failed")
        return c.execute("SELECT database_id FROM store_identity WHERE singleton=1").fetchone()[0]
old = identity(src / "market.db", True)
new = identity(dst / "market.db")
rotation = json.loads((dst / ".rotation.json").read_text())
if old == new or rotation.get("database_id") != new or rotation.get("resync_required") is not True:
    raise SystemExit("identity rotation verification failed")
with (dst / "RESTORED.json").open("x") as f:
    json.dump({"format": 1, "schema_version": 6, "database_id": new,
               "previous_database_id": old, "resync_required": True,
               "offline_only": True}, f, indent=2)
    f.write("\n")
    f.flush()
    os.fsync(f.fileno())
PY
echo 'Offline V6 restore complete; client resync required. No service or active data changed. Do not deploy without separate operator cutover.'
