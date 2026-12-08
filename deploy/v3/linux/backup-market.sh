#!/usr/bin/env bash
# Explicit local backup of market.db only. No restore, provider calls or service control.
set -euo pipefail
umask 077
fail() { printf 'V3 backup: %s\n' "$*" >&2; exit 1; }
[[ $# == 2 && $1 == --permit-backup && $2 == /* ]] || fail 'usage: bash deploy/v3/linux/backup-market.sh --permit-backup /absolute/new-backup-directory'
[[ $(uname -s) == Linux && $(id -u) != 0 ]] || fail 'non-root Linux only'
[[ ${HOME:-} == /* && "$HOME" != / ]] || fail 'absolute non-root HOME required'
data="$HOME/.longbridge-hub-v3"
dest=$2
[[ -d "$data" && ! -L "$data" && -O "$data" && $(stat -c %a "$data") == 700 ]] || fail 'expected private V3 data directory'
for p in "$data/market.db" "$data/owner.lock" "$data/market.db-wal" "$data/market.db-shm"; do
  [[ ! -L "$p" ]] || fail "symlink: $p"
  if [[ -e "$p" ]]; then
    [[ -f "$p" && -O "$p" && $(stat -c %h "$p") == 1 && $(stat -c %a "$p") == 600 ]] || fail "not a private regular file: $p"
  fi
done
[[ -s "$data/market.db" ]] || fail 'market.db missing or empty'
[[ ! -e "$dest" && ! -L "$dest" ]] || fail 'backup destination exists'
command -v python3 >/dev/null || fail 'missing Python 3'
command -v flock >/dev/null || fail 'missing flock'
exec 9>>"$data/owner.lock"
flock -n 9 || fail 'V3 owner is active'
# A market-only backup must not masquerade as complete once factors exist.
for p in "$data/factors.db" "$data/factors.db-wal" "$data/factors.db-shm" "$data/factors.db-journal"; do
  [[ ! -e "$p" && ! -L "$p" ]] || fail 'factor registry present; market-only backup refused'
done
# Reserve a fresh directory, leave no successful-looking manifest on failure.
mkdir -m 700 -- "$dest"
python3 - "$data/market.db" "$dest" <<'PY'
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
from contextlib import closing

src, dest = map(Path, sys.argv[1:])
partial = dest / "market.db.partial"
final = dest / "market.db"
manifest = dest / "MANIFEST.json"
# Read-only SQLite connection includes committed WAL data. Never copy the
# main file alone or open via persist.Open, which could migrate the schema.
try:
    with closing(sqlite3.connect(src.as_uri() + "?mode=ro", uri=True, timeout=3)) as source:
        version = source.execute("PRAGMA user_version").fetchone()[0]
        tables = {row[0] for row in source.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not 1 <= version <= 6 or not {"datasets", "bars", "bar_versions", "event_outbox", "commits"} <= tables:
            raise ValueError("unrecognized market database schema")
        with closing(sqlite3.connect(partial)) as target:
            source.backup(target)
            if target.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                raise ValueError("backup integrity check failed")
            if target.execute("PRAGMA user_version").fetchone()[0] != version:
                raise ValueError("backup schema version mismatch")
            target.execute("PRAGMA journal_mode=DELETE")
            target.commit()
    digest = hashlib.sha256()
    with partial.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(block)
        os.fsync(f.fileno())
    os.rename(partial, final)
    with manifest.open("x", encoding="utf-8") as f:
        json.dump({"format": 1, "database": "market.db", "schema_version": version,
                   "sha256": digest.hexdigest(), "bytes": final.stat().st_size,
                   "restore_requires_identity_rotation": True}, f, indent=2)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    fd = os.open(dest, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
except Exception:
    # Leave any partial database for inspection, but no success manifest.
    manifest.unlink(missing_ok=True)
    raise
PY
echo 'Verified market.db backup created. No restore performed. Preserve data rights and rotate restored database identity before reuse.'
