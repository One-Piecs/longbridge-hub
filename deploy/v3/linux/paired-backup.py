#!/usr/bin/env python3
"""Explicit offline paired V3 backup/restore. Linux, trusted private filesystem."""
import argparse
from contextlib import closing
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import subprocess
import sys

NAMES = ("market.db", "factors.db")
VERSIONS = {"market.db": 6, "factors.db": 1}
SUFFIXES = ("-wal", "-shm", "-journal")
ROOT = Path(__file__).resolve().parents[3]

def require(ok, message):
    if not ok:
        raise ValueError(message)

def exists(p):
    return os.path.lexists(p)

def private(p, directory=False):
    s = p.lstat()
    require(s.st_uid == os.getuid() and stat.S_IMODE(s.st_mode) == (0o700 if directory else 0o600)
            and (stat.S_ISDIR(s.st_mode) if directory else stat.S_ISREG(s.st_mode) and s.st_nlink == 1),
            "expected private owned regular path")
    return s

def new_path(p, forbidden):
    require(p.is_absolute() and not exists(p), "new absolute destination required")
    p = p.parent.resolve(strict=True) / p.name
    require(not exists(p) and all(p != f and f not in p.parents and p not in f.parents for f in forbidden),
            "destination overlaps reserved or source path")
    return p

def digest(p):
    h = hashlib.sha256()
    with p.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()

def sync_file(p):
    with p.open("rb") as f:
        os.fsync(f.fileno())

def sync_dir(p):
    fd = os.open(p, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)

def marker(p, obj):
    temp = p.with_suffix(".partial")
    with temp.open("x", encoding="utf-8") as f:
        json.dump(obj, f, indent=2)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    os.rename(temp, p)
    try:
        sync_dir(p.parent)
        sync_dir(p.parent.parent)
    except OSError:
        p.unlink(missing_ok=True)
        raise

def inspect(c, name):
    require(c.execute("PRAGMA user_version").fetchone() == (VERSIONS[name],), "unsupported schema")
    require(c.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "database integrity check failed")
    if name == "market.db":
        row = c.execute("SELECT database_id FROM store_identity WHERE singleton=1").fetchone()
        require(row and isinstance(row[0], str) and re.fullmatch("[0-9a-f]{32}", row[0]), "invalid market identity")
        return row[0]
    require(c.execute("PRAGMA application_id").fetchone() == (0x4c424146,), "invalid factor application id")
    c.execute("SELECT id,basis,dataset,source,known_at,registered_at,payload FROM factor_versions LIMIT 0")
    return None

def inspect_file(p, name, immutable=True):
    uri = p.as_uri() + "?mode=ro" + ("&immutable=1" if immutable else "")
    with closing(sqlite3.connect(uri, uri=True, timeout=3)) as c:
        return inspect(c, name)

def no_sidecars(p):
    require(not any(exists(Path(str(p)+s)) for s in SUFFIXES), "unexpected SQLite sidecars")

def metadata(p, name):
    return {"schema_version": VERSIONS[name], "bytes": p.stat().st_size, "sha256": digest(p)}

def backup(data, dest):
    private(data, True)
    lock = data / "owner.lock"
    if exists(lock):
        private(lock)
    fd = os.open(lock, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        private(lock)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for name in NAMES:
            p = data / name
            require(private(p).st_size > 0, "empty database")
            # Quiescent only; do not touch SQLite SHM or recover a hot journal.
            no_sidecars(p)
            inspect_file(p, name)
        dest.mkdir(mode=0o700)
        result = {}
        for name in NAMES:
            src, dst = data/name, dest/name
            # SQLite backup API with immutable read-only source; no sidecars.
            with closing(sqlite3.connect(src.as_uri()+"?mode=ro&immutable=1", uri=True)) as c:
                with closing(sqlite3.connect(dst)) as out:
                    c.backup(out)
                    out.execute("PRAGMA journal_mode=DELETE")
                    out.commit()
                    inspect(out, name)
            no_sidecars(dst)
            private(dst)
            sync_file(dst)
            result[name] = metadata(dst, name)
        marker(dest/"MANIFEST.json", {"format": 2, "kind": "v3-paired-offline",
                "databases": result, "restore_requires_identity_rotation": True})
    finally:
        os.close(fd)

def verified(src):
    private(src, True)
    require({p.name for p in src.iterdir()} == set(NAMES) | {"MANIFEST.json"}, "unexpected backup file set")
    mpath = src/"MANIFEST.json"
    require(private(mpath).st_size <= 16384, "invalid manifest size")
    m = json.loads(mpath.read_text(encoding="utf-8"))
    require(m.get("format") == 2 and m.get("kind") == "v3-paired-offline"
            and m.get("restore_requires_identity_rotation") is True
            and set(m.get("databases", {})) == set(NAMES), "invalid paired manifest")
    for name in NAMES:
        p = src/name
        require(private(p).st_size > 0, "empty backup")
        require(m["databases"][name] == metadata(p, name), "backup checksum or schema mismatch")
        inspect_file(p, name)
    return m

def restore(src, dst):
    m = verified(src)
    old = inspect_file(src/"market.db", "market.db")
    dst.mkdir(mode=0o700)
    for name in NAMES:
        p = dst/name
        with (src/name).open("rb") as inp, p.open("xb") as out:
            shutil.copyfileobj(inp, out, 1024*1024)
            out.flush()
            os.fsync(out.fileno())
        require(metadata(p, name) == m["databases"][name], "copied checksum mismatch")
        inspect_file(p, name)
    # Existing Go owner-aware identity rotation; no provider or service control.
    run = subprocess.run(["go", "run", "-mod=readonly", "./cmd/hub-maintain",
                          "-data", str(dst), "-rotate-identity"], cwd=ROOT/"persist",
                         check=True, capture_output=True, text=True, timeout=300)
    rotation = json.loads(run.stdout)
    new = inspect_file(dst/"market.db", "market.db", immutable=False)
    require(new != old and rotation.get("database_id") == new and rotation.get("resync_required") is True,
            "identity rotation failed")
    no_sidecars(dst/"factors.db")
    require(metadata(dst/"factors.db", "factors.db") == m["databases"]["factors.db"], "factor bytes changed")
    inspect_file(dst/"factors.db", "factors.db")
    sync_file(dst/"market.db")
    marker(dst/"RESTORED.json", {"format": 2, "offline_only": True, "resync_required": True,
           "database_id": new, "previous_database_id": old,
           "factor_sha256": m["databases"]["factors.db"]["sha256"]})

def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="action", required=True)
    b = sub.add_parser("backup")
    b.add_argument("--permit-backup", action="store_true", required=True)
    b.add_argument("destination", type=Path)
    v = sub.add_parser("verify")
    v.add_argument("source", type=Path)
    r = sub.add_parser("restore")
    r.add_argument("--permit-restore", action="store_true", required=True)
    r.add_argument("source", type=Path)
    r.add_argument("destination", type=Path)
    a = p.parse_args()
    require(sys.platform == "linux" and os.getuid() != 0, "non-root Linux only")
    os.umask(0o077)
    home = Path(os.environ.get("HOME", ""))
    require(home.is_absolute() and home != Path("/"), "absolute non-root HOME required")
    home = home.resolve(strict=True)
    data = home/".longbridge-hub-v3"
    reserved = [data, home/".config/longbridge-hub-v3", home/".local/lib/longbridge-hub-v3",
                home/".config/longbridge-hub"]
    if a.action == "backup":
        backup(data, new_path(a.destination, reserved))
    else:
        require(a.source.is_absolute(), "absolute source required")
        private(a.source, True)
        src = a.source.resolve(strict=True)
        require(all(src != f and f not in src.parents for f in reserved), "source must be an offline backup")
        if a.action == "verify":
            verified(src)
        else:
            restore(src, new_path(a.destination, reserved+[src]))
    print("Paired offline operation complete; no service activation or provider request.")

if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, sqlite3.Error, subprocess.SubprocessError, KeyError, TypeError) as e:
        print("V3 paired operation refused or incomplete: " + type(e).__name__, file=sys.stderr)
        sys.exit(1)
