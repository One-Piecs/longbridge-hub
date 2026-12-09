#!/usr/bin/env python3
"""Private durable upgrade intent. A malformed record fails closed."""
import os
import re
import stat
import sys
import tempfile
from pathlib import Path

def require(ok):
    if not ok:
        raise ValueError("invalid upgrade journal")

def validate(fields):
    require(len(fields) == 5)
    old, target, prior, permit, snapshot = fields
    require(all(re.fullmatch(r"[0-9a-f]{64}", v) for v in (old, target)))
    require(old != target and prior in ("inactive", "ok", "auth_required"))
    require(permit in ("0", "1"))
    require(snapshot in ("pending", "absent") or re.fullmatch(r"[0-9a-f]{64}(:[0-9a-f]{64})?", snapshot))
    return " ".join(fields) + "\n"

def read(path):
    st = path.lstat()
    require(stat.S_ISREG(st.st_mode) and st.st_uid == os.getuid()
            and st.st_nlink == 1 and stat.S_IMODE(st.st_mode) == 0o600 and st.st_size < 300)
    return validate(path.read_text().split())

def sync_parent(path):
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)

def main():
    op, raw, *fields = sys.argv[1:]
    path = Path(raw)
    require(path.is_absolute() and path.name == "upgrade.pending")
    if op == "read":
        require(not fields)
        print(read(path), end="")
    elif op == "clear":
        require(not fields)
        read(path)
        path.unlink()
        sync_parent(path)
    elif op == "write":
        data = validate(fields)
        if os.path.lexists(path):
            read(path)
        fd, name = tempfile.mkstemp(prefix=".upgrade.", dir=path.parent)
        try:
            with os.fdopen(fd, "w") as out:
                out.write(data)
                out.flush()
                os.fsync(out.fileno())
            os.replace(name, path)
            sync_parent(path)
        finally:
            if os.path.exists(name):
                os.unlink(name)
    else:
        raise ValueError("invalid operation")

if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError):
        print("Upgrade journal operation refused or incomplete", file=sys.stderr)
        sys.exit(1)
