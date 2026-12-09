#!/usr/bin/env python3
"""Hash the exact patch inputs (including names and lengths), not temp paths."""
import hashlib
from pathlib import Path
h=hashlib.sha256()
here=Path(__file__).resolve().parent
for name in ("prepare.py","extension.go.txt","oauth-isolated.go.txt","prepare-protocol.py","protocol-lifecycle.go.txt","protocol-ws.go.txt","quote-native.go.txt"):
    data=(here/name).read_bytes()
    h.update(name.encode("ascii")+b"\0"+str(len(data)).encode("ascii")+b"\0"+data)
print(h.hexdigest())
