#!/usr/bin/env python3
"""Check a trusted macOS arm64 candidate in a new private destination."""
import hashlib,json,os,re,shutil,subprocess,sys
from pathlib import Path

def digest(path):
    h=hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda:f.read(1<<20),b""): h.update(block)
    return h.hexdigest()

def verify(src,want,dst):
    if not re.fullmatch("[0-9a-f]{64}",want) or src.is_symlink() or not src.is_file() or not src.stat().st_size:
        raise ValueError("invalid candidate")
    with src.open("rb") as inp,dst.open("xb") as out:
        shutil.copyfileobj(inp,out)
    dst.chmod(0o600)
    if digest(dst)!=want: raise ValueError("digest mismatch")
    dst.chmod(0o700)
    try:
        info=json.loads(subprocess.check_output([str(dst),"version"],env={"PATH":"/usr/bin:/bin"},timeout=5))
    finally:
        dst.chmod(0o600)
    expected={"module":"github.com/One-Piecs/longbridge-hub/v3/live","goos":"darwin","goarch":"arm64","cgo":"0","schema":6,"factor_schema":1}
    if any(info.get(k)!=v for k,v in expected.items()) or digest(dst)!=want: raise ValueError("candidate identity mismatch")

if __name__=="__main__":
    os.umask(0o077)
    try: verify(Path(sys.argv[1]),sys.argv[2],Path(sys.argv[3]))
    except (OSError,ValueError,subprocess.SubprocessError,IndexError):
        raise SystemExit("V3 macOS candidate verification failed")
