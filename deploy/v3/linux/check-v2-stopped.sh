#!/usr/bin/env bash
# Local default user-unit check only; cannot detect remote/manual owners.
set -euo pipefail
state=$(systemctl --user show longbridge-hub.service --property=ActiveState --value)
case "$state" in
  inactive|failed) ;;
  *) printf 'Refusing V3 start: V2 unit state is %s\n' "$state" >&2; exit 1 ;;
esac

# Fail closed across reboot, crash, or direct systemctl start. A managed
# start may use a short-lived permit bound to its live lock-holder process.
app="$HOME/.local/lib/longbridge-hub-v3"
if [[ -e "$app/upgrade.pending" || -L "$app/upgrade.pending" ]]; then
  python3 - "$app" <<'PY'
import fcntl, hashlib, os, pathlib, re, stat, sys
def require(ok):
    if not ok:
        raise ValueError("startup blocked")
def private(p):
    s=p.lstat()
    require(stat.S_ISREG(s.st_mode) and s.st_uid==os.getuid()
            and s.st_nlink==1 and stat.S_IMODE(s.st_mode)==0o600)
    return s
def identity(pid):
    return pathlib.Path(f"/proc/{pid}/stat").read_text().rsplit(")",1)[1].split()[19]
try:
    app=pathlib.Path(sys.argv[1])
    permit=app/"upgrade.start-permit"
    journal=app/"upgrade.pending"
    lock=app/"service-operation.lock"
    require(private(permit).st_size<256 and private(journal).st_size<300)
    ls=private(lock)
    boot,pid,ticks,digest=permit.read_text().split()
    require(re.fullmatch(r"[1-9][0-9]{0,9}",pid) and re.fullmatch(r"[0-9]+",ticks))
    require(boot==pathlib.Path("/proc/sys/kernel/random/boot_id").read_text().strip())
    require(identity(pid)==ticks)
    held=os.stat(f"/proc/{pid}/fd/8")
    require((held.st_dev,held.st_ino)==(ls.st_dev,ls.st_ino))
    require(digest==hashlib.sha256(journal.read_bytes()).hexdigest())
    with lock.open("rb") as f:
        try:
            fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            pass
        else:
            raise ValueError("operation lock not held")
except (OSError,ValueError,IndexError):
    print("Refusing V3 start: unresolved upgrade; use deploy.sh --recover-upgrade",file=sys.stderr)
    sys.exit(1)
PY
fi
