#!/usr/bin/env bash
# Mock systemd, actual loopback status contract; never contact providers.
set -euo pipefail
umask 077
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export HOME="$tmp/home" XDG_CONFIG_HOME="$tmp/home/.config"
mkdir -p "$HOME" "$tmp/bin"
case $(uname -m) in x86_64) arch=amd64;; aarch64|arm64) arch=arm64;; *) exit 1;; esac
cat > "$tmp/bin/systemctl" <<'EOF'
#!/bin/bash
set -eu
printf '%s\n' "$*" >> "$HOME/ctl.log"
case "$*" in
  '--user daemon-reload') :;;
  '--user show longbridge-hub-v3.service --property=FragmentPath --value') echo "$HOME/.config/systemd/user/longbridge-hub-v3.service";;
  '--user show longbridge-hub-v3.service --property=DropInPaths --value') [[ ${MOCK_INSPECT_FAIL:-0} == 0 ]];;
  '--user show longbridge-hub.service --property=ActiveState --value') echo "${MOCK_V2_STATE:-inactive}";;
  '--user show longbridge-hub-v3.service --property=ActiveState --value') cat "$HOME/state";;
  '--user start longbridge-hub-v3.service')
    bash "$HOME/.local/lib/longbridge-hub-v3/check-v2-stopped.sh"
    echo active > "$HOME/state"
    [[ ${MOCK_START_FAIL:-0} == 0 ]] || exit 1
    if [[ -n ${MOCK_FAIL_DIGEST:-} ]]; then
      h=$(sha256sum < "$HOME/.local/lib/longbridge-hub-v3/longbridge-hub-v3")
      if [[ ${h%% *} == "$MOCK_FAIL_DIGEST" ]]; then
        if [[ ${MOCK_MUTATE_DB:-0} == 1 ]]; then
          python3 - "$HOME/.longbridge-hub-v3/market.db" <<'PYDB'
import sqlite3, sys
with sqlite3.connect(sys.argv[1]) as c:
    c.execute("INSERT INTO commits(observed_at) VALUES(999)")
PYDB
        fi
        if [[ ${MOCK_MUTATE_FACTOR:-0} == 1 ]]; then
          python3 - "$HOME/.longbridge-hub-v3/factors.db" <<'PYFACTOR'
import sqlite3,sys
with sqlite3.connect(sys.argv[1]) as c:
    c.execute("INSERT INTO factor_versions VALUES(1,'basis','dataset','fixture',1,2,X'00')")
PYFACTOR
        fi
        exit 1
      fi
    fi;;
  '--user stop longbridge-hub-v3.service') echo inactive > "$HOME/state";;
  '--user enable longbridge-hub-v3.service'|'--user add-wants default.target longbridge-hub-v3.service') touch "$HOME/enabled";;
  '--user disable longbridge-hub-v3.service') rm -f "$HOME/enabled";;
  *) exit 1;;
esac
EOF
cat > "$tmp/candidate" <<EOF
#!/bin/bash
case "\$1" in
version) echo '{"module":"github.com/One-Piecs/longbridge-hub/v3/live","goos":"linux","goarch":"$arch","cgo":"0","schema":6,"factor_schema":1}';;
schema-version) echo 6;;
doctor|auth)
  [[ "\$2" == --env-file && "\$3" == "\$HOME/.config/longbridge-hub-v3/hub.env" ]] || exit 1
  echo "\$1" >> "\$HOME/bin.log"
  if [[ "\$1" == auth ]]; then
    if grep -qx 'LB_CLIENT_ID=' "\$3"; then sed -i 's/^LB_CLIENT_ID=$/LB_CLIENT_ID=fixture-client/' "\$3"; fi
    [[ "\${MOCK_AUTH_FAIL:-0}" == 0 ]] || exit 1
    touch "\$HOME/authorized"
  fi;;
*) exit 1;;
esac
EOF
chmod 700 "$tmp/bin/systemctl"
export PATH="$tmp/bin:$PATH"
echo inactive > "$HOME/state"
digest=$(sha256sum < "$tmp/candidate"); digest=${digest%% *}
python3 - "$here/../../linux/deploy.sh" "$tmp/candidate" "$digest" <<'PY'
import http.server,json,os,pathlib,subprocess,sys,threading
home=pathlib.Path(os.environ["HOME"])
cfg=home/".config/longbridge-hub-v3/hub.env"
state=home/"state"
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if state.read_text().strip()!="active":
            self.send_error(503);return
        if self.path=="/health":
            payload={"status":"running" if (home/"authorized").exists() else "auth_required"}
        elif self.path=="/v3/status":
            token=next(l.split("=",1)[1] for l in cfg.read_text().splitlines() if l.startswith("LB_HUB_TOKEN="))
            if self.headers.get("Authorization")!="Bearer "+token:
                self.send_error(401);return
            payload={"status":"ok" if (home/"authorized").exists() else "auth_required","clients":0,"desired_symbols":0,"upstream_symbols":0,"limit":0,"epoch":0}
        else:
            self.send_error(404);return
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps(payload).encode())
    def log_message(self,*args): pass
server=http.server.HTTPServer(("127.0.0.1",44131),H)
threading.Thread(target=server.serve_forever,daemon=True).start()
def call(*args,ok=True,env=None):
    r=subprocess.run(["bash",sys.argv[1],*args],capture_output=True,text=True,env={**os.environ,**(env or {})},timeout=60)
    assert (r.returncode==0)==ok,(args,r.returncode,r.stdout,r.stderr)
    if cfg.exists():
        token=next(l.split("=",1)[1] for l in cfg.read_text().splitlines() if l.startswith("LB_HUB_TOKEN="))
        assert token not in r.stdout+r.stderr
    return r
try:
    call("--version","v3","--binary",sys.argv[2],"--sha256",sys.argv[3],"--enable")
    assert state.read_text().strip()=="active" and (home/"enabled").exists()
    assert call("--status",ok=False).returncode==2
    call("--auth",ok=False,env={"MOCK_AUTH_FAIL":"1"})
    assert state.read_text().strip()=="inactive" and "LB_CLIENT_ID=fixture-client" in cfg.read_text()
    call("--auth")
    assert state.read_text().strip()=="active" and "auth\n" in (home/"bin.log").read_text()
    call("--status")
    call("--auth",ok=False,env={"MOCK_AUTH_FAIL":"1"})
    assert state.read_text().strip()=="inactive"
    call("--start",ok=False,env={"MOCK_V2_STATE":"active"})
    call("--start",ok=False,env={"MOCK_INSPECT_FAIL":"1"})
    assert state.read_text().strip()=="inactive"
    call("--start",ok=False,env={"MOCK_START_FAIL":"1"})
    assert state.read_text().strip()=="inactive"
    call("--start");call("--restart")
    assert state.read_text().strip()=="active"
    import hashlib
    app=home/".local/lib/longbridge-hub-v3"
    active=app/"longbridge-hub-v3"
    journal=app/"upgrade.pending"
    old=sys.argv[3]
    candidate=pathlib.Path(sys.argv[2])
    new=candidate.with_name("new")
    new.write_bytes(candidate.read_bytes()+b"\n# new\n")
    digest=hashlib.sha256(new.read_bytes()).hexdigest()
    call("--upgrade","--binary",str(new),"--sha256","0"*64,ok=False)
    assert active.read_bytes()==candidate.read_bytes() and state.read_text().strip()=="active"
    failure=call("--upgrade","--binary",str(new),"--sha256",digest,ok=False,env={"MOCK_FAIL_DIGEST":digest})
    assert active.read_bytes()==candidate.read_bytes() and state.read_text().strip()=="active" and not journal.exists(),(failure.stdout,failure.stderr)
    call("--upgrade","--binary",str(new),"--sha256",digest)
    assert active.read_bytes()==new.read_bytes() and state.read_text().strip()=="active" and not journal.exists()
    call("--rollback","--sha256",old)
    assert active.read_bytes()==candidate.read_bytes()
    # Simulate interrupted transaction after binary switch. Recovery must
    # retain the previous service state and refuse other wrapper operations.
    call("--stop")
    call("--upgrade","--binary",str(new),"--sha256",digest)
    assert state.read_text().strip()=="inactive"
    journal.write_text(f"{old} {digest} inactive 0 absent\n"); journal.chmod(0o600)
    call("--start",ok=False)
    guard=app/"check-v2-stopped.sh"
    assert subprocess.run(["bash",str(guard)],capture_output=True).returncode!=0
    (app/"upgrade.start-permit").write_text("stale permit")
    (app/"upgrade.start-permit").chmod(0o600)
    assert subprocess.run(["bash",str(guard)],capture_output=True).returncode!=0
    call("--recover-upgrade")
    assert active.read_bytes()==candidate.read_bytes() and not journal.exists()
    assert state.read_text().strip()=="inactive"
    call("--start")
    factor=home/".longbridge-hub-v3/factors.db"
    factor.touch()
    call("--upgrade","--binary",str(new),"--sha256",digest,ok=False)
    assert active.read_bytes()==candidate.read_bytes() and state.read_text().strip()=="active"
    factor.unlink()
    # Real V6 market fixture, explicit backup permission and byte-preserving
    # binary rollback. The mocked new binary does not normally write data.
    import sqlite3
    data=home/".longbridge-hub-v3"
    db=data/"market.db"
    root=pathlib.Path(sys.argv[1]).resolve().parents[2]
    with sqlite3.connect(db) as c:
        c.executescript((root/"storage/schema.sql").read_text())
        for n in range(2,7):
            c.executescript((root/f"storage/migration_{n}.sql").read_text())
        c.execute("INSERT INTO commits(observed_at) VALUES(42)")
    db.chmod(0o600)
    initial=db.read_bytes()
    call("--upgrade","--binary",str(new),"--sha256",digest,ok=False)
    assert active.read_bytes()==candidate.read_bytes() and state.read_text().strip()=="active"
    call("--upgrade","--binary",str(new),"--sha256",digest,"--permit-backup",ok=False,env={"MOCK_FAIL_DIGEST":digest})
    assert active.read_bytes()==candidate.read_bytes() and db.read_bytes()==initial and not journal.exists()
    assert list(data.glob("pre-switch.*/market/MANIFEST.json"))
    call("--upgrade","--binary",str(new),"--sha256",digest,"--permit-backup",ok=False,env={"MOCK_FAIL_DIGEST":digest,"MOCK_MUTATE_DB":"1"})
    assert active.read_bytes()==new.read_bytes() and journal.exists() and state.read_text().strip()=="inactive"
    mutated=db.read_bytes()
    assert mutated!=initial
    call("--recover-upgrade",ok=False)
    assert db.read_bytes()==mutated and active.read_bytes()==new.read_bytes() and journal.exists()
    # Fixture-only reset to verify recovery; production never restores this
    # way, and must retain/reconcile the changed database offline.
    db.write_bytes(initial)
    call("--recover-upgrade")
    assert active.read_bytes()==candidate.read_bytes() and not journal.exists() and state.read_text().strip()=="active"
    # Exact factor schema and joint backup; old binaries without a factor
    # declaration are refused before stopping a running service.
    schema=(root/"adjustment/registry.go").read_text().split("const registrySchema = "+chr(96),1)[1].split(chr(96),1)[0]
    with sqlite3.connect(factor) as c:
        c.executescript(schema)
    factor.chmod(0o600)
    factor_initial=factor.read_bytes()
    legacy=candidate.with_name("legacy")
    legacy.write_bytes(candidate.read_bytes().replace(b',"factor_schema":1',b''))
    legacy_digest=hashlib.sha256(legacy.read_bytes()).hexdigest()
    call("--upgrade","--binary",str(legacy),"--sha256",legacy_digest,"--permit-backup",ok=False)
    assert state.read_text().strip()=="active" and active.read_bytes()==candidate.read_bytes()
    call("--upgrade","--binary",str(new),"--sha256",digest,"--permit-backup")
    assert active.read_bytes()==new.read_bytes() and factor.read_bytes()==factor_initial and db.read_bytes()==initial
    manifests=list(home.glob(".longbridge-hub-v3-pair.*/pair/MANIFEST.json"))
    assert manifests and set(json.loads(manifests[0].read_text())["databases"])=={"market.db","factors.db"}
    call("--rollback","--sha256",old,"--permit-backup")
    assert active.read_bytes()==candidate.read_bytes()
    call("--upgrade","--binary",str(new),"--sha256",digest,"--permit-backup",ok=False,env={"MOCK_FAIL_DIGEST":digest})
    assert active.read_bytes()==candidate.read_bytes() and factor.read_bytes()==factor_initial and not journal.exists()
    call("--upgrade","--binary",str(new),"--sha256",digest,"--permit-backup",ok=False,env={"MOCK_FAIL_DIGEST":digest,"MOCK_MUTATE_FACTOR":"1"})
    changed=factor.read_bytes()
    assert changed!=factor_initial and journal.exists() and state.read_text().strip()=="inactive"
    call("--recover-upgrade",ok=False)
    assert factor.read_bytes()==changed and db.read_bytes()==initial and active.read_bytes()==new.read_bytes()
    factor.write_bytes(factor_initial) # fixture only
    call("--recover-upgrade")
    assert active.read_bytes()==candidate.read_bytes() and not journal.exists()
    call("--disable");assert not (home/"enabled").exists()
    call("--enable")
    data=home/".longbridge-hub-v3"
    (data/"sentinel").write_text("retained")
    call("--uninstall")
    assert state.read_text().strip()=="inactive" and not (home/"enabled").exists()
    assert (data/"sentinel").read_text()=="retained" and cfg.exists()
    assert (home/".config/systemd/user/longbridge-hub-v3.service.retired").exists()
    # Only reads of the V2 unit are permitted.
    for line in (home/"ctl.log").read_text().splitlines():
        if "longbridge-hub.service" in line:
            assert line=="--user show longbridge-hub.service --property=ActiveState --value"
finally:
    server.shutdown();server.server_close()
print("unified service lifecycle mock + HTTP contract PASS")
PY
