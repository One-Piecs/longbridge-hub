#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export HOME="$tmp/home"
mkdir -p "$HOME/.config/longbridge-hub-v3"
printf 'LB_HUB_TOKEN=private-test-token-123456\n' > "$HOME/.config/longbridge-hub-v3/hub.env"
python3 - "$here/check-service.sh" <<'PY'
import http.server, json, subprocess, sys, threading
token = "private-test-token-123456"
class H(http.server.BaseHTTPRequestHandler):
    status = "ok"
    def do_GET(self):
        if self.path == "/health":
            assert not self.headers.get("Authorization")
            payload = {"status":"auth_required" if H.status=="auth_required" else "running"}
        elif self.path == "/v3/status" and self.headers.get("Authorization") == "Bearer "+token:
            payload = {"status":H.status,"clients":0,"desired_symbols":0,"upstream_symbols":0,"limit":480,"epoch":1}
        else:
            self.send_error(401)
            return
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps(payload).encode())
    def log_message(self,*args):
        pass
server = http.server.HTTPServer(("127.0.0.1",44131),H)
thread = threading.Thread(target=server.serve_forever,daemon=True)
thread.start()
try:
    def probe():
        return subprocess.run(["bash",sys.argv[1]],capture_output=True,text=True)
    r=probe()
    assert r.returncode==0, r.stderr
    assert token not in r.stdout+r.stderr
    assert json.loads(r.stdout)["market_data_ready"] is False
    H.status="reconcile_required"
    r=probe()
    assert r.returncode==2 and json.loads(r.stdout)["authenticated_status"]=="reconcile_required"
    H.status="auth_required"
    r=probe()
    assert r.returncode==2 and json.loads(r.stdout)["authenticated_status"]=="auth_required"
finally:
    server.shutdown()
    server.server_close()
PY
echo 'offline local status probe tests PASS'
