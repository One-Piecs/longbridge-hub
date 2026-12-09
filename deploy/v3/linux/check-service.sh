#!/usr/bin/env bash
# Local authenticated service check; no quotes, history, OAuth or service control.
set -euo pipefail
[[ $# == 0 ]] || { echo 'usage: bash deploy/v3/linux/check-service.sh' >&2; exit 1; }
[[ $(uname -s) == Linux && $(id -u) != 0 ]] || { echo 'non-root Linux only' >&2; exit 1; }
[[ ${HOME:-} == /* && "$HOME" != / ]] || exit 1
cfg="$HOME/.config/longbridge-hub-v3/hub.env"
for p in "$HOME/.config" "$HOME/.config/longbridge-hub-v3" "$cfg"; do [[ ! -L "$p" ]] || exit 1; done
[[ -f "$cfg" && -O "$cfg" && $(stat -c %a "$cfg") == 600 ]] || { echo 'private V3 configuration required' >&2; exit 1; }
python3 - "$cfg" <<'PY'
import http.client
import json
import re
import sys
from pathlib import Path
try:
    tokens = []
    for line in Path(sys.argv[1]).read_text().splitlines():
        if line.startswith("LB_HUB_TOKEN="):
            tokens.append(line.split("=",1)[1])
    if len(tokens) != 1 or not re.fullmatch(r"[A-Za-z0-9._~+/-]{16,256}", tokens[0]):
        raise ValueError("nonstandard token")
    def get(path, auth=False):
        # http.client never follows redirects or uses an environment proxy.
        c = http.client.HTTPConnection("127.0.0.1",44131,timeout=3)
        try:
            c.request("GET", path, headers={"Authorization":"Bearer "+tokens[0]} if auth else {})
            r = c.getresponse()
            if r.status != 200:
                raise ValueError("unexpected HTTP status")
            body = r.read(16385)
            if len(body)>16384:
                raise ValueError("oversized response")
            return json.loads(body)
        finally:
            c.close()
    health = get("/health")
    if health not in ({"status":"running"},{"status":"auth_required"}):
        raise ValueError("not V3 health")
    s = get("/v3/status", True)
    if s.get("status") not in ("ok","closed","reconcile_required","auth_required"):
        raise ValueError("unknown V3 status")
    if (health["status"] == "auth_required") != (s["status"] == "auth_required"):
        raise ValueError("inconsistent auth state")
    for key in ("clients","desired_symbols","upstream_symbols","limit","epoch"):
        if type(s.get(key)) is not int or s[key] < 0:
            raise ValueError("invalid V3 counters")
    print(json.dumps({"process_liveness":True,"authenticated_status":s["status"],
                      "provider_checked":False,"market_data_ready":False}))
    if s["status"] != "ok":
        raise SystemExit(2)
except Exception:
    # Do not print server bodies, paths, tokens or exception details.
    print("V3 local authenticated check failed", file=sys.stderr)
    raise SystemExit(1)
PY
