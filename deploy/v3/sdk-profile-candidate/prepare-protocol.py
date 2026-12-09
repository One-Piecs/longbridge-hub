#!/usr/bin/env python3
"""Isolated exact-version protocol patch. Never modify module cache."""
import json
import pathlib
import shutil
import stat
import sys

here=pathlib.Path(__file__).resolve().parent
meta=json.loads(pathlib.Path(sys.argv[1]).read_text())
if (meta.get("Path"),meta.get("Version"),meta.get("Sum"),meta.get("GoModSum"))!=(
    "github.com/longbridge/openapi-protocol/go","v0.5.0","h1:IDy1XxbYf3CL7hAMOhZ9Fkt/durnh67EveAvgdydBxs=","h1:Hk30Eh17kTns7+UPOEdVbAkV7XyRLPC74AwD3WtppGM="):
    raise SystemExit("Unexpected Protocol SDK identity")
dst=pathlib.Path(sys.argv[2])
shutil.copytree(meta["Dir"],dst)
for p in [dst,*dst.rglob("*")]:
    if p.is_symlink():raise SystemExit("Unexpected Protocol symlink")
    p.chmod(p.stat().st_mode|stat.S_IWUSR)

def patch(name, changes):
    path=dst/name
    src=path.read_text()
    for a,b in changes:
        if src.count(a)!=1:raise SystemExit("Pinned Protocol patch anchor mismatch: "+name)
        src=src.replace(a,b,1)
    path.write_text(src)

patch("client/options.go", [
    ('\t"context"\n','\t"context"\n\t"net/http"\n\t"net/url"\n'),
    ("\tProxyFor         string\n","\tProxyFor         string\n\thubProxyExplicit bool\n\thubProxy func(*http.Request)(*url.URL,error)\n"),
])
path=dst/"client/options.go"
with path.open("a") as f:
    f.write("""
 // WithHubWSProxy chooses this client's WebSocket proxy. A nil function
 // explicitly means direct; omitted option preserves legacy environment behavior.
 // The option is stored in dialOptions and reused on reconnect.
 func WithHubWSProxy(proxy func(*http.Request)(*url.URL,error)) DialOption {
     return func(o *DialOptions){o.hubProxyExplicit=true;o.hubProxy=proxy}
 }
""")
patch("client/ws_conn.go", [
    ("\tdialer := websocket.Dialer{\n\t\tProxy:            http.ProxyFromEnvironment,","\tproxy := http.ProxyFromEnvironment\n\tif o.hubProxyExplicit { proxy = o.hubProxy }\n\tdialer := websocket.Dialer{\n\t\tProxy:            proxy,"),
])
for name in ("protocol-isolated_test.go",):
    target=dst/"client/hub_isolated_test.go"
    if target.exists():raise SystemExit("Protocol extension path conflict")
    target.write_text((here/(name+".txt")).read_text())
