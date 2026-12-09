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

# Opt-in lifecycle for native integration. Legacy callers do not select it.
patch("client/client.go", [
    ("\tdoReconnectting bool\n","\tdoReconnectting bool\n\thubLife *hubLifecycle\n\thubCloseOnce sync.Once\n"),
    ("\tif c.dialOptions.Keepalive != 0 {\n\t\tgo c.keepalive()\n\t}\n\n\treturn c.auth()",
     "\tif c.hubLife != nil {\n\t\tif err := c.auth(); err != nil { return err }\n\t\tif err := c.Context.Err(); err != nil { return err }\n\t\tif c.dialOptions.Keepalive != 0 { c.hubLife.start(c.keepalive) }\n\t\tc.hubLife.ready(c.hubReconnectLoop)\n\t\treturn nil\n\t}\n\tif c.dialOptions.Keepalive != 0 {\n\t\tgo c.keepalive()\n\t}\n\n\treturn c.auth()"),
    ("\tres, err := c.Do(context.Background(), &Request{",
     "\tauthCtx := context.Background()\n\tif c.hubLife != nil { authCtx = c.Context }\n\tres, err := c.Do(authCtx, &Request{"),
    ("func (c *client) reconnecting() {\n","func (c *client) reconnecting() {\n\tif c.hubLife != nil { c.hubLife.request(c.hubReconnectLoop); return }\n"),
    ("func (c *client) Close(err error) error {\n","func (c *client) Close(err error) error {\n\tif c.hubLife != nil { return c.hubClose(err) }\n"),
    ("\tt := time.NewTicker(c.dialOptions.Keepalive)\n","\tt := time.NewTicker(c.dialOptions.Keepalive)\n\tdefer t.Stop()\n"),
    ("\trp, e := protocol.NewRequest(c.conn.Context(), req.Cmd, req.Body)",
     "\tif c.hubLife != nil {\n\t\tif err := c.Context.Err(); err != nil { return nil, err }\n\t\tif c.conn == nil { return nil, errConnClosed }\n\t}\n\trp, e := protocol.NewRequest(c.conn.Context(), req.Cmd, req.Body)"),
    ("\terr = res.Err()\n","\tif c.hubLife != nil && res == nil { return nil, errConnClosed }\n\terr = res.Err()\n"),
    ("\tselect {\n\tcase res = <-ch:\n\tcase <-ctx.Done():",
     "\tvar hubDone <-chan struct{}\n\tif c.hubLife != nil { hubDone = c.Context.Done() }\n\tselect {\n\tcase res = <-ch:\n\tcase <-hubDone:\n\t\terr = c.Context.Err()\n\tcase <-ctx.Done():"),
])
for name in ("protocol-lifecycle.go", "protocol-lifecycle_test.go"):
    target=dst/"client"/("hub_"+name.replace("protocol-",""))
    if target.exists():raise SystemExit("Protocol lifecycle extension path conflict")
    target.write_text((here/(name+".txt")).read_text())
