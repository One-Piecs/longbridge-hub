#!/usr/bin/env python3
"""Create a reviewable isolated SDK candidate from the checksum-pinned module."""
import json
import pathlib
import shutil
import stat
import sys

here=pathlib.Path(__file__).resolve().parent
meta=json.loads(pathlib.Path(sys.argv[1]).read_text())
if (meta.get("Path"),meta.get("Version"),meta.get("Sum"),meta.get("GoModSum"))!=(
    "github.com/longbridge/openapi-go","v0.33.0","h1:zJzv9ztLNTems3sVLUZGnFhhsabBO2Tc8S5Lo9FjMao=","h1:B7V5X6lb+NYtIgs+wt4A6FuSewqq9Kb+30LtjoyQtlo="):
    raise SystemExit("Unexpected SDK identity")
dst=pathlib.Path(sys.argv[2])
shutil.copytree(meta["Dir"],dst)
for p in [dst,*dst.rglob("*")]:
    if p.is_symlink(): raise SystemExit("Unexpected SDK symlink")
    p.chmod(p.stat().st_mode|stat.S_IWUSR)
core=dst/"quote/core.go"
s=core.read_text()
def replace(a,b):
    global s
    if s.count(a)!=1:raise SystemExit("Pinned SDK patch anchor mismatch")
    s=s.replace(a,b,1)
replace("\tuserProfile   *UserProfile\n","\tuserProfile   *UserProfile\n\trawStartupProfile *quotev1.UserQuoteProfileResponse\n")
replace("\tquoteProfile = &UserProfile{}\n\t// nolint:govet\n\terr = util.Copy(&quoteProfile, ret)\n\treturn","\tc.rawStartupProfile = &ret\n\treturn legacyProfile(&ret), nil")
core.write_text(s)
for name in ("extension.go","extension_test.go"):
    p=dst/"quote"/("hub_profile_"+name)
    if p.exists():raise SystemExit("SDK extension path conflict")
    p.write_text((here/(name+".txt")).read_text())


# Native embedding must not import a package that mutates the host's
# environment during init. Managed CLI config and explicit env still work.
def patch_file(name, changes):
    path=dst/name
    source=path.read_text()
    for a,b in changes:
        if source.count(a)!=1:raise SystemExit("Pinned SDK isolation anchor mismatch: "+name)
        source=source.replace(a,b,1)
    path.write_text(source)

patch_file("config/config.go", [
    ('\t_ "github.com/joho/godotenv/autoload"\n',''),
])
patch_file("oauth/oauth.go", [
    ("\topenURL      func(string)\n","\topenURL      func(string)\n\thubHTTPClient *http.Client\n\thubTokenPath string\n"),
    ("func (o *OAuth) Build(ctx context.Context) error {\n","func (o *OAuth) Build(ctx context.Context) error {\n\tif o.hubHTTPClient != nil { return errors.New(\"isolated OAuth is load-only; authorize separately\") }\n"),
    ("func (o *OAuth) tokenPath() (string, error) {\n","func (o *OAuth) tokenPath() (string, error) {\n\tif o.hubTokenPath != \"\" { return o.hubTokenPath, nil }\n"),
    ("client := withTokenHTTPClient(ctx).Value(oauth2.HTTPClient).(*http.Client)","client := o.hubTokenHTTPContext(ctx).Value(oauth2.HTTPClient).(*http.Client)"),
    ("cfg.TokenSource(withTokenHTTPClient(ctx),","cfg.TokenSource(o.hubTokenHTTPContext(ctx),"),
    ("cfg.Exchange(withTokenHTTPClient(ctx),","cfg.Exchange(o.hubTokenHTTPContext(ctx),"),
])
for name in ("oauth-isolated.go","oauth-isolated_test.go"):
    target=dst/"oauth"/("hub_"+name.replace("oauth-",""))
    if target.exists():raise SystemExit("SDK extension path conflict")
    target.write_text((here/(name+".txt")).read_text())


patch_file("quote/options.go", [
    ('import (\n','import (\n\tstdhttp "net/http"\n\t"net/url"\n'),
    ("\treconnectCallbacks []func(resubFlag bool)\n","\treconnectCallbacks []func(resubFlag bool)\n\thubProxyExplicit bool\n\thubProxy func(*stdhttp.Request)(*url.URL,error)\n"),
])
with (dst/"quote/options.go").open("a") as f:
    f.write("""
 // WithHubWSProxy is instance-local. A nil function means explicit direct.
 func WithHubWSProxy(proxy func(*stdhttp.Request)(*url.URL,error)) Option {
     return func(o *Options){o.hubProxyExplicit=true;o.hubProxy=proxy}
 }
""")
patch_file("quote/core.go", [
    ("\terr := cl.Dial(ctx, opts.quoteURL,","\tdialOpts := []client.DialOption{client.WithAuthTokenGetter(getOTP),client.AuthTimeout(opts.lbOpts.AuthTimeout),client.DialTimeout(opts.lbOpts.Timeout),client.MinGzipSize(opts.lbOpts.MinGzipSize),client.ReadBufferSize(opts.lbOpts.ReadBufferSize),client.ReadQueueSize(opts.lbOpts.ReadQueueSize),client.WriteQueueSize(opts.lbOpts.WriteQueueSize)}\n\tif opts.hubProxyExplicit { dialOpts=append(dialOpts,client.WithHubWSProxy(opts.hubProxy)) }\n\terr := cl.Dial(ctx, opts.quoteURL,"),
    ("\t\tclient.WithAuthTokenGetter(getOTP),\n\t\tclient.AuthTimeout(opts.lbOpts.AuthTimeout),\n\t\tclient.DialTimeout(opts.lbOpts.Timeout),\n\t\tclient.MinGzipSize(opts.lbOpts.MinGzipSize),\n\t\tclient.ReadBufferSize(opts.lbOpts.ReadBufferSize),\n\t\tclient.ReadQueueSize(opts.lbOpts.ReadQueueSize),\n\t\tclient.WriteQueueSize(opts.lbOpts.WriteQueueSize),\n","\t\tdialOpts...,\n"),
])
