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
    ("srv := &http.Server{Handler: mux}", "srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5*time.Second, ReadTimeout: 10*time.Second, WriteTimeout: 10*time.Second, IdleTimeout: 10*time.Second, MaxHeaderBytes: 16384}"),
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


# In-process HTTP calls must not consult another component's global logger
# (the stock logger can include request bodies, response headers and bodies).
patch_file("http/options.go", [
    ("\tLanguage    openapi.Language\n","\tLanguage    openapi.Language\n\thubQuiet bool\n"),
])
with (dst/"http/options.go").open("a") as f:
    f.write("""
 // WithHubQuiet disables SDK HTTP debug logging for this instance only.
 func WithHubQuiet() Option {return func(o *Options){o.hubQuiet=true}}
""")
patch_file("http/client.go", [
    ("func readErrorBody(httpResp *nhttp.Response) error {","func readErrorBody(httpResp *nhttp.Response, quiet ...bool) error {"),
    ("func decodeAPIResponse(httpResp *nhttp.Response, rb []byte) (*apiResponse, error) {","func decodeAPIResponse(httpResp *nhttp.Response, rb []byte, quiet ...bool) (*apiResponse, error) {"),
    ('\tlog.Debugf("http call response body:%s", rb)\n\n\tapiResp, err := decodeAPIResponse(httpResp, rb)\n\tif err != nil {\n\t\treturn err\n\t}\n\treturn NewError','\tif len(quiet)==0 || !quiet[0] {log.Debugf("http call response body:%s", rb)}\n\n\tapiResp, err := decodeAPIResponse(httpResp, rb, quiet...)\n\tif err != nil {\n\t\treturn err\n\t}\n\treturn NewError'),
    ('\t\tlog.Debugf("http call decode error response body: %v", err)','\t\tif len(quiet)==0 || !quiet[0] {log.Debugf("http call decode error response body: %v", err)}'),
    ("\tapiResp, err := decodeAPIResponse(httpResp, rb)\n","\tapiResp, err := decodeAPIResponse(httpResp, rb,c.opts.hubQuiet)\n"),
    ("return nil, readErrorBody(httpResp)","return nil, readErrorBody(httpResp,c.opts.hubQuiet)"),
])
path=dst/"http/client.go"
src=path.read_text()
# Only the receiver methods below the free helpers have these calls.
a=src.index("func (c *Client) Call(ctx")
if src[a:].count("log.Debugf(")!=6:raise SystemExit("Pinned SDK HTTP logger anchor mismatch")
src=src[:a]+src[a:].replace("log.Debugf(","c.hubDebugf(")
src+="""
func(c *Client) hubDebugf(format string,args ...interface{}){
    if !c.opts.hubQuiet{log.Debugf(format,args...)}
}
"""
path.write_text(src)
target=dst/"http/hub_isolated_test.go"
if target.exists():raise SystemExit("SDK extension path conflict")
target.write_text((here/"http-isolated_test.go.txt").read_text())

# Use the quote instance's logger when explicit instance transport is
# selected. Legacy CLI logging remains unchanged.
path=dst/"quote/core.go"
src=path.read_text()
for name in ("faield to do sub", "failed to query quote profile"):
    a='log.Errorf("'+name
    if src.count(a)!=1:raise SystemExit("Pinned SDK quote logger anchor mismatch")
    src=src.replace(a,'c.hubErrorf("'+name,1)
if src.count('log.Errorf("quote ')!=8:raise SystemExit("Pinned SDK push logger anchor mismatch")
src=src.replace('log.Errorf("quote ','core.hubErrorf("quote ')
src+="""
func(c *core) hubErrorf(format string,args ...interface{}){
    if c.opts.hubProxyExplicit{c.opts.logger.Errorf(format,args...);return}
    log.Errorf(format,args...)
}
"""
path.write_text(src)

# Quote construction for native use must carry the owner context into initial
# dial, OTP, profile and reconnect/resubscription, without config.New.
patch_file("quote/options.go", [
    ('import (\n','import (\n\t"context"\n'),
    ("\thubProxyExplicit bool\n","\thubProxyExplicit bool\n\thubLife context.Context\n"),
])
patch_file("quote/core.go", [
    ("\tclosed          bool\n","\tclosed          bool\n\thubLife context.Context\n\thubCancel context.CancelFunc\n\thubCloseOnce sync.Once\n\thubCloseErr error\n"),
    ("\tif core.transport == TransportHTTP {","\tif opts.hubLife != nil {\n\t\tif !opts.hubProxyExplicit || core.transport != TransportWebSocket {return nil,errors.New(\"native quote requires explicit WS transport\")}\n\t\tcore.hubLife,core.hubCancel=context.WithCancel(opts.hubLife)\n\t\tif err:=core.hubLife.Err();err!=nil{core.hubCancel();return nil,err}\n\t}\n\tif core.transport == TransportHTTP {"),
    ("\tif _, err := core.ws(context.Background()); err != nil {\n\t\treturn nil, err\n\t}","\tif _, err := core.ws(core.hubContext()); err != nil {\n\t\tif core.hubCancel!=nil{core.hubCancel()}\n\t\treturn nil, err\n\t}"),
    ("core.queryProfile(context.Background(), core.language)","core.queryProfile(core.hubContext(), core.language)"),
    ("opts.httpClient.GetOTPV2(context.Background())","opts.httpClient.GetOTPV2(c.hubContext())"),
    ("\tclientOpts := []client.ClientOption{client.WithLogger(logger)}","\tclientOpts := []client.ClientOption{client.WithLogger(logger)}\n\tif c.hubLife!=nil{clientOpts=append(clientOpts,client.WithHubLifetime(c.hubLife))}"),
    ("c.resubscribe(context.Background())","c.resubscribe(c.hubContext())"),
    ("c.queryProfile(context.Background(), c.language)","c.queryProfile(c.hubContext(), c.language)"),
    ("func (c *core) Close() error {\n","func (c *core) Close() error {\n\tif c.hubLife!=nil{return c.closeHub()}\n"),
])
# The reconnect callback must exist before the first native dial can fail.
path=dst/"quote/core.go"
src=path.read_text()
start=src.index("\tcl.AfterReconnected(func() {")
end=src.index("\n\treturn cl, nil",start)
callback=src[start:end]
if not callback.endswith("\n\t})"):raise SystemExit("Pinned SDK reconnect callback anchor mismatch")
src=src[:start]+"\tif c.hubLife==nil{cl.AfterReconnected(onReconnect)}"+src[end:]
anchor="\tcl := client.New(clientOpts...)\n"
if src.count(anchor)!=1:raise SystemExit("Pinned SDK client anchor mismatch")
src=src.replace(anchor,anchor+callback.replace("\tcl.AfterReconnected(func() {","\tonReconnect := func() {",1)[:-2]+"}\n\tif c.hubLife!=nil{cl.AfterReconnected(onReconnect)}\n",1)
path.write_text(src)
patch_file("quote/transport.go", [
    ("\tcl, err := c.dial(context.WithoutCancel(ctx))","\tdialCtx:=context.WithoutCancel(ctx)\n\tif c.hubLife!=nil{dialCtx=c.hubLife}\n\tcl, err := c.dial(dialCtx)"),
])
for name in ("quote-native.go","quote-native_test.go"):
    target=dst/"quote"/("hub_"+name.replace("quote-",""))
    if target.exists():raise SystemExit("SDK native quote path conflict")
    target.write_text((here/(name+".txt")).read_text())

# Current candles need the explicit session field used by V2. The stock
# Candlesticks method omits it. This uses the same isolated WS core.
path=dst/"quote/core.go"
src=path.read_text()
src+="""
func (c *QuoteContext) HubCandlesticks(ctx context.Context, symbol string, period Period, count int32, adjust AdjustType, session int32) ([]*Candlestick, error) {
    if c.core.hubLife == nil || (session != 0 && session != 100) {
        return nil, errors.New("invalid native candle request")
    }
    req := &quotev1.SecurityCandlestickRequest{Symbol:symbol, Period:quotev1.Period(period), Count:count, AdjustType:quotev1.AdjustType(adjust), TradeSession:session}
    var ret quotev1.SecurityCandlestickResponse
    if err := c.core.do(ctx, quotev1.Command_QueryCandlestick, req, &ret); err != nil {return nil,err}
    var rows []*Candlestick
    err := util.Copy(&rows, ret.GetCandlesticks())
    return rows,err
}
"""
path.write_text(src)


# Native quote and trade consumers share the same isolated socket. The
# stock SDK remembers only the last subscribed subtype per symbol, and
# removes the entire symbol when any subtype is unsubscribed. Preserve
# independent subtype intent for reconnect and partial unsubscribe.
patch_file("quote/core.go", [
    ("\t\tc.subscriptions[symbol] = subTypes\n", "\t\tif c.hubLife != nil {\n\t\t\tc.subscriptions[symbol] = hubUnionSubTypes(c.subscriptions[symbol], subTypes)\n\t\t} else {\n\t\t\tc.subscriptions[symbol] = subTypes\n\t\t}\n"),
    ("\tfor _, symbol := range symbols {\n\t\tdelete(c.subscriptions, symbol)\n\t}\n\treturn\n}", "\tfor _, symbol := range symbols {\n\t\tif c.hubLife != nil && !unSubAll {\n\t\t\tremaining := hubRemoveSubTypes(c.subscriptions[symbol], subTypes)\n\t\t\tif len(remaining) != 0 {\n\t\t\t\tc.subscriptions[symbol] = remaining\n\t\t\t\tcontinue\n\t\t\t}\n\t\t}\n\t\tdelete(c.subscriptions, symbol)\n\t}\n\treturn\n}"),
])

path=dst/"quote/core.go"
src=path.read_text()
src+="""
func hubUnionSubTypes(old, added []SubType) []SubType {
    out := append([]SubType(nil), old...)
    for _, typ := range added {
        found := false
        for _, current := range out {
            if current == typ { found = true; break }
        }
        if !found { out = append(out, typ) }
    }
    return out
}
func hubRemoveSubTypes(old, removed []SubType) []SubType {
    out := make([]SubType, 0, len(old))
    for _, typ := range old {
        found := false
        for _, drop := range removed {
            if typ == drop { found = true; break }
        }
        if !found { out = append(out, typ) }
    }
    return out
}
"""
path.write_text(src)

# Trade pushes for the native production transport are explicitly owned by
# the caller. Do not auto-resubscribe them from the SDK quote ledger.
# A malformed native trade packet must revoke the consumer, not vanish.
path=dst/"quote/core.go"
src=path.read_text()
for message in ("quote trade push event, unmarshal error:%v", "quote trade push event, copy data error:%v"):
    anchor='core.hubErrorf("'+message+'", err)\n\t\t\treturn'
    if src.count(anchor)!=1:raise SystemExit("Pinned SDK trade decode anchor mismatch")
    src=src.replace(anchor,anchor.replace("\n\t\t\treturn","\n\t\t\tif core.hubLife!=nil{f(nil)}\n\t\t\treturn"),1)
src+="""
func (c *QuoteContext) HubTradeEpoch(ctx context.Context) (<-chan struct{}, error) {
    if c.core.hubLife == nil { return nil, errors.New("native transport required") }
    cl, err := c.core.ws(ctx)
    if err != nil { return nil, err }
    e, ok := cl.(interface{HubSocketEpoch() (<-chan struct{}, error)})
    if !ok { return nil, errors.New("native socket epoch unavailable") }
    return e.HubSocketEpoch()
}
func (c *QuoteContext) HubSubscribeTrade(ctx context.Context, symbol string) error {
    if c.core.hubLife == nil {return errors.New("native transport required")}
    c.core.mu.Lock()
    defer c.core.mu.Unlock()
    return c.core.wsDo(ctx, quotev1.Command_Subscribe, &quotev1.SubscribeRequest{
        Symbol: []string{symbol}, SubType: []quotev1.SubType{quotev1.SubType_TRADE}, IsFirstPush: false,
    },nil)
}
func (c *QuoteContext) HubUnsubscribeTrade(ctx context.Context, symbol string) error {
    if c.core.hubLife == nil {return errors.New("native transport required")}
    c.core.mu.Lock()
    defer c.core.mu.Unlock()
    return c.core.wsDo(ctx, quotev1.Command_Unsubscribe, &quotev1.UnsubscribeRequest{
        Symbol: []string{symbol}, SubType: []quotev1.SubType{quotev1.SubType_TRADE}, UnsubAll: false,
    },nil)
}
"""
path.write_text(src)

# The stock StaticInfo projection drops Board. Preserve the provider board
# for the production candle classifier; do not infer it from the ticker.
path=dst/"quote/core.go"
src=path.read_text()
src+="""
func (c *QuoteContext) HubSecurityBoard(ctx context.Context, symbol string) (string,error) {
    if c.core.hubLife == nil {return "",errors.New("native transport required")}
    var ret quotev1.SecurityStaticInfoResponse
    if err:=c.core.do(ctx,quotev1.Command_QuerySecurityStaticInfo,&quotev1.MultiSecurityRequest{Symbol:[]string{symbol}},&ret);err!=nil{return "",err}
    rows:=ret.GetSecuStaticInfo()
    if len(rows)!=1 || rows[0]==nil || rows[0].GetSymbol()!=symbol || rows[0].GetBoard()=="" {return "",errors.New("security board unavailable")}
    return rows[0].GetBoard(),nil
}
"""
path.write_text(src)

# Preserve the additional protobuf fields needed for V2 quote-driven
# candles. Raw strings avoid loss through the stock decimal projection.
patch_file("quote/types.go", [
    ("type PushQuote struct {\n", "type PushQuote struct {\n\tHubCurrentVolume int64\n\tHubCurrentTurnover string\n\tHubQuoteTag int32\n\tHubCandleFields bool\n"),
])
patch_file("quote/core.go", [
    ("\t\tcore.store.MergeQuote(&pb)\n", "\t\tif core.hubLife != nil {\n\t\t\tpb.HubCurrentVolume = data.GetCurrentVolume()\n\t\t\tpb.HubCurrentTurnover = data.GetCurrentTurnover()\n\t\t\tpb.HubQuoteTag = int32(data.GetTag())\n\t\t\tpb.HubCandleFields = true\n\t\t}\n\t\tcore.store.MergeQuote(&pb)\n"),
])
