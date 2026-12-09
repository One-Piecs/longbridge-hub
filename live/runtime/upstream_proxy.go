package runtime

import (
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/longbridge/openapi-go/config"
)

var proxyHost = regexp.MustCompile(`^[A-Za-z0-9.-]+$`)
var proxyCredential = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// V2 key aliases, with an explicit conflict check. Never include input in errors.
func readUpstreamProxy(getenv func(string)string)(*url.URL,error){
	a,b:=getenv("LB_HUB_SOCKS5_PROXY"),getenv("LB_HUB_UPSTREAM_PROXY")
	parse:=func(raw string)(*url.URL,error){
		if raw==""{return nil,nil}
		if len(raw)>512||strings.TrimSpace(raw)!=raw{return nil,fmt.Errorf("invalid upstream proxy")}
		if !strings.Contains(raw,"://"){raw="socks5://"+raw}
		u,e:=url.Parse(raw)
		if e!=nil||u.Opaque!=""||u.Path!=""||u.RawQuery!=""||u.ForceQuery||u.Fragment!=""||u.Hostname()==""{return nil,fmt.Errorf("invalid upstream proxy")}
		u.Scheme=strings.ToLower(u.Scheme)
		if u.Scheme=="socks5h"{u.Scheme="socks5"}
		// Gorilla WebSocket v1.5.0 supports HTTP CONNECT and SOCKS5,
		// not a TLS connection to an HTTPS proxy itself.
		if u.Scheme!="socks5"&&u.Scheme!="http"{return nil,fmt.Errorf("upstream proxy requires SOCKS5 or HTTP CONNECT")}
		// V3 deployment files use simple literal values. IPv4/DNS proxy hosts
		// and simple username/password are portable across all wrappers.
		if !proxyHost.MatchString(u.Hostname()){return nil,fmt.Errorf("invalid upstream proxy host")}
		port,e:=strconv.Atoi(u.Port());if e!=nil||port<1||port>65535{return nil,fmt.Errorf("invalid upstream proxy port")}
		if u.User!=nil{
			pass,ok:=u.User.Password()
			if !ok||!proxyCredential.MatchString(u.User.Username())||!proxyCredential.MatchString(pass){return nil,fmt.Errorf("invalid upstream proxy credentials")}
		}
		return u,nil
	}
	x,e:=parse(a);if e!=nil{return nil,e}
	y,e:=parse(b);if e!=nil{return nil,e}
	if x!=nil&&x.Scheme!="socks5"{return nil,fmt.Errorf("SOCKS5 alias requires SOCKS5")}
	if x!=nil&&y!=nil&&x.String()!=y.String(){return nil,fmt.Errorf("conflicting upstream proxy settings")}
	if x!=nil{return x,nil};return y,nil
}

func upstreamHTTPClient(u *url.URL, timeout time.Duration)*http.Client{
	if timeout<=0{timeout=30*time.Second}
	t:=&http.Transport{
		Proxy:http.ProxyFromEnvironment,
		DialContext:(&net.Dialer{Timeout:10*time.Second,KeepAlive:30*time.Second}).DialContext,
		TLSHandshakeTimeout:10*time.Second,IdleConnTimeout:60*time.Second,
	}
	if u!=nil{t.Proxy=http.ProxyURL(u)}
	return &http.Client{Transport:t,Timeout:timeout,CheckRedirect:func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse}}
}

// Call only in a dedicated CLI process before any provider/OAuth work.
// SDK v0.33.0 REST uses Config.Client; protocol go/v0.5.0 wss uses
// http.ProxyFromEnvironment. OAuth refresh uses http.DefaultClient.
func applyUpstreamProxy(u *url.URL)error{
	if u==nil{return nil}
	for _,k:=range []string{"HTTP_PROXY","HTTPS_PROXY","ALL_PROXY","http_proxy","https_proxy","all_proxy"}{
		if e:=os.Setenv(k,u.String());e!=nil{return fmt.Errorf("cannot apply upstream proxy")}
	}
	for _,k:=range []string{"NO_PROXY","no_proxy"}{if e:=os.Unsetenv(k);e!=nil{return fmt.Errorf("cannot apply upstream proxy")}}
	// net/http caches the environment on first access. Refuse a stale or
	// bypassed configuration rather than silently connecting directly.
	req,_:=http.NewRequest("GET","https://openapi.longbridge.com",nil)
	got,e:=http.ProxyFromEnvironment(req)
	if e!=nil||got==nil||got.String()!=u.String(){return fmt.Errorf("upstream proxy environment already initialized differently")}
	http.DefaultClient=upstreamHTTPClient(u,30*time.Second)
	return nil
}

func configureSDKProxy(cfg *config.Config,u *url.URL)error{
	if u==nil{return nil}
	// The protocol SDK supports raw TCP schemes too, which would bypass
	// HTTP proxy settings. Restrict explicitly proxied mode to HTTPS/WSS.
	httpURL:=cfg.HttpURL;if httpURL==""{httpURL="https://openapi.longbridge.com"}
	quoteURL:=cfg.QuoteUrl;if quoteURL==""{quoteURL="wss://openapi-quote.longbridge.com/v2"}
	for i,raw:=range []string{httpURL,quoteURL}{
		v,e:=url.Parse(raw)
		if e!=nil||v.Hostname()==""||v.User!=nil||(i==0&&v.Scheme!="https")||(i==1&&v.Scheme!="wss"){return fmt.Errorf("proxied SDK requires HTTPS and WSS endpoints")}
		v.Scheme="https"
		req:=&http.Request{URL:v}
		got,e:=http.ProxyFromEnvironment(req)
		if e!=nil||got==nil||got.String()!=u.String(){return fmt.Errorf("SDK endpoint would bypass configured proxy")}
	}
	cfg.Client=upstreamHTTPClient(u,cfg.HTTPTimeout)
	return nil
}


// embeddedHTTPClient is independent of http.DefaultClient, DefaultTransport,
// ProxyFromEnvironment and NO_PROXY. An empty proxy means explicit direct.
// This is a construction primitive, not an authorization or SDK startup hook.
func embeddedHTTPClient(proxyURL string)(*http.Client,error){
	u,e:=readUpstreamProxy(func(k string)string{if k=="LB_HUB_UPSTREAM_PROXY"{return proxyURL};return ""})
	if e!=nil{return nil,e}
	c:=upstreamHTTPClient(u,30*time.Second)
	if u==nil{c.Transport.(*http.Transport).Proxy=nil}
	return c,nil
}
