// Package longbridge owns upstream-specific transport construction.
package longbridge

import (
	"fmt"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var proxyHost = regexp.MustCompile(`^[A-Za-z0-9.-]+$`)
var proxyCredential = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// V2 key aliases, with an explicit conflict check. Never include input in errors.
func ReadProxy(getenv func(string) string) (*url.URL, error) {
	a, b := getenv("LB_HUB_SOCKS5_PROXY"), getenv("LB_HUB_UPSTREAM_PROXY")
	parse := func(raw string) (*url.URL, error) {
		if raw == "" {
			return nil, nil
		}
		if len(raw) > 512 || strings.TrimSpace(raw) != raw {
			return nil, fmt.Errorf("invalid upstream proxy")
		}
		if !strings.Contains(raw, "://") {
			raw = "socks5://" + raw
		}
		u, e := url.Parse(raw)
		if e != nil || u.Opaque != "" || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Hostname() == "" {
			return nil, fmt.Errorf("invalid upstream proxy")
		}
		u.Scheme = strings.ToLower(u.Scheme)
		if u.Scheme == "socks5h" {
			u.Scheme = "socks5"
		}
		// Gorilla WebSocket v1.5.0 supports HTTP CONNECT and SOCKS5,
		// not a TLS connection to an HTTPS proxy itself.
		if u.Scheme != "socks5" && u.Scheme != "http" {
			return nil, fmt.Errorf("upstream proxy requires SOCKS5 or HTTP CONNECT")
		}
		// V3 deployment files use simple literal values. IPv4/DNS proxy hosts
		// and simple username/password are portable across all wrappers.
		if !proxyHost.MatchString(u.Hostname()) {
			return nil, fmt.Errorf("invalid upstream proxy host")
		}
		port, e := strconv.Atoi(u.Port())
		if e != nil || port < 1 || port > 65535 {
			return nil, fmt.Errorf("invalid upstream proxy port")
		}
		if u.User != nil {
			pass, ok := u.User.Password()
			if !ok || !proxyCredential.MatchString(u.User.Username()) || !proxyCredential.MatchString(pass) {
				return nil, fmt.Errorf("invalid upstream proxy credentials")
			}
		}
		return u, nil
	}
	x, e := parse(a)
	if e != nil {
		return nil, e
	}
	y, e := parse(b)
	if e != nil {
		return nil, e
	}
	if x != nil && x.Scheme != "socks5" {
		return nil, fmt.Errorf("SOCKS5 alias requires SOCKS5")
	}
	if x != nil && y != nil && x.String() != y.String() {
		return nil, fmt.Errorf("conflicting upstream proxy settings")
	}
	if x != nil {
		return x, nil
	}
	return y, nil
}

func HTTPClient(u *url.URL, timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	t := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DialContext:         (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout: 10 * time.Second, IdleConnTimeout: 60 * time.Second,
	}
	if u != nil {
		t.Proxy = http.ProxyURL(u)
	}
	return &http.Client{Transport: t, Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

// EmbeddedHTTPClient is independent of http.DefaultClient, DefaultTransport,
// ProxyFromEnvironment and NO_PROXY. An empty proxy means explicit direct.
// This is a construction primitive, not an authorization or SDK startup hook.
func EmbeddedHTTPClient(proxyURL string) (*http.Client, error) {
	u, e := ReadProxy(func(k string) string {
		if k == "LB_HUB_UPSTREAM_PROXY" {
			return proxyURL
		}
		return ""
	})
	if e != nil {
		return nil, e
	}
	c := HTTPClient(u, 30*time.Second)
	if u == nil {
		c.Transport.(*http.Transport).Proxy = nil
	}
	return c, nil
}
