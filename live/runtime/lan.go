package runtime

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"time"
)

type lanConfig struct {
	address, token string
	allowed        netip.Prefix
	certificate    tls.Certificate
}

var lanPrivate = []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("172.16.0.0/12"), netip.MustParsePrefix("192.168.0.0/16")}

func privateLANPrefix(p netip.Prefix) bool {
	if !p.IsValid() || !p.Addr().Is4() || p != p.Masked() {
		return false
	}
	for _, v := range lanPrivate {
		if p.Bits() >= v.Bits() && v.Contains(p.Addr()) {
			return true
		}
	}
	return false
}
func privateLANAddr(ip netip.Addr) bool {
	for _, v := range lanPrivate {
		if v.Contains(ip) {
			return true
		}
	}
	return false
}

func readLAN(getenv func(string) string) (*lanConfig, error) {
	listen, cidr, token, certPath, keyPath := getenv("LB_HUB_LAN_LISTEN"), getenv("LB_HUB_LAN_CIDR"), getenv("LB_HUB_LAN_TOKEN"), getenv("LB_HUB_LAN_CERT"), getenv("LB_HUB_LAN_KEY")
	if listen == "" && cidr == "" && token == "" && certPath == "" && keyPath == "" {
		return nil, nil
	}
	ipport, e := netip.ParseAddrPort(listen)
	if e != nil || !ipport.Addr().Is4() || !privateLANAddr(ipport.Addr()) || ipport.Port() < 1024 {
		return nil, fmt.Errorf("LAN requires explicit RFC1918 IPv4 address and unprivileged port")
	}
	p, e := netip.ParsePrefix(cidr)
	if e != nil || !privateLANPrefix(p) {
		return nil, fmt.Errorf("LAN requires a canonical private IPv4 client CIDR")
	}
	if len(token) < 32 || !statusToken.MatchString(token) || token == getenv("LB_HUB_TOKEN") || token == getenv("LB_HUB_FACTOR_ADMIN_TOKEN") {
		return nil, fmt.Errorf("LAN requires an independent private token of at least 32 characters")
	}
	for i, path := range []string{certPath, keyPath} {
		if !filepath.IsAbs(path) {
			return nil, fmt.Errorf("LAN requires absolute TLS certificate and key paths")
		}
		st, e := os.Lstat(path)
		if e != nil || !st.Mode().IsRegular() || st.Size() == 0 || st.Size() > 1<<20 {
			return nil, fmt.Errorf("invalid LAN TLS file")
		}
		if i == 1 && runtime.GOOS != "windows" && st.Mode().Perm()&0077 != 0 {
			return nil, fmt.Errorf("LAN TLS key must be private")
		}
	}
	cert, e := tls.LoadX509KeyPair(certPath, keyPath)
	if e != nil || len(cert.Certificate) == 0 {
		return nil, fmt.Errorf("invalid LAN TLS certificate or key")
	}
	leaf, e := x509.ParseCertificate(cert.Certificate[0])
	now := time.Now()
	if e != nil || leaf.VerifyHostname(ipport.Addr().String()) != nil || now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) {
		return nil, fmt.Errorf("LAN TLS certificate must be current and valid for the listener IP")
	}
	return &lanConfig{address: net.JoinHostPort(ipport.Addr().String(), strconv.Itoa(int(ipport.Port()))), token: token, allowed: p, certificate: cert}, nil
}

func (c *lanConfig) listen() (net.Listener, error) {
	ln, e := net.Listen("tcp4", c.address)
	if e != nil {
		return nil, fmt.Errorf("cannot bind configured LAN address")
	}
	return tls.NewListener(ln, &tls.Config{Certificates: []tls.Certificate{c.certificate}, MinVersion: tls.VersionTLS12, NextProtos: []string{"http/1.1"}}), nil
}

// Only these explicit market-read routes cross the LAN boundary. Some reads
// (quote/kline) may use the existing provider budget; no sync/admin route.
var lanReadRoutes = map[string]bool{
	"/health": true, "/v3/status": true, "/v3/quote": true, "/v3/quote-budget": true,
	"/v3/kline": true, "/v3/events": true, "/v3/history": true, "/v3/compat/v2/history": true,
	"/v3/capabilities": true, "/v3/deployment-capabilities": true, "/v3/factors": true,
	"/v3/quota": true, "/v3/cache": true, "/v3/sync-plan": true, "/v3/snapshot": true,
	"/v3/revisions": true, "/v3/revision-stream": true, "/v3/revision-ws": true,
	"/v3/candle-quality": true, "/v3/repairs": true, "/v3/minute-refresh-status": true,
}

func (c *lanConfig) handler(next http.Handler, localToken string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		peer, e := netip.ParseAddrPort(r.RemoteAddr)
		// Use the actual transport peer, never proxy or X-Forwarded headers.
		if r.TLS == nil || e != nil || !c.allowed.Contains(peer.Addr()) {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		auth := r.Header.Values("Authorization")
		if len(auth) != 1 || subtle.ConstantTimeCompare([]byte(auth[0]), []byte("Bearer "+c.token)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method != "GET" || r.URL.RawPath != "" || !lanReadRoutes[r.URL.Path] {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		// Permission packages and quotas belong to the local account owner.
		// Remote readers keep the existing bare liveness endpoint only.
		if r.URL.Path == "/health" && r.URL.RawQuery != "" {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		req := r.Clone(r.Context())
		req.Header.Set("Authorization", "Bearer "+localToken)
		next.ServeHTTP(w, req)
	})
}

func serveNetwork(ctx context.Context, local, remote net.Listener, c *lanConfig, h http.Handler, token string) error {
	if remote == nil {
		return serveLocal(ctx, local, h)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 2)
	go func() { done <- serveLocal(ctx, local, h) }()
	go func() { done <- serveLocal(ctx, remote, c.handler(h, token)) }()
	first := <-done
	cancel()
	second := <-done
	if first != nil {
		return first
	}
	return second
}
