package runtime

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLANConfig(t *testing.T) {
	dir := t.TempDir()
	key, e := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if e != nil {
		t.Fatal(e)
	}
	now := time.Now()
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IPAddresses: []net.IP{net.ParseIP("192.168.4.5")}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, e := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if e != nil {
		t.Fatal(e)
	}
	raw, e := x509.MarshalECPrivateKey(key)
	if e != nil {
		t.Fatal(e)
	}
	certPath, keyPath := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	if e = os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: raw}), 0600); e != nil {
		t.Fatal(e)
	}
	v := map[string]string{"LB_HUB_LAN_LISTEN": "192.168.4.5:44431", "LB_HUB_LAN_CIDR": "192.168.4.0/24", "LB_HUB_LAN_TOKEN": strings.Repeat("r", 32), "LB_HUB_TOKEN": strings.Repeat("l", 32), "LB_HUB_LAN_CERT": certPath, "LB_HUB_LAN_KEY": keyPath}
	get := func(k string) string { return v[k] }
	if c, e := readLAN(get); e != nil || c == nil {
		t.Fatal("valid private TLS config rejected", e)
	}
	for _, tc := range []struct{ k, v string }{
		{"LB_HUB_LAN_LISTEN", "0.0.0.0:44431"}, {"LB_HUB_LAN_LISTEN", "8.8.8.8:44431"}, {"LB_HUB_LAN_LISTEN", "192.168.4.6:44431"}, {"LB_HUB_LAN_LISTEN", "127.0.0.1:44431"}, {"LB_HUB_LAN_LISTEN", "192.168.4.5:80"},
		{"LB_HUB_LAN_CIDR", "0.0.0.0/0"}, {"LB_HUB_LAN_CIDR", "192.168.4.1/24"}, {"LB_HUB_LAN_CIDR", "192.168.0.0/15"},
		{"LB_HUB_LAN_TOKEN", v["LB_HUB_TOKEN"]}, {"LB_HUB_LAN_TOKEN", "short"}, {"LB_HUB_LAN_KEY", ""}, {"LB_HUB_LAN_CERT", "relative"},
	} {
		old := v[tc.k]
		v[tc.k] = tc.v
		if _, e := readLAN(get); e == nil {
			t.Fatal("invalid LAN config admitted", tc.k)
		}
		v[tc.k] = old
	}
	if c, e := readLAN(func(string) string { return "" }); e != nil || c != nil {
		t.Fatal("default LAN should be disabled")
	}
}

func TestLANAccessBoundary(t *testing.T) {
	c := &lanConfig{token: strings.Repeat("r", 32), allowed: netip.MustParsePrefix("192.168.4.0/24")}
	local := strings.Repeat("l", 32)
	calls := 0
	h := c.handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Header.Get("Authorization") != "Bearer "+local {
			t.Error("local authentication not translated")
		}
		w.WriteHeader(204)
	}), local)
	for _, tc := range []struct {
		method, path, peer, token string
		tls                       bool
		code                      int
	}{
		{"GET", "/v3/quote", "192.168.4.10:1234", c.token, true, 204},
		{"GET", "/v3/revision-ws", "192.168.4.10:1234", c.token, true, 204},
		{"GET", "/health", "192.168.4.10:1234", c.token, true, 204},
		{"GET", "/health", "192.168.4.10:1234", "", true, 401},
		{"GET", "/v3/quote", "192.168.4.10:1234", local, true, 401},
		{"GET", "/v3/quote", "192.168.5.10:1234", c.token, true, 403},
		{"GET", "/v3/quote", "192.168.4.10:1234", c.token, false, 403},
		{"POST", "/v3/sync", "192.168.4.10:1234", c.token, true, 403},
		{"GET", "/v3/admin/factors/import", "192.168.4.10:1234", c.token, true, 403},
		{"GET", "/v3/%71uote", "192.168.4.10:1234", c.token, true, 403},
	} {
		r := httptest.NewRequest(tc.method, "http://fixture"+tc.path, nil)
		r.RemoteAddr = tc.peer
		r.Header.Set("X-Forwarded-For", "192.168.4.10")
		if tc.token != "" {
			r.Header.Set("Authorization", "Bearer "+tc.token)
		}
		if tc.tls {
			r.TLS = &tls.ConnectionState{}
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.code || strings.Contains(w.Body.String(), local) || strings.Contains(w.Body.String(), c.token) {
			t.Fatal(tc.path, w.Code, tc.code)
		}
	}
	if calls != 3 {
		t.Fatal("unexpected admission", calls)
	}
}

func TestLANActualTLSAndShutdown(t *testing.T) {
	// Loopback is used only in this fixture to test real TLS and both
	// HTTP listeners without configuring a CI host's private interfaces.
	fixture := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	cert := fixture.TLS.Certificates[0]
	fixture.Close()
	local, e := net.Listen("tcp4", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer local.Close()
	raw, e := net.Listen("tcp4", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer raw.Close()
	remote := tls.NewListener(raw, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12, NextProtos: []string{"http/1.1"}})
	c := &lanConfig{token: strings.Repeat("r", 32), allowed: netip.MustParsePrefix("127.0.0.0/8")}
	token := strings.Repeat("l", 32)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serveNetwork(ctx, local, remote, c, authRequiredHandler(token), token) }()
	leaf, e := x509.ParseCertificate(cert.Certificate[0])
	if e != nil {
		t.Fatal(e)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}, Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()
	req, _ := http.NewRequest("GET", "https://"+remote.Addr().String()+"/v3/status", nil)
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, e := client.Do(req)
	if e != nil {
		t.Fatal(e)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	req, _ = http.NewRequest("GET", "https://"+remote.Addr().String()+"/health", nil)
	resp, e = client.Do(req)
	if e != nil {
		t.Fatal(e)
	}
	resp.Body.Close()
	if resp.StatusCode != 401 {
		t.Fatal(resp.StatusCode)
	}
	cancel()
	select {
	case e := <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(7 * time.Second):
		t.Fatal("network shutdown did not finish")
	}
}
