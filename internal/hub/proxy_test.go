package hub

import (
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/oauth2"
)

func TestLoadConfigUpstreamProxy(t *testing.T) {
	cases := []struct {
		name    string
		env     map[string]string
		want    string
		wantErr bool
	}{
		{
			name: "empty",
			env:  map[string]string{},
			want: "",
		},
		{
			name: "socks5h explicit normalized to socks5",
			env:  map[string]string{"LB_HUB_SOCKS5_PROXY": "socks5h://127.0.0.1:1080"},
			want: "socks5://127.0.0.1:1080",
		},
		{
			name: "socks5 with credentials",
			env:  map[string]string{"LB_HUB_SOCKS5_PROXY": "SOCKS5://alice:secret@100.64.0.2:1080"},
			want: "socks5://alice:secret@100.64.0.2:1080",
		},
		{
			name: "bare host port defaults to socks5",
			env:  map[string]string{"LB_HUB_SOCKS5_PROXY": "127.0.0.1:1080"},
			want: "socks5://127.0.0.1:1080",
		},
		{
			name: "fallback to LB_HUB_UPSTREAM_PROXY",
			env:  map[string]string{"LB_HUB_UPSTREAM_PROXY": "socks5h://10.0.0.1:1080"},
			want: "socks5://10.0.0.1:1080",
		},
		{
			name: "primary overrides fallback",
			env: map[string]string{
				"LB_HUB_SOCKS5_PROXY":   "socks5h://10.0.0.2:1080",
				"LB_HUB_UPSTREAM_PROXY": "socks5h://10.0.0.1:1080",
			},
			want: "socks5://10.0.0.2:1080",
		},
		{
			name:    "unsupported scheme",
			env:     map[string]string{"LB_HUB_SOCKS5_PROXY": "ftp://127.0.0.1:1080"},
			wantErr: true,
		},
		{
			name:    "missing host",
			env:     map[string]string{"LB_HUB_SOCKS5_PROXY": "socks5h://"},
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := LoadConfig(func(k string) string { return tc.env[k] })
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil (UpstreamProxy=%q)", cfg.UpstreamProxy)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadConfig failed: %v", err)
			}
			if cfg.UpstreamProxy != tc.want {
				t.Fatalf("got UpstreamProxy=%q, want %q", cfg.UpstreamProxy, tc.want)
			}
		})
	}
}

func TestLoadConfigRegion(t *testing.T) {
	cfg, err := LoadConfig(func(k string) string {
		if k == "LB_HUB_REGION" {
			return "CN"
		}
		return ""
	})
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}
	if cfg.Region != "cn" {
		t.Fatalf("got Region=%q, want cn", cfg.Region)
	}

	if _, err := LoadConfig(func(k string) string {
		if k == "LB_HUB_REGION" {
			return "mars"
		}
		return ""
	}); err == nil {
		t.Fatalf("expected error for invalid LB_HUB_REGION")
	}
}

func TestRedactProxyURL(t *testing.T) {
	got := RedactProxyURL("socks5h://alice:supersecret@100.64.0.2:1080")
	if strings.Contains(got, "supersecret") {
		t.Fatalf("expected password redacted, got %q", got)
	}
	if !strings.Contains(got, "100.64.0.2:1080") {
		t.Fatalf("expected host preserved, got %q", got)
	}
}

func TestWithOAuthHTTPClient(t *testing.T) {
	ctx := WithOAuthHTTPClient(t.Context(), "socks5://127.0.0.1:1080")
	cli, ok := ctx.Value(oauth2.HTTPClient).(*http.Client)
	if !ok || cli == nil {
		t.Fatalf("expected *http.Client in context")
	}
	tr, ok := cli.Transport.(*http.Transport)
	if !ok || tr.Proxy == nil {
		t.Fatalf("expected *http.Transport with Proxy configured")
	}
	req, _ := http.NewRequest(http.MethodGet, "https://openapi.longbridge.com/oauth2/token", nil)
	proxyURL, err := tr.Proxy(req)
	if err != nil || proxyURL == nil || proxyURL.String() != "socks5://127.0.0.1:1080" {
		t.Fatalf("unexpected proxy resolution: url=%v err=%v", proxyURL, err)
	}
}

func TestNewUpstreamHTTPClientRoutesThroughSOCKS5(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok-via-socks5"))
	}))
	defer target.Close()

	var proxiedCount atomic.Int32
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go handleMinimalSOCKS5(conn, &proxiedCount)
		}
	}()

	cli, err := NewUpstreamHTTPClient("socks5://"+ln.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatalf("NewUpstreamHTTPClient: %v", err)
	}

	resp, err := cli.Get(target.URL)
	if err != nil {
		t.Fatalf("GET via SOCKS5: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if string(body) != "ok-via-socks5" {
		t.Fatalf("unexpected body %q", string(body))
	}
	if proxiedCount.Load() != 1 {
		t.Fatalf("expected 1 SOCKS5 connection, got %d", proxiedCount.Load())
	}
}

func handleMinimalSOCKS5(clientConn net.Conn, counter *atomic.Int32) {
	defer clientConn.Close()

	// Greeting: VER, NMETHODS, METHODS...
	hdr := make([]byte, 2)
	if _, err := io.ReadFull(clientConn, hdr); err != nil || hdr[0] != 0x05 {
		return
	}
	methods := make([]byte, hdr[1])
	if _, err := io.ReadFull(clientConn, methods); err != nil {
		return
	}
	// No authentication required (0x00).
	if _, err := clientConn.Write([]byte{0x05, 0x00}); err != nil {
		return
	}

	// Request: VER, CMD, RSV, ATYP
	req := make([]byte, 4)
	if _, err := io.ReadFull(clientConn, req); err != nil || req[0] != 0x05 || req[1] != 0x01 {
		return
	}
	var host string
	switch req[3] {
	case 0x01: // IPv4
		addr := make([]byte, 4)
		if _, err := io.ReadFull(clientConn, addr); err != nil {
			return
		}
		host = net.IP(addr).String()
	case 0x03: // Domain
		var lenBuf [1]byte
		if _, err := io.ReadFull(clientConn, lenBuf[:]); err != nil {
			return
		}
		domain := make([]byte, lenBuf[0])
		if _, err := io.ReadFull(clientConn, domain); err != nil {
			return
		}
		host = string(domain)
	case 0x04: // IPv6
		addr := make([]byte, 16)
		if _, err := io.ReadFull(clientConn, addr); err != nil {
			return
		}
		host = net.IP(addr).String()
	default:
		return
	}
	var portBuf [2]byte
	if _, err := io.ReadFull(clientConn, portBuf[:]); err != nil {
		return
	}
	port := binary.BigEndian.Uint16(portBuf[:])
	targetAddr := net.JoinHostPort(host, strconv.Itoa(int(port)))

	upstreamConn, err := net.DialTimeout("tcp", targetAddr, 3*time.Second)
	if err != nil {
		_, _ = clientConn.Write([]byte{0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return
	}
	defer upstreamConn.Close()

	counter.Add(1)
	if _, err := clientConn.Write([]byte{0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0}); err != nil {
		return
	}

	errCh := make(chan error, 2)
	go func() {
		_, err := io.Copy(upstreamConn, clientConn)
		errCh <- err
	}()
	go func() {
		_, err := io.Copy(clientConn, upstreamConn)
		errCh <- err
	}()
	<-errCh
}
