package runtime

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/longbridge/openapi-go/config"
	protocol "github.com/longbridge/openapi-protocol/go"
	pclient "github.com/longbridge/openapi-protocol/go/client"
)

func TestUpstreamProxyValidation(t *testing.T) {
	for _, tc := range []struct{ a, b, want string }{
		{"", "", ""}, {"127.0.0.1:1080", "", "socks5://127.0.0.1:1080"}, {"socks5h://localhost:1080", "socks5://localhost:1080", "socks5://localhost:1080"}, {"", "http://proxy.test:8080", "http://proxy.test:8080"}, {"", "https://proxy.test:8443", "bad"}, {"", "socks5://user:secret@proxy.test:1080", "socks5://user:secret@proxy.test:1080"},
		{"http://proxy.test:80", "", "bad"}, {"localhost:0", "", "bad"}, {"localhost:1080", "other:1080", "bad"}, {"", "socks5://user:secret@host:1080/path", "bad"}, {"", "socks5://host:1080?x=1", "bad"}, {"", "socks5://host", "bad"},
	} {
		u, e := readUpstreamProxy(func(k string) string {
			if k == "LB_HUB_SOCKS5_PROXY" {
				return tc.a
			}
			return tc.b
		})
		if tc.want == "bad" {
			if e == nil || strings.Contains(e.Error(), "secret") {
				t.Fatal("invalid or leaked proxy", e)
			}
			continue
		}
		if e != nil || (u == nil && tc.want != "") || (u != nil && u.String() != tc.want) {
			t.Fatal("unexpected proxy normalization", e)
		}
	}
}

// A fresh process is mandatory because net/http caches proxy environment.
// Reject the SOCKS request after recording the destination; no provider or
// DNS request is needed. Exercise both the HTTP client and actual SDK dialer.
func TestProxySDKChild(t *testing.T) {
	if os.Getenv("V3_TEST_PROXY_CHILD") != "1" {
		return
	}
	u, e := url.Parse(os.Getenv("V3_TEST_PROXY_URL"))
	if e != nil {
		t.Fatal(e)
	}
	if e = applyUpstreamProxy(u); e != nil {
		t.Fatal(e)
	}
	cfg := &config.Config{}
	if e = configureSDKProxy(cfg, u); e != nil {
		t.Fatal(e)
	}
	r, e := cfg.Client.Get("https://proxy-http.invalid/test")
	if e == nil {
		r.Body.Close()
		t.Fatal("proxy refusal ignored")
	}
	r, e = http.DefaultClient.Get("https://proxy-oauth.invalid/token")
	if e == nil {
		r.Body.Close()
		t.Fatal("OAuth proxy refusal ignored")
	}
	dialer, ok := pclient.GetDialer("wss")
	if !ok {
		t.Fatal("missing SDK websocket dialer")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	dest, _ := url.Parse("wss://proxy-ws.invalid/v2")
	conn, e := dialer(ctx, &protocol.DefaultLogger{}, dest, &protocol.Handshake{Version: 1}, &pclient.DialOptions{Timeout: 2 * time.Second})
	if e == nil {
		conn.Close(nil)
		t.Fatal("websocket proxy refusal ignored")
	}
	if e = configureSDKProxy(&config.Config{QuoteUrl: "tcp://proxy-ws.invalid:443"}, u); e == nil {
		t.Fatal("raw TCP proxy bypass accepted")
	}
	if e = configureSDKProxy(&config.Config{QuoteUrl: "wss://localhost:443"}, u); e == nil {
		t.Fatal("loopback proxy bypass accepted")
	}
}
func TestProxySDKTransport(t *testing.T) {
	ln, e := net.Listen("tcp4", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer ln.Close()
	seen := make(chan string, 3)
	go func() {
		for i := 0; i < 3; i++ {
			c, e := ln.Accept()
			if e != nil {
				return
			}
			func() {
				defer c.Close()
				c.SetDeadline(time.Now().Add(5 * time.Second))
				h := make([]byte, 2)
				if _, e := io.ReadFull(c, h); e != nil || h[0] != 5 {
					return
				}
				if _, e := io.ReadFull(c, make([]byte, int(h[1]))); e != nil {
					return
				}
				if _, e := c.Write([]byte{5, 0}); e != nil {
					return
				}
				req := make([]byte, 5)
				if _, e := io.ReadFull(c, req); e != nil || req[0] != 5 || req[1] != 1 || req[3] != 3 {
					return
				}
				name := make([]byte, int(req[4]))
				if _, e := io.ReadFull(c, name); e != nil {
					return
				}
				port := make([]byte, 2)
				if _, e := io.ReadFull(c, port); e != nil || binary.BigEndian.Uint16(port) != 443 {
					return
				}
				seen <- string(name)
				c.Write([]byte{5, 2, 0, 1, 0, 0, 0, 0, 0, 0})
			}()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProxySDKChild$")
	cmd.Env = append(os.Environ(), "V3_TEST_PROXY_CHILD=1", "V3_TEST_PROXY_URL=socks5://"+ln.Addr().String(), "NO_PROXY=*", "no_proxy=*")
	if out, e := cmd.CombinedOutput(); e != nil {
		t.Fatal(e, string(out))
	}
	for _, want := range []string{"proxy-http.invalid", "proxy-oauth.invalid", "proxy-ws.invalid"} {
		select {
		case got := <-seen:
			if got != want {
				t.Fatal(got, want)
			}
		default:
			t.Fatal("missing proxy observation", want)
		}
	}
}

func TestHTTPConnectSDKTransport(t *testing.T) {
	ln, e := net.Listen("tcp4", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer ln.Close()
	seen := make(chan string, 3)
	go func() {
		for i := 0; i < 3; i++ {
			c, e := ln.Accept()
			if e != nil {
				return
			}
			func() {
				defer c.Close()
				c.SetDeadline(time.Now().Add(5 * time.Second))
				req, e := http.ReadRequest(bufio.NewReader(c))
				if e != nil {
					return
				}
				if req.Body != nil {
					req.Body.Close()
				}
				if req.Method != "CONNECT" {
					return
				}
				seen <- req.Host
				io.WriteString(c, "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
			}()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProxySDKChild$")
	cmd.Env = append(os.Environ(), "V3_TEST_PROXY_CHILD=1", "V3_TEST_PROXY_URL=http://"+ln.Addr().String(), "NO_PROXY=*", "no_proxy=*")
	if out, e := cmd.CombinedOutput(); e != nil {
		t.Fatal(e, string(out))
	}
	for _, want := range []string{"proxy-http.invalid:443", "proxy-oauth.invalid:443", "proxy-ws.invalid:443"} {
		select {
		case got := <-seen:
			if got != want {
				t.Fatal(got, want)
			}
		default:
			t.Fatal("missing CONNECT proxy observation", want)
		}
	}
}
