package runtime

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestEmbeddedHTTPClientIsolation(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != "CONNECT" || r.Host != "embedded-http.invalid:443" {
			t.Error("unexpected proxy destination")
		}
		w.WriteHeader(403)
	}))
	defer s.Close()
	t.Setenv("HTTPS_PROXY", s.URL)
	t.Setenv("NO_PROXY", "*")
	hostClient, hostTransport := http.DefaultClient, http.DefaultTransport
	direct, e := embeddedHTTPClient("")
	if e != nil {
		t.Fatal(e)
	}
	defer direct.CloseIdleConnections()
	if direct.Transport.(*http.Transport).Proxy != nil {
		t.Fatal("direct mode inherited host proxy")
	}
	explicit, e := embeddedHTTPClient(s.URL)
	if e != nil {
		t.Fatal(e)
	}
	defer explicit.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", "https://embedded-http.invalid", nil)
	if resp, e := explicit.Do(req); e == nil {
		resp.Body.Close()
		t.Fatal("refused CONNECT accepted")
	}
	if calls.Load() != 1 || http.DefaultClient != hostClient || http.DefaultTransport != hostTransport {
		t.Fatal("host globals changed or proxy bypassed")
	}
	if _, e = embeddedHTTPClient("ftp://invalid:1"); e == nil {
		t.Fatal("invalid proxy admitted")
	}
}
