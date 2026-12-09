package runtime

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestCachedOAuthOnlyValidPrivateUnexpired(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	dir := filepath.Join(home, ".longbridge", "openapi", "tokens")
	if e := os.MkdirAll(dir, 0700); e != nil {
		t.Fatal(e)
	}
	now := time.Now()
	id := "fixture-client"
	path := filepath.Join(dir, id)
	write := func(at int64) {
		b, _ := json.Marshal(map[string]any{"access_token": "synthetic-not-real", "expires_at": at})
		if e := os.WriteFile(path, b, 0600); e != nil {
			t.Fatal(e)
		}
	}
	if _, e := loadCachedOAuth(id, now); e != errAuthRequired {
		t.Fatal(e)
	}
	write(now.Unix() - 1)
	if _, e := loadCachedOAuth(id, now); e != errAuthRequired {
		t.Fatal(e)
	}
	write(now.Unix() + 7200)
	if o, e := loadCachedOAuth(id, now); e != nil || o.ClientID() != id {
		t.Fatal(e)
	}
	for _, bad := range []string{"", "../fixture-client", "a/b", "..", "a\\b"} {
		if _, e := loadCachedOAuth(bad, now); e != errAuthRequired {
			t.Fatal(bad, e)
		}
	}
	if runtime.GOOS != "windows" {
		if e := os.Chmod(path, 0644); e != nil {
			t.Fatal(e)
		}
		if cachedOAuthUsable(home, id, now) {
			t.Fatal("public cache admitted")
		}
	}
}
func TestAuthRequiredRoutesFailClosed(t *testing.T) {
	h := authRequiredHandler("synthetic-token-123")
	for _, v := range []struct {
		method, path, token string
		code                int
		body                string
	}{
		{"GET", "/health", "", 200, "auth_required"},
		{"GET", "/v3/status", "", 401, "unauthorized"},
		{"GET", "/v3/status", "synthetic-token-123", 200, "auth_required"},
		{"GET", "/v3/quote?symbol=AAPL.US", "synthetic-token-123", 503, "auth_required"},
		{"POST", "/v3/sync", "synthetic-token-123", 503, "auth_required"},
		{"GET", "/v3/events?symbol=AAPL.US", "synthetic-token-123", 503, "auth_required"},
		{"GET", "/v3/deployment-capabilities", "synthetic-token-123", 503, "auth_required"},
		{"POST", "/health", "", 405, "method_not_allowed"},
	} {
		q := httptest.NewRequest(v.method, v.path, nil)
		if v.token != "" {
			q.Header.Set("Authorization", "Bearer "+v.token)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, q)
		if w.Code != v.code || !strings.Contains(w.Body.String(), v.body) || strings.Contains(w.Body.String(), "synthetic-token") {
			t.Fatal(v, w.Code, w.Body.String())
		}
	}
}
func TestLiveMissingAuthStartsWithoutDatabase(t *testing.T) {
	ln, e := net.Listen("tcp4", "127.0.0.1:44131")
	if e != nil {
		t.Skip("fixed port unavailable")
	}
	ln.Close()
	dir := t.TempDir()
	t.Setenv("LB_HUB_DATA", dir)
	t.Setenv("LB_CLIENT_ID", "")
	t.Setenv("LB_HUB_TOKEN", "synthetic-token-123")
	t.Setenv("LB_HUB_PERSIST", "1")
	t.Setenv("LB_HUB_PERSIST_ALLOWED", "1")
	t.Setenv("LB_HUB_DATA_SCOPE", "fixture")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runContext(ctx) }()
	c := &http.Client{Timeout: 200 * time.Millisecond, Transport: &http.Transport{Proxy: nil}}
	defer c.CloseIdleConnections()
	for {
		r, e := c.Get("http://127.0.0.1:44131/health")
		if e == nil {
			b, _ := io.ReadAll(r.Body)
			r.Body.Close()
			if r.StatusCode != 200 || !strings.Contains(string(b), "auth_required") {
				t.Fatal(r.StatusCode, string(b))
			}
			break
		}
		select {
		case e := <-done:
			t.Fatal("service stopped", e)
		case <-ctx.Done():
			t.Fatal("no health", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if _, e = os.Stat(filepath.Join(dir, "market.db")); !os.IsNotExist(e) {
		t.Fatal("unauthorized database opened", e)
	}
	cancel()
	select {
	case e := <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("shutdown blocked")
	}
}

func TestExplicitAuthConfigDoesNotInheritEnvironment(t *testing.T) {
	t.Setenv("LB_CLIENT_ID", "inherited-client")
	t.Setenv("LB_HUB_DATA", filepath.Join(t.TempDir(), "inherited"))
	dir := filepath.Join(t.TempDir(), "managed")
	path := filepath.Join(t.TempDir(), "hub.env")
	write := func(id string) {
		t.Helper()
		if e := os.WriteFile(path, []byte("LB_CLIENT_ID="+id+"\nLB_HUB_TOKEN=synthetic-token-123\nLB_HUB_DATA="+dir+"\n"), 0600); e != nil {
			t.Fatal(e)
		}
	}
	write("managed-client")
	id, got, e := authSettings(path)
	if e != nil || id != "managed-client" || got != dir {
		t.Fatal(id, got, e)
	}
	write("")
	if _, _, e = authSettings(path); e == nil {
		t.Fatal("inherited client used")
	}
	if _, e = loadManagedConfig(path); e != nil {
		t.Fatal("managed degraded configuration rejected", e)
	}
	w := httptest.NewRecorder()
	if e = runManaged(path, true, w); e != nil || !strings.Contains(w.Body.String(), `"client_id_configured":false`) {
		t.Fatal(e, w.Body.String())
	}
	if _, e = os.Stat(dir); !os.IsNotExist(e) {
		t.Fatal("doctor created data", e)
	}
}
