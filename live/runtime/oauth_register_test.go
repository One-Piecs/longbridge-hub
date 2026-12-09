package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
)

func TestOAuthRegistrationContract(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != "POST" || r.URL.Path != "/oauth2/register" || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Authorization") != "" {
			t.Error("unexpected registration request")
		}
		var v map[string]any
		if json.NewDecoder(r.Body).Decode(&v) != nil {
			t.Error("bad payload")
		}
		if v["client_name"] != "longbridge-hub-v3" || v["token_endpoint_auth_method"] != "none" ||
			!reflect.DeepEqual(v["redirect_uris"], []any{"http://localhost:60355/callback"}) ||
			!reflect.DeepEqual(v["grant_types"], []any{"authorization_code", "refresh_token"}) ||
			!reflect.DeepEqual(v["response_types"], []any{"code"}) {
			t.Error("unexpected client settings", v)
		}
		fmt.Fprint(w, `{"client_id":"fixture-v3-client","registration_access_token":"never-output-this"}`)
	}))
	defer server.Close()
	id, err := registerClient(context.Background(), server.Client(), server.URL+"/oauth2/register")
	if err != nil || id != "fixture-v3-client" || calls.Load() != 1 {
		t.Fatal(id, err, calls.Load())
	}
	for _, fixture := range []struct {
		status int
		body   string
	}{
		{400, "never-output-this"}, {200, `{"client_id":"../bad"}`}, {200, strings.Repeat("x", 65537)},
	} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(fixture.status)
			fmt.Fprint(w, fixture.body)
		}))
		_, err = registerClient(context.Background(), s.Client(), s.URL)
		s.Close()
		if err == nil || strings.Contains(err.Error(), "never-output-this") {
			t.Fatal("invalid or leaked registration result", err)
		}
	}
}

func TestEnsureManagedClient(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	parent := t.TempDir()
	path := filepath.Join(parent, "hub.env")
	dir := filepath.Join(parent, "data")
	original := "# preserve comment\r\nLB_CLIENT_ID=\r\nLB_HUB_TOKEN=fixture-token-123456\r\nLB_HUB_DATA=" + dir + "\r\n"
	write := func(s string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
	}
	read := func() string {
		t.Helper()
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	write(original)
	calls := 0
	register := func(context.Context) (string, error) { calls++; return "fixture-v3-client", nil }
	if runtime.GOOS != "windows" {
		if err := os.Chmod(parent, 0755); err != nil {
			t.Fatal(err)
		}
		if _, err := ensureManagedClient(context.Background(), path, dir, register); err == nil || calls != 0 {
			t.Fatal("nonprivate directory admitted")
		}
		if err := os.Chmod(parent, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ensureManagedClient(context.Background(), path, dir, func(context.Context) (string, error) { return "", fmt.Errorf("failure") }); err == nil || read() != original {
		t.Fatal("failed registration modified config")
	}
	id, err := ensureManagedClient(context.Background(), path, dir, register)
	if err != nil || id != "fixture-v3-client" || calls != 1 {
		t.Fatal(id, err, calls)
	}
	expected := strings.Replace(original, "LB_CLIENT_ID=", "LB_CLIENT_ID=fixture-v3-client", 1)
	if read() != expected {
		t.Fatal("config bytes not preserved")
	}
	if runtime.GOOS != "windows" {
		st, _ := os.Stat(path)
		if st.Mode().Perm() != 0600 {
			t.Fatal("config permissions")
		}
	}
	if _, err = ensureManagedClient(context.Background(), path, dir, register); err != nil || calls != 1 {
		t.Fatal("client not reused", err, calls)
	}
	write(original)
	if _, err = ensureManagedClient(context.Background(), path, dir, func(context.Context) (string, error) {
		write(original + "# concurrently edited\r\n")
		return "other-client", nil
	}); err == nil || read() != original+"# concurrently edited\r\n" {
		t.Fatal("concurrent edit overwritten")
	}
	write(original)
	if _, err = ensureManagedClient(context.Background(), path, dir+"-other", register); err == nil || calls != 1 {
		t.Fatal("changed data dir accepted")
	}
	cache := filepath.Join(home, ".longbridge", "openapi", "tokens")
	if err = os.MkdirAll(cache, 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(cache, "fixture-v3-client"), []byte("sentinel"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = ensureManagedClient(context.Background(), path, dir, register); err == nil || read() != original {
		t.Fatal("existing cache reused")
	}
}
