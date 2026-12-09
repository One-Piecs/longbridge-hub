package runtime

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDeploymentStatusContract(t *testing.T) {
	for _, tc := range []struct {
		health, status string
		counter        any
		code           int
	}{
		{"running", "ok", 0, 0}, {"auth_required", "auth_required", 0, 2},
		{"running", "reconcile_required", 0, 2}, {"running", "auth_required", 0, 1},
		{"running", "ok", nil, 1}, {"running", "ok", -1, 1}, {"running", "ok", 1.5, 1},
	} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/health":
				if r.Header.Get("Authorization") != "" {
					t.Error("unexpected health token")
				}
				json.NewEncoder(w).Encode(map[string]any{"status": tc.health})
			case "/v3/status":
				if r.Header.Get("Authorization") != "Bearer synthetic-private-token" {
					t.Error("missing token")
				}
				json.NewEncoder(w).Encode(map[string]any{"status": tc.status, "clients": tc.counter, "desired_symbols": 0, "upstream_symbols": 0, "limit": 0, "epoch": 0})
			default:
				t.Error("unexpected provider route")
				w.WriteHeader(404)
			}
		}))
		var out bytes.Buffer
		code := deploymentStatus(s.Client(), s.URL, "synthetic-private-token", &out)
		s.Close()
		if code != tc.code || strings.Contains(out.String(), "synthetic-private-token") || (code == 1 && out.Len() != 0) {
			t.Fatal(tc, code, out.String())
		}
	}
}
