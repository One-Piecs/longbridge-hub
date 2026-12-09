package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
)

// Actual handler transcript, not a hand-maintained approximation of JSON.
// Provider operations use only the synthetic profile fixture.
func TestOpenBarPermissionWireContract(t *testing.T) {
	const token = "fixture-permission-wire-token"
	now := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	p := rawPermissions(fixtureRawProfile(), now)
	p.RefreshSupported = true
	calls := 0
	s := entitlement.New(p, func(context.Context) (entitlement.Snapshot, error) {
		calls++
		return rawPermissions(fixtureRawProfile(), time.Now()), nil
	})
	active := withPermissionService(authRequiredHandler(token), token, "running", s)
	inactive := withPermissionHealth(authRequiredHandler(token), token, "auth_required", unknownPermissions("auth_required"))
	stock := withPermissionHealth(authRequiredHandler(token), token, "running", unknownPermissions("unknown"))
	call := func(handler http.Handler, method, path string, code int) json.RawMessage {
		r := httptest.NewRequest(method, path, nil)
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != code || !json.Valid(w.Body.Bytes()) || strings.Contains(w.Body.String(), token) || strings.Contains(w.Body.String(), "987654321") {
			t.Fatal(method, path, w.Code, w.Body.String())
		}
		return json.RawMessage(append([]byte(nil), w.Body.Bytes()...))
	}
	result := map[string]json.RawMessage{
		"startup":       call(active, "GET", "/health?permissions=1", 200),
		"auth_required": call(inactive, "GET", "/health?permissions=1", 200),
		"unknown":       call(stock, "GET", "/health?permissions=1", 200),
	}
	if calls != 0 {
		t.Fatal("read touched provider")
	}
	result["refresh"] = call(active, "POST", "/v3/permissions/refresh", 200)
	result["cached"] = call(active, "GET", "/health?permissions=1", 200)
	result["rate_limited"] = call(active, "POST", "/v3/permissions/refresh", 429)
	if calls != 1 {
		t.Fatal("unexpected refresh attempts", calls)
	}
	if out := os.Getenv("HUB_SYNTHETIC_PERMISSION_OUT"); out != "" {
		raw, e := json.Marshal(result)
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(out, raw, 0600); e != nil {
			t.Fatal(e)
		}
	}
}
