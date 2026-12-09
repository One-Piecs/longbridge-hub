package historyapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestCapabilitiesNoProviderOrStorageIO(t *testing.T) {
	r := readFunc(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		t.Fatal("unexpected storage read")
		return storage.CacheView{}, nil
	})
	h, e := New(r, nil, cfg)
	if e != nil {
		t.Fatal(e)
	}
	call := func(path, token string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}
	if w := call("/health", ""); w.Code != 200 {
		t.Fatal(w.Code)
	}
	if w := call("/v3/capabilities", "bad"); w.Code != 401 {
		t.Fatal(w.Code)
	}
	if w := call("/v3/capabilities?extra=1", cfg.Token); w.Code != 400 {
		t.Fatal(w.Code)
	}
	w := call("/v3/capabilities", cfg.Token)
	var v Capabilities
	if e = json.Unmarshal(w.Body.Bytes(), &v); e != nil || w.Code != 200 || v.Protocol != 3 || v.Mode != "cache_only" || !v.Snapshot || v.Factors || v.ExplicitSync || v.LocalQuota || v.ProviderStatus != "unknown" || v.NativeMaxDays != 730 {
		t.Fatal(v, e, w.Code)
	}
	var fields map[string]json.RawMessage
	if e = json.Unmarshal(w.Body.Bytes(), &fields); e != nil {
		t.Fatal(e)
	}
	if strings.Contains(w.Body.String(), cfg.Token) || strings.Contains(w.Body.String(), cfg.Scope) || fields["scope"] != nil || fields["token"] != nil {
		t.Fatal("private configuration leaked")
	}
	if !v.SyncScopeGuard {
		t.Fatal("scope guard capability missing")
	}
	w = httptest.NewRecorder()
	capabilityHandler(cfg, true, true, true)(w, httptest.NewRequest("GET", "/v3/capabilities", nil))
	if e = json.Unmarshal(w.Body.Bytes(), &v); e != nil || v.Mode != "explicit_sync" || !v.Factors || !v.ExplicitSync || !v.LocalQuota {
		t.Fatal(v, e)
	}
}
