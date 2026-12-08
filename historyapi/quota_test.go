package historyapi

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"testing"
)

func TestQuotaReadOnlyAndScope(t *testing.T) {
	r := readFunc(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		t.Fatal("unexpected history read")
		return storage.CacheView{}, nil
	})
	calls := 0
	h, err := NewWithQuota(r, nil, cfg, func(context.Context) (storage.BudgetView, error) {
		calls++
		return storage.BudgetView{Scope: cfg.Scope, RequestsRemaining: 6}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path, token string
		code        int
	}{{"/v3/quota", "", 401}, {"/v3/quota?scope=other", cfg.Token, 400}, {"/v3/quota", cfg.Token, 200}} {
		w := call(h, "GET", tc.path, "", tc.token)
		if w.Code != tc.code {
			t.Fatal(w.Code, w.Body)
		}
		if w.Code == 200 {
			var v struct {
				Mode string
				storage.BudgetView
			}
			if json.Unmarshal(w.Body.Bytes(), &v) != nil || v.Mode != "local_safety_budget" || v.RequestsRemaining != 6 {
				t.Fatal(w.Body)
			}
		}
	}
	if calls != 1 {
		t.Fatal(calls)
	}
	h, _ = NewWithQuota(r, nil, cfg, func(context.Context) (storage.BudgetView, error) {
		return storage.BudgetView{}, errors.New("private error")
	})
	if w := call(h, "GET", "/v3/quota", "", cfg.Token); w.Code != 503 || w.Body.String() != "{\"error\":\"quota_unavailable\"}\n" {
		t.Fatal(w.Code, w.Body)
	}
	if w := call(handler(t, r, nil), "GET", "/v3/quota", "", cfg.Token); w.Code != 501 {
		t.Fatal(w.Code)
	}
}
