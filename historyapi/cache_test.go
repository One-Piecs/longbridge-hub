package historyapi

import (
	"context"
	"encoding/json"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"testing"
)

type cacheFixture struct{ readFunc }

func (cacheFixture) ViewCacheStats() storage.ViewCacheStats {
	return storage.ViewCacheStats{Hits: 2, Misses: 1, MaxEntries: 128}
}
func TestCacheDiagnostics(t *testing.T) {
	r := cacheFixture{readFunc(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		t.Fatal("unexpected history read")
		return storage.CacheView{}, nil
	})}
	h := handler(t, r, nil)
	if w := call(h, "GET", "/v3/cache", "", ""); w.Code != 401 {
		t.Fatal(w.Code)
	}
	if w := call(h, "GET", "/v3/cache?scope=other", "", cfg.Token); w.Code != 400 {
		t.Fatal(w.Code)
	}
	w := call(h, "GET", "/v3/cache", "", cfg.Token)
	var v storage.ViewCacheStats
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &v) != nil || v.Hits != 2 || v.Misses != 1 {
		t.Fatal(w.Code, w.Body)
	}
	if w := call(handler(t, r.readFunc, nil), "GET", "/v3/cache", "", cfg.Token); w.Code != 501 {
		t.Fatal(w.Code)
	}
}
