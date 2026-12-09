package historyapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type planReader struct {
	readFunc
	ranges []storage.CoverageRange
	calls  int
}

func (p *planReader) Coverage(_ context.Context, d storage.Dataset, i storage.Interval) ([]storage.CoverageRange, error) {
	p.calls++
	if d.Scope != cfg.Scope || d.Symbol != "AAPL.US" || i != (storage.Interval{Start: 10, End: 50}) {
		panic("incorrect coverage identity")
	}
	return p.ranges, nil
}
func TestSyncPlanDistinguishesUnknownAndRefresh(t *testing.T) {
	p := &planReader{readFunc: func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		t.Fatal("bar read")
		return storage.CacheView{}, nil
	}, ranges: []storage.CoverageRange{
		{Interval: storage.Interval{Start: 10, End: 20}, Status: storage.CoverageVerified, Evidence: "verified"},
		{Interval: storage.Interval{Start: 20, End: 30}, Status: storage.CoverageUnknown, Evidence: "recent", FetchedAt: 99000},
		{Interval: storage.Interval{Start: 30, End: 40}, Status: storage.CoverageUnknown, Evidence: "old", FetchedAt: 1000},
	}}
	h := syncPlanHandler(p, cfg, func() time.Time { return time.UnixMilli(100000) })
	const q = "/v3/sync-plan?symbol=AAPL.US&period=1m&session=regular&adjustment=none&from=10&to=50&max_age_seconds=2"
	w := httptest.NewRecorder()
	h(w, httptest.NewRequest("GET", q, nil))
	var v SyncPlan
	if e := json.Unmarshal(w.Body.Bytes(), &v); e != nil || w.Code != 200 || v.Complete || len(v.Unverified) != 1 || v.Unverified[0] != (storage.Interval{Start: 20, End: 50}) || len(v.RefreshPending) != 1 || v.RefreshPending[0] != (storage.Interval{Start: 30, End: 50}) || p.calls != 1 {
		t.Fatal(v, e, w.Code, p.calls)
	}
	w = httptest.NewRecorder()
	h(w, httptest.NewRequest("GET", q+"&from=11", nil))
	if w.Code != 400 || p.calls != 1 {
		t.Fatal(w.Code, p.calls)
	}
	outer, e := New(p, nil, cfg)
	if e != nil {
		t.Fatal(e)
	}
	w = httptest.NewRecorder()
	outer.ServeHTTP(w, httptest.NewRequest(http.MethodGet, q, nil))
	if w.Code != 401 || p.calls != 1 {
		t.Fatal(w.Code, p.calls)
	}
}
