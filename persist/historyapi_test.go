package persist

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestHistoryHTTPDurableOfflineRead(t *testing.T) {
	s, path := openStore(t)
	calls := 0
	src := syncFixture(func(_ context.Context, d storage.Dataset, i storage.Interval, _ int) (historysync.Page, error) {
		calls++
		return historysync.Page{Dataset: d, Coverage: storage.CoverageRange{Interval: i, Status: storage.CoverageUnknown, Evidence: "synthetic unverified history"}, Bars: []storage.Observation{obs(10, "11", 100), obs(20, "12", 100)}}, nil
	})
	guard, err := historysync.NewGuardedSource(src, historysync.GuardConfig{Scope: testDataset.Scope, MaxRequests: 1, Window: time.Minute, MaxSymbols: 1})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := historysync.New(s, guard, historysync.Config{PageSize: 10, MaxPages: 2, MaxPending: 2})
	if err != nil {
		t.Fatal(err)
	}
	cfg := historyapi.Config{Token: "synthetic-test-token", Source: testDataset.Source, Scope: testDataset.Scope, Basis: testDataset.Basis}
	h, err := historyapi.New(s, engine, cfg)
	if err != nil {
		t.Fatal(err)
	}
	get := "/v3/history?symbol=AAPL.US&period=1m&session=regular&adjustment=none&from=10&to=30&limit=1"
	call := func(h http.Handler, m, p, b string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(m, p, strings.NewReader(b))
		r.Header.Set("Authorization", "Bearer "+cfg.Token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	read := func(h http.Handler, p string) storage.CacheView {
		t.Helper()
		w := call(h, "GET", p, "")
		var v storage.CacheView
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &v) != nil {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
		return v
	}
	if v := read(h, get); len(v.Bars) != 0 || v.Complete || calls != 0 {
		t.Fatalf("%+v calls=%d", v, calls)
	}
	b := `{"symbol":"AAPL.US","period":"1m","session":"regular","adjustment":"none","from":10,"to":30}`
	if w := call(h, "POST", "/v3/sync", b); w.Code != 200 || calls != 1 {
		t.Fatalf("%d %s calls=%d", w.Code, w.Body, calls)
	}
	if v := read(h, get); len(v.Bars) != 1 || v.Bars[0].Bar.OpenAt != 10 || v.Complete || v.NextFrom == nil || *v.NextFrom != 20 || calls != 1 {
		t.Fatalf("%+v calls=%d", v, calls)
	}
	if w := call(h, "POST", "/v3/sync", b); w.Code != 429 || calls != 1 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	h, err = historyapi.New(s2, nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if v := read(h, strings.Replace(get, "from=10", "from=20", 1)); len(v.Bars) != 1 || v.Bars[0].Bar.OpenAt != 20 || v.Complete || v.NextFrom != nil || calls != 1 {
		t.Fatalf("%+v", v)
	}
	if w := call(h, "POST", "/v3/sync", b); w.Code != 501 {
		t.Fatal(w.Code)
	}
}
