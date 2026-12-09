package historyapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type syncContractFiller struct {
	calls int
	rate  bool
}

func (f *syncContractFiller) Fill(context.Context, storage.Dataset, storage.Interval) (historysync.Result, error) {
	panic("priority required")
}
func (f *syncContractFiller) FillWithPriority(_ context.Context, d storage.Dataset, i storage.Interval, age time.Duration, p historysync.Priority) (historysync.Result, error) {
	f.calls++
	if d.Symbol != "AAPL.US" || d.Scope != cfg.Scope || d.Period != "1m" || d.Session != "regular" || d.Adjustment != "none" || i.Start != 60000 || i.End != 180000 || age != 5*time.Minute || p != historysync.PriorityInteractive {
		panic("incorrect sync request")
	}
	if f.rate {
		return historysync.Result{Pages: 1}, &historysync.RateLimitError{RetryAfter: 1500 * time.Millisecond}
	}
	return historysync.Result{Pages: 1, Missing: []storage.Interval{i}, RefreshPending: []storage.Interval{}}, historysync.ErrPageBudget
}

func TestOpenBarSyncWireContract(t *testing.T) {
	r := readFunc(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		t.Fatal("unexpected cache read")
		return storage.CacheView{}, nil
	})
	f := &syncContractFiller{}
	h, e := NewWithQuota(r, f, cfg, func(context.Context) (storage.BudgetView, error) {
		t.Fatal("unexpected quota read")
		return storage.BudgetView{}, nil
	})
	if e != nil {
		t.Fatal(e)
	}
	const body = `{"symbol":"AAPL.US","period":"1m","session":"regular","adjustment":"none","from":60000,"to":180000,"max_age_seconds":300,"priority":"interactive"}`
	call := func(method, path, body string, scopes ...string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+cfg.Token)
		for _, s := range scopes {
			req.Header.Add("X-Hub-Expected-Scope", s)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}
	for _, scopes := range [][]string{{"wrong"}, {""}, {cfg.Scope, cfg.Scope}} {
		w := call(http.MethodPost, "/v3/sync", body, scopes...)
		if w.Code != 409 || f.calls != 0 {
			t.Fatal(w.Code, f.calls)
		}
	}
	caps := call("GET", "/v3/capabilities", "")
	if caps.Code != 200 {
		t.Fatal(caps.Code)
	}
	partial := call("POST", "/v3/sync", body, cfg.Scope)
	if partial.Code != 200 || f.calls != 1 {
		t.Fatal(partial.Code, f.calls)
	}
	f.rate = true
	rate := call("POST", "/v3/sync", body, cfg.Scope)
	if rate.Code != 429 || rate.Header().Get("Retry-After") != "2" || f.calls != 2 {
		t.Fatal(rate.Code, f.calls)
	}
	if path := os.Getenv("HUB_SYNTHETIC_SYNC_OUT"); path != "" {
		raw, e := json.Marshal(struct{ Capabilities, Partial, Rate, RetryAfter string }{caps.Body.String(), partial.Body.String(), rate.Body.String(), rate.Header().Get("Retry-After")})
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(path, raw, 0600); e != nil {
			t.Fatal(e)
		}
	}
}
