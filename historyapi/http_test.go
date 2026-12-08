package historyapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var cfg = Config{Token: "synthetic-test-token", Source: "longbridge", Scope: "owner-scope", Basis: "date-v1"}

const query = "/v3/history?symbol=US:AAPL&period=1m&session=regular&adjustment=none&from=10&to=30&limit=2"
const body = `{"symbol":"US:AAPL","period":"1m","session":"regular","adjustment":"none","from":10,"to":30}`

type readFunc func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error)

func (f readFunc) View(c context.Context, d storage.Dataset, i storage.Interval, n int) (storage.CacheView, error) {
	return f(c, d, i, n)
}

type fillFunc func(context.Context, storage.Dataset, storage.Interval) (historysync.Result, error)

func (f fillFunc) Fill(c context.Context, d storage.Dataset, i storage.Interval) (historysync.Result, error) {
	return f(c, d, i)
}
func call(h http.Handler, method, path, body, token string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}
func handler(t *testing.T, r Reader, f Filler) http.Handler {
	t.Helper()
	h, e := New(r, f, cfg)
	if e != nil {
		t.Fatal(e)
	}
	return h
}
func TestReadNeverFillsAndIdentityFixed(t *testing.T) {
	reads, fills := 0, 0
	r := readFunc(func(_ context.Context, d storage.Dataset, i storage.Interval, n int) (storage.CacheView, error) {
		reads++
		if d.Symbol != "AAPL.US" || d.Source != cfg.Source || d.Scope != cfg.Scope || d.Basis != cfg.Basis || i.Start != 10 || i.End != 30 || n != 2 {
			t.Fatalf("%+v %+v %d", d, i, n)
		}
		next := int64(20)
		return storage.CacheView{Bars: []storage.Observation{}, Missing: []storage.Interval{i}, NextFrom: &next}, nil
	})
	f := fillFunc(func(context.Context, storage.Dataset, storage.Interval) (historysync.Result, error) {
		fills++
		return historysync.Result{}, nil
	})
	h := handler(t, r, f)
	w := call(h, "GET", query, "", cfg.Token)
	var v struct {
		Mode    string
		Dataset storage.Dataset
		storage.CacheView
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &v) != nil || v.Mode != "cache_only" || v.Complete || len(v.Missing) != 1 || v.NextFrom == nil || *v.NextFrom != 20 || v.Dataset.Scope != cfg.Scope {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	for _, path := range []string{query + "&scope=other", query + "&symbol=NVDA.US", query + "&bad=%ZZ", strings.Replace(query, "limit=2", "limit=1001", 1), strings.Replace(query, "to=30", "to=9999999999999", 1)} {
		if w = call(h, "GET", path, "", cfg.Token); w.Code != 400 {
			t.Fatalf("%s: %d", path, w.Code)
		}
	}
	if w = call(h, "GET", query, "", ""); w.Code != 401 {
		t.Fatal(w.Code)
	}
	if reads != 1 || fills != 0 {
		t.Fatalf("reads=%d fills=%d", reads, fills)
	}
}
func TestExplicitSyncAndErrorSemantics(t *testing.T) {
	r := readFunc(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		t.Fatal("unexpected read")
		return storage.CacheView{}, nil
	})
	for _, tc := range []struct {
		name        string
		err         error
		status      int
		code, retry string
	}{{"ok", nil, 200, "", ""}, {"partial", historysync.ErrPageBudget, 200, "page_budget_exhausted", ""}, {"rate", &historysync.RateLimitError{RetryAfter: 1500 * time.Millisecond}, 429, "rate_limited", "2"}, {"budget", historysync.ErrSymbolBudget, 429, "symbol_budget_exhausted", ""}, {"cancel", context.DeadlineExceeded, 504, "sync_cancelled", ""}, {"upstream", errors.New("private upstream error"), 502, "sync_failed", ""}} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			h := handler(t, r, fillFunc(func(ctx context.Context, d storage.Dataset, i storage.Interval) (historysync.Result, error) {
				calls++
				if d.Scope != cfg.Scope || d.Symbol != "AAPL.US" || i.Start != 10 || i.End != 30 {
					t.Fatal(d, i)
				}
				if _, ok := ctx.Deadline(); !ok {
					t.Fatal("no timeout")
				}
				return historysync.Result{Pages: 1, Complete: tc.err == nil}, tc.err
			}))
			w := call(h, "POST", "/v3/sync", body, cfg.Token)
			var v struct {
				Pages    int
				Complete bool `json:"coverage_complete"`
				Error    string
			}
			if w.Code != tc.status || json.Unmarshal(w.Body.Bytes(), &v) != nil || v.Pages != 1 || v.Complete != (tc.err == nil) || v.Error != tc.code || w.Header().Get("Retry-After") != tc.retry || strings.Contains(w.Body.String(), "private upstream error") || calls != 1 {
				t.Fatalf("%d %s", w.Code, w.Body)
			}
		})
	}
	h := handler(t, r, nil)
	if w := call(h, "POST", "/v3/sync", body, cfg.Token); w.Code != 501 {
		t.Fatal(w.Code)
	}
	h = handler(t, r, fillFunc(func(context.Context, storage.Dataset, storage.Interval) (historysync.Result, error) {
		t.Fatal("unexpected fill")
		return historysync.Result{}, nil
	}))
	for _, b := range []string{body + "{}", strings.Replace(body, "\"from\":10", "\"scope\":\"other\",\"from\":10", 1), strings.Repeat("x", 5000)} {
		if w := call(h, "POST", "/v3/sync", b, cfg.Token); w.Code != 400 {
			t.Fatal(w.Code)
		}
	}
	if w := call(h, "POST", "/v3/sync?scope=other", body, cfg.Token); w.Code != 400 {
		t.Fatal(w.Code)
	}
	if w := call(h, "POST", "/v3/sync", body, ""); w.Code != 401 {
		t.Fatal(w.Code)
	}
}
