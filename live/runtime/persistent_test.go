package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func persistenceEnv() map[string]string {
	return map[string]string{
		"LB_HUB_PERSIST": "1", "LB_HUB_PERSIST_ALLOWED": "1",
		"LB_HUB_DATA_SCOPE": "synthetic-test", "LB_HUB_HISTORY_REQUESTS": "1",
		"LB_HUB_HISTORY_SYMBOLS": "1", "LB_HUB_HISTORY_WINDOW": "24h",
	}
}

func TestPersistenceConfigOptIn(t *testing.T) {
	const token = "synthetic-test-token"
	empty, err := readPersistenceConfig(func(string) string { return "" }, token)
	if err != nil || empty.enabled {
		t.Fatalf("%+v %v", empty, err)
	}
	for _, k := range []string{"LB_HUB_PERSIST_ALLOWED", "LB_HUB_DATA_SCOPE"} {
		env := persistenceEnv()
		delete(env, k)
		if _, err := readPersistenceConfig(func(k string) string { return env[k] }, token); err == nil {
			t.Fatalf("accepted missing %s", k)
		}
	}
	env := persistenceEnv()
	if _, err := readPersistenceConfig(func(k string) string { return env[k] }, "short"); err == nil {
		t.Fatal("accepted short token")
	}
	c, err := readPersistenceConfig(func(k string) string { return env[k] }, token)
	if err != nil || !c.enabled || c.guard.Scope != c.api.Scope || c.api.Basis != historyBasis {
		t.Fatalf("%+v %v", c, err)
	}
}

type bootstrapSource func(context.Context, storage.Dataset, storage.Interval, int) (historysync.Page, error)

func (f bootstrapSource) FetchPage(c context.Context, d storage.Dataset, i storage.Interval, n int) (historysync.Page, error) {
	return f(c, d, i, n)
}

func TestPersistentHistoryBootstrapAndGuardedRoutes(t *testing.T) {
	const token = "synthetic-test-token"
	env := persistenceEnv()
	c, err := readPersistenceConfig(func(k string) string { return env[k] }, token)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	lock, err := owner.Acquire(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Release()
	calls := 0
	src := bootstrapSource(func(_ context.Context, d storage.Dataset, i storage.Interval, _ int) (historysync.Page, error) {
		calls++
		return historysync.Page{
			Dataset:  d,
			Coverage: storage.CoverageRange{Interval: i, Status: storage.CoverageUnknown, Evidence: "synthetic test"},
			Bars:     []storage.Observation{{Bar: hub.Bar{OpenAt: 10, Open: "10", High: "12", Low: "9", Close: "11", Volume: 1}, ReceivedAt: time.Now().UnixMilli()}},
		}, nil
	})
	history, err := openPersistentHistory(context.Background(), dir, c, src)
	if err != nil {
		t.Fatal(err)
	}
	defer history.Close()
	if _, err = os.Stat(filepath.Join(dir, "market.db")); err != nil || calls != 0 {
		t.Fatalf("startup database: %v, calls=%d", err, calls)
	}
	fallback := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	h := combineHandlers(fallback, history)
	call := func(method, path, body, auth string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+auth)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	get := "/v3/history?symbol=AAPL.US&period=1m&session=regular&adjustment=none&from=10&to=20"
	post := `{"symbol":"AAPL.US","period":"1m","session":"regular","adjustment":"none","from":10,"to":20}`
	read := func(w *httptest.ResponseRecorder) storage.CacheView {
		t.Helper()
		var v storage.CacheView
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &v) != nil {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
		return v
	}
	if v := read(call("GET", get, "", token)); len(v.Bars) != 0 || v.Complete || calls != 0 {
		t.Fatalf("%+v calls=%d", v, calls)
	}
	if w := call("GET", "/v3/kline", "", token); w.Code != 501 {
		t.Fatal(w.Code)
	}
	if w := call("GET", "/v3/kline", "", "wrong"); w.Code != 401 {
		t.Fatal(w.Code)
	}
	if w := call("GET", "/v3/quote", "", token); w.Code != 204 {
		t.Fatal(w.Code)
	}
	if w := call("POST", "/v3/sync", post, token); w.Code != 200 || calls != 1 {
		t.Fatalf("%d %s calls=%d", w.Code, w.Body, calls)
	}
	if v := read(call("GET", get, "", token)); len(v.Bars) != 1 || v.Complete || calls != 1 {
		t.Fatalf("%+v calls=%d", v, calls)
	}
	if w := call("POST", "/v3/sync", post, token); w.Code != 429 || calls != 1 {
		t.Fatalf("%d %s calls=%d", w.Code, w.Body, calls)
	}
	if err = history.Close(); err != nil {
		t.Fatal(err)
	}
	history2, err := openPersistentHistory(context.Background(), dir, c, src)
	if err != nil {
		t.Fatal(err)
	}
	defer history2.Close()
	h = combineHandlers(fallback, history2)
	if v := read(call("GET", get, "", token)); len(v.Bars) != 1 || v.Bars[0].Revision != 1 || calls != 1 {
		t.Fatalf("%+v calls=%d", v, calls)
	}
	recent := strings.TrimSuffix(post, "}") + `,"max_age_seconds":86400}`
	if w := call("POST", "/v3/sync", recent, token); w.Code != 200 || calls != 1 {
		t.Fatalf("cache reuse after reopen: %d %s calls=%d", w.Code, w.Body, calls)
	}
	if w := call("POST", "/v3/sync", post, token); w.Code != 429 || calls != 1 {
		t.Fatalf("budget after reopen: %d %s calls=%d", w.Code, w.Body, calls)
	}
	w := call("GET", "/v3/quota", "", token)
	var v struct {
		Mode string
		storage.BudgetView
		Sync historysync.FlightStats
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &v) != nil || v.Mode != "local_safety_budget" || v.Scope != c.api.Scope || v.RequestsUsed != 1 || v.RequestsRemaining != 0 || v.SymbolsUsed != 1 || v.NewSymbolsRemaining != 0 || v.Sync.Active != 0 || v.Sync.Waiters != 0 || calls != 1 {
		t.Fatalf("quota after reopen: %d %s calls=%d", w.Code, w.Body, calls)
	}
	if w := call("GET", "/v3/quota", "", "wrong"); w.Code != 401 {
		t.Fatal(w.Code)
	}
}

func TestPersistenceConservativeDefaults(t *testing.T) {
	env := persistenceEnv()
	for _, k := range []string{"LB_HUB_HISTORY_REQUESTS", "LB_HUB_HISTORY_SYMBOLS", "LB_HUB_HISTORY_WINDOW"} {
		delete(env, k)
	}
	get := func(k string) string { return env[k] }
	c, e := readPersistenceConfig(get, "private-token-123456")
	if e != nil || !c.enabled || c.guard.MaxRequests != 6 || c.guard.MaxSymbols != 3 || c.guard.Window != 30*time.Second {
		t.Fatal(c, e)
	}
	for _, k := range []string{"LB_HUB_HISTORY_REQUESTS", "LB_HUB_HISTORY_SYMBOLS", "LB_HUB_HISTORY_WINDOW"} {
		env[k] = "invalid"
		if _, e = readPersistenceConfig(get, "private-token-123456"); e == nil {
			t.Fatal(k)
		}
		delete(env, k)
	}
	env["LB_HUB_HISTORY_REQUESTS"] = "2"
	c, e = readPersistenceConfig(get, "private-token-123456")
	if e != nil || c.guard.MaxRequests != 2 || c.guard.MaxSymbols != 3 {
		t.Fatal(c, e)
	}
}
