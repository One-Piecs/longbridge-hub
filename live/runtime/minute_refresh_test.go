package runtime

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMinuteRefreshConfigAndStatus(t *testing.T) {
	env := persistenceEnv()
	get := func(k string) string { return env[k] }
	pc, e := readPersistenceConfig(get, "synthetic-test-token")
	if e != nil {
		t.Fatal(e)
	}
	if c, e := readMinuteRefresh(get, pc); e != nil || len(c.Targets) != 0 {
		t.Fatal(c, e)
	}
	env["LB_HUB_MINUTE_SYMBOLS"] = "AAPL.US"
	if _, e = readMinuteRefresh(get, pc); e == nil {
		t.Fatal("implicit opt in")
	}
	env["LB_HUB_MINUTE_REFRESH"] = "1"
	env["LB_HUB_MINUTE_CALENDAR_VERSION"] = "longbridge-openapi-go-v0.31.0@2026-12-08"
	env["LB_HUB_MINUTE_INTERVAL"] = "30s"
	env["LB_HUB_MINUTE_BATCHES"] = "20"
	if c, e := readMinuteRefresh(get, pc); e != nil || len(c.Targets) != 1 || c.MaxBatches != 20 {
		t.Fatal(c, e)
	}
	if _, e = readMinuteRefresh(get, persistenceConfig{}); e == nil {
		t.Fatal("no persistence")
	}
	env["LB_HUB_MINUTE_SYMBOLS"] = "AAPL.US,US:AAPL"
	if _, e = readMinuteRefresh(get, pc); e == nil {
		t.Fatal("duplicate/capacity")
	}
	h := withMinuteRefreshStatus(http.NotFoundHandler(), "synthetic-test-token", nil)
	for _, tc := range []struct {
		method, path, token string
		code                int
	}{{"GET", "/v3/minute-refresh-status", "wrong", 401}, {"POST", "/v3/minute-refresh-status", "synthetic-test-token", 405}, {"GET", "/v3/minute-refresh-status?x=1", "synthetic-test-token", 400}, {"GET", "/v3/minute-refresh-status", "synthetic-test-token", 200}, {"GET", "/other", "synthetic-test-token", 404}} {
		r := httptest.NewRequest(tc.method, tc.path, nil)
		r.Header.Set("Authorization", "Bearer "+tc.token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.code {
			t.Fatal(tc, w.Code)
		}
		if tc.code == 200 && (!strings.Contains(w.Body.String(), `"enabled":false`) || !strings.Contains(w.Body.String(), `"coverage_certified":false`)) {
			t.Fatal(w.Body.String())
		}
	}
}
