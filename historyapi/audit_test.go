package historyapi

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestAuditHTTP(t *testing.T) {
	const path = "/v3/audit?symbol=US:AAPL&period=1m&session=regular&adjustment=none&from=1796101200000&to=1796187600000&calendar_version=longbridge-openapi-go-v0.31.0%402026-12-08"
	reads := 0
	truncated := false
	reader := readFunc(func(_ context.Context, d storage.Dataset, i storage.Interval, n int) (storage.CacheView, error) {
		reads++
		if d.Symbol != "AAPL.US" || d.Scope != cfg.Scope || n != 1000 || i.Start != 1796101200000 || i.End != 1796187600000 {
			t.Fatal(d, i, n)
		}
		v := storage.CacheView{Coverage: []storage.CoverageRange{{Interval: i, Status: storage.CoverageUnknown, Evidence: "fixture"}}}
		if truncated {
			next := i.Start
			v.NextFrom = &next
		}
		return v, nil
	})
	// Fixed server clock for deterministic elapsed-day tests, no provider calls.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v3/audit", auditHandler(reader, cfg, func() time.Time { return time.UnixMilli(1796700000000) }))
	w := call(mux, "GET", path, "", cfg.Token)
	var v historysync.CachedDayAudit
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &v) != nil || v.Calendar.Expected != 390 || v.Calendar.Observed != 0 || v.Calendar.Status != "mismatch" || v.Complete || len(v.Missing) != 1 {
		t.Fatal(w.Code, w.Body)
	}
	for _, tc := range []struct {
		path string
		code int
	}{
		{path + "&scope=other", 400}, {path + "&symbol=700.HK", 400}, {strings.Replace(path, "2026-12-08", "2027-12-08", 1), 404}, {strings.Replace(path, "period=1m", "period=5m", 1), 501}, {strings.Replace(path, "to=1796187600000", "to=1796187599999", 1), 400},
	} {
		if w = call(mux, "GET", tc.path, "", cfg.Token); w.Code != tc.code {
			t.Fatal(tc.path, w.Code, w.Body)
		}
	}
	truncated = true
	if w = call(mux, "GET", path, "", cfg.Token); w.Code != 422 || reads != 2 {
		t.Fatal(w.Code, reads)
	}
	h := handler(t, reader, nil)
	if w = call(h, "GET", path, "", ""); w.Code != 401 || reads != 2 {
		t.Fatal(w.Code, reads)
	}
	// Real handler registration test independent of wall clock.
	if w = call(h, "GET", "/v3/audit", "", cfg.Token); w.Code != 400 {
		t.Fatal(w.Code, w.Body)
	}
}
