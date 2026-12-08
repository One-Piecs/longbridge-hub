package historyapi

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestCompatDateOnlyAndNoFallback(t *testing.T) {
	const path = "/v3/compat/v2/history?symbol=US:AAPL&period=1m&adjust=none&session=intraday&mode=date&start=2026-03-08&end=2026-03-08&count=10&contract=cache-v3"
	reads := 0
	truncated := false
	reader := readFunc(func(_ context.Context, d storage.Dataset, i storage.Interval, n int) (storage.CacheView, error) {
		reads++
		if d.Symbol != "AAPL.US" || d.Session != "regular" || d.Adjustment != "none" || d.Scope != cfg.Scope || n != 10 || i.End-i.Start != int64(23*time.Hour/time.Millisecond) {
			t.Fatal(d, i, n)
		}
		v := storage.CacheView{Bars: []storage.Observation{{Bar: hub.Bar{OpenAt: i.Start + 1000, Open: "10", High: "11", Low: "9", Close: "10", Volume: 1}, ReceivedAt: i.End, Revision: 1, CommitID: 1}}}
		if truncated {
			v.NextFrom = &i.End
		}
		return v, nil
	})
	h := handler(t, reader, fillFunc(func(context.Context, storage.Dataset, storage.Interval) (historysync.Result, error) {
		t.Fatal("unexpected fill")
		return historysync.Result{}, nil
	}))
	w := call(h, "GET", path, "", cfg.Token)
	var v struct {
		Dataset          storage.Dataset
		CoverageComplete bool `json:"coverage_complete"`
		Candles          []struct{ Quality string }
		Metadata         struct{ Verified bool }
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &v) != nil || v.CoverageComplete || v.Metadata.Verified || len(v.Candles) != 1 || v.Candles[0].Quality != "UNKNOWN" {
		t.Fatal(w.Code, w.Body)
	}
	for _, tc := range []struct {
		p    string
		code int
	}{{strings.Replace(path, "adjust=none", "adjust=forward", 1), 501}, {strings.Replace(path, "mode=date", "mode=offset", 1), 501}, {strings.Replace(path, "contract=cache-v3", "contract=strict-v1", 1), 501}, {strings.Replace(path, "session=intraday", "session=all", 1), 501}, {path + "&scope=other", 400}, {path + "&symbol=700.HK", 400}, {strings.Replace(path, "end=2026-03-08", "end=2026-05-08", 1), 400}} {
		if w = call(h, "GET", tc.p, "", cfg.Token); w.Code != tc.code {
			t.Fatal(tc, w.Code, w.Body)
		}
	}
	if w = call(h, "GET", path, "", ""); w.Code != 401 || reads != 1 {
		t.Fatal(w.Code, reads)
	}
	truncated = true
	if w = call(h, "GET", path, "", cfg.Token); w.Code != 422 || reads != 2 {
		t.Fatal(w.Code, reads)
	}
}
