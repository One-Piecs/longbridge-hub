package persist

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestOpenBarLongPeriodWireContract(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, e := Open(filepath.Join(dir, "market.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	reg, e := OpenFactorRegistry(ctx, filepath.Join(dir, "factors.db"), 4)
	if e != nil {
		t.Fatal(e)
	}
	defer reg.Close()
	const day = int64(86400000)
	type transcript struct{ Factor, SHA256, Snapshot, Revision string }
	out := map[string]transcript{}
	for _, period := range []string{"1w", "1M"} {
		step := 7 * day
		if period == "1M" {
			step = 30 * day
		}
		d := storage.Dataset{Symbol: "AAPL.US", Period: period, Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "long-period-fixture", Basis: "date-v1"}
		i := storage.Interval{Start: day, End: day + 3*step}
		rows := make([]storage.Observation, 3)
		for k := range rows {
			at := day + int64(k)*step
			end := at + step
			rows[k] = storage.Observation{Bar: hub.Bar{OpenAt: at, CloseAt: &end, Open: "100", High: "110", Low: "90", Close: "105", Volume: 1}, ReceivedAt: end + 1}
		}
		if _, e = s.Put(ctx, d, rows); e != nil {
			t.Fatal(e)
		}
		f := adjustment.FactorSet{Raw: d, Interval: i, KnownAt: i.End + 1, Source: "synthetic-contract", Evidence: "synthetic explicit boundaries; not calendar evidence", Bands: []adjustment.Band{{Interval: storage.Interval{Start: i.Start, End: i.Start + step}, Factor: "0.5"}, {Interval: storage.Interval{Start: i.Start + step, End: i.End}, Factor: "1"}}}
		if _, e = reg.Register(ctx, f); e != nil {
			t.Fatal(e)
		}
		cfg := historyapi.Config{Token: "synthetic-contract-token", Source: d.Source, Scope: d.Scope, Basis: d.Basis}
		h, e := historyapi.NewWithFactors(s, nil, cfg, nil, reg, f.Source)
		if e != nil {
			t.Fatal(e)
		}
		call := func(path string) *httptest.ResponseRecorder {
			t.Helper()
			r := httptest.NewRequest(http.MethodGet, path, nil)
			r.Header.Set("Authorization", "Bearer "+cfg.Token)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != 200 {
				t.Fatalf("%s: %d %s", path, w.Code, w.Body)
			}
			return w
		}
		factor := call("/v3/factors?symbol=AAPL.US&period=" + period)
		q := "symbol=AAPL.US&period=" + period + "&session=regular&adjustment=none&limit=256"
		snap := call("/v3/snapshot?" + q + "&from=" + strconv.FormatInt(i.Start, 10) + "&to=" + strconv.FormatInt(i.End, 10))
		var p struct {
			EventCursor string            `json:"event_cursor"`
			Bars        []json.RawMessage `json:"bars"`
		}
		if e = json.Unmarshal(snap.Body.Bytes(), &p); e != nil || len(p.Bars) != 3 || p.EventCursor == "" {
			t.Fatal(p, e)
		}
		// A raw revision is legal storage data but makes the first bar
		// cross the factor boundary. The consumer must reject projection.
		o := rows[0]
		end := *o.Bar.CloseAt + 1
		o.Bar.CloseAt = &end
		o.ReceivedAt++
		if _, e = s.Put(ctx, d, []storage.Observation{o}); e != nil {
			t.Fatal(e)
		}
		rev := call("/v3/revisions?" + q + "&cursor=" + url.QueryEscape(p.EventCursor))
		out[period] = transcript{factor.Body.String(), factor.Header().Get("X-Factor-SHA256"), snap.Body.String(), rev.Body.String()}
	}
	if path := os.Getenv("HUB_SYNTHETIC_LONG_PERIOD_OUT"); path != "" {
		raw, e := json.Marshal(out)
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(path, raw, 0600); e != nil {
			t.Fatal(e)
		}
	}
}
