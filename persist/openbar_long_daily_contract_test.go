package persist

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestOpenBarLongDailyWireContract(t *testing.T) {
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
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1d", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "cross-repo-long-daily", Basis: "date-v1"}
	i := storage.Interval{Start: day, End: 731 * day}
	// Synthetic observations deliberately do not represent a trading calendar.
	rows := make([]storage.Observation, 300)
	for k := range rows {
		at := day + int64(k)*2*day
		end := at + day
		rows[k] = storage.Observation{Bar: hub.Bar{OpenAt: at, CloseAt: &end, Open: "100", High: "110", Low: "90", Close: "105", Volume: 1}, ReceivedAt: end + 1}
	}
	if _, e = s.Put(ctx, d, rows); e != nil {
		t.Fatal(e)
	}
	f := adjustment.FactorSet{Raw: d, Interval: i, KnownAt: i.End + 1, Source: "synthetic-contract", Evidence: "synthetic native daily rows", Bands: []adjustment.Band{{Interval: i, Factor: "1"}}}
	if _, e = reg.Register(ctx, f); e != nil {
		t.Fatal(e)
	}
	cfg := historyapi.Config{Token: "synthetic-contract-token", Source: d.Source, Scope: d.Scope, Basis: d.Basis}
	h, e := historyapi.NewWithFactors(s, nil, cfg, nil, reg, f.Source)
	if e != nil {
		t.Fatal(e)
	}
	call := func(path string, code int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.Header.Set("Authorization", "Bearer "+cfg.Token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != code {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body)
		}
		return w
	}
	factor := call("/v3/factors?symbol=AAPL.US&period=1d", 200)
	query := "symbol=AAPL.US&period=1d&session=regular&adjustment=none&from=" + strconv.FormatInt(i.Start, 10) + "&to=" + strconv.FormatInt(i.End, 10) + "&limit=256"
	first := call("/v3/snapshot?"+query, 200)
	var page struct {
		Cursor   string            `json:"cursor"`
		NextFrom *int64            `json:"next_from"`
		Bars     []json.RawMessage `json:"bars"`
	}
	if e = json.Unmarshal(first.Body.Bytes(), &page); e != nil || page.NextFrom == nil || len(page.Bars) != 256 {
		t.Fatal(page, e)
	}
	// Insert a revision between pages. The original pinned snapshot must
	// remain unchanged, despite the newer store commit.
	o := rows[256]
	o.Bar.High = "180"
	o.ReceivedAt++
	if _, e = s.Put(ctx, d, []storage.Observation{o}); e != nil {
		t.Fatal(e)
	}
	query = "symbol=AAPL.US&period=1d&session=regular&adjustment=none&from=" + strconv.FormatInt(*page.NextFrom, 10) + "&to=" + strconv.FormatInt(i.End, 10) + "&limit=256&cursor=" + page.Cursor
	second := call("/v3/snapshot?"+query, 200)
	var tail struct {
		Cursor string `json:"cursor"`
		Bars   []struct {
			Bar hub.Bar `json:"bar"`
		} `json:"bars"`
	}
	if e = json.Unmarshal(second.Body.Bytes(), &tail); e != nil || tail.Cursor != page.Cursor || len(tail.Bars) != 44 || tail.Bars[0].Bar.High != "110" {
		t.Fatal(tail, e)
	}
	call("/v3/snapshot?symbol=AAPL.US&period=1d&session=regular&adjustment=none&from=0&to="+strconv.FormatInt(i.End, 10), 400)
	call("/v3/snapshot?symbol=AAPL.US&period=1m&session=regular&adjustment=none&from=0&to="+strconv.FormatInt(32*day, 10), 400)
	call("/v3/history?symbol=AAPL.US&period=1d&session=regular&adjustment=none&from=0&to="+strconv.FormatInt(32*day, 10), 400)
	if path := os.Getenv("HUB_SYNTHETIC_LONG_DAILY_OUT"); path != "" {
		raw, e := json.Marshal(struct{ Factor, SHA256, First, Second string }{factor.Body.String(), factor.Header().Get("X-Factor-SHA256"), first.Body.String(), second.Body.String()})
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(path, raw, 0600); e != nil {
			t.Fatal(e)
		}
	}
}
