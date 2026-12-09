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

// TestOpenBarWireContract produces actual handler bytes using durable SQLite
// stores, not manually assembled responses. The optional output is a synthetic
// test-only transcript, never a provider capture or authorized factor record.
func TestOpenBarWireContract(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := Open(filepath.Join(dir, "market.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	reg, err := OpenFactorRegistry(ctx, filepath.Join(dir, "factors.db"), 4)
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "cross-repo-fixture", Basis: "date-v1"}
	i := storage.Interval{Start: 60000, End: 3660000}
	rows := make([]storage.Observation, 60)
	for k := range rows {
		at := i.Start + int64(k)*60000
		end := at + 60000
		p := 100 + min(k%20, 20-k%20)*5
		rows[k] = storage.Observation{Bar: hub.Bar{OpenAt: at, CloseAt: &end, Open: strconv.Itoa(p), High: strconv.Itoa(p + 1), Low: strconv.Itoa(p - 1), Close: strconv.Itoa(p), Volume: 1}, ReceivedAt: end + 1}
	}
	if _, err = s.Put(ctx, d, rows); err != nil {
		t.Fatal(err)
	}
	f := adjustment.FactorSet{Raw: d, Interval: i, KnownAt: i.End + 1000, Source: "synthetic-contract", Evidence: "synthetic fixture, not market evidence", Bands: []adjustment.Band{
		{Interval: storage.Interval{Start: i.Start, End: 1260000}, Factor: "0.5"},
		{Interval: storage.Interval{Start: 1260000, End: i.End}, Factor: "1"},
	}}
	rec, err := reg.Register(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	cfg := historyapi.Config{Token: "synthetic-contract-token", Source: d.Source, Scope: d.Scope, Basis: d.Basis}
	h, err := historyapi.NewWithFactors(s, nil, cfg, nil, reg, f.Source)
	if err != nil {
		t.Fatal(err)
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
	factor := call("/v3/factors?symbol=AAPL.US")
	snapshot := call("/v3/snapshot?symbol=AAPL.US&period=1m&session=regular&adjustment=none&from=60000&to=3660000&limit=256")
	var snap struct {
		EventCursor string            `json:"event_cursor"`
		Bars        []json.RawMessage `json:"bars"`
	}
	if err = json.Unmarshal(snapshot.Body.Bytes(), &snap); err != nil || snap.EventCursor == "" || len(snap.Bars) != 60 {
		t.Fatal(err, snapshot.Body)
	}
	o := rows[10]
	o.Bar.High = "180"
	o.ReceivedAt++
	if _, err = s.Put(ctx, d, []storage.Observation{o}); err != nil {
		t.Fatal(err)
	}
	revision := call("/v3/revisions?symbol=AAPL.US&period=1m&session=regular&adjustment=none&limit=256&cursor=" + url.QueryEscape(snap.EventCursor))
	var ev struct {
		Events []json.RawMessage `json:"events"`
		Cursor string            `json:"cursor"`
	}
	if err = json.Unmarshal(revision.Body.Bytes(), &ev); err != nil || len(ev.Events) != 1 || ev.Cursor == snap.EventCursor {
		t.Fatal(err, revision.Body)
	}
	transcript := struct {
		Factor   string `json:"factor"`
		SHA256   string `json:"factor_sha256"`
		Snapshot string `json:"snapshot"`
		Revision string `json:"revision"`
		Basis    string `json:"basis"`
	}{factor.Body.String(), factor.Header().Get("X-Factor-SHA256"), snapshot.Body.String(), revision.Body.String(), rec.Basis}
	if transcript.SHA256 == "" {
		t.Fatal("missing digest")
	}
	if path := os.Getenv("HUB_SYNTHETIC_CONTRACT_OUT"); path != "" {
		raw, e := json.Marshal(transcript)
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(path, raw, 0600); e != nil {
			t.Fatal(e)
		}
	}
}

// Separate native daily dataset and period-specific factor record.
func TestOpenBarDailyWireContract(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := Open(filepath.Join(dir, "market.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	reg, err := OpenFactorRegistry(ctx, filepath.Join(dir, "factors.db"), 4)
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1d", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "cross-repo-fixture", Basis: "date-v1"}
	i := storage.Interval{Start: 86400000, End: 345600000}
	rows := make([]storage.Observation, 3)
	for k := range rows {
		at := i.Start + int64(k)*86400000
		end := at + 86400000
		p := 100 + min(k%20, 20-k%20)*5
		rows[k] = storage.Observation{Bar: hub.Bar{OpenAt: at, CloseAt: &end, Open: strconv.Itoa(p), High: strconv.Itoa(p + 1), Low: strconv.Itoa(p - 1), Close: strconv.Itoa(p), Volume: 1}, ReceivedAt: end + 1}
	}
	if _, err = s.Put(ctx, d, rows); err != nil {
		t.Fatal(err)
	}
	f := adjustment.FactorSet{Raw: d, Interval: i, KnownAt: i.End + 1000, Source: "synthetic-contract", Evidence: "synthetic fixture, not market evidence", Bands: []adjustment.Band{
		{Interval: storage.Interval{Start: i.Start, End: 172800000}, Factor: "0.5"},
		{Interval: storage.Interval{Start: 172800000, End: i.End}, Factor: "1"},
	}}
	rec, err := reg.Register(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	cfg := historyapi.Config{Token: "synthetic-contract-token", Source: d.Source, Scope: d.Scope, Basis: d.Basis}
	h, err := historyapi.NewWithFactors(s, nil, cfg, nil, reg, f.Source)
	if err != nil {
		t.Fatal(err)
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
	factor := call("/v3/factors?symbol=AAPL.US&period=1d")
	snapshot := call("/v3/snapshot?symbol=AAPL.US&period=1d&session=regular&adjustment=none&from=86400000&to=345600000&limit=256")
	var snap struct {
		EventCursor string            `json:"event_cursor"`
		Bars        []json.RawMessage `json:"bars"`
	}
	if err = json.Unmarshal(snapshot.Body.Bytes(), &snap); err != nil || snap.EventCursor == "" || len(snap.Bars) != 3 {
		t.Fatal(err, snapshot.Body)
	}
	o := rows[0]
	o.Bar.High = "180"
	o.ReceivedAt++
	if _, err = s.Put(ctx, d, []storage.Observation{o}); err != nil {
		t.Fatal(err)
	}
	revision := call("/v3/revisions?symbol=AAPL.US&period=1d&session=regular&adjustment=none&limit=256&cursor=" + url.QueryEscape(snap.EventCursor))
	var ev struct {
		Events []json.RawMessage `json:"events"`
		Cursor string            `json:"cursor"`
	}
	if err = json.Unmarshal(revision.Body.Bytes(), &ev); err != nil || len(ev.Events) != 1 || ev.Cursor == snap.EventCursor {
		t.Fatal(err, revision.Body)
	}
	transcript := struct {
		Factor   string `json:"factor"`
		SHA256   string `json:"factor_sha256"`
		Snapshot string `json:"snapshot"`
		Revision string `json:"revision"`
		Basis    string `json:"basis"`
	}{factor.Body.String(), factor.Header().Get("X-Factor-SHA256"), snapshot.Body.String(), revision.Body.String(), rec.Basis}
	if transcript.SHA256 == "" {
		t.Fatal("missing digest")
	}
	if path := os.Getenv("HUB_SYNTHETIC_DAILY_OUT"); path != "" {
		raw, e := json.Marshal(transcript)
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(path, raw, 0600); e != nil {
			t.Fatal(e)
		}
	}
}
