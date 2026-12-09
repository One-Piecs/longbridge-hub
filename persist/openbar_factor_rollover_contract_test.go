package persist

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

// Actual SQLite and HTTP producer; no SDK or live market data.
func TestOpenBarFactorRolloverWireContract(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	lock, e := owner.Acquire(dir)
	if e != nil {
		t.Fatal(e)
	}
	defer lock.Release()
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
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "cross-repo-rollover", Basis: "date-v1"}
	i := storage.Interval{Start: 60000, End: 3660000}
	rows := make([]storage.Observation, 60)
	for k := range rows {
		at := i.Start + int64(k)*60000
		end := at + 60000
		p := 100 + min(k%20, 20-k%20)*5
		rows[k] = storage.Observation{Bar: hub.Bar{OpenAt: at, CloseAt: &end, Open: strconv.Itoa(p), High: strconv.Itoa(p + 1), Low: strconv.Itoa(p - 1), Close: strconv.Itoa(p), Volume: 1}, ReceivedAt: end + 1}
	}
	if _, e = s.Put(ctx, d, rows); e != nil {
		t.Fatal(e)
	}
	f := adjustment.FactorSet{Raw: d, Interval: i, KnownAt: i.End + 1000, Source: "synthetic-contract", Evidence: "synthetic first version", Bands: []adjustment.Band{{Interval: i, Factor: "1"}}}
	old, e := reg.Register(ctx, f)
	if e != nil {
		t.Fatal(e)
	}
	cfg := historyapi.Config{Token: "synthetic-contract-token", Source: d.Source, Scope: d.Scope, Basis: d.Basis}
	const admin = "synthetic-admin-token-with-32-bytes"
	read, e := historyapi.NewWithFactors(s, nil, cfg, nil, reg, f.Source)
	if e != nil {
		t.Fatal(e)
	}
	h, e := historyapi.WithFactorImport(read, cfg, f.Source, admin, reg)
	if e != nil {
		t.Fatal(e)
	}
	hash := func(raw []byte) string { x := sha256.Sum256(raw); return hex.EncodeToString(x[:]) }
	call := func(method, path, token string, body []byte, status int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, path, bytes.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		if method == "POST" {
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("X-Factor-Import-Permit", "1")
			r.Header.Set("X-Factor-Input-SHA256", hash(body))
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body)
		}
		return w
	}
	get := func(path string) *httptest.ResponseRecorder { return call("GET", path, cfg.Token, nil, 200) }
	const factorPath = "/v3/factors?symbol=AAPL.US"
	const snapPath = "/v3/snapshot?symbol=AAPL.US&period=1m&session=regular&adjustment=none&from=60000&limit=256&to="
	firstFactor := get(factorPath)
	firstSnapshot := get(snapPath + "3660000")
	f.Interval.End += 60000
	f.KnownAt = f.Interval.End + 1000
	f.Evidence = "synthetic successor"
	f.Bands = []adjustment.Band{
		{Interval: storage.Interval{Start: i.Start, End: 1860000}, Factor: "0.5"},
		{Interval: storage.Interval{Start: 1860000, End: f.Interval.End}, Factor: "1"},
	}
	raw, _ := json.Marshal(f)
	call("POST", "/v3/admin/factors/import", cfg.Token, raw, 401)
	imported := call("POST", "/v3/admin/factors/import", admin, raw, 200)
	secondFactor := get(factorPath)
	if !bytes.Equal(imported.Body.Bytes(), secondFactor.Body.Bytes()) || imported.Header().Get("X-Factor-SHA256") != secondFactor.Header().Get("X-Factor-SHA256") {
		t.Fatal("registration and selected record differ")
	}
	if pinned := get(factorPath + "&basis=" + url.QueryEscape(old.Basis)); !bytes.Equal(pinned.Body.Bytes(), firstFactor.Body.Bytes()) {
		t.Fatal("old pin changed")
	}
	// Revise an overlapping row and append a row beyond the old window.
	o := rows[10]
	o.Bar.High = "180"
	o.ReceivedAt++
	end := f.Interval.End
	last := storage.Observation{Bar: hub.Bar{OpenAt: i.End, CloseAt: &end, Open: "100", High: "101", Low: "99", Close: "100", Volume: 1}, ReceivedAt: end + 1}
	if _, e = s.Put(ctx, d, []storage.Observation{o, last}); e != nil {
		t.Fatal(e)
	}
	secondSnapshot := get(snapPath + "3720000")
	var snap struct {
		EventCursor string            `json:"event_cursor"`
		Bars        []json.RawMessage `json:"bars"`
	}
	if e = json.Unmarshal(secondSnapshot.Body.Bytes(), &snap); e != nil || len(snap.Bars) != 61 || snap.EventCursor == "" {
		t.Fatal(e)
	}
	// Ensure revisions after rollover remain consumable from its new cursor.
	last.Bar.High = "120"
	last.ReceivedAt++
	if _, e = s.Put(ctx, d, []storage.Observation{last}); e != nil {
		t.Fatal(e)
	}
	revision := get("/v3/revisions?symbol=AAPL.US&period=1m&session=regular&adjustment=none&limit=256&cursor=" + url.QueryEscape(snap.EventCursor))
	var events struct {
		Events []json.RawMessage `json:"events"`
	}
	if e = json.Unmarshal(revision.Body.Bytes(), &events); e != nil || len(events.Events) != 1 {
		t.Fatal(e)
	}
	if path := os.Getenv("HUB_SYNTHETIC_ROLL_OUT"); path != "" {
		body, e := json.Marshal(struct{ FirstFactor, FirstPin, FirstSnapshot, SecondFactor, SecondPin, SecondSnapshot, Revision string }{
			firstFactor.Body.String(), firstFactor.Header().Get("X-Factor-SHA256"), firstSnapshot.Body.String(),
			secondFactor.Body.String(), secondFactor.Header().Get("X-Factor-SHA256"), secondSnapshot.Body.String(), revision.Body.String(),
		})
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(path, body, 0600); e != nil {
			t.Fatal(e)
		}
	}
}
