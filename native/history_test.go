package native

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/engine"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
	"github.com/One-Piecs/longbridge-hub/v3/internal/transport/httpapi"
	"github.com/One-Piecs/longbridge-hub/v3/persist"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type historyFixture struct{ calls atomic.Int32 }

func (f *historyFixture) FetchPage(ctx context.Context, d storage.Dataset, w storage.Interval, limit int) (historysync.Page, error) {
	f.calls.Add(1)
	obs := func(at int64) storage.Observation {
		return storage.Observation{Bar: hub.Bar{OpenAt: at, Open: "10", High: "11", Low: "9", Close: "10", Volume: 1}, ReceivedAt: time.Now().UnixMilli()}
	}
	return historysync.Page{Dataset: d, Coverage: storage.CoverageRange{Interval: w, Status: storage.CoverageVerified, Evidence: "synthetic fixture", FetchedAt: time.Now().UnixMilli()}, Bars: []storage.Observation{obs(w.Start), obs(w.Start + 60000)}}, nil
}
func TestNativePersistentCursorAndFactors(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	q := HistoryQuery{Symbol: "AAPL.US", Period: "1m", Session: "regular", FromMS: 1700000000000, ToMS: 1700000120000}
	key := HistoryDataset{q.Symbol, q.Period, q.Session}
	raw := storage.Dataset{Symbol: q.Symbol, Period: q.Period, Session: q.Session, Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: "date-v1"}
	interval := storage.Interval{Start: q.FromMS, End: q.ToMS}
	// Prepare a synthetic existing factor registry before acquiring the Engine.
	reg, err := persist.OpenFactorRegistry(ctx, filepath.Join(dir, "factors.db"), 1024)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := reg.Register(ctx, adjustment.FactorSet{Raw: raw, Interval: interval, KnownAt: q.ToMS, Source: "fixture-factor", Evidence: "synthetic fixture", Bands: []adjustment.Band{{Interval: interval, Factor: "1"}}})
	closeErr := reg.Close()
	if err != nil || closeErr != nil {
		t.Fatal(err, closeErr)
	}
	h := DefaultHistoryConfig("fixture")
	h.RetentionAllowed = true
	h.FactorSource = "fixture-factor"
	opts, err := options(Config{DataDir: dir, History: h})
	if err != nil {
		t.Fatal(err)
	}
	opts.ProviderLockDir = t.TempDir()
	src := &historyFixture{}
	p := &blockedProvider{}
	f := func(context.Context) (engine.Connection, error) {
		return engine.Connection{Provider: p, Permissions: entitlement.New(entitlement.Unknown("unknown"), nil), BindQuotes: func(func(hub.Quote)) {}, HistorySource: func(string, string) (historysync.Source, error) { return src, nil }}, nil
	}
	e := newEngine(opts, f)
	defer e.Close(context.Background())
	if err = e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if !e.Status().HistoryAvailable || !e.Status().FactorsAvailable {
		t.Fatal(e.Status())
	}
	result, err := e.SyncHistory(ctx, q, 0)
	if err != nil || !result.Complete || src.calls.Load() != 1 {
		t.Fatal(result, err)
	}
	page, err := e.HistorySnapshot(ctx, q, 1, nil)
	if err != nil || len(page.Bars) != 1 || page.NextFrom == nil || page.Cursor.CommitID <= 0 {
		t.Fatal(page, err)
	}
	next := q
	next.FromMS = *page.NextFrom
	page2, err := e.HistorySnapshot(ctx, next, 1, &page.Cursor)
	if err != nil || len(page2.Bars) != 1 || page2.Cursor != page.Cursor || page2.NextFrom != nil {
		t.Fatal(page2, err)
	}
	events, err := e.HistoryRevisions(ctx, key, nil, 1)
	if err != nil || len(events.Events) != 1 || !events.More {
		t.Fatal(events, err)
	}
	events2, err := e.HistoryRevisions(ctx, key, &events.Cursor, 1)
	if err != nil || len(events2.Events) != 1 || events2.More || events2.Cursor != page.Cursor.EventCursor {
		t.Fatal(events2, err)
	}
	empty, err := e.HistoryRevisions(ctx, key, &page.Cursor.EventCursor, 10)
	if err != nil || len(empty.Events) != 0 {
		t.Fatal(empty, err)
	}
	wrong := key
	wrong.Symbol = "MSFT.US"
	if _, err = e.HistoryRevisions(ctx, wrong, &page.Cursor.EventCursor, 10); !errors.Is(err, ErrCursor) {
		t.Fatal("cross-series cursor admitted", err)
	}
	if _, err = e.HistorySnapshot(ctx, q, 1001, nil); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	got, err := e.Factors(ctx, key, rec.Basis, time.Time{})
	if err != nil || got.ID != rec.ID || got.Factors.Raw != raw {
		t.Fatal(got, err)
	}
	if _, err = e.Factors(ctx, wrong, "", time.Time{}); !errors.Is(err, ErrFactorUnavailable) {
		t.Fatal(err)
	}
	func() {
		s, release, err := e.borrow(ctx, false)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		const token = "factor-parity-fixture"
		handler, err := httpapi.HistoryHandler(s.History, historyapi.Config{Token: token, Source: opts.Source, Scope: opts.Scope, Basis: opts.Basis}, h.FactorSource, "")
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest("GET", "/v3/factors?symbol=AAPL.US&basis="+rec.Basis, nil).WithContext(ctx)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		var wire FactorRecord
		sum := sha256.Sum256(w.Body.Bytes())
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &wire) != nil || !reflect.DeepEqual(wire, got) || w.Header().Get("X-Factor-SHA256") != hex.EncodeToString(sum[:]) {
			t.Fatal(w.Code, w.Body.String(), got)
		}
	}()
	if _, err = e.HistoryRepairs(ctx, key, 0, 10); err != nil {
		t.Fatal(err)
	}
	if src.calls.Load() != 1 {
		t.Fatal("read accessed provider")
	}
	if err = e.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = e.HistorySnapshot(ctx, q, 1, nil); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	// A new Engine reopens the same data directory; durable cursor identity
	// and factor registration survive shutdown without another provider fetch.
	reopened := newEngine(opts, f)
	defer reopened.Close(context.Background())
	if err = reopened.Start(ctx); err != nil {
		t.Fatal(err)
	}
	pinned, err := reopened.HistorySnapshot(ctx, q, 10, &page.Cursor)
	if err != nil || len(pinned.Bars) != 2 || pinned.Cursor != page.Cursor {
		t.Fatal(pinned, err)
	}
	events3, err := reopened.HistoryRevisions(ctx, key, &page.Cursor.EventCursor, 10)
	if err != nil || len(events3.Events) != 0 || events3.Cursor != page.Cursor.EventCursor {
		t.Fatal(events3, err)
	}
	got, err = reopened.Factors(ctx, key, rec.Basis, time.Time{})
	if err != nil || got.ID != rec.ID || src.calls.Load() != 1 {
		t.Fatal(got, err)
	}
	if err = reopened.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
