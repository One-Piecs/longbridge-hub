package persist

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestFactorRegistryReopenAndSelect(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "factors.db")
	r, err := OpenFactorRegistry(ctx, path, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: "date-v1"}
	want := storage.Interval{Start: 60000, End: 180000}
	f := adjustment.FactorSet{Raw: d, Interval: want, KnownAt: 200000, Source: "fixture", Evidence: "synthetic", Bands: []adjustment.Band{{Interval: storage.Interval{Start: 60000, End: 120000}, Factor: "0.5"}, {Interval: storage.Interval{Start: 120000, End: 180000}, Factor: "1"}}}
	a, err := r.Register(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	f.Bands[0].Factor = "00.500"
	again, err := r.Register(ctx, f)
	if err != nil || again.ID != a.ID || again.RegisteredAt != a.RegisteredAt {
		t.Fatal(again, err)
	}
	if _, err = r.Select(ctx, d, f.Source, "", want, time.UnixMilli(a.RegisteredAt-1)); !errors.Is(err, adjustment.ErrFactorUnavailable) {
		t.Fatal(err)
	}
	f.Bands[0].Factor = "0.4"
	if _, err = r.Register(ctx, f); !errors.Is(err, adjustment.ErrFactorConflict) {
		t.Fatal(err)
	}
	f.KnownAt++
	f.Interval.Start = 120000
	f.Bands = []adjustment.Band{{Interval: f.Interval, Factor: "1"}}
	b, err := r.Register(ctx, f)
	if err != nil || b.ID <= a.ID || b.Basis == a.Basis {
		t.Fatal(b, err)
	}
	if _, err = r.Select(ctx, d, f.Source, "", want, time.Now()); !errors.Is(err, adjustment.ErrFactorUnavailable) {
		t.Fatal("must not fallback", err)
	}
	f.KnownAt++
	if _, err = r.Register(ctx, f); !errors.Is(err, hub.ErrCapacity) {
		t.Fatal(err)
	}
	if err = r.Close(); err != nil {
		t.Fatal(err)
	}
	r, err = OpenFactorRegistry(ctx, path, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	pinned, err := r.Select(ctx, d, f.Source, a.Basis, want, time.Now())
	if err != nil || pinned.ID != a.ID || pinned.RegisteredAt != a.RegisteredAt || pinned.Factors.Bands[0].Factor != "0.5" {
		t.Fatal(pinned, err)
	}
	current, err := r.Select(ctx, d, f.Source, "", f.Interval, time.Now())
	if err != nil || current.ID != b.ID {
		t.Fatal(current, err)
	}
	other := d
	other.Scope = "other"
	if _, err = r.Select(ctx, other, f.Source, a.Basis, want, time.Now()); !errors.Is(err, adjustment.ErrFactorUnavailable) {
		t.Fatal(err)
	}
	if _, err = r.Select(ctx, d, "other", a.Basis, want, time.Now()); !errors.Is(err, adjustment.ErrFactorUnavailable) {
		t.Fatal(err)
	}
	s, market := openStore(t)
	defer s.Close()
	if wrong, err := OpenFactorRegistry(ctx, market, 2); err == nil {
		wrong.Close()
		t.Fatal("market DB accepted")
	}
}
