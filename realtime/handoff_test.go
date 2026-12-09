package realtime

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestHandoffAtomicDisjointSeedAndBufferedTrades(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	now := func(delta int64) time.Time { return time.UnixMilli(at + delta) }
	h, e := NewHandoff(in.Dataset, c, 1, StreamConfig{RetainMinutes: 3, MaxTrades: 10}, now(1000), 1)
	if e != nil {
		t.Fatal(e)
	}
	early := Trade{ID: "old", Sequence: 1, EventAt: at + 1000, ReceivedAt: at + 2000, Price: "100", Size: 500}
	if e = h.Apply(1, early, now(2000)); e != nil {
		t.Fatal(e)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	ref := storage.Observation{Bar: hub.Bar{OpenAt: at, Open: "100", High: "105", Low: "98", Close: "103", Volume: 500}, ReceivedAt: at + 60001, Revision: 1, CommitID: 1}
	r := refFixture(func(_ context.Context, d storage.Dataset, w storage.Interval, n int) (storage.CacheView, error) {
		if d.Basis != "date-v1" || d.Symbol != "AAPL.US" || w != (storage.Interval{Start: at, End: at + 60000}) || n != 120 {
			t.Error(d, w, n)
		}
		close(entered)
		<-release
		return storage.CacheView{Bars: []storage.Observation{ref}}, nil
	})
	done := make(chan error, 1)
	go func() { done <- h.LoadSeed(context.Background(), r, 1, now(60002)) }()
	<-entered
	first := Trade{ID: "new", Sequence: 2, EventAt: at + 60001, ReceivedAt: at + 60002, Price: "104", Size: 3}
	if e = h.Apply(1, first, now(60002)); e != nil {
		t.Fatal(e)
	}
	if v := h.Snapshot(now(60003)); v.SeedReady || len(v.Provisional.Minutes) != 0 || v.IgnoredBeforeBoundary != 1 {
		t.Fatal(v)
	}
	close(release)
	if e = <-done; e != nil {
		t.Fatal(e)
	}
	v := h.Snapshot(now(60004))
	if !v.SeedReady || v.Revoked || len(v.Seed) != 1 || len(v.Provisional.Minutes) != 1 || v.Seed[0].Bar.Volume != 500 || v.Provisional.Minutes[0].Observation.Bar.Volume != 3 || v.Provisional.Minutes[0].Observation.Bar.Confirmed != nil {
		t.Fatal(v)
	}
	first.ReceivedAt = at + 60005
	if e = h.Apply(1, first, now(60005)); e != nil {
		t.Fatal(e)
	}
	v = h.Snapshot(now(60006))
	if v.Provisional.Minutes[0].Observation.Bar.Volume != 3 {
		t.Fatal("duplicate volume")
	}
	if e = h.Apply(2, first, now(60006)); !errors.Is(e, ErrEpoch) {
		t.Fatal(e)
	}
	if e = h.MarkGap(1, "disconnect"); e != nil {
		t.Fatal(e)
	}
	if v = h.Snapshot(now(60007)); !v.Revoked || len(v.Provisional.Minutes) != 0 {
		t.Fatal(v)
	}
}
func TestHandoffRejectsSeedOverlapAndDisconnectDuringRead(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	for _, gap := range []bool{false, true} {
		h, e := NewHandoff(in.Dataset, c, 1, StreamConfig{RetainMinutes: 2, MaxTrades: 2}, time.UnixMilli(at+1), 1)
		if e != nil {
			t.Fatal(e)
		}
		r := refFixture(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
			if gap {
				_ = h.MarkGap(1, "disconnect")
				return storage.CacheView{}, nil
			}
			return storage.CacheView{Bars: []storage.Observation{{Bar: hub.Bar{OpenAt: at + 60000, Open: "10", High: "10", Low: "10", Close: "10"}, ReceivedAt: at + 60001, Revision: 1, CommitID: 1}}}, nil
		})
		if e = h.LoadSeed(context.Background(), r, 1, time.UnixMilli(at+60002)); e == nil {
			t.Fatal("invalid seed admitted")
		}
		if v := h.Snapshot(time.UnixMilli(at + 60003)); !v.Revoked || v.SeedReady || len(v.Provisional.Minutes) > 0 {
			t.Fatal(v)
		}
	}
}
