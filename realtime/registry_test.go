package realtime

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

func TestRegistryIdentityReservationAndStaleCallback(t *testing.T) {
	in, c, _ := minuteFixture(t)
	r, e := NewRegistry(RegistryConfig{MaxStreams: 2, MaxTrades: 3})
	if e != nil {
		t.Fatal(e)
	}
	cfg := StreamConfig{RetainMinutes: 2, MaxTrades: 2}
	a, e := r.Register(in.Dataset, c, 1, cfg)
	if e != nil {
		t.Fatal(e)
	}
	alias := in.Dataset
	alias.Symbol = "AAPL.US"
	if _, e = r.Register(alias, c, 1, cfg); !errors.Is(e, ErrStreamExists) {
		t.Fatal(e)
	}
	b := alias
	b.Scope = "another"
	if _, e = r.Register(b, c, 1, cfg); !errors.Is(e, hub.ErrCapacity) {
		t.Fatal(e)
	}
	cfg.MaxTrades = 1
	z, e := r.Register(b, c, 1, cfg)
	if e != nil {
		t.Fatal(e)
	}
	other := alias
	other.Symbol = "MSFT.US"
	if _, e = r.Register(other, c, 1, cfg); !errors.Is(e, hub.ErrCapacity) {
		t.Fatal(e)
	}
	tr := Trade{ID: "a", Sequence: 1, EventAt: in.OpenAt + 1, ReceivedAt: in.OpenAt + 2, Price: "10", Size: 1}
	now := time.UnixMilli(tr.ReceivedAt)
	for _, id := range []Registration{a, z} {
		if _, e = r.Apply(id, 1, tr, now); e != nil {
			t.Fatal(e)
		}
	}
	if v := r.Stats(); v.Streams != 2 || v.ReservedTrades != 3 || v.RetainedTrades != 2 {
		t.Fatal(v)
	}
	if e = r.MarkGap(a, 1, "disconnect"); e != nil {
		t.Fatal(e)
	}
	v, e := r.Remove(a)
	if e != nil || !v.RepairRequired || v.Trades != 1 {
		t.Fatal(v, e)
	}
	newID, e := r.Register(alias, c, 1, StreamConfig{RetainMinutes: 2, MaxTrades: 2})
	if e != nil || newID == a {
		t.Fatal(newID, e)
	}
	if _, e = r.Apply(a, 1, tr, now); !errors.Is(e, ErrStreamMissing) {
		t.Fatal(e)
	}
	if v, e = r.Snapshot(newID); e != nil || v.Trades != 0 || v.RepairRequired {
		t.Fatal(v, e)
	}
	if _, e = r.Apply(newID, 1, tr, now); e != nil {
		t.Fatal(e)
	}
	if e = r.ResetEpoch(newID, 2, now); e != nil {
		t.Fatal(e)
	}
	if _, e = r.Apply(newID, 1, tr, now); !errors.Is(e, ErrEpoch) {
		t.Fatal(e)
	}
	if e = r.Advance(z, now.Add(2*time.Minute)); e != nil {
		t.Fatal(e)
	}
	if v := r.Stats(); v.Streams != 2 || v.ReservedTrades != 3 || v.RetainedTrades != 0 {
		t.Fatal(v)
	}
}

func TestRegistryConcurrentRemoval(t *testing.T) {
	in, c, _ := minuteFixture(t)
	r, _ := NewRegistry(RegistryConfig{MaxStreams: 1, MaxTrades: 1})
	id, e := r.Register(in.Dataset, c, 1, StreamConfig{RetainMinutes: 1, MaxTrades: 1})
	if e != nil {
		t.Fatal(e)
	}
	tr := Trade{ID: "a", Sequence: 1, EventAt: in.OpenAt + 1, ReceivedAt: in.OpenAt + 2, Price: "10", Size: 1}
	now := time.UnixMilli(tr.ReceivedAt)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, e := r.Apply(id, 1, tr, now); e != nil && !errors.Is(e, ErrStreamMissing) {
				t.Error(e)
			}
			_ = r.Stats()
		}()
	}
	v, e := r.Remove(id)
	if e != nil || v.Trades > 1 {
		t.Fatal(v, e)
	}
	wg.Wait()
	if v := r.Stats(); v.Streams != 0 || v.ReservedTrades != 0 || v.RetainedTrades != 0 {
		t.Fatal(v)
	}
	if _, e = r.Remove(id); !errors.Is(e, ErrStreamMissing) {
		t.Fatal(e)
	}
}
