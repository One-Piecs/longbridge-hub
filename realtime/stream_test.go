package realtime

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

func TestStreamLateRevisionEpochAndRetention(t *testing.T) {
	in, c, _ := minuteFixture(t)
	at := in.OpenAt
	s, err := NewStream(in.Dataset, c, 1, StreamConfig{RetainMinutes: 2, MaxTrades: 3})
	if err != nil {
		t.Fatal(err)
	}
	a := Trade{ID: "a", Sequence: 1, EventAt: at + 500, ReceivedAt: at + 1000, Price: "11", Size: 2}
	now := func(ms int64) time.Time { return time.UnixMilli(at + ms) }
	u, err := s.Apply(1, a, now(1000))
	if err != nil || u.LocalRevision != 1 || u.KnownAt != at+1000 || u.Late {
		t.Fatal(u, err)
	}
	*u.Observation.Bar.CloseAt = 0
	late := Trade{ID: "b", Sequence: 2, EventAt: at + 100, ReceivedAt: at + 61000, Price: "9", Size: 3}
	u, err = s.Apply(1, late, now(61000))
	if err != nil || u.LocalRevision != 2 || !u.Late || u.Observation.Bar.Open != "9" || u.Observation.Bar.Close != "11" || u.Observation.Bar.Volume != 5 || u.Observation.Bar.Confirmed != nil {
		t.Fatal(u, err)
	}
	a.ReceivedAt = at + 62000
	if u, err = s.Apply(1, a, now(62000)); err != nil || u != nil {
		t.Fatal(u, err)
	}
	v := s.Snapshot()
	if v.Trades != 2 || v.RepairRequired || v.Minutes[0].LocalRevision != 2 || *v.Minutes[0].Observation.Bar.CloseAt != at+60000 {
		t.Fatal(v)
	}
	*v.Minutes[0].Observation.Bar.CloseAt = 0
	if *s.Snapshot().Minutes[0].Observation.Bar.CloseAt != at+60000 {
		t.Fatal("mutable snapshot")
	}
	if err = s.Advance(now(120000)); err != nil {
		t.Fatal(err)
	}
	v = s.Snapshot()
	if v.Trades != 0 || len(v.Minutes) != 0 || v.DiscardedMinutes != 1 || v.RepairRequired {
		t.Fatal(v)
	}
	late.ReceivedAt = at + 120001
	if _, err = s.Apply(1, late, now(120001)); !errors.Is(err, ErrLateTrade) {
		t.Fatal(err)
	}
	if v = s.Snapshot(); !v.RepairRequired || v.LastGap != "late_trade" || v.GapCount != 1 {
		t.Fatal(v)
	}
	if err = s.ResetEpoch(2, now(120002)); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Apply(1, late, now(120003)); !errors.Is(err, ErrEpoch) {
		t.Fatal(err)
	}
	if err = s.Advance(now(120001)); !errors.Is(err, ErrClock) {
		t.Fatal(err)
	}
	v = s.Snapshot()
	if v.Epoch != 2 || v.Trades != 0 || !v.RepairRequired || v.GapCount != 2 || v.LastGap != "epoch_changed" {
		t.Fatal(v)
	}
	fresh := Trade{ID: "a", Sequence: 1, EventAt: at + 120000, ReceivedAt: at + 120003, Price: "13", Size: 4}
	if u, err = s.Apply(2, fresh, now(120003)); err != nil || u.Epoch != 2 || u.LocalRevision != 1 || u.Observation.Bar.Volume != 4 {
		t.Fatal(u, err)
	}
}
func TestStreamBoundsConflictAndConcurrentDuplicate(t *testing.T) {
	in, c, _ := minuteFixture(t)
	at := in.OpenAt
	s, err := NewStream(in.Dataset, c, 1, StreamConfig{RetainMinutes: 2, MaxTrades: 1})
	if err != nil {
		t.Fatal(err)
	}
	a := Trade{ID: "a", Sequence: 1, EventAt: at + 10, ReceivedAt: at + 20, Price: "10", Size: 1}
	now := time.UnixMilli(at + 60001)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, e := s.Apply(1, a, now); e != nil {
				t.Error(e)
			}
			_ = s.Snapshot()
		}()
	}
	wg.Wait()
	if v := s.Snapshot(); v.Trades != 1 || len(v.Minutes) != 1 || v.Minutes[0].LocalRevision != 1 || v.RepairRequired {
		t.Fatal(v)
	}
	x := a
	x.EventAt = at + 60000
	x.ReceivedAt = at + 60001
	if _, e := s.Apply(1, x, now); !errors.Is(e, ErrTradeConflict) {
		t.Fatal(e)
	}
	x.ID = "b"
	x.Sequence = 2
	if _, e := s.Apply(1, x, now); !errors.Is(e, ErrTradeBudget) {
		t.Fatal(e)
	}
	if e := s.MarkGap(1, "upstream_discontinuity"); e != nil {
		t.Fatal(e)
	}
	if v := s.Snapshot(); v.Trades != 1 || v.GapCount != 3 || !v.RepairRequired {
		t.Fatal(v)
	}
	x.ReceivedAt = at + 60002
	if _, e := s.Apply(1, x, now); !errors.Is(e, hub.ErrInvalid) {
		t.Fatal(e)
	}
	if v := s.Snapshot(); v.GapCount != 4 || v.Trades != 1 {
		t.Fatal(v)
	}
}

func TestStreamResetDiscardsOverlappingMinute(t *testing.T) {
	in, c, _ := minuteFixture(t)
	at := in.OpenAt
	s, e := NewStream(in.Dataset, c, 1, StreamConfig{RetainMinutes: 2, MaxTrades: 2})
	if e != nil {
		t.Fatal(e)
	}
	trade := Trade{ID: "a", Sequence: 1, EventAt: at + 1, ReceivedAt: at + 2, Price: "10", Size: 4}
	if _, e = s.Apply(1, trade, time.UnixMilli(at+2)); e != nil {
		t.Fatal(e)
	}
	if e = s.ResetEpoch(2, time.UnixMilli(at+3)); e != nil {
		t.Fatal(e)
	}
	if v := s.Snapshot(); v.Trades != 0 || len(v.Minutes) != 0 || v.DiscardedMinutes != 1 || !v.RepairRequired {
		t.Fatal(v)
	}
	trade.ReceivedAt = at + 4
	trade.Size = 5
	u, e := s.Apply(2, trade, time.UnixMilli(at+4))
	if e != nil || u.Epoch != 2 || u.LocalRevision != 1 || u.Observation.Bar.Volume != 5 {
		t.Fatal(u, e)
	}
}
