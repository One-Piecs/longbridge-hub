package realtime

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type refFixture func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error)

func (f refFixture) View(c context.Context, d storage.Dataset, i storage.Interval, n int) (storage.CacheView, error) {
	return f(c, d, i, n)
}

func TestCompareCachedMinutesIdentityAndCausality(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	s, e := NewStream(in.Dataset, c, 1, StreamConfig{RetainMinutes: 6, MaxTrades: 10})
	if e != nil {
		t.Fatal(e)
	}
	for i, minute := range []int64{0, 1, 3} {
		event := at + minute*60000 + 1
		trade := Trade{ID: string(rune('a' + i)), Sequence: uint64(i + 1), EventAt: event, ReceivedAt: event + 1, Price: "10", Size: 2}
		if _, e = s.Apply(1, trade, time.UnixMilli(event+2)); e != nil {
			t.Fatal(e)
		}
	}
	now := time.UnixMilli(at + 4*60000)
	if e = s.Advance(now); e != nil {
		t.Fatal(e)
	}
	if e = s.MarkGap(1, "disconnect"); e != nil {
		t.Fatal(e)
	}
	snap := s.Snapshot()
	ref := in.Dataset
	ref.Basis = "date-v1"
	ref.Symbol = "AAPL.US"
	want := storage.Interval{Start: at, End: at + 4*60000}
	makeRef := func(open int64, price string, size int64) storage.Observation {
		return storage.Observation{Bar: hub.Bar{OpenAt: open, Open: price, High: price, Low: price, Close: price, Volume: size}, ReceivedAt: now.UnixMilli(), Revision: 1, CommitID: 7}
	}
	v := storage.CacheView{Bars: []storage.Observation{makeRef(at, "10.00", 2), makeRef(at+60000, "10.000000000000001", 3), makeRef(at+120000, "10", 2)}, Coverage: []storage.CoverageRange{{Interval: want, Status: storage.CoverageUnknown, Evidence: "fixture"}}}
	reads := 0
	r := refFixture(func(_ context.Context, d storage.Dataset, i storage.Interval, n int) (storage.CacheView, error) {
		reads++
		if d != ref || i != want || n != 1000 {
			t.Fatal(d, i, n)
		}
		return v, nil
	})
	report, e := CompareCachedMinutes(context.Background(), r, snap, ref, want, now)
	if e != nil || report.ReferenceComplete || !report.RepairRequired || len(report.ReferenceMissing) != 1 || len(report.Differences) != 4 {
		t.Fatal(report, e)
	}
	wantStatus := []string{"match", "mismatch", "reference_only", "provisional_only"}
	for i, d := range report.Differences {
		if d.Status != wantStatus[i] || d.OpenAt != at+int64(i)*60000 {
			t.Fatal(d)
		}
	}
	if !reflect.DeepEqual(report.Differences[1].Fields, []string{"open", "high", "low", "close", "volume"}) || report.Differences[0].ReferenceCommitID != 7 || report.Differences[0].LocalKnownAt != at+3 {
		t.Fatal(report)
	}
	if !reflect.DeepEqual(snap, s.Snapshot()) {
		t.Fatal("stream mutated")
	}
	bad := ref
	bad.Scope = "other"
	if _, e = CompareCachedMinutes(context.Background(), r, snap, bad, want, now); !errors.Is(e, hub.ErrUnsupported) || reads != 1 {
		t.Fatal(e, reads)
	}
	if _, e = CompareCachedMinutes(context.Background(), r, snap, ref, want, now.Add(-time.Millisecond)); !errors.Is(e, hub.ErrInvalid) || reads != 1 {
		t.Fatal(e, reads)
	}
	v.Bars[0].ReceivedAt = now.UnixMilli() + 1
	if _, e = CompareCachedMinutes(context.Background(), r, snap, ref, want, now); !errors.Is(e, hub.ErrInvalid) {
		t.Fatal(e)
	}
	v.Bars[0].ReceivedAt = now.UnixMilli()
	next := at
	v.NextFrom = &next
	if _, e = CompareCachedMinutes(context.Background(), r, snap, ref, want, now); !errors.Is(e, ErrReferenceTruncated) {
		t.Fatal(e)
	}
}
func TestCompareEmptyDoesNotInventMissingBars(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	s, e := NewStream(in.Dataset, c, 1, StreamConfig{RetainMinutes: 2, MaxTrades: 1})
	if e != nil {
		t.Fatal(e)
	}
	now := time.UnixMilli(at + 60000)
	if e = s.Advance(now); e != nil {
		t.Fatal(e)
	}
	ref := in.Dataset
	ref.Basis = "date-v1"
	r := refFixture(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		return storage.CacheView{}, nil
	})
	v, e := CompareCachedMinutes(context.Background(), r, s.Snapshot(), ref, storage.Interval{Start: at, End: at + 60000}, now)
	if e != nil || v.ReferenceComplete || len(v.Differences) != 0 || len(v.ReferenceMissing) != 1 {
		t.Fatal(v, e)
	}
}
