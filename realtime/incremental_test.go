package realtime

import (
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"testing"
	"time"
)

func TestIncrementalMatchesBatch(t *testing.T) {
	in, c, _ := minuteFixture(t)
	s, e := NewStream(in.Dataset, c, 1, StreamConfig{RetainMinutes: 2, MaxTrades: 1000})
	if e != nil {
		t.Fatal(e)
	}
	rng := rand.New(rand.NewSource(42))
	prices := []string{"10", "10.00", "10.000000000000001", "9.999999999999999", "11.01", "00011.010"}
	for i := 0; i < 250; i++ {
		tr := Trade{ID: fmt.Sprint(i), Sequence: uint64(i + 1), EventAt: in.OpenAt + int64(rng.Intn(500)), ReceivedAt: in.OpenAt + int64(1000+i), Price: prices[rng.Intn(len(prices))], Size: int64(1 + rng.Intn(20))}
		now := time.UnixMilli(tr.ReceivedAt)
		u, e := s.Apply(1, tr, now)
		if e != nil {
			t.Fatal(e)
		}
		in.Trades = append(in.Trades, tr)
		want, e := AggregateMinute(in, c, now)
		if e != nil || !reflect.DeepEqual(&u.Observation, want) || u.LocalRevision != uint64(i+1) {
			t.Fatalf("prefix %d: got %+v want %+v err %v", i, u, want, e)
		}
	}
	before := s.Snapshot()
	tr := Trade{ID: "overflow", Sequence: 1001, EventAt: in.OpenAt, ReceivedAt: in.OpenAt + 2000, Price: "100", Size: math.MaxInt64}
	if _, e = s.Apply(1, tr, time.UnixMilli(tr.ReceivedAt)); e == nil {
		t.Fatal("overflow accepted")
	}
	after := s.Snapshot()
	if !reflect.DeepEqual(before.Minutes, after.Minutes) || before.Trades != after.Trades || !after.RepairRequired {
		t.Fatal("rejected update mutated aggregate")
	}
}

func BenchmarkStream1000(b *testing.B) {
	in, c, _ := minuteFixture(b)
	trades := make([]Trade, 1000)
	for i := range trades {
		trades[i] = Trade{ID: fmt.Sprint(i), Sequence: uint64(i + 1), EventAt: in.OpenAt + int64(i), ReceivedAt: in.OpenAt + int64(i+1), Price: "10.0123456789", Size: 1}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s, e := NewStream(in.Dataset, c, 1, StreamConfig{RetainMinutes: 2, MaxTrades: 1000})
		if e != nil {
			b.Fatal(e)
		}
		for _, tr := range trades {
			if _, e = s.Apply(1, tr, time.UnixMilli(tr.ReceivedAt)); e != nil {
				b.Fatal(e)
			}
		}
	}
}
