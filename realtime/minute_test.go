package realtime

import (
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func minuteFixture(t *testing.T) (MinuteInput, *calendar.Calendar, time.Time) {
	t.Helper()
	c, e := calendar.BundledDiagnostic("AAPL.US", "longbridge-openapi-go-v0.31.0@2026-12-08")
	if e != nil {
		t.Fatal(e)
	}
	at := time.Date(2026, 12, 1, 14, 30, 0, 0, time.UTC).UnixMilli()
	basis, e := MinuteBasis(c)
	if e != nil {
		t.Fatal(e)
	}
	return MinuteInput{Dataset: storage.Dataset{Symbol: "US:AAPL", Period: "1m", Session: "regular", Adjustment: "none", Source: "fixture", Scope: "scope", Basis: basis}, Epoch: 1, OpenAt: at}, c, time.UnixMilli(at + 120000)
}
func TestMinuteCausalDeterministic(t *testing.T) {
	in, c, now := minuteFixture(t)
	at := in.OpenAt
	a := Trade{ID: "a", Sequence: 1, EventAt: at + 100, ReceivedAt: at + 1000, Price: "10.000000000000001", Size: 2}
	b := Trade{ID: "b", Sequence: 2, EventAt: at + 100, ReceivedAt: at + 5000, Price: "10.000000000000002", Size: 3}
	z := Trade{ID: "z", Sequence: 3, EventAt: at + 500, ReceivedAt: at + 10000, Price: "9.999999999999999", Size: 5}
	repeat := a
	repeat.ReceivedAt = at + 20000
	in.Trades = []Trade{z, repeat, b, a}
	got, e := AggregateMinute(in, c, now)
	if e != nil || got == nil || got.Bar.Open != a.Price || got.Bar.Close != z.Price || got.Bar.High != b.Price || got.Bar.Low != z.Price || got.Bar.Volume != 10 || got.ReceivedAt != z.ReceivedAt || got.Bar.Confirmed != nil || *got.Bar.CloseAt != at+60000 {
		t.Fatal(got, e)
	}
	in.Trades = []Trade{a, b, repeat, z}
	same, e := AggregateMinute(in, c, now)
	if e != nil || !reflect.DeepEqual(got, same) {
		t.Fatal(got, same, e)
	}
	if _, e = AggregateMinute(in, c, time.UnixMilli(at+1500)); !errors.Is(e, hub.ErrInvalid) {
		t.Fatal("future receipt", e)
	}
	in.Trades = nil
	if v, e := AggregateMinute(in, c, now); v != nil || e != nil {
		t.Fatal(v, e)
	}
}
func TestMinuteRejectsInvalidSemantics(t *testing.T) {
	in, c, now := minuteFixture(t)
	at := in.OpenAt
	a := Trade{ID: "a", Sequence: 1, EventAt: at, ReceivedAt: at + 1, Price: "10", Size: 1}
	in.Trades = []Trade{a}
	for _, tc := range []struct {
		name   string
		change func(*MinuteInput)
		want   error
	}{
		{"duplicate conflict", func(i *MinuteInput) { x := a; x.Size++; i.Trades = append(i.Trades, x) }, ErrTradeConflict},
		{"sequence conflict", func(i *MinuteInput) { x := a; x.ID = "b"; i.Trades = append(i.Trades, x) }, ErrTradeConflict},
		{"future", func(i *MinuteInput) { i.Trades[0].ReceivedAt = now.UnixMilli() + 1 }, hub.ErrInvalid},
		{"out of bucket", func(i *MinuteInput) { i.Trades[0].EventAt = at + 60000; i.Trades[0].ReceivedAt = at + 60001 }, hub.ErrInvalid},
		{"overflow", func(i *MinuteInput) {
			i.Trades[0].Size = math.MaxInt64
			x := a
			x.ID = "b"
			x.Sequence = 2
			i.Trades = append(i.Trades, x)
		}, hub.ErrInvalid},
		{"historical basis", func(i *MinuteInput) { i.Dataset.Basis = "date-v1" }, hub.ErrUnsupported},
		{"mixed market", func(i *MinuteInput) { i.Dataset.Symbol = "700.HK" }, hub.ErrInvalid},
		{"no epoch", func(i *MinuteInput) { i.Epoch = 0 }, hub.ErrInvalid},
		{"outside session", func(i *MinuteInput) { i.OpenAt -= 60000 }, hub.ErrUnsupported},
		{"budget", func(i *MinuteInput) { i.Trades = make([]Trade, MaxMinuteTrades+1) }, ErrTradeBudget},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := in
			x.Trades = append([]Trade(nil), in.Trades...)
			tc.change(&x)
			if _, e := AggregateMinute(x, c, now); !errors.Is(e, tc.want) {
				t.Fatal(e)
			}
		})
	}
}
