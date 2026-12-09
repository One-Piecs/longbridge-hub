package realtime

import (
	"context"
	"errors"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"testing"
	"time"
)

func TestBatchHandoffReplayAndDistinctIdenticalExecutions(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	now := func(ms int64) time.Time { return time.UnixMilli(at + ms) }
	b, e := NewBatchHandoff(in.Dataset, c, 1, StreamConfig{RetainMinutes: 3, MaxTrades: 10}, now(1), 1)
	if e != nil {
		t.Fatal(e)
	}
	r := refFixture(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		return storage.CacheView{}, nil
	})
	if e = b.LoadSeed(context.Background(), r, 1, now(60000)); e != nil {
		t.Fatal(e)
	}
	x := BatchTrade{EventAt: at + 60001, Price: "10", Size: 3, Session: "regular"}
	p := TradeBatch{Symbol: "AAPL.US", Sequence: 11, ReceivedAt: at + 60002, Trades: []BatchTrade{x, x}}
	if e = b.Apply(1, p, now(60002)); e != nil {
		t.Fatal(e)
	}
	p.ReceivedAt++
	if e = b.Apply(1, p, now(60003)); e != nil {
		t.Fatal(e)
	}
	v := b.Snapshot(now(60003))
	if v.Revoked || v.DuplicateBatches != 1 || v.AcceptedBatches != 1 || len(v.Handoff.Provisional.Minutes) != 1 || v.Handoff.Provisional.Minutes[0].Observation.Bar.Volume != 6 {
		t.Fatal(v)
	}
	p.Sequence = 15
	p.ReceivedAt = at + 60004
	p.Trades = []BatchTrade{{EventAt: at + 60001, Price: "12", Size: 2, Session: "regular"}}
	if e = b.Apply(1, p, now(60004)); e != nil {
		t.Fatal(e)
	}
	v = b.Snapshot(now(60004))
	if v.Revoked || v.Handoff.Provisional.RepairRequired || v.Handoff.Provisional.Minutes[0].Observation.Bar.Close != "12" {
		t.Fatal(v)
	}
	if e = b.Apply(2, p, now(60005)); !errors.Is(e, ErrEpoch) {
		t.Fatal(e)
	}
	p.Trades[0].Size = 5
	if e = b.Apply(1, p, now(60005)); !errors.Is(e, ErrTradeConflict) {
		t.Fatal(e)
	}
	if v = b.Snapshot(now(60005)); !v.Revoked || len(v.Handoff.Provisional.Minutes) != 0 {
		t.Fatal(v)
	}
}
func TestBatchHandoffRejectsUnverifiedTypeAndPartialFailure(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	now := time.UnixMilli(at + 60003)
	for _, special := range []bool{false, true} {
		b, e := NewBatchHandoff(in.Dataset, c, 1, StreamConfig{RetainMinutes: 2, MaxTrades: 1}, time.UnixMilli(at+1), 1)
		if e != nil {
			t.Fatal(e)
		}
		r := refFixture(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
			return storage.CacheView{}, nil
		})
		if e = b.LoadSeed(context.Background(), r, 1, now); e != nil {
			t.Fatal(e)
		}
		x := BatchTrade{EventAt: at + 60001, Price: "10", Size: 3, Session: "regular"}
		y := x
		if special {
			y.TradeType = "I"
		}
		if e = b.Apply(1, TradeBatch{Symbol: "AAPL.US", Sequence: 1, ReceivedAt: at + 60002, Trades: []BatchTrade{x, y}}, now); e == nil {
			t.Fatal("batch admitted")
		}
		if v := b.Snapshot(now); !v.Revoked || len(v.Handoff.Provisional.Minutes) != 0 || v.AcceptedBatches != 0 {
			t.Fatal(v)
		}
	}
}
