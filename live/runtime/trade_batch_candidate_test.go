package runtime

import (
	"errors"
	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/realtime"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"github.com/longbridge/openapi-go/quote"
	"testing"
	"time"
)

func TestCandidateTradeBatchPreservesPositionsAndSeconds(t *testing.T) {
	t1 := &quote.Trade{Price: "10", Volume: 3, Timestamp: 1800000000, TradeSession: quote.TradeSessionNormal}
	p := &quote.PushTrade{Symbol: "AAPL.US", Sequence: 5, Trade: []*quote.Trade{t1, t1}}
	b, e := candidateTradeBatch(p, time.UnixMilli(1800000000001))
	if e != nil || len(b.Trades) != 2 || b.Trades[0].EventAt != 1800000000000 || b.Trades[0] != b.Trades[1] || b.Sequence != 5 || b.Trades[0].Session != "regular" {
		t.Fatal(b, e)
	}
	p.Trade[1] = nil
	if b, e = candidateTradeBatch(p, time.Now()); e == nil || len(b.Trades) != 0 {
		t.Fatal(b, e)
	}
}

func TestCandidateTradeAdapterRequiresOriginalAttemptAndACK(t *testing.T) {
	c, e := calendar.BundledDiagnostic("AAPL.US", "longbridge-openapi-go-v0.31.0@2026-12-08")
	if e != nil {
		t.Fatal(e)
	}
	basis, e := realtime.MinuteBasis(c)
	if e != nil {
		t.Fatal(e)
	}
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: basis}
	p, e := realtime.NewTradeProducer(d, c, realtime.StreamConfig{RetainMinutes: 2, MaxTrades: 10}, 1, 2)
	if e != nil {
		t.Fatal(e)
	}
	defer p.Close()
	at := time.Date(2026, 12, 1, 14, 30, 0, 0, time.UTC)
	a, e := p.Start(at)
	if e != nil {
		t.Fatal(e)
	}
	if e = ingestCandidateTrade(p, a, nil, at, at); !errors.Is(e, realtime.ErrProducerPending) {
		t.Fatal(e)
	}
	if e = p.Acknowledge(a, at.Add(time.Second)); e != nil {
		t.Fatal(e)
	}
	if e = ingestCandidateTrade(p, a, nil, at, at.Add(time.Second)); !errors.Is(e, realtime.ErrProducerPending) {
		t.Fatal(e)
	}
	if e = p.End(a); e != nil {
		t.Fatal(e)
	}
	b, e := p.Start(at.Add(2 * time.Second))
	if e != nil {
		t.Fatal(e)
	}
	if e = p.Acknowledge(b, at.Add(3*time.Second)); e != nil {
		t.Fatal(e)
	}
	now := at.Add(61 * time.Second)
	if e = ingestCandidateTrade(p, a, nil, now, now); !errors.Is(e, realtime.ErrEpoch) {
		t.Fatal(e)
	}
	raw := &quote.PushTrade{Symbol: "AAPL.US", Sequence: 1, Trade: []*quote.Trade{{Price: "100", Volume: 3, Timestamp: now.Unix(), TradeSession: quote.TradeSessionNormal}}}
	if e = ingestCandidateTrade(p, b, raw, now, now); e != nil {
		t.Fatal(e)
	}
	if e = ingestCandidateTrade(p, b, nil, now, now); !errors.Is(e, hub.ErrInvalid) {
		t.Fatal(e)
	}
	if e = p.End(b); !errors.Is(e, realtime.ErrEpoch) {
		t.Fatal("malformed current callback did not revoke", e)
	}
}
