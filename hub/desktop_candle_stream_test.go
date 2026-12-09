package hub

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDesktopCandleStateDisjointSeedAndV2TradeMask(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 12, 9, 10, 1, 0, 0, loc)
	now := start.Add(30 * time.Second)
	q := Query{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Count: 10}
	m := DesktopCandleMetadata{Board: "USMain", From: "2026-12-08", To: "2026-12-10", TradeDays: []string{"2026-12-08", "2026-12-09", "2026-12-10"}, FetchedAt: start.Add(-time.Minute)}
	s, err := newDesktopCandleState(q, m, now)
	if err != nil {
		t.Fatal(err)
	}
	s.boundary = start.UnixMilli()
	seed := Series{Bars: []Bar{{OpenAt: start.Add(-time.Minute).UnixMilli(), Open: "100", High: "100", Low: "100", Close: "100", Volume: 50}}}
	if err := s.seed(seed); err != nil {
		t.Fatal(err)
	}
	batch := TradeBatch{Symbol: q.Symbol, Sequence: 1, ReceivedAt: now.UnixMilli(), Trades: []BatchTrade{
		{EventAt: start.Add(-time.Second).UnixMilli(), Price: "999", Size: 99, Session: "regular"},
		{EventAt: start.Add(time.Second).UnixMilli(), Price: "101", Size: 10, Session: "regular"},
		{EventAt: start.Add(2 * time.Second).UnixMilli(), Price: "200", Size: 3, Session: "regular", TradeType: "I"},
		{EventAt: start.Add(3 * time.Second).UnixMilli(), Price: "102", Size: 2, Session: "regular"},
	}}
	events, err := s.apply(batch, now)
	if err != nil || len(events) == 0 {
		t.Fatal(events, err)
	}
	last := events[len(events)-1]
	if last.Bar == nil || last.Bar.OpenAt != start.UnixMilli() || last.Bar.Open != "101" || last.Bar.High != "102" || last.Bar.Close != "102" || last.Bar.Volume != 15 || last.Bar.Confirmed != nil || last.Quality != "provisional" {
		t.Fatal(last)
	}
}

func TestDesktopCandleStreamRejectsUnsupportedScopeBeforeProviderWork(t *testing.T) {
	s, err := NewQuoteService(New(&fake{}, 4, 4), DefaultQuotePolicy())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Drain()
	q := Query{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "forward", Count: 10}
	if err := s.DesktopCandleStream(context.Background(), q, func(DesktopCandleEvent) error {
		t.Fatal("unsupported stream published")
		return nil
	}); !errors.Is(err, ErrUnsupported) {
		t.Fatal(err)
	}
	q.Adjustment = "none"
	if err := s.DesktopCandleStream(context.Background(), q, func(DesktopCandleEvent) error { return nil }); !errors.Is(err, ErrUnsupported) {
		t.Fatal(err)
	}
}
