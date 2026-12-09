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
	q.Period = "5m"
	if err := s.DesktopCandleStream(context.Background(), q, func(DesktopCandleEvent) error {
		t.Fatal("unsupported stream published")
		return nil
	}); !errors.Is(err, ErrUnsupported) {
		t.Fatal(err)
	}
	q.Adjustment = "none"
	q.Period = "1m"
	if err := s.DesktopCandleStream(context.Background(), q, func(DesktopCandleEvent) error { return nil }); !errors.Is(err, ErrUnsupported) {
		t.Fatal(err)
	}
}

func TestDesktopCandleImmediateOverlapAndRepair(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 12, 9, 10, 1, 0, 0, loc)
	now := start.Add(20 * time.Second)
	q := Query{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Count: 10}
	m := DesktopCandleMetadata{Board: "USMain", From: "2026-12-08", To: "2026-12-10", TradeDays: []string{"2026-12-09"}, FetchedAt: start.Add(-time.Minute)}
	s, err := newDesktopCandleState(q, m, now)
	if err != nil {
		t.Fatal(err)
	}
	s.boundary = start.UnixMilli()
	seed := Series{Symbol: q.Symbol, Period: q.Period, Session: q.Session, Adjustment: q.Adjustment, Source: "longbridge", Bars: []Bar{{OpenAt: s.boundary, Open: "100", High: "100", Low: "100", Close: "100", Volume: 50}}}
	if err := s.seed(seed); err != nil {
		t.Fatal(err)
	}
	batch := TradeBatch{Symbol: q.Symbol, Sequence: 1, ReceivedAt: now.UnixMilli(), Trades: []BatchTrade{
		{EventAt: start.Add(10 * time.Second).UnixMilli(), Price: "101", Size: 10, Session: "regular"},
	}}
	if !hasCurrentRegularTrade(batch) {
		t.Fatal("current trade did not open bootstrap")
	}
	events, err := s.apply(batch, now)
	if err != nil || len(events) != 1 || events[0].Bar.Close != "101" || !events[0].Ambiguous || events[0].LocalClosed {
		t.Fatal(events, err)
	}
	if due := s.dueRepairs(start.Add(64 * time.Second)); len(due) != 0 {
		t.Fatal("premature repair", due)
	}
	now = start.Add(65 * time.Second)
	due := s.dueRepairs(now)
	if len(due) != 1 || due[0] != s.boundary {
		t.Fatal(due)
	}
	seed.Bars[0].High, seed.Bars[0].Close, seed.Bars[0].Volume = "102", "102", 55
	fixed, err := s.repair(due, seed, nil, now)
	if err != nil || len(fixed) != 1 || fixed[0].Quality != "provider_corrected" || fixed[0].Bar.Volume != 55 || fixed[0].Bar.Confirmed != nil {
		t.Fatal(fixed, err)
	}
	events, err = s.apply(batch, now)
	if err != nil || len(events) != 0 {
		t.Fatal("late trade overwrote corrected bar", events, err)
	}
}

func TestDesktopCandleRepairRetriesAreBounded(t *testing.T) {
	open := time.Date(2026, 12, 9, 15, 1, 0, 0, time.UTC)
	s := &desktopCandleState{pending: make(map[int64]candleRepair), repaired: make(map[int64]bool)}
	s.scheduleRepair(open.UnixMilli())
	now := open.Add(candleRepairWait)
	for i := 0; i < candleMaxRetries; i++ {
		due := s.dueRepairs(now)
		if len(due) != 1 {
			t.Fatal("missing retry", i, due)
		}
		_, err := s.repair(due, Series{}, ErrCapacity, now)
		if i == candleMaxRetries-1 {
			if !errors.Is(err, ErrTradeInterrupted) {
				t.Fatal("retry budget not exhausted", err)
			}
		} else if err != nil {
			t.Fatal(err)
		}
		now = now.Add(candleRetryWait)
	}
}

func TestDesktopCandleGapRepairUsesProviderRowsOnly(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 12, 9, 10, 1, 0, 0, loc)
	now := start.Add(3 * time.Minute)
	q := Query{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Count: 10}
	m := DesktopCandleMetadata{Board: "USMain", From: "2026-12-08", To: "2026-12-10", TradeDays: []string{"2026-12-09"}, FetchedAt: start.Add(-time.Minute)}
	s, err := newDesktopCandleState(q, m, now)
	if err != nil {
		t.Fatal(err)
	}
	s.boundary = start.UnixMilli()
	s.lastMinute = s.boundary
	s.pending = make(map[int64]candleRepair)
	s.repaired = make(map[int64]bool)
	if err := s.observeMinute(start.Add(3 * time.Minute).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	first, second := start.Add(time.Minute).UnixMilli(), start.Add(2*time.Minute).UnixMilli()
	if len(s.pending) != 2 || !s.pending[first].missing || !s.pending[second].missing {
		t.Fatal(s.pending)
	}
	series := Series{Symbol: q.Symbol, Period: q.Period, Session: q.Session, Adjustment: q.Adjustment, Source: "longbridge", Bars: []Bar{{OpenAt: first, Open: "100", High: "101", Low: "100", Close: "101", Volume: 20}}}
	now = start.Add(4 * time.Minute)
	events, err := s.repair(s.dueRepairs(now), series, nil, now)
	if err != nil || len(events) != 1 || events[0].Bar == nil || events[0].Bar.OpenAt != first {
		t.Fatal(events, err)
	}
	for i := 1; i < candleMaxRetries; i++ {
		now = now.Add(candleRetryWait)
		events, err = s.repair(s.dueRepairs(now), series, nil, now)
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(events) != 1 || events[0].Kind != "gap" || events[0].Bar != nil || events[0].GapFromMS != second || events[0].GapToMS != second+60000 {
		t.Fatal(events)
	}
	if err := s.observeMinute(start.Add(25 * time.Minute).UnixMilli()); !errors.Is(err, ErrTradeInterrupted) {
		t.Fatal("long gap requires snapshot", err)
	}
}
