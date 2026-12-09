package hub

import (
	"context"
	"testing"
	"time"
)

type displayHistoryFixture struct {
	Provider
	calls int
}

func (p *displayHistoryFixture) DesktopHistory(_ context.Context, q Query, _ int64) (Series, error) {
	p.calls++
	return Series{Symbol: q.Symbol, Period: q.Period, Session: q.Session, Adjustment: q.Adjustment, Source: "longbridge", Bars: []Bar{{OpenAt: 1, Open: "1", High: "1", Low: "1", Close: "1"}}}, nil
}

func TestDesktopHistorySessionAndBudget(t *testing.T) {
	p := &displayHistoryFixture{}
	s, err := NewQuoteService(New(p, 10, 10), DefaultQuotePolicy())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Drain()
	ctx := context.Background()
	q := Query{Symbol: "AAPL.US", Period: "1m", Adjustment: "forward", Session: "all", Count: 2}
	for i := 0; i < 24; i++ {
		out, err := s.DesktopHistory(ctx, q, 0)
		if err != nil || out.Session != "all" {
			t.Fatal(out, err)
		}
	}
	if _, err := s.DesktopHistory(ctx, q, 0); err != ErrCapacity || p.calls != 24 {
		t.Fatal("recent quota", err, p.calls)
	}
	if _, err := s.DesktopHistory(ctx, q, time.Now().Add(-time.Hour).UnixMilli()); err != nil {
		t.Fatal("offset lane blocked by recent quota", err)
	}
	q.Symbol = "700.HK"
	if _, err := s.DesktopHistory(ctx, q, 0); err != ErrInvalid || p.calls != 25 {
		t.Fatal("unsupported session", err, p.calls)
	}
}
