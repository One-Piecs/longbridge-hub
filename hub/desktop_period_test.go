package hub

import (
	"context"
	"testing"
	"time"
)

func TestDesktopPeriodContractDoesNotWidenResearchQueries(t *testing.T) {
	p := &displayHistoryFixture{}
	s, err := NewQuoteService(New(p, 10, 10), DefaultQuotePolicy())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Drain()
	for period, minutes := range map[string]int{"2m": 2, "3m": 3, "10m": 10, "20m": 20, "45m": 45, "2h": 120, "3h": 180, "4h": 240} {
		q := Query{Symbol: "US:AAPL", Period: period, Adjustment: "forward", Session: "all", Count: 2}
		if _, err := Validate(q); err != ErrInvalid {
			t.Fatal("strict history unexpectedly widened", period, err)
		}
		if desktopCandlePeriod(period) != time.Duration(minutes)*time.Minute {
			t.Fatal("incorrect duration", period)
		}
		got, err := s.DesktopHistory(context.Background(), q, 0)
		if err != nil || got.Period != period || got.Symbol != "AAPL.US" || got.Session != "all" {
			t.Fatal(period, got, err)
		}
	}
	q := Query{Symbol: "AAPL.US", Period: "7m", Adjustment: "none", Session: "regular", Count: 2}
	if _, err := s.DesktopHistory(context.Background(), q, 0); err != ErrInvalid {
		t.Fatal("unsupported provider period", err)
	}
}
