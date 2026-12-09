package hub

import (
	"errors"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/internal/candleagg"
)

func TestDesktopQuoteLedgerRejectsConflicts(t *testing.T) {
	var l desktopQuoteLedger
	q := Quote{SourceSequence: 1, EventAt: 1000, Last: "100"}
	if dup, err := l.accept(q); dup || err != nil {
		t.Fatal(dup, err)
	}
	q.ReceivedAt++
	if dup, err := l.accept(q); !dup || err != nil {
		t.Fatal(dup, err)
	}
	q.Last = "101"
	if _, err := l.accept(q); !errors.Is(err, ErrTradeInterrupted) {
		t.Fatal(err)
	}
	q.SourceSequence = 2
	if dup, err := l.accept(q); dup || err != nil {
		t.Fatal(dup, err)
	}
}

func TestQuoteDailyAndIndexUseOriginalV2Aggregation(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 9, 10, 1, 10, 0, loc)
	for _, c := range []struct {
		period, board string
		open          int64
		volume        int64
	}{
		{"1d", "USMain", time.Date(2026, 12, 9, 0, 0, 0, 0, loc).UnixMilli(), 1200},
		{"1m", "USDJI", at.Truncate(time.Minute).UnixMilli(), 9},
	} {
		q := Query{Symbol: "AAPL.US", Period: c.period, Session: "regular", Adjustment: "none", Count: 10}
		meta := DesktopCandleMetadata{Board: c.board, From: "2026-12-08", To: "2026-12-10", TradeDays: []string{"2026-12-09"}, FetchedAt: at.Add(-time.Minute)}
		s, err := newDesktopCandleState(q, meta, at)
		if err != nil {
			t.Fatal(err)
		}
		s.boundary = c.open
		// Empty live bucket, with a historical row strictly before it.
		seed := Series{Bars: []Bar{{OpenAt: c.open - 86400000, Open: "100", High: "100", Low: "100", Close: "100"}}}
		if err := s.seed(seed); err != nil {
			t.Fatal(err)
		}
		push := Quote{Symbol: q.Symbol, Last: "102", Session: "regular", Source: "longbridge", EventAt: at.UnixMilli(), ReceivedAt: at.UnixMilli(), SourceSequence: 1,
			Candle: DesktopQuoteFields{Native: true, Open: "100", High: "103", Low: "99", Volume: 1200, Turnover: "123456", CurrentVolume: 9, CurrentTurnover: "918"}}
		input, err := quoteCandleInput(push, candleagg.MarketUS, c.period == "1d", at)
		if err != nil {
			t.Fatal(err)
		}
		events, err := s.events(s.agg.OnQuote(input))
		if err != nil || len(events) != 1 || events[0].Bar == nil || events[0].Bar.OpenAt != c.open || events[0].Bar.Volume != c.volume {
			t.Fatal(c, events, err)
		}
	}
}
