package hub

import (
	"testing"
	"time"
)

// H05/H07: a late trade on an already-confirmed bar is a revision of that bar,
// not a hole in the series. It must emit a new row with an incremented Revision,
// stay PROVISIONAL (a post-confirm change is not itself final), update the live
// cache, and leave the series usable.
func TestLateTradeOnConfirmedBarEmitsRevision(t *testing.T) {
	closeAt := time.Date(2026, 11, 25, 16, 0, 0, 0, tzNewYork)
	day := closeAt.Format("2006-01-02")
	agg := newCandlestickAggregator("realtime")
	agg.setCalendar(MarketUS, day, day, []string{day}, nil, closeAt.Add(-time.Hour), 2*time.Hour)
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: closeAt.Add(-30 * time.Second).Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday,
	}})
	confirmed := agg.FinalizeDue(closeAt.Add(candleFinalizationGrace))
	if len(confirmed) != 1 || !confirmed[0].IsConfirmed {
		t.Fatalf("finalize = %+v, want one confirmed row", confirmed)
	}

	late := []NormalizedTrade{{
		Time: closeAt.Add(-20 * time.Second).Unix(), Price: 101, Volume: 2, TradeSession: TradeSessionIntraday,
	}}
	events := agg.onTrades("SOXL.US", MarketUS, late)
	if len(events) != 1 {
		t.Fatalf("late events = %+v, want one revised row", events)
	}
	row := events[0]
	if row.IsConfirmed || row.Candlestick.Quality != CandleQualityProvisional {
		t.Fatalf("revised row %+v: want PROVISIONAL and not confirmed", row)
	}
	if row.Candlestick.Revision != 1 {
		t.Fatalf("Revision = %d, want 1", row.Candlestick.Revision)
	}
	if row.Candlestick.Close != 101 || row.Candlestick.Volume != 3 {
		t.Fatalf("revised bar = %+v, want close=101 volume=3", row.Candlestick)
	}
	if got := agg.dirtySeriesCount(); got != 0 {
		t.Fatalf("dirtySeriesCount = %d, a late revision must not invalidate the series", got)
	}

	// The revision is visible in the same bar storage that feeds live snapshots.
	bars := agg.series["SOXL.US"][Period1m].bars
	if len(bars) == 0 || bars[len(bars)-1].Revision != 1 || bars[len(bars)-1].Close != 101 {
		t.Fatalf("cached revised bar = %+v, want revision=1 close=101", bars)
	}

	// Replaying the same late trade must not bump Revision again.
	if replay := agg.onTrades("SOXL.US", MarketUS, late); len(replay) != 0 {
		t.Fatalf("replay produced %+v, want no event", replay)
	}
	bars = agg.series["SOXL.US"][Period1m].bars
	if bars[len(bars)-1].Revision != 1 {
		t.Fatalf("replay changed Revision to %d", bars[len(bars)-1].Revision)
	}

	// A revised confirmed bar must not be re-confirmed by a later finalize tick.
	if again := agg.FinalizeDue(closeAt.Add(2 * candleFinalizationGrace)); len(again) != 0 {
		t.Fatalf("re-finalize = %+v, want no event", again)
	}
}
