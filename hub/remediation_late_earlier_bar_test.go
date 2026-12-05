package hub

import (
	"testing"
	"time"
)

// H05/H15: a late trade for a bar that is no longer the tail must not invalidate
// the whole series. If the bar is still retained, emit a conservative revision.
func TestLateTradeForEarlierBarProducesRevision(t *testing.T) {
	base := time.Date(2026, 11, 25, 10, 0, 0, 0, tzNewYork)
	agg := newCandlestickAggregator("realtime")
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{
		{Time: base.Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday},
		{Time: base.Add(time.Minute).Unix(), Price: 200, Volume: 1, TradeSession: TradeSessionIntraday},
	})
	before := agg.series["SOXL.US"][Period1m].bars[0]

	late := []NormalizedTrade{{Time: base.Add(10 * time.Second).Unix(), Price: 105, Volume: 3, TradeSession: TradeSessionIntraday}}
	events := agg.onTrades("SOXL.US", MarketUS, late)
	if len(events) != 1 {
		t.Fatalf("events = %+v, want one revised row", events)
	}
	row := events[0].Candlestick
	if row.Time != before.Time || row.Revision != 1 || events[0].IsConfirmed {
		t.Fatalf("revised row = %+v, want same identity revision=1 provisional", row)
	}
	if row.High != 105 || row.Volume != before.Volume+3 {
		t.Fatalf("revised bar = %+v, want high=105 volume=%d", row, before.Volume+3)
	}
	if !row.Ambiguous {
		t.Fatal("revision of a non-tail bar must stay ambiguous (event-time close unknown)")
	}
	if got := agg.dirtySeriesCount(); got != 0 {
		t.Fatalf("dirtySeriesCount = %d, a late revision must not stop the series", got)
	}

	if replay := agg.onTrades("SOXL.US", MarketUS, late); len(replay) != 0 {
		t.Fatalf("replay = %+v, want no event", replay)
	}
	if got := agg.series["SOXL.US"][Period1m].bars[0].Revision; got != 1 {
		t.Fatalf("replay changed Revision to %d", got)
	}
}

// A late trade whose bar has left the retained window reports a bounded gap
// instead of silently disappearing or stopping the live series.
func TestLateTradeOutsideWindowReportsBoundedGap(t *testing.T) {
	base := time.Date(2026, 11, 25, 10, 0, 0, 0, tzNewYork)
	agg := newCandlestickAggregator("realtime")
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{
		{Time: base.Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday},
		{Time: base.Add(time.Minute).Unix(), Price: 200, Volume: 1, TradeSession: TradeSessionIntraday},
	})
	oldest := agg.series["SOXL.US"][Period1m].bars[0].Time
	tooOld := base.Add(-29 * time.Minute) // 09:31 ET: earlier bar, still in-session

	events := agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{
		{Time: tooOld.Unix(), Price: 50, Volume: 1, TradeSession: TradeSessionIntraday},
	})
	if len(events) != 1 || events[0].Gap == nil {
		t.Fatalf("events = %+v, want one bounded gap", events)
	}
	gap := events[0].Gap
	if gap.Reason != "late_out_of_window" || gap.From != oldest || gap.To != tooOld.Unix() {
		t.Fatalf("gap = %+v, want late_out_of_window from=%d to=%d", gap, oldest, tooOld.Unix())
	}
	if got := agg.dirtySeriesCount(); got != 0 {
		t.Fatalf("dirtySeriesCount = %d, an out-of-window late trade must not stop the series", got)
	}
}
