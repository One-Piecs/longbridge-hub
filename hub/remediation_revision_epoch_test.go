package hub

import (
	"testing"
	"time"
)

// H07: revision is only meaningful inside one series generation. After an epoch
// change the aggregator state is rebuilt, so numbering restarts instead of
// continuing to climb across transports — a collector comparing revisions across
// the gap would otherwise think it had missed or seen older states.
func TestRevisionRestartsAfterEpochChange(t *testing.T) {
	closeAt := time.Date(2026, 11, 25, 16, 0, 0, 0, tzNewYork)
	day := closeAt.Format("2006-01-02")
	tradeAt := closeAt.Add(-30 * time.Second).Unix()

	agg := newCandlestickAggregator("realtime")
	agg.setCalendar(MarketUS, day, day, []string{day}, nil, closeAt.Add(-time.Hour), 4*time.Hour)
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)

	if got := agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: tradeAt, Price: 100, Volume: 1, TradeSession: TradeSessionIntraday,
	}}); len(got) != 1 || got[0].Candlestick.Revision != 0 {
		t.Fatalf("first bar = %+v, want revision 0", got)
	}
	if got := agg.FinalizeDue(closeAt.Add(candleFinalizationGrace)); len(got) != 1 || !got[0].IsConfirmed {
		t.Fatalf("finalize = %+v, want one confirmation", got)
	}
	late := agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: tradeAt, Price: 101, Volume: 1, TradeSession: TradeSessionIntraday,
	}})
	if len(late) != 1 || late[0].Candlestick.Revision != 1 {
		t.Fatalf("late revision = %+v, want revision 1", late)
	}

	// The transport generation changes: live state is invalidated with an epoch
	// gap, and any collector is told to resync rather than compare revisions.
	invalidation := agg.InvalidateAllWithReason("epoch", closeAt.Unix())
	if len(invalidation) != 1 || invalidation[0].Gap == nil || invalidation[0].Gap.Reason != "epoch" {
		t.Fatalf("epoch invalidation = %+v, want a bounded epoch gap", invalidation)
	}

	// A fresh subscription rebuilds the series for the new generation.
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	restarted := agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: tradeAt, Price: 100, Volume: 1, TradeSession: TradeSessionIntraday,
	}})
	if len(restarted) != 1 {
		t.Fatalf("post-epoch bar = %+v, want one row", restarted)
	}
	if revision := restarted[0].Candlestick.Revision; revision != 0 {
		t.Fatalf("post-epoch revision = %d, want 0: revisions must not continue across generations", revision)
	}
}
