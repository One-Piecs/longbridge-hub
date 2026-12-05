package hub

import (
	"testing"
	"time"
)

// H07: every row that leaves the synthesizer carries row-level finality, and a
// row is only CONFIRMED when the hub really finished it for a known session.
func TestProvisionalRowCarriesProvisionalQualityAndObservationTime(t *testing.T) {
	st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	events := st.appendNewBar("realtime", TradeSessionIntraday,
		NormalizedCandlestick{Time: 100, Session: TradeSessionIntraday, Close: 10}, true, nil)
	if len(events) != 1 {
		t.Fatalf("events = %+v, want one provisional row", events)
	}
	row := events[0]
	if row.IsConfirmed || row.Candlestick.Quality != CandleQualityProvisional {
		t.Fatalf("row %+v: want PROVISIONAL and not confirmed", row.Candlestick)
	}
	if row.Candlestick.ObservedAt == "" {
		t.Fatal("row must record when the hub observed it")
	}
}

func TestConfirmedRowCarriesConfirmedQuality(t *testing.T) {
	st := newCandleSeriesState("SOXL.US", MarketUS, Period1d, SessionIntraday, "USMain", nil)
	confirmed := NormalizedCandlestick{Time: 100, Session: TradeSessionIntraday, Close: 10}
	events := st.appendNewBar("confirmed", TradeSessionIntraday,
		NormalizedCandlestick{Time: 200, Session: TradeSessionIntraday, Close: 11}, true, &confirmed)
	if len(events) != 1 {
		t.Fatalf("events = %+v, want one confirmed row", events)
	}
	row := events[0]
	if !row.IsConfirmed || row.Candlestick.Quality != CandleQualityConfirmed {
		t.Fatalf("row %+v: want CONFIRMED", row.Candlestick)
	}
	if row.Candlestick.ObservedAt == "" {
		t.Fatal("confirmed row must record when the hub observed it")
	}
}

// An unknown/unsupported session must never be presented as final: a collector
// would otherwise treat a guess as settled.
func TestUnknownSessionNeverConfirmed(t *testing.T) {
	st := newCandleSeriesState("SOXL.US", MarketUS, Period1d, SessionAll, "USMain", nil)
	row := st.event(NormalizedCandlestick{Time: 100, Session: TradeSessionUnknown, Close: 10}, true)
	if row.IsConfirmed {
		t.Fatal("unknown session row must not be confirmed")
	}
	if row.Candlestick.Quality != CandleQualityProvisional {
		t.Fatalf("quality = %q, want PROVISIONAL", row.Candlestick.Quality)
	}
	if !row.Candlestick.Ambiguous {
		t.Fatal("unknown session row must stay flagged as ambiguous")
	}
}

func TestFinalizedRowsCarryConfirmedQuality(t *testing.T) {
	closeAt := time.Date(2026, 11, 25, 16, 0, 0, 0, tzNewYork)
	day := closeAt.Format("2006-01-02")
	agg := newCandlestickAggregator("realtime")
	agg.setCalendar(MarketUS, day, day, []string{day}, nil, closeAt.Add(-time.Hour), 2*time.Hour)
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	if events := agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: closeAt.Add(-30 * time.Second).Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday,
	}}); len(events) != 1 || events[0].Candlestick.Quality != CandleQualityProvisional {
		t.Fatalf("live row quality: %+v", events)
	}

	events := agg.FinalizeDue(closeAt.Add(candleFinalizationGrace))
	if len(events) != 1 || !events[0].IsConfirmed || events[0].Candlestick.Quality != CandleQualityConfirmed {
		t.Fatalf("finalized row: %+v", events)
	}
	if events[0].Candlestick.ObservedAt == "" {
		t.Fatal("finalized row must record its observation time")
	}
}

// A row whose bar the hub could not date cannot be final either.
func TestUndatableBarIsNotConfirmed(t *testing.T) {
	agg := newCandlestickAggregator("realtime")
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: time.Now().Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday,
	}})
	for _, event := range agg.FinalizeDue(time.Now().Add(48 * time.Hour)) {
		if event.IsConfirmed {
			t.Fatalf("row finalized without a usable calendar: %+v", event)
		}
		if event.Candlestick.Quality == CandleQualityConfirmed {
			t.Fatalf("row quality CONFIRMED without calendar: %+v", event.Candlestick)
		}
	}
}

// H15: a bucket whose only input is volume can never become a priced bar. When
// it ends it must be published once as ambiguous instead of disappearing, so a
// collector can tell a hole from a real close.
func TestUnpricedBucketIsPublishedAsAmbiguousWhenItEnds(t *testing.T) {
	st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	base := time.Date(2026, 11, 25, 9, 30, 0, 0, tzNewYork).Unix()
	if events := st.mergeTick(nil, "realtime", TradeSessionIntraday, base, 0, 5, 0, updateVolume); len(events) != 0 {
		t.Fatalf("volume-only bucket must not publish a priced bar: %+v", events)
	}
	events := st.mergeTick(nil, "realtime", TradeSessionIntraday, base+60, 0, 1, 0, updateVolume)
	for _, event := range events {
		if event.Candlestick.Time != base {
			continue
		}
		if !event.Candlestick.Ambiguous || event.IsConfirmed || event.Candlestick.Quality != CandleQualityProvisional {
			t.Fatalf("unpriced bucket notice = %+v, want an ambiguous PROVISIONAL row", event)
		}
		return
	}
	t.Fatalf("abandoned unpriced bucket was dropped silently: %+v", events)
}
