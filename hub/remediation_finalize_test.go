package hub

import (
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	protocol "github.com/longbridge/openapi-protocol/go"
)

func TestFinalizeDueTailAndHalfDay(t *testing.T) {
	for _, tc := range []struct {
		name      string
		day       int
		closeHour int
		half      bool
	}{
		{"regular close", 25, 16, false},
		{"early close", 27, 13, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			closeAt := time.Date(2026, 11, tc.day, tc.closeHour, 0, 0, 0, tzNewYork)
			day := closeAt.Format("2006-01-02")
			agg := newCandlestickAggregator("realtime")
			var half []string
			if tc.half {
				half = []string{day}
			}
			agg.setCalendar(MarketUS, day, day, []string{day}, half, closeAt.Add(-time.Hour), 2*time.Hour)
			agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
			events := agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{Time: closeAt.Add(-30 * time.Second).Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday}})
			if len(events) != 1 || events[0].IsConfirmed {
				t.Fatalf("initial event: %+v", events)
			}
			finalizer, ok := any(agg).(r0CandleFinalizer)
			if !ok {
				t.Fatal("clock-driven finalization unavailable")
			}
			if got := finalizer.FinalizeDue(closeAt.Add(4 * time.Second)); len(got) != 0 {
				t.Fatalf("finalized before grace: %+v", got)
			}
			got := finalizer.FinalizeDue(closeAt.Add(5 * time.Second))
			if len(got) != 1 || !got[0].IsConfirmed || got[0].Candlestick.Close != 100 {
				t.Fatalf("tail confirmation: %+v", got)
			}
			if got := finalizer.FinalizeDue(closeAt.Add(time.Minute)); len(got) != 0 {
				t.Fatalf("duplicate confirmation: %+v", got)
			}
			late := agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{Time: closeAt.Add(-20 * time.Second).Unix(), Price: 101, Volume: 1, TradeSession: TradeSessionIntraday}})
			if len(late) != 1 || late[0].IsConfirmed || late[0].Candlestick.Revision != 1 ||
				late[0].Candlestick.Quality != CandleQualityProvisional {
				t.Fatalf("late trade after confirmation did not produce a provisional revision: %+v", late)
			}
		})
	}
}

func TestOverflowInvalidatesSeriesBeforeTimerConfirmation(t *testing.T) {
	closeAt := time.Date(2026, 11, 25, 16, 0, 0, 0, tzNewYork)
	day := closeAt.Format("2006-01-02")
	u := NewLongbridgeUpstream(HubConfig{})
	u.pushCh = make(chan incomingPush, 1)
	u.candleAgg.setCalendar(MarketUS, day, day, []string{day}, nil, closeAt.Add(-time.Hour), 2*time.Hour)
	u.candleAgg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	u.candleAgg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{Time: closeAt.Add(-30 * time.Second).Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday}})
	badPacket := &protocol.Packet{Metadata: &protocol.Metadata{Codec: protocol.CodecProtobuf}, Body: []byte{0xff}}
	u.enqueuePush(uint32(quotev1.Command_PushTradeData), badPacket)
	u.enqueuePush(uint32(quotev1.Command_PushTradeData), badPacket)
	if u.PushDroppedCount() != 1 {
		t.Fatalf("dropped=%d, want 1", u.PushDroppedCount())
	}
	ticks := make(chan time.Time, 1)
	ticks <- closeAt.Add(candleFinalizationGrace)
	u.finalizeTicks = ticks
	events := make(chan NormalizedPushCandlestick, 4)
	u.SetListeners(UpstreamListeners{OnCandlestick: func(event NormalizedPushCandlestick) { events <- event }})
	done := make(chan struct{})
	go func() { u.runPushWorker(); close(done) }()
	select {
	case event := <-events:
		if event.IsConfirmed || !event.Candlestick.Ambiguous {
			t.Fatalf("overflow did not invalidate: %+v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("overflow signal did not reach worker")
	}
	close(u.pushStop)
	<-done
	if got := u.candleAgg.FinalizeDue(closeAt.Add(time.Minute)); len(got) != 0 {
		t.Fatalf("dirty series confirmed after overflow: %+v", got)
	}
}

func TestFinalizeDueDoesNotConfirmUnknownOrIncompleteBars(t *testing.T) {
	closeAt := time.Date(2026, 11, 25, 16, 0, 0, 0, tzNewYork)
	agg := newCandlestickAggregator("realtime")
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{Time: closeAt.Add(-30 * time.Second).Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday}})
	finalizer, ok := any(agg).(r0CandleFinalizer)
	if !ok {
		t.Fatal("clock-driven finalization unavailable")
	}
	if got := finalizer.FinalizeDue(closeAt.Add(time.Minute)); len(got) != 1 || !got[0].Candlestick.Ambiguous || got[0].IsConfirmed {
		t.Fatalf("missing calendar was not reported as ambiguous: %+v", got)
	}
	day := closeAt.Format("2006-01-02")
	agg = newCandlestickAggregator("realtime")
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{Time: closeAt.Add(-30 * time.Second).Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday}})
	agg.setCalendar(MarketUS, day, day, []string{day}, nil, closeAt.Add(-2*time.Hour), time.Hour)
	if got := agg.FinalizeDue(closeAt.Add(time.Minute)); len(got) != 1 || !got[0].Candlestick.Ambiguous || got[0].IsConfirmed {
		t.Fatalf("expired calendar was not reported as ambiguous: %+v", got)
	}
}

func TestFinalizeDueRolloverWaitsAndLateTradeReportsAmbiguity(t *testing.T) {
	open := time.Date(2026, 11, 25, 9, 30, 0, 0, tzNewYork)
	agg := newCandlestickAggregator("realtime")
	agg.setCalendar(MarketUS, "2026-11-25", "2026-11-25", []string{"2026-11-25"}, nil, open.Add(-time.Hour), 2*time.Hour)
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{Time: open.Add(10 * time.Second).Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday}})
	events := agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{Time: open.Add(61 * time.Second).Unix(), Price: 101, Volume: 1, TradeSession: TradeSessionIntraday}})
	if len(events) != 1 || events[0].IsConfirmed {
		t.Fatalf("rollover confirmed before grace: %+v", events)
	}
	if got := agg.FinalizeDue(open.Add(64 * time.Second)); len(got) != 0 {
		t.Fatalf("confirmed before grace: %+v", got)
	}
	late := agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{Time: open.Add(20 * time.Second).Unix(), Price: 102, Volume: 1, TradeSession: TradeSessionIntraday}})
	if len(late) != 1 || !late[0].Candlestick.Ambiguous {
		t.Fatalf("late event was not flagged: %+v", late)
	}
	for _, event := range agg.FinalizeDue(open.Add(65 * time.Second)) {
		if event.IsConfirmed && event.Candlestick.Time == open.Unix() {
			t.Fatalf("confirmed a bar after late ambiguity: %+v", event)
		}
	}
}

func TestPushWorkerPublishesClockDrivenFinalization(t *testing.T) {
	closeAt := time.Date(2026, 11, 25, 16, 0, 0, 0, tzNewYork)
	day := closeAt.Format("2006-01-02")
	u := NewLongbridgeUpstream(HubConfig{})
	u.candleAgg.setCalendar(MarketUS, day, day, []string{day}, nil, closeAt.Add(-time.Hour), 2*time.Hour)
	u.candleAgg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	u.candleAgg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{Time: closeAt.Add(-30 * time.Second).Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday}})
	ticks := make(chan time.Time)
	u.finalizeTicks = ticks
	delivered := make(chan NormalizedPushCandlestick, 1)
	u.SetListeners(UpstreamListeners{OnCandlestick: func(event NormalizedPushCandlestick) { delivered <- event }})
	done := make(chan struct{})
	go func() { u.runPushWorker(); close(done) }()
	ticks <- closeAt.Add(candleFinalizationGrace)
	select {
	case event := <-delivered:
		if !event.IsConfirmed || event.Candlestick.Close != 100 {
			t.Fatalf("unexpected timer event: %+v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("timer did not publish confirmation")
	}
	close(u.pushStop)
	<-done
}

func TestFinalizeDueShortTailAndLunchBreak(t *testing.T) {
	t.Run("US 45 minute short tail", func(t *testing.T) {
		closeAt := time.Date(2026, 11, 25, 16, 0, 0, 0, tzNewYork)
		agg := newCandlestickAggregator("realtime")
		agg.setCalendar(MarketUS, "2026-11-25", "2026-11-25", []string{"2026-11-25"}, nil, closeAt.Add(-time.Hour), 2*time.Hour)
		agg.subscribeSeries("SOXL.US", MarketUS, Period45m, SessionIntraday, "USMain", nil)
		agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{Time: closeAt.Add(-20 * time.Minute).Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday}})
		got := agg.FinalizeDue(closeAt.Add(candleFinalizationGrace))
		if len(got) != 1 || !got[0].IsConfirmed || got[0].Candlestick.Time != closeAt.Add(-30*time.Minute).Unix() {
			t.Fatalf("short tail: %+v", got)
		}
	})
	t.Run("HK lunch break", func(t *testing.T) {
		noon := time.Date(2026, 11, 25, 12, 0, 0, 0, tzHongKong)
		agg := newCandlestickAggregator("realtime")
		agg.setCalendar(MarketHK, "2026-11-25", "2026-11-25", []string{"2026-11-25"}, nil, noon.Add(-time.Hour), 3*time.Hour)
		agg.subscribeSeries("700.HK", MarketHK, Period1m, SessionIntraday, "HKEquity", nil)
		agg.onTrades("700.HK", MarketHK, []NormalizedTrade{{Time: noon.Add(-30 * time.Second).Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday}})
		got := agg.FinalizeDue(noon.Add(candleFinalizationGrace))
		if len(got) != 1 || !got[0].IsConfirmed {
			t.Fatalf("morning tail: %+v", got)
		}
		later := agg.onTrades("700.HK", MarketHK, []NormalizedTrade{{Time: noon.Add(time.Hour).Unix(), Price: 101, Volume: 1, TradeSession: TradeSessionIntraday}})
		for _, event := range later {
			if event.IsConfirmed {
				t.Fatalf("morning bar confirmed twice: %+v", later)
			}
		}
	})
}

func TestFinalizedQuoteBarLateUpdateProducesRevision(t *testing.T) {
	closeAt := time.Date(2026, 11, 25, 16, 0, 0, 0, tzNewYork)
	agg := newCandlestickAggregator("realtime")
	agg.setCalendar(MarketUS, "2026-11-25", "2026-11-25", []string{"2026-11-25"}, nil, closeAt.Add(-time.Hour), 2*time.Hour)
	agg.subscribeSeries("DJI.US", MarketUS, Period1m, SessionIntraday, "USDJI", nil)
	quote := NormalizedPushQuote{Symbol: "DJI.US", Market: MarketUS, Time: closeAt.Add(-30 * time.Second).Unix(), TradeSession: TradeSessionIntraday, LastDone: new(100.0)}
	agg.onQuote(quote)
	if got := agg.FinalizeDue(closeAt.Add(candleFinalizationGrace)); len(got) != 1 || !got[0].IsConfirmed {
		t.Fatalf("quote finalization: %+v", got)
	}
	quote.Time += 5
	quote.LastDone = new(101.0)
	if got := agg.onQuote(quote); len(got) != 1 || got[0].IsConfirmed || got[0].Candlestick.Revision != 1 ||
		got[0].Candlestick.Quality != CandleQualityProvisional {
		t.Fatalf("late quote did not produce a provisional revision: %+v", got)
	}
}
