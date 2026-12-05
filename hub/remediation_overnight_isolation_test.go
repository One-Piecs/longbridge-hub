package hub

import (
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

// H11/J18: overnight is not a session the hub has a verified contract for. A
// trade tagged Overnight must never be synthesized into a confirmed bar; it has
// to be reported as an unknown-session gap so a collector reconciles history
// instead of trusting a bar the hub invented.
func TestOvernightTradeIsIsolatedAsUnknownSession(t *testing.T) {
	now := time.Now()
	local := now.In(tzNewYork)
	day := local.Format("2006-01-02")

	u := NewLongbridgeUpstream(HubConfig{})
	defer func() { _ = u.Close() }()
	u.candleAgg.setCalendar(MarketUS, day, day, []string{day}, nil, now.Add(-time.Hour), calendarTTL)
	u.candleAgg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionAll, "USMain", nil)

	var events []NormalizedPushCandlestick
	u.SetListeners(UpstreamListeners{OnCandlestick: func(event NormalizedPushCandlestick) {
		events = append(events, event)
	}})

	overnight := time.Date(local.Year(), local.Month(), local.Day(), 23, 30, 0, 0, tzNewYork)
	cmd := uint32(quotev1.Command_PushTradeData)
	u.handlePushPacket(incomingPush{cmd: cmd, packet: mustPacketResponse(t, cmd, &quotev1.PushTrade{
		Symbol: "SOXL.US",
		Trade: []*quotev1.Trade{{
			Price: "10", Volume: 1, Timestamp: overnight.Unix(),
			TradeSession: quotev1.TradeSession_OVERNIGHT_TRADE,
		}},
	})})

	if len(events) != 1 {
		t.Fatalf("events = %+v, want one unknown-session gap", events)
	}
	event := events[0]
	if event.IsConfirmed {
		t.Fatalf("overnight trade was confirmed: %+v", event)
	}
	if !event.Candlestick.Ambiguous || event.Gap == nil || event.Gap.Reason != "calendar:unknown_session" {
		t.Fatalf("event = %+v, want a calendar:unknown_session gap", event)
	}
	if event.Gap.To != overnight.Unix() {
		t.Fatalf("gap.To = %d, want the overnight event time %d", event.Gap.To, overnight.Unix())
	}
	if stats := u.CalendarSkipStats(); stats.UnknownSession != 1 || stats.Total != 1 {
		t.Fatalf("calendar skip stats = %+v, want total=1 unknownSession=1", stats)
	}
	if got := u.DirtyCandleSeriesCount(); got != 1 {
		t.Fatalf("dirty series = %d, want the overnight series stopped", got)
	}

	// The series is stopped: later covered trades must not resurrect it.
	if got := u.candleAgg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: overnight.Add(-time.Hour).Unix(), Price: 10, Volume: 1, TradeSession: TradeSessionIntraday,
	}}); len(got) != 0 {
		t.Fatalf("stopped series synthesized %+v", got)
	}
}

// H11/J17: an expired calendar means the close time is UNKNOWN, so the tail bar
// must not be confirmed. A fresh calendar confirms the same bar exactly once.
func TestExpiredCalendarBlocksConfirmation(t *testing.T) {
	closeAt := time.Date(2026, 11, 25, 16, 0, 0, 0, tzNewYork)
	day := closeAt.Format("2006-01-02")
	afterClose := closeAt.Add(candleFinalizationGrace)

	setup := func(fetchedAt time.Time, ttl time.Duration) *candlestickAggregator {
		agg := newCandlestickAggregator("realtime")
		agg.setCalendar(MarketUS, day, day, []string{day}, nil, fetchedAt, ttl)
		agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
		if got := agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
			Time: closeAt.Add(-30 * time.Second).Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday,
		}}); len(got) != 1 || got[0].IsConfirmed {
			t.Fatalf("setup expected one provisional tail bar, got %+v", got)
		}
		return agg
	}

	t.Run("fresh calendar confirms", func(t *testing.T) {
		agg := setup(closeAt.Add(-time.Hour), 4*time.Hour)
		events := agg.FinalizeDue(afterClose)
		if len(events) != 1 || !events[0].IsConfirmed {
			t.Fatalf("events = %+v, want exactly one confirmation", events)
		}
	})

	t.Run("expired calendar stays unknown", func(t *testing.T) {
		agg := setup(closeAt.Add(-10*time.Hour), 5*time.Hour)
		events := agg.FinalizeDue(afterClose)
		if len(events) != 1 {
			t.Fatalf("events = %+v, want one ambiguous row", events)
		}
		if events[0].IsConfirmed || !events[0].Candlestick.Ambiguous {
			t.Fatalf("expired calendar confirmed a bar: %+v", events[0])
		}
		if got := agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
			Time: closeAt.Add(-10 * time.Second).Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday,
		}}); len(got) != 0 {
			t.Fatalf("expired calendar kept synthesizing: %+v", got)
		}
		if _, _, stale, ok := agg.CalendarStatus(MarketUS); !ok || !stale {
			t.Fatalf("calendar status = stale:%v ok:%v, want stale", stale, ok)
		}
	})
}
