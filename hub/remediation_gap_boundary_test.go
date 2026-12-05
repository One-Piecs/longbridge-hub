package hub

import (
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

// H02/H04/H11/H15: an invalidation must tell a collector which interval became
// unverifiable, not just that something went wrong.
func TestInvalidationReportsBoundedGap(t *testing.T) {
	barTime := time.Date(2026, 11, 25, 16, 0, 0, 0, tzNewYork)
	agg := newCandlestickAggregator("realtime")
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: barTime.Add(-30 * time.Second).Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday,
	}})

	cleanBar := agg.series["SOXL.US"][Period1m].bars[0].Time
	until := barTime.Unix()
	events := agg.InvalidateSymbolWithReason("SOXL.US", "calendar:stale", until)
	if len(events) != 1 || events[0].Gap == nil {
		t.Fatalf("invalidation events = %+v, want one bounded gap", events)
	}
	gap := events[0].Gap
	if gap.From != cleanBar || gap.To != until || gap.Reason != "calendar:stale" {
		t.Fatalf("gap = %+v, want from=%d to=%d reason=calendar:stale", gap, cleanBar, until)
	}
}

func TestCalendarSkipEventHasBoundedGap(t *testing.T) {
	now := time.Now()
	local := now.In(tzNewYork)
	day := local.Format("2006-01-02")
	uncovered := time.Date(local.Year(), local.Month(), local.Day()+2, 10, 0, 0, 0, tzNewYork)

	u := NewLongbridgeUpstream(HubConfig{})
	defer func() { _ = u.Close() }()
	u.candleAgg.setCalendar(MarketUS, day, day, []string{day}, nil, now.Add(-time.Hour), 24*time.Hour)
	u.candleAgg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	var events []NormalizedPushCandlestick
	u.SetListeners(UpstreamListeners{
		OnCandlestick: func(event NormalizedPushCandlestick) { events = append(events, event) },
	})

	// Seed a clean bar so the gap has a known good side.
	u.candleAgg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time:  time.Date(local.Year(), local.Month(), local.Day(), 10, 0, 0, 0, tzNewYork).Unix(),
		Price: 100, Volume: 1, TradeSession: TradeSessionIntraday,
	}})

	cmd := uint32(quotev1.Command_PushTradeData)
	pkt := mustPacketResponse(t, cmd, &quotev1.PushTrade{Symbol: "SOXL.US", Trade: []*quotev1.Trade{
		{Price: "100", Volume: 2, Timestamp: uncovered.Unix()},
	}})
	u.handlePushPacket(incomingPush{cmd: cmd, packet: pkt})

	if len(events) != 1 || events[0].Gap == nil {
		t.Fatalf("candle events = %+v, want one gap event", events)
	}
	gap := events[0].Gap
	if gap.Reason != "calendar:out_of_range" || gap.To != uncovered.Unix() || gap.From == 0 {
		t.Fatalf("gap = %+v, want calendar:out_of_range with a clean-side boundary", gap)
	}
}

// A gap boundary is reliable state: it must reach an already-subscribed client
// with the from/to range, even when replayed from the bootstrap buffer.
func TestGapFrameReachesClientReliably(t *testing.T) {
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: &stubSubUpstream{}})
	defer h.Close()
	sock := newFakeSocket()
	client := h.RegisterClient(sock)
	sock.mu.Lock()
	sock.sent = nil // drop the welcome frame
	sock.mu.Unlock()
	const key = "SOXL.US:1m"
	h.mu.Lock()
	client.candlePending[key] = &clientCandlePending{events: []NormalizedPushCandlestick{{
		Symbol: "SOXL.US", Period: Period1m, Market: MarketUS,
		Candlestick: NormalizedCandlestick{Ambiguous: true},
		Gap:         &CandleGap{From: 100, To: 200, Reason: "overflow"},
	}}}
	h.mu.Unlock()

	h.flushCandlePending(client, key)

	sock.mu.Lock()
	defer sock.mu.Unlock()
	if len(sock.sent) != 1 {
		t.Fatalf("sent = %+v, want one frame", sock.sent)
	}
	frame := sock.sent[0]
	gap, ok := frame["gap"].(map[string]any)
	if !ok {
		t.Fatalf("frame = %+v, want a gap object", frame)
	}
	if gap["reason"] != "overflow" || gap["from"] != float64(100) || gap["to"] != float64(200) {
		t.Fatalf("gap = %+v, want from=100 to=200 reason=overflow", gap)
	}
}
