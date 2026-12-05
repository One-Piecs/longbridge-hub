package hub

import (
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

// H11/H08 recovery path: a series that crossed an unverifiable interval stops
// synthesizing (dirty) and stays that way — it is never silently re-used. A
// fresh subscribe recreates the series, which is the documented recovery step
// after history reconciliation.
func TestFreshSubscribeClearsDirtySeries(t *testing.T) {
	now := time.Now()
	local := now.In(tzNewYork)
	day := time.Date(local.Year(), local.Month(), local.Day(), 10, 0, 0, 0, tzNewYork).Format("2006-01-02")

	u := NewLongbridgeUpstream(HubConfig{})
	u.candleAgg.setCalendar(MarketUS, day, day, []string{day}, nil, now.Add(-time.Hour), calendarTTL)
	u.candleAgg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	u.directSubs["SOXL.US"] = map[SubscribeChannel]bool{ChannelTrades: true}

	var candles []NormalizedPushCandlestick
	u.SetListeners(UpstreamListeners{OnCandlestick: func(event NormalizedPushCandlestick) {
		candles = append(candles, event)
	}})

	inCoverage := time.Date(local.Year(), local.Month(), local.Day(), 10, 0, 0, 0, tzNewYork)
	outsideCoverage := inCoverage.AddDate(0, 0, 3)
	cmd := uint32(quotev1.Command_PushTradeData)
	u.handlePushPacket(incomingPush{cmd: cmd, packet: mustPacketResponse(t, cmd, &quotev1.PushTrade{Symbol: "SOXL.US", Trade: []*quotev1.Trade{
		{Price: "100", Volume: 2, Timestamp: inCoverage.Unix()},
		{Price: "200", Volume: 3, Timestamp: outsideCoverage.Unix()},
	}})})

	if u.DirtyCandleSeriesCount() != 1 {
		t.Fatalf("dirtyCandleSeriesCount = %d, want 1 (uncovered interval must stop synthesis)", u.DirtyCandleSeriesCount())
	}
	var sawAmbiguous bool
	for _, event := range candles {
		if event.Candlestick.Ambiguous {
			sawAmbiguous = true
		}
	}
	if !sawAmbiguous {
		t.Fatalf("uncovered interval was not announced: %+v", candles)
	}

	// Re-using the old series must not resume synthesis.
	before := len(candles)
	u.handlePushPacket(incomingPush{cmd: cmd, packet: mustPacketResponse(t, cmd, &quotev1.PushTrade{Symbol: "SOXL.US", Trade: []*quotev1.Trade{
		{Price: "101", Volume: 1, Timestamp: inCoverage.Add(time.Minute).Unix()},
	}})})
	if len(candles) != before {
		t.Fatalf("dirty series resumed synthesis without reconciliation: %+v", candles[before:])
	}

	// A fresh subscribe (the documented recovery step) starts a clean series.
	u.candleAgg.unsubscribeSeries("SOXL.US", Period1m)
	u.candleAgg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	if got := u.DirtyCandleSeriesCount(); got != 0 {
		t.Fatalf("dirtyCandleSeriesCount after fresh subscribe = %d, want 0", got)
	}
	before = len(candles)
	u.handlePushPacket(incomingPush{cmd: cmd, packet: mustPacketResponse(t, cmd, quote1v1PushTrade(t, inCoverage.Add(2*time.Minute)))})
	if len(candles) == before {
		t.Fatal("fresh series did not resume synthesis after resubscribe")
	}
}

func quote1v1PushTrade(t *testing.T, at time.Time) *quotev1.PushTrade {
	t.Helper()
	return &quotev1.PushTrade{Symbol: "SOXL.US", Trade: []*quotev1.Trade{
		{Price: "102", Volume: 1, Timestamp: at.Unix()},
	}}
}
