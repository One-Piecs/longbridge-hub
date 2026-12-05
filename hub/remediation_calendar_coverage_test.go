package hub

import (
	"context"
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	protocol "github.com/longbridge/openapi-protocol/go"
	lbclient "github.com/longbridge/openapi-protocol/go/client"
)

func TestCalendarCoverageExpiryAndMarketDates(t *testing.T) {
	agg := newCandlestickAggregator("realtime")
	fetched := time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)
	agg.setCalendar(MarketUS, "2026-11-24", "2026-11-27", []string{"2026-11-25", "2026-11-27"}, []string{"2026-11-27"}, fetched, 24*time.Hour)
	for _, tc := range []struct {
		name    string
		event   time.Time
		now     time.Time
		session TradeSessionName
		want    bool
	}{
		{"trading day", time.Date(2026, 11, 25, 10, 0, 0, 0, tzNewYork), fetched.Add(time.Hour), TradeSessionIntraday, true},
		{"market date before UTC midnight", time.Date(2026, 11, 25, 23, 0, 0, 0, tzNewYork), fetched.Add(time.Hour), TradeSessionPost, true},
		{"holiday", time.Date(2026, 11, 26, 10, 0, 0, 0, tzNewYork), fetched.Add(time.Hour), TradeSessionIntraday, false},
		{"outside range", time.Date(2026, 11, 28, 10, 0, 0, 0, tzNewYork), fetched.Add(time.Hour), TradeSessionIntraday, false},
		{"at expiry", time.Date(2026, 11, 25, 10, 0, 0, 0, tzNewYork), fetched.Add(24 * time.Hour), TradeSessionIntraday, false},
		{"before fetch", time.Date(2026, 11, 25, 10, 0, 0, 0, tzNewYork), fetched.Add(-time.Second), TradeSessionIntraday, false},
		{"unknown overnight contract", time.Date(2026, 11, 25, 22, 0, 0, 0, tzNewYork), fetched.Add(time.Hour), TradeSessionOvernight, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := agg.calendarUsable(MarketUS, tc.session, tc.event, tc.now); got != tc.want {
				t.Fatalf("usable=%v, want %v", got, tc.want)
			}
		})
	}
}

func TestEmptyCalendarResponseDoesNotEstablishCoverage(t *testing.T) {
	u := NewLongbridgeUpstream(HubConfig{})
	u.client = &mockLBClient{onDo: func(_ context.Context, req *lbclient.Request) (*protocol.Packet, error) {
		return mustPacketResponse(t, req.Cmd, &quotev1.MarketTradeDayResponse{}), nil
	}}
	if err := u.refreshHalfDays(t.Context(), MarketUS); err == nil {
		t.Fatal("empty response established calendar coverage")
	}
	if _, _, _, ok := u.candleAgg.CalendarStatus(MarketUS); ok {
		t.Fatal("empty response installed a calendar")
	}
}

func TestCalendarStatusReportsExpiry(t *testing.T) {
	agg := newCandlestickAggregator("realtime")
	agg.setCalendar(MarketHK, "2026-11-01", "2026-12-01", []string{"2026-11-25"}, nil, time.Now().Add(-25*time.Hour), 24*time.Hour)
	from, to, stale, ok := agg.CalendarStatus(MarketHK)
	if !ok || !stale || from != "2026-11-01" || to != "2026-12-01" {
		t.Fatalf("calendar status = %s %s stale=%v ok=%v", from, to, stale, ok)
	}
}

func TestOlderCalendarResponseDoesNotReplaceNewerOne(t *testing.T) {
	agg := newCandlestickAggregator("realtime")
	now := time.Now()
	agg.setCalendar(MarketUS, "2026-11-01", "2026-12-01", []string{"2026-11-25"}, []string{"2026-11-25"}, now, 24*time.Hour)
	agg.setCalendar(MarketUS, "2026-10-01", "2026-10-31", []string{"2026-10-20"}, nil, now.Add(-time.Minute), 24*time.Hour)
	from, to, _, ok := agg.CalendarStatus(MarketUS)
	if !ok || from != "2026-11-01" || to != "2026-12-01" {
		t.Fatalf("older calendar replaced newer one: from=%s to=%s ok=%v", from, to, ok)
	}
}

func TestTradePacketFiltersUncoveredEventsWithoutBlockingDirectTrades(t *testing.T) {
	now := time.Now()
	local := now.In(tzNewYork)
	event := time.Date(local.Year(), local.Month(), local.Day(), 10, 0, 0, 0, tzNewYork)
	day := event.Format("2006-01-02")
	u := NewLongbridgeUpstream(HubConfig{})
	u.candleAgg.setCalendar(MarketUS, day, day, []string{day}, nil, now.Add(-time.Hour), 24*time.Hour)
	u.candleAgg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	u.directSubs["SOXL.US"] = map[SubscribeChannel]bool{ChannelTrades: true}
	var candles []NormalizedPushCandlestick
	var direct []NormalizedTrade
	u.SetListeners(UpstreamListeners{
		OnCandlestick: func(event NormalizedPushCandlestick) { candles = append(candles, event) },
		OnTrades:      func(_ string, trades []NormalizedTrade) { direct = trades },
	})
	cmd := uint32(quotev1.Command_PushTradeData)
	pkt := mustPacketResponse(t, cmd, &quotev1.PushTrade{Symbol: "SOXL.US", Trade: []*quotev1.Trade{
		{Price: "100", Volume: 2, Timestamp: event.Unix()},
		{Price: "200", Volume: 3, Timestamp: event.AddDate(0, 0, 2).Unix()},
	}})
	u.handlePushPacket(incomingPush{cmd: cmd, packet: pkt})
	// Covered trades are applied before the series is invalidated: the bar built
	// from pre-hole data stays, then the series reports the hole and goes quiet.
	if len(direct) != 2 || len(candles) != 2 || u.CalendarSkippedCount() != 1 {
		t.Fatalf("direct=%+v candles=%+v skipped=%d", direct, candles, u.CalendarSkippedCount())
	}
	if candles[0].Candlestick.Ambiguous || candles[0].Candlestick.Volume != 2 || candles[0].Candlestick.Close != 100 {
		t.Fatalf("pre-hole bar = %+v, want an unambiguous bar from the covered trade", candles[0].Candlestick)
	}
	if !candles[1].Candlestick.Ambiguous {
		t.Fatalf("hole notice = %+v, want an ambiguous row", candles[1].Candlestick)
	}
	if got := u.DirtyCandleSeriesCount(); got != 1 {
		t.Fatalf("dirtyCandleSeriesCount = %d, want 1 after an unverifiable interval", got)
	}
}

// A real probe on 2026-12-05 showed the vendor reports early-close sessions only
// in halfTradingDays, never in tradingDays, while that day does trade (2026-11-27
// returned 210 one-minute bars). Treating it as a non-trading day would refuse to
// synthesize on exactly the days the half-day table exists for.
func TestHalfTradingDayCountsAsTradingDay(t *testing.T) {
	now := time.Now()
	local := now.In(tzNewYork)
	dayAt := func(offset int) time.Time {
		d := local.AddDate(0, 0, offset)
		return time.Date(d.Year(), d.Month(), d.Day(), 10, 0, 0, 0, tzNewYork)
	}
	dateKey := func(offset int) string { return local.AddDate(0, 0, offset).Format("2006-01-02") }

	agg := newCandlestickAggregator("realtime")
	// Coverage spans offsets -1..2; offset 0 is a normal trading day, offset 1 is
	// an early close listed only in halfTradingDays, offset 2 is unlisted.
	agg.setCalendar(MarketUS, dateKey(-1), dateKey(2), []string{dateKey(0)}, []string{dateKey(1)}, now.Add(-time.Hour), calendarTTL)

	if reason := agg.CalendarSkipReason(MarketUS, TradeSessionIntraday, dayAt(0), now); reason != "" {
		t.Fatalf("listed trading day rejected as %q", reason)
	}
	if reason := agg.CalendarSkipReason(MarketUS, TradeSessionIntraday, dayAt(1), now); reason != "" {
		t.Fatalf("half trading day rejected as %q, want usable", reason)
	}
	if _, ok := agg.halfDays[MarketUS][dateKey(1)]; !ok {
		t.Fatal("half-day table was not retained")
	}
	if reason := agg.CalendarSkipReason(MarketUS, TradeSessionIntraday, dayAt(2), now); reason != "non_trading_day" {
		t.Fatalf("unlisted in-range day reason = %q, want non_trading_day", reason)
	}
	if reason := agg.CalendarSkipReason(MarketUS, TradeSessionIntraday, dayAt(4), now); reason != "out_of_range" {
		t.Fatalf("day outside coverage reason = %q, want out_of_range", reason)
	}
}
