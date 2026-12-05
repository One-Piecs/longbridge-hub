package hub

import (
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

// H11: a skipped push must be attributable to a cause. An operator should not
// have to infer "stale" from "missing" by cross-referencing cached coverage.
func TestCalendarSkipReasonCategories(t *testing.T) {
	now := time.Now()
	local := now.In(tzNewYork)
	day := local.Format("2006-01-02")
	event := time.Date(local.Year(), local.Month(), local.Day(), 10, 0, 0, 0, tzNewYork)

	cases := []struct {
		name  string
		setup func(*candlestickAggregator)
		day   string
		event time.Time
		want  string
	}{
		{"missing", func(*candlestickAggregator) {}, day, event, "missing"},
		{"stale", func(a *candlestickAggregator) {
			a.setCalendar(MarketUS, day, day, []string{day}, nil, now.Add(time.Hour), calendarTTL)
		}, day, event, "stale"},
		{"out_of_range", func(a *candlestickAggregator) {
			a.setCalendar(MarketUS, "2020-01-01", "2020-01-02", []string{"2020-01-01"}, nil, now.Add(-time.Hour), calendarTTL)
		}, day, event, "out_of_range"},
		{"non_trading_day", func(a *candlestickAggregator) {
			a.setCalendar(MarketUS, day, day, nil, nil, now.Add(-time.Hour), calendarTTL)
		}, day, event, "non_trading_day"},
		{"usable", func(a *candlestickAggregator) {
			a.setCalendar(MarketUS, day, day, []string{day}, nil, now.Add(-time.Hour), calendarTTL)
		}, day, event, ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			agg := newCandlestickAggregator("realtime")
			tc.setup(agg)
			if got := agg.CalendarSkipReason(MarketUS, TradeSessionIntraday, tc.event, now); got != tc.want {
				t.Fatalf("reason = %q, want %q", got, tc.want)
			}
		})
	}

	agg := newCandlestickAggregator("realtime")
	agg.setCalendar(MarketUS, day, day, []string{day}, nil, now.Add(-time.Hour), calendarTTL)
	if got := agg.CalendarSkipReason(MarketUS, TradeSessionUnknown, event, now); got != "unknown_session" {
		t.Fatalf("unknown session reason = %q, want unknown_session", got)
	}
}

func TestHealthExposesCalendarSkipBreakdown(t *testing.T) {
	now := time.Now()
	local := now.In(tzNewYork)
	day := local.Format("2006-01-02")
	outOfRange := time.Date(local.Year(), local.Month(), local.Day()+2, 10, 0, 0, 0, tzNewYork)

	u := NewLongbridgeUpstream(HubConfig{})
	defer func() { _ = u.Close() }()
	u.candleAgg.setCalendar(MarketUS, day, day, []string{day}, nil, now.Add(-time.Hour), 24*time.Hour)
	u.candleAgg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)

	cmd := uint32(quotev1.Command_PushTradeData)
	pkt := mustPacketResponse(t, cmd, &quotev1.PushTrade{Symbol: "SOXL.US", Trade: []*quotev1.Trade{
		{Price: "100", Volume: 2, Timestamp: outOfRange.Unix()},
	}})
	u.handlePushPacket(incomingPush{cmd: cmd, packet: pkt})

	stats := u.CalendarSkipStats()
	if stats.Total != 1 || stats.OutOfRange != 1 {
		t.Fatalf("skip stats = %+v, want total=1 outOfRange=1", stats)
	}

	gw := NewMarketGateway(MarketGatewayOptions{Upstream: u, Config: makeTestConfig("token")})
	defer gw.Close()
	health, err := gw.GetHealth(t.Context())
	if err != nil {
		t.Fatalf("GetHealth: %v", err)
	}
	if health.CalendarSkippedCount != 1 {
		t.Fatalf("calendarSkippedCount = %d, want 1", health.CalendarSkippedCount)
	}
	if health.CalendarSkipBreakdown == nil || health.CalendarSkipBreakdown.OutOfRange != 1 {
		t.Fatalf("calendarSkipBreakdown = %+v, want outOfRange=1", health.CalendarSkipBreakdown)
	}
}
