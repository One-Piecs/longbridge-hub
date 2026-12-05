package hub

import (
	"context"
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	protocol "github.com/longbridge/openapi-protocol/go"
	lbclient "github.com/longbridge/openapi-protocol/go/client"
)

// H11: a calendar must be renewed before it expires, not noticed only after
// synthesis has already started skipping inputs.
func TestCalendarRenewalDueTracksAge(t *testing.T) {
	now := time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC)
	agg := newCandlestickAggregator("realtime")

	if !agg.calendarRenewalDue(MarketUS, now) {
		t.Fatal("a missing calendar is always due for renewal")
	}
	agg.setCalendar(MarketUS, "2026-11-20", "2026-12-25", []string{"2026-11-25"}, nil, now.Add(-time.Hour), calendarTTL)
	if agg.calendarRenewalDue(MarketUS, now) {
		t.Fatal("a freshly fetched calendar must not be renewed")
	}
	// A separate market keeps the older fetchedAt from being rejected as stale.
	agg.setCalendar(MarketHK, "2026-11-20", "2026-12-25", []string{"2026-11-25"}, nil, now.Add(-20*time.Hour), calendarTTL)
	if !agg.calendarRenewalDue(MarketHK, now) {
		t.Fatal("a calendar past 80% of its lifetime must be renewed before it expires")
	}
}

func TestMarketsInUseIgnoresIdleMarkets(t *testing.T) {
	agg := newCandlestickAggregator("realtime")
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	agg.subscribeSeries("700.HK", MarketHK, Period1m, SessionIntraday, "HKMain", nil)
	markets := agg.marketsInUse()
	if len(markets) != 2 {
		t.Fatalf("marketsInUse = %v, want US and HK", markets)
	}
	agg.unsubscribeSeries("700.HK", Period1m)
	if markets := agg.marketsInUse(); len(markets) != 1 || markets[0] != MarketUS {
		t.Fatalf("marketsInUse after unsubscribe = %v, want only US", markets)
	}
}

// H11: the sweeper renews calendars for markets that still have series and never
// touches a market nobody reads.
func TestRefreshDueCalendarsRenewsOnlyUsedMarkets(t *testing.T) {
	var requested []string
	cl := &mockLBClient{
		onDo: func(_ context.Context, req *lbclient.Request) (*protocol.Packet, error) {
			if quotev1.Command(req.Cmd) == quotev1.Command_QueryMarketTradeDay {
				body, ok := req.Body.(*quotev1.MarketTradeDayRequest)
				if !ok {
					return &protocol.Packet{}, nil
				}
				requested = append(requested, body.GetMarket())
				// Answer inside the requested window so the check is independent
				// of the wall clock.
				begin, err := time.Parse("20060102", body.GetBegDay())
				if err != nil {
					return nil, err
				}
				return mustPacketResponse(t, req.Cmd, &quotev1.MarketTradeDayResponse{
					TradeDay:     []string{begin.AddDate(0, 0, 1).Format("20060102")},
					HalfTradeDay: []string{},
				}), nil
			}
			return &protocol.Packet{}, nil
		},
	}
	u := NewLongbridgeUpstream(HubConfig{})
	u.client = cl
	u.authStatus = "connected"
	defer func() {
		u.mu.Lock()
		u.client = nil
		u.mu.Unlock()
		_ = u.Close()
	}()

	u.candleAgg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	u.candleAgg.setCalendar(MarketUS, "2026-11-20", "2026-12-25", []string{"2026-11-25"}, nil, time.Now().Add(-20*time.Hour), calendarTTL)

	u.refreshDueCalendars(time.Now())
	if err := waitForCalendarRenewal(u, MarketUS, 2*time.Second); err != nil {
		t.Fatalf("calendar was not renewed: %v", err)
	}
	if len(requested) != 1 || requested[0] != string(MarketUS) {
		t.Fatalf("calendar requests = %v, want exactly one for the used market", requested)
	}
}

func waitForCalendarRenewal(u *LongbridgeUpstream, market MarketCode, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if !u.candleAgg.calendarRenewalDue(market, time.Now()) {
			return nil
		}
		time.Sleep(time.Millisecond)
	}
	return context.DeadlineExceeded
}

// DESIGN §7: health must expose calendar age/range so an operator can see why
// synthesis stopped instead of inferring it from skipped pushes.
func TestHealthExposesCalendarCoverage(t *testing.T) {
	u := NewLongbridgeUpstream(HubConfig{})
	defer func() { _ = u.Close() }()
	u.candleAgg.setCalendar(MarketUS, "2026-11-20", "2026-12-25",
		[]string{"2026-11-25", "2026-11-27"}, nil, time.Now().Add(-25*time.Hour), calendarTTL)

	gw := NewMarketGateway(MarketGatewayOptions{Upstream: u, Config: makeTestConfig("token")})
	defer gw.Close()
	health, err := gw.GetHealth(t.Context())
	if err != nil {
		t.Fatalf("GetHealth: %v", err)
	}
	coverage, ok := health.Calendars["US"]
	if !ok {
		t.Fatalf("health.calendars = %v, want the US calendar", health.Calendars)
	}
	if coverage.CoverageFrom != "2026-11-20" || coverage.CoverageTo != "2026-12-25" {
		t.Fatalf("coverage = %s..%s", coverage.CoverageFrom, coverage.CoverageTo)
	}
	if coverage.TradingDays != 2 {
		t.Fatalf("tradingDays = %d, want 2", coverage.TradingDays)
	}
	if !coverage.Stale {
		t.Fatal("a calendar fetched 25h ago must be reported stale")
	}
	if coverage.FetchedAt == "" || coverage.ExpiresAt == "" {
		t.Fatalf("age fields missing: %+v", coverage)
	}
}
