package hub

import (
	"testing"
	"time"
)

// overnightTestCalendar returns a calendar covering the window around a Sunday
// night session whose business day is the following Monday.
func overnightTestCalendar(t *testing.T) (agg *candlestickAggregator, now time.Time, sunday, monday time.Time) {
	t.Helper()
	loc := tzNewYork
	base := time.Date(2026, 12, 6, 0, 0, 0, 0, loc) // Sunday 2026-12-06
	sunday = base.Add(22*time.Hour + 30*time.Minute)
	monday = base.AddDate(0, 0, 1)
	now = monday.Add(1 * time.Hour)

	agg = newCandlestickAggregator("realtime")
	agg.setOvernightSynthesis(true)
	agg.setCalendar(MarketUS,
		sunday.Format("2006-01-02"), monday.Format("2006-01-02"),
		[]string{monday.Format("2006-01-02")}, nil,
		now.Add(-time.Hour), calendarTTL)
	return agg, now, sunday, monday
}

// Option B: with synthesis enabled the 23/5 global session produces overnight
// bars instead of being counted and skipped.
func TestOvernightSynthesisPublishesBarsWhenEnabled(t *testing.T) {
	agg, now, sunday, _ := overnightTestCalendar(t)

	// Sunday 22:30 ET belongs to Monday's trading day, so the calendar check must
	// accept it even though Sunday itself never trades.
	if reason := agg.CalendarSkipReason(MarketUS, TradeSessionOvernight, sunday, now); reason != "" {
		t.Fatalf("Sunday-night global session rejected as %q, want usable", reason)
	}

	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionAll, "USMain", nil)
	events := agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: sunday.Unix(), Price: 100, Volume: 5, TradeSession: TradeSessionOvernight,
	}})
	if len(events) != 1 {
		t.Fatalf("events = %+v, want one overnight bar", events)
	}
	if events[0].Candlestick.Session != TradeSessionOvernight {
		t.Fatalf("bar session = %v, want Overnight", events[0].Candlestick.Session)
	}
	if events[0].Candlestick.Time != sunday.Unix() {
		t.Fatalf("bar time = %d, want %d", events[0].Candlestick.Time, sunday.Unix())
	}
}

// The trading day of an overnight event rolls forward: 21:00 ET and later belong
// to the next calendar day, so a Friday-night tick has no trading day at all.
func TestOvernightBusinessDayRollsForward(t *testing.T) {
	loc := tzNewYork
	friday := time.Date(2026, 12, 11, 0, 0, 0, 0, loc)  // Friday
	monday := time.Date(2026, 12, 14, 0, 0, 0, 0, loc)  // Monday
	tuesday := time.Date(2026, 12, 15, 0, 0, 0, 0, loc) // coverage must reach it

	agg := newCandlestickAggregator("realtime")
	agg.setOvernightSynthesis(true)
	agg.setCalendar(MarketUS, friday.Format("2006-01-02"), tuesday.Format("2006-01-02"),
		[]string{friday.Format("2006-01-02"), monday.Format("2006-01-02")}, nil,
		time.Now().Add(-time.Hour), calendarTTL)

	mondayLate := time.Date(2026, 12, 14, 22, 0, 0, 0, loc) // belongs to Tuesday 12-15
	if reason := agg.CalendarSkipReason(MarketUS, TradeSessionOvernight, mondayLate, time.Now()); reason != "non_trading_day" {
		t.Fatalf("Mon 22:00 mapped to %q, want non_trading_day (belongs to Tuesday)", reason)
	}
	fridayLate := time.Date(2026, 12, 11, 22, 0, 0, 0, loc) // belongs to Saturday 12-12
	if reason := agg.CalendarSkipReason(MarketUS, TradeSessionOvernight, fridayLate, time.Now()); reason != "non_trading_day" {
		t.Fatalf("Fri 22:00 mapped to %q, want non_trading_day (weekend)", reason)
	}
	// Pre-dawn hours of a trading day stay on that day.
	mondayDawn := time.Date(2026, 12, 14, 2, 0, 0, 0, loc)
	if reason := agg.CalendarSkipReason(MarketUS, TradeSessionOvernight, mondayDawn, time.Now()); reason != "" {
		t.Fatalf("Mon 02:00 rejected as %q, want usable", reason)
	}
}

// Default stays quarantine: overnight ticks are counted and skipped, never
// synthesized, and never poison the series.
func TestOvernightQuarantineIsDefault(t *testing.T) {
	if mode, err := NormalizeOvernightMode(""); err != nil || mode != OvernightModeQuarantine {
		t.Fatalf("default mode = %q (err=%v), want quarantine", mode, err)
	}
	if _, err := NormalizeOvernightMode("guess"); err == nil {
		t.Fatal("unknown overnight mode accepted")
	}
	if mode, err := NormalizeOvernightMode(OvernightModeSynthesize); err != nil || mode != OvernightModeSynthesize {
		t.Fatalf("synthesize mode = %q (err=%v)", mode, err)
	}

	now := time.Now()
	agg := newCandlestickAggregator("realtime")
	agg.setCalendar(MarketUS, now.In(tzNewYork).Format("2006-01-02"), now.In(tzNewYork).Format("2006-01-02"),
		[]string{now.In(tzNewYork).Format("2006-01-02")}, nil, now.Add(-time.Hour), calendarTTL)
	event := time.Date(now.In(tzNewYork).Year(), now.In(tzNewYork).Month(), now.In(tzNewYork).Day(), 22, 30, 0, 0, tzNewYork)
	if reason := agg.CalendarSkipReason(MarketUS, TradeSessionOvernight, event, now); reason != calendarSkipOvernight {
		t.Fatalf("default mode reason = %q, want %q", reason, calendarSkipOvernight)
	}
}

// An overnight bar that ends at midnight confirms once, just after the close.
func TestOvernightBarFinalizesAtMidnight(t *testing.T) {
	loc := tzNewYork
	sunday := time.Date(2026, 12, 6, 0, 0, 0, 0, loc)
	monday := sunday.AddDate(0, 0, 1)

	agg := newCandlestickAggregator("realtime")
	agg.setOvernightSynthesis(true)
	agg.setCalendar(MarketUS, sunday.Format("2006-01-02"), monday.Format("2006-01-02"),
		[]string{monday.Format("2006-01-02")}, nil, monday.Add(-time.Hour), calendarTTL)
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionAll, "USMain", nil)

	lastMinute := time.Date(2026, 12, 6, 23, 59, 0, 0, loc)
	if got := agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: lastMinute.Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionOvernight,
	}}); len(got) != 1 || got[0].IsConfirmed {
		t.Fatalf("setup expected one provisional overnight bar, got %+v", got)
	}

	// The session ends at midnight; the bar confirms once grace has passed.
	if got := agg.FinalizeDue(monday.Add(2 * time.Second)); len(got) != 0 {
		t.Fatalf("confirmed before the close: %+v", got)
	}
	confirmed := agg.FinalizeDue(monday.Add(candleFinalizationGrace + time.Second))
	if len(confirmed) != 1 || !confirmed[0].IsConfirmed {
		t.Fatalf("finalize = %+v, want exactly one confirmation", confirmed)
	}
	if confirmed[0].Candlestick.Session != TradeSessionOvernight {
		t.Fatalf("confirmed session = %v, want Overnight", confirmed[0].Candlestick.Session)
	}
	if again := agg.FinalizeDue(monday.Add(time.Minute)); len(again) != 0 {
		t.Fatalf("duplicate confirmation: %+v", again)
	}
}

// Intraday-only clients never see overnight rows even when synthesis is on.
func TestOvernightBarsAreFilteredForIntradayClients(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	allSock, intradaySock := newFakeSocket(), newFakeSocket()
	allClient := h.RegisterClient(allSock)
	intradayClient := h.RegisterClient(intradaySock)
	h.HandleClientMessage(t.Context(), allClient, []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"all"}`))
	h.HandleClientMessage(t.Context(), intradayClient, []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))

	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{
		Time: 1796608200, Timestamp: unixToISOUTC(1796608200), Session: TradeSessionOvernight, Close: 36.25, Volume: 10,
	}})

	countOvernight := func(sock *fakeSocket) (rows int) {
		sock.mu.Lock()
		defer sock.mu.Unlock()
		for _, msg := range sock.sent {
			var payloads []any
			switch msg["type"] {
			case "candlesticks_snapshot":
				payloads, _ = msg["candlesticks"].([]any)
			case "candlestick":
				payloads = []any{msg["candlestick"]}
			}
			for _, payload := range payloads {
				if bar, ok := payload.(map[string]any); ok && bar["session"] == string(TradeSessionOvernight) {
					rows++
				}
			}
		}
		return rows
	}
	if got := countOvernight(allSock); got == 0 {
		t.Fatal("all-session client did not receive the overnight bar")
	}
	if got := countOvernight(intradaySock); got != 0 {
		t.Fatalf("intraday client received %d overnight rows", got)
	}
}

// Config plumbing: env value is validated and reaches the upstream/health.
func TestOvernightModeConfigAndHealth(t *testing.T) {
	cfg, err := LoadConfig(func(string) string { return "" })
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.OvernightMode != OvernightModeQuarantine {
		t.Fatalf("default OvernightMode = %q", cfg.OvernightMode)
	}

	cfg, err = LoadConfig(func(k string) string {
		if k == "LB_HUB_OVERNIGHT_MODE" {
			return OvernightModeSynthesize
		}
		return ""
	})
	if err != nil {
		t.Fatalf("LoadConfig with synthesize: %v", err)
	}
	if cfg.OvernightMode != OvernightModeSynthesize {
		t.Fatalf("OvernightMode = %q", cfg.OvernightMode)
	}

	if _, err := LoadConfig(func(k string) string {
		if k == "LB_HUB_OVERNIGHT_MODE" {
			return "maybe"
		}
		return ""
	}); err == nil {
		t.Fatal("invalid LB_HUB_OVERNIGHT_MODE accepted")
	}

	up := NewLongbridgeUpstream(cfg)
	defer func() { _ = up.Close() }()
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: up, Config: cfg})
	defer gw.Close()
	health, err := gw.GetHealth(t.Context())
	if err != nil {
		t.Fatalf("GetHealth: %v", err)
	}
	if health.OvernightMode != OvernightModeSynthesize {
		t.Fatalf("health.overnightMode = %q, want synthesize", health.OvernightMode)
	}
}

func overnightTrade(at time.Time, session TradeSessionName) []NormalizedTrade {
	return []NormalizedTrade{{Time: at.Unix(), Price: 36.25, Volume: 1, TradeSession: session}}
}

// The vendor can tag a global-session trade with the regular session. Bucketing that
// as Intraday fails and used to surface as an ambiguous bar that poisoned the
// series; the session is now resolved by clock instead.
func TestMisTaggedGlobalSessionTradeResolvesToOvernight(t *testing.T) {
	agg, _, _, monday := overnightTestCalendar(t)
	dawn := time.Date(monday.Year(), monday.Month(), monday.Day(), 2, 50, 0, 0, tzNewYork)
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionAll, "USMain", nil)

	// Distinct price/volume per tag: an identical replay would be rejected as a
	// duplicate fingerprint (that path is covered by the replay tests).
	for i, tag := range []TradeSessionName{TradeSessionIntraday, TradeSessionUnknown} {
		// Distinct minutes: two prices inside one second are a row-level ordering
		// ambiguity by design, which is covered by the trade-ambiguity tests.
		trades := overnightTrade(dawn.Add(time.Duration(i)*time.Minute), tag)
		trades[0].Price = 36.25 + float64(i)
		events := agg.onTrades("SOXL.US", MarketUS, trades)
		if len(events) != 1 {
			t.Fatalf("tag %q: events = %+v, want one bar", tag, events)
		}
		if events[0].Candlestick.Ambiguous {
			t.Fatalf("tag %q produced an ambiguous bar instead of an overnight bar", tag)
		}
		if events[0].Candlestick.Session != TradeSessionOvernight {
			t.Fatalf("tag %q: bar session = %v, want Overnight", tag, events[0].Candlestick.Session)
		}
	}
}

// With the default quarantine mode the same mis-tagged trade must produce nothing at
// all: not a bar, and not an ambiguous event that dirties the series.
func TestMisTaggedGlobalSessionTradeIsQuarantinedByDefault(t *testing.T) {
	loc := tzNewYork
	monday := time.Date(2026, 12, 7, 0, 0, 0, 0, loc)
	agg := newCandlestickAggregator("realtime") // synthesis off
	agg.setCalendar(MarketUS, monday.Format("2006-01-02"), monday.Format("2006-01-02"),
		[]string{monday.Format("2006-01-02")}, nil, monday.Add(-time.Hour), calendarTTL)
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionAll, "USMain", nil)

	dawn := time.Date(2026, 12, 7, 2, 50, 0, 0, loc)
	if events := agg.onTrades("SOXL.US", MarketUS, overnightTrade(dawn, TradeSessionIntraday)); len(events) != 0 {
		t.Fatalf("quarantine mode produced %+v, want nothing", events)
	}
	if got := agg.dirtySeriesCount(); got != 0 {
		t.Fatalf("dirty series = %d, want 0", got)
	}
}

// A mis-tagged session outside the global window is not reclassified as overnight:
// it stays undatable and is dropped rather than being bucketed into a wrong session.
func TestMisTaggedSessionOutsideGlobalWindowIsDropped(t *testing.T) {
	agg, _, _, monday := overnightTestCalendar(t)
	afternoon := time.Date(monday.Year(), monday.Month(), monday.Day(), 15, 0, 0, 0, tzNewYork)
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionAll, "USMain", nil)

	events := agg.onTrades("SOXL.US", MarketUS, overnightTrade(afternoon, TradeSessionPre))
	if len(events) != 0 {
		t.Fatalf("events = %+v, want nothing (undatable, never reclassified)", events)
	}
	if got := agg.dirtySeriesCount(); got != 0 {
		t.Fatalf("dirty series = %d, want 0", got)
	}
}

// A dirty series is useless without the reason, so health reports the breakdown.
func TestHealthExplainsCandleInvalidations(t *testing.T) {
	now := time.Now()
	up := NewLongbridgeUpstream(HubConfig{})
	defer func() { _ = up.Close() }()
	up.candleAgg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)

	if got := up.CandleInvalidations(); got != nil {
		t.Fatalf("invalidation stats = %v before any invalidation", got)
	}
	up.candleAgg.InvalidateSymbolWithReason("SOXL.US", "epoch", now.Unix())

	stats := up.CandleInvalidations()
	if stats["epoch"] != 1 {
		t.Fatalf("invalidation stats = %v, want epoch=1", stats)
	}
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: up, Config: makeTestConfig("token")})
	defer gw.Close()
	health, err := gw.GetHealth(t.Context())
	if err != nil {
		t.Fatalf("GetHealth: %v", err)
	}
	if health.CandleInvalidations["epoch"] != 1 {
		t.Fatalf("health.candleInvalidations = %v, want epoch=1", health.CandleInvalidations)
	}
	if health.DirtyCandleSeriesCount != 1 {
		t.Fatalf("dirtyCandleSeriesCount = %d, want 1", health.DirtyCandleSeriesCount)
	}
}

// A bar whose price order inside one second cannot be established is unverifiable,
// but the bars after it are not. Stopping the whole series here is what killed
// overnight synthesis on ordinary activity: prices repeat and trades cluster in the
// same second. The row is marked, the series keeps synthesizing.
func TestAmbiguousBarDoesNotStopSeries(t *testing.T) {
	loc := tzNewYork
	monday := time.Date(2026, 12, 7, 0, 0, 0, 0, loc)
	agg := newCandlestickAggregator("realtime")
	agg.setOvernightSynthesis(true)
	agg.setCalendar(MarketUS, monday.Format("2006-01-02"), monday.Format("2006-01-02"),
		[]string{monday.Format("2006-01-02")}, nil, monday.Add(-time.Hour), calendarTTL)
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionAll, "USMain", nil)

	first := time.Date(2026, 12, 7, 2, 10, 0, 0, loc)
	agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{Time: first.Unix(), Price: 36.20, Volume: 1, TradeSession: TradeSessionIntraday}})
	// Same second, different price: cannot be ordered.
	agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{Time: first.Unix(), Price: 36.40, Volume: 1, TradeSession: TradeSessionIntraday}})

	if got := agg.dirtySeriesCount(); got != 0 {
		t.Fatalf("dirty series = %d, want 0: one unverifiable bar must not stop the series", got)
	}
	next := first.Add(time.Minute)
	events := agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{Time: next.Unix(), Price: 36.30, Volume: 1, TradeSession: TradeSessionIntraday}})
	synthesizedNext := false
	for _, event := range events {
		if event.Candlestick.Time == next.Unix() {
			synthesizedNext = true
		}
	}
	if !synthesizedNext {
		t.Fatalf("next bar was not synthesized after an ambiguous one: %+v", events)
	}
}

// Every path that stops a series records why, so health can attribute it.
func TestDirtySeriesReportsItsReason(t *testing.T) {
	// A trading-hour bar whose calendar is missing: finalize cannot verify the close.
	loc := tzNewYork
	day := time.Date(2026, 12, 7, 0, 0, 0, 0, loc)
	agg := newCandlestickAggregator("realtime")
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: day.Add(10*time.Hour + 30*time.Minute).Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday,
	}})
	agg.FinalizeDue(day.Add(11 * time.Hour))

	if got := agg.dirtySeriesCount(); got != 1 {
		t.Fatalf("dirty series = %d, want 1", got)
	}
	if stats := agg.invalidationStats(); stats["calendar-unknown"] != 1 {
		t.Fatalf("invalidation stats = %v, want calendar-unknown=1", stats)
	}
}
