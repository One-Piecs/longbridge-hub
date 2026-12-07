package hub

import (
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

// H11/J18: since 2026-12-06 US equities trade a 21:00-04:00 global session. The
// hub does not declare coverage for it, so an overnight tick is counted and
// skipped — never synthesized into a bar, and never allowed to stop the series,
// because one global-session tick would otherwise poison regular-hours synthesis.
func TestOvernightTradeIsQuarantinedNotPoisoned(t *testing.T) {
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

	overnight := time.Date(local.Year(), local.Month(), local.Day(), 22, 30, 0, 0, tzNewYork)
	cmd := uint32(quotev1.Command_PushTradeData)
	u.handlePushPacket(incomingPush{cmd: cmd, packet: mustPacketResponse(t, cmd, &quotev1.PushTrade{
		Symbol: "SOXL.US",
		Trade: []*quotev1.Trade{{
			Price: "10", Volume: 1, Timestamp: overnight.Unix(),
			TradeSession: quotev1.TradeSession_OVERNIGHT_TRADE,
		}},
	})})

	if len(events) != 0 {
		t.Fatalf("overnight trade produced events: %+v", events)
	}
	if stats := u.CalendarSkipStats(); stats.Overnight != 1 || stats.Total != 1 {
		t.Fatalf("calendar skip stats = %+v, want total=1 overnight=1", stats)
	}
	if got := u.DirtyCandleSeriesCount(); got != 0 {
		t.Fatalf("dirty series = %d, want 0: quarantine must not poison the series", got)
	}

	// The series is still healthy: a covered trade right after the overnight tick
	// synthesizes normally.
	covered := time.Date(local.Year(), local.Month(), local.Day(), 10, 0, 0, 0, tzNewYork)
	if got := u.candleAgg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: covered.Unix(), Price: 10, Volume: 1, TradeSession: TradeSessionIntraday,
	}}); len(got) != 1 {
		t.Fatalf("series stopped synthesizing after an overnight tick: %+v", got)
	}
}

// A genuinely unknown session keeps the fail-closed path: it invalidates the
// series instead of being quarantined like overnight.
func TestUnknownTradeSessionStillInvalidates(t *testing.T) {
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

	// A value no build knows about, during regular hours: fail closed.
	at := time.Date(local.Year(), local.Month(), local.Day(), 10, 0, 0, 0, tzNewYork)
	cmd := uint32(quotev1.Command_PushTradeData)
	u.handlePushPacket(incomingPush{cmd: cmd, packet: mustPacketResponse(t, cmd, &quotev1.PushTrade{
		Symbol: "SOXL.US",
		Trade: []*quotev1.Trade{{
			Price: "10", Volume: 1, Timestamp: at.Unix(),
			TradeSession: quotev1.TradeSession(9), // value no build knows about
		}},
	})})

	if len(events) != 1 || events[0].Gap == nil || events[0].Gap.Reason != "calendar:unknown_session" {
		t.Fatalf("events = %+v, want one calendar:unknown_session gap", events)
	}
	if stats := u.CalendarSkipStats(); stats.UnknownSession != 1 || stats.Overnight != 0 {
		t.Fatalf("calendar skip stats = %+v, want unknownSession=1 only", stats)
	}
	if got := u.DirtyCandleSeriesCount(); got != 1 {
		t.Fatalf("dirty series = %d, want 1 (unknown session fails closed)", got)
	}
}

// An unmapped session value inside the 20:00-04:00 window is the new global
// session under a name this build does not know yet; it is quarantined, not
// treated as a hole in regular-hours coverage.
func TestUnmappedSessionInGlobalWindowIsQuarantined(t *testing.T) {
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

	at := time.Date(local.Year(), local.Month(), local.Day(), 22, 15, 0, 0, tzNewYork)
	cmd := uint32(quotev1.Command_PushTradeData)
	u.handlePushPacket(incomingPush{cmd: cmd, packet: mustPacketResponse(t, cmd, &quotev1.PushTrade{
		Symbol: "SOXL.US",
		Trade: []*quotev1.Trade{{
			Price: "10", Volume: 1, Timestamp: at.Unix(),
			TradeSession: quotev1.TradeSession(9),
		}},
	})})

	if len(events) != 0 {
		t.Fatalf("unmapped global-session trade produced events: %+v", events)
	}
	if got := u.DirtyCandleSeriesCount(); got != 0 {
		t.Fatalf("dirty series = %d, want 0", got)
	}
	if stats := u.CalendarSkipStats(); stats.Overnight != 1 {
		t.Fatalf("calendar skip stats = %+v, want overnight=1", stats)
	}
}

// The US session table must match the 23/5 schedule that starts 2026-12-06:
// global session 21:00-04:00, with 20:00-21:00 reserved for maintenance.
func TestUSSessionsMatch235Schedule(t *testing.T) {
	at := func(day, hour, minute int) int64 {
		return time.Date(2026, 12, day, hour, minute, 0, 0, tzNewYork).Unix()
	}
	type tc struct {
		name           string
		session        TradeSessionName
		ts             int64
		wantOK         bool
		wantHourMinute [2]int
	}

	// Before the announced cutover the legacy 16-hour day stands: overnight starts
	// at 20:00, so a 20:30 tick is real overnight data.
	legacy := []tc{
		{"legacy overnight start", TradeSessionOvernight, at(15, 20, 0), true, [2]int{20, 0}},
		{"legacy 20:30 is overnight", TradeSessionOvernight, at(15, 20, 30), true, [2]int{20, 30}},
		{"legacy late overnight", TradeSessionOvernight, at(15, 23, 59), true, [2]int{23, 59}},
		{"legacy pre-dawn", TradeSessionOvernight, at(15, 3, 30), true, [2]int{3, 30}},
		{"legacy post end", TradeSessionOvernight, at(15, 19, 59), false, [2]int{}},
	}
	// From 2026-12-26 the exchange global session starts at 21:00 and 20:00-21:00 is
	// maintenance, so a 20:30 tick is not a session minute.
	cutover := []tc{
		{"235 global start", TradeSessionOvernight, at(28, 21, 0), true, [2]int{21, 0}},
		{"235 maintenance 20:30", TradeSessionOvernight, at(28, 20, 30), false, [2]int{}},
		{"235 maintenance 20:00", TradeSessionOvernight, at(28, 20, 0), false, [2]int{}},
		{"235 late global", TradeSessionOvernight, at(28, 23, 59), true, [2]int{23, 59}},
		{"235 pre-dawn", TradeSessionOvernight, at(28, 3, 30), true, [2]int{3, 30}},
	}

	run := func(cases []tc) {
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				got, ok := CandlestickTime(MarketUS, "USMain", c.session, nil, Period1m, c.ts)
				if ok != c.wantOK {
					t.Fatalf("ok = %v, want %v", ok, c.wantOK)
				}
				if ok {
					bar := time.Unix(got, 0).In(tzNewYork)
					if bar.Hour() != c.wantHourMinute[0] || bar.Minute() != c.wantHourMinute[1] {
						t.Fatalf("bar = %02d:%02d, want %02d:%02d",
							bar.Hour(), bar.Minute(), c.wantHourMinute[0], c.wantHourMinute[1])
					}
				}
			})
		}
	}
	run(legacy)
	run(cutover)

	if got := SessionScheduleName(time.Date(2026, 12, 15, 12, 0, 0, 0, tzNewYork)); got != "legacy-16h" {
		t.Fatalf("schedule before cutover = %q", got)
	}
	if got := SessionScheduleName(time.Date(2026, 12, 28, 12, 0, 0, 0, tzNewYork)); got != "235" {
		t.Fatalf("schedule after cutover = %q", got)
	}

	// The regular session is untouched on both sides of the cutover.
	if _, ok := CandlestickTime(MarketUS, "USMain", TradeSessionIntraday, nil, Period1m, at(15, 16, 5)); ok {
		t.Fatal("intraday accepted a post-close minute")
	}
	if _, ok := CandlestickTime(MarketUS, "USMain", TradeSessionPost, nil, Period1m, at(15, 20, 0)); ok {
		t.Fatal("post session accepted 20:00, which is the overnight window start")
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
