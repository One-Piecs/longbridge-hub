package hub

import (
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	protocol "github.com/longbridge/openapi-protocol/go"
)

// T02/H02: an overflow must leave evidence a collector can act on. The gap is
// bounded by the last clean bar, the retained bar itself is marked ambiguous
// instead of looking complete, and the series stops synthesizing.
func TestOverflowLeavesAuditableEvidence(t *testing.T) {
	u := NewLongbridgeUpstream(HubConfig{})
	defer func() { _ = u.Close() }()
	u.pushCh = make(chan incomingPush, 1)
	u.pushCh <- incomingPush{cmd: uint32(quotev1.Command_PushQuoteData), packet: &protocol.Packet{}}
	u.candleAgg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)

	local := time.Now().In(tzNewYork)
	day := local.Format("2006-01-02")
	u.candleAgg.setCalendar(MarketUS, day, day, []string{day}, nil, time.Now().Add(-time.Hour), calendarTTL)
	intraday := time.Date(local.Year(), local.Month(), local.Day(), 10, 0, 0, 0, tzNewYork)
	cleanAt := intraday.Unix()
	until := intraday.Add(2 * time.Minute).Unix()
	barTime, ok := CandlestickTime(MarketUS, "USMain", TradeSessionIntraday, nil, Period1m, cleanAt)
	if !ok {
		t.Fatal("test trade does not fall inside a US intraday bar")
	}
	u.candleAgg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: cleanAt, Price: 100, Volume: 5, TradeSession: TradeSessionIntraday,
	}})

	var events []NormalizedPushCandlestick
	u.SetListeners(UpstreamListeners{OnCandlestick: func(event NormalizedPushCandlestick) {
		events = append(events, event)
	}})

	dropTrade(t, u, "SOXL.US")
	u.drainOverflowLatch(until)

	if len(events) != 1 {
		t.Fatalf("events = %+v, want one bounded overflow gap", events)
	}
	event := events[0]
	if event.Candlestick.Ambiguous != true || event.IsConfirmed {
		t.Fatalf("overflow row = %+v, want an ambiguous non-confirmed row", event)
	}
	if event.Gap == nil || event.Gap.Reason != "overflow" {
		t.Fatalf("gap = %+v, want reason overflow", event.Gap)
	}
	if event.Gap.From != barTime {
		t.Fatalf("gap.From = %d, want the last clean bar %d", event.Gap.From, barTime)
	}
	if event.Gap.To != until {
		t.Fatalf("gap.To = %d, want the detection time %d", event.Gap.To, until)
	}

	// The retained row must carry the ambiguity too: a later reader of the ring
	// must not see a clean-looking bar for the truncated interval.
	u.candleAgg.mu.Lock()
	marked := false
	if periods, ok := u.candleAgg.series["SOXL.US"]; ok {
		for _, bar := range periods[Period1m].bars {
			if bar.Time == barTime && bar.Ambiguous {
				marked = true
			}
		}
	}
	u.candleAgg.mu.Unlock()
	if !marked {
		t.Fatal("retained bar was not marked ambiguous after the overflow")
	}
	if got := u.DirtyCandleSeriesCount(); got != 1 {
		t.Fatalf("dirty series = %d, want the series stopped", got)
	}

	// After the hole nothing may be synthesized, even for covered event times.
	if got := u.candleAgg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: cleanAt, Price: 100, Volume: 1, TradeSession: TradeSessionIntraday,
	}}); len(got) != 0 {
		t.Fatalf("series synthesized after the hole: %+v", got)
	}
}

// T08/H08: a staged delta that lands on the same bar identity as the seed has an
// unprovable volume cut point. The hub must not sum (or pick) either volume, and
// it must not publish a snapshot that pretends the bar is complete.
func TestBootstrapOverlapDoesNotSumVolume(t *testing.T) {
	up := &r0BarrierUpstream{
		seedStarted: make(chan struct{}), releaseSeed: make(chan struct{}),
		seedBars: []NormalizedCandlestick{{Time: 100, Session: TradeSessionIntraday, Close: 10, Volume: 500}},
	}
	h, sock, done := startBootstrap(t, up)
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{
		Time: 100, Session: TradeSessionIntraday, Close: 10, Volume: 100,
	}})
	close(up.releaseSeed)
	<-done

	assertNoSnapshotAndVolumes(t, h, sock, 600)
}

// T08/H08: distinct identities keep their own volumes. A snapshot that sums them
// would double count the seed against the live delta.
func TestBootstrapDistinctIdentitiesKeepOwnVolume(t *testing.T) {
	up := &r0BarrierUpstream{
		seedStarted: make(chan struct{}), releaseSeed: make(chan struct{}),
		seedBars: []NormalizedCandlestick{{Time: 100, Session: TradeSessionIntraday, Close: 10, Volume: 500}},
	}
	_, sock, done := startBootstrap(t, up)
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{
		Time: 200, Session: TradeSessionIntraday, Close: 11, Volume: 100,
	}})
	close(up.releaseSeed)
	<-done

	sock.mu.Lock()
	defer sock.mu.Unlock()
	var snapshot map[string]any
	for _, msg := range sock.sent {
		if msg["type"] == "candlesticks_snapshot" {
			snapshot = msg
		}
	}
	if snapshot == nil {
		t.Fatal("bootstrap snapshot missing for distinct identities")
	}
	rows, _ := snapshot["candlesticks"].([]any)
	if len(rows) != 2 {
		t.Fatalf("snapshot rows = %d, want seed and staged delta: %+v", len(rows), snapshot)
	}
	volumes := map[float64]bool{}
	for _, row := range rows {
		bar, ok := row.(map[string]any)
		if !ok {
			t.Fatalf("row = %+v", row)
		}
		volume, _ := bar["volume"].(float64)
		volumes[volume] = true
	}
	if !volumes[500] || !volumes[100] || volumes[600] {
		t.Fatalf("snapshot volumes = %v, want 500 and 100 with no summed 600", volumes)
	}
}

func startBootstrap(t *testing.T, up *r0BarrierUpstream) (*SubscriptionHub, *fakeSocket, chan struct{}) {
	t.Helper()
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	t.Cleanup(func() { limiter.Close() })
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	t.Cleanup(h.Close)
	sock := newFakeSocket()
	client := h.RegisterClient(sock)
	done := make(chan struct{})
	go func() {
		h.HandleClientMessage(t.Context(), client, []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))
		close(done)
	}()
	select {
	case <-up.seedStarted:
	case <-time.After(time.Second):
		t.Fatal("seed did not start")
	}
	return h, sock, done
}

func assertNoSnapshotAndVolumes(t *testing.T, h *SubscriptionHub, sock *fakeSocket, forbiddenVolume float64) {
	t.Helper()
	if bars, ok := h.GetLiveCandlesticks("SOXL.US", Period1m, 1, AdjustNone, SessionIntraday); ok {
		t.Fatalf("unprovable bootstrap reuse as live cache: %+v", bars)
	}
	sock.mu.Lock()
	defer sock.mu.Unlock()
	reported := false
	for _, msg := range sock.sent {
		if msg["type"] == "candlesticks_snapshot" {
			t.Fatalf("unprovable bootstrap published a snapshot: %+v", msg)
		}
		if msg["type"] == "error" && msg["code"] == "CANDLE_BOOTSTRAP_UNCERTAIN" {
			reported = true
		}
		for _, raw := range []any{msg["candlestick"], msg["candlesticks"]} {
			if bar, ok := raw.(map[string]any); ok {
				if volume, _ := bar["volume"].(float64); volume == forbiddenVolume {
					t.Fatalf("summed volume %v was published: %+v", forbiddenVolume, msg)
				}
			}
		}
	}
	if !reported {
		t.Fatal("unprovable bootstrap was not reported as CANDLE_BOOTSTRAP_UNCERTAIN")
	}
}
