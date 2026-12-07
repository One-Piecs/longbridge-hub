package hub

import (
	"context"
	"sync"
	"testing"
	"time"
)

// H04: a new transport generation must not mix with state observed through the
// previous one. The hub drops every live cache and tells clients to resync.
func TestEpochChangeDropsLiveCachesAndAnnouncesGap(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	if up.getListeners().OnEpochChange == nil {
		t.Fatal("epoch listener is not wired into the hub; a cache reset would be invisible")
	}
	sock := newFakeSocket()
	c := h.RegisterClient(sock)
	h.HandleClientMessage(t.Context(), c, []byte(`{"action":"subscribe","symbols":["SOXL.US"],"channels":["quote"]}`))

	up.getListeners().OnQuote(NormalizedPushQuote{
		Symbol: "SOXL.US", Market: MarketUS, LastDone: new(40.0), Time: 100, TradeSession: TradeSessionIntraday,
	})
	if _, ok := h.GetLiveQuote("SOXL.US"); !ok {
		t.Fatal("setup: live quote was not captured")
	}

	up.getListeners().OnEpochChange(2)

	if _, ok := h.GetLiveQuote("SOXL.US"); ok {
		t.Fatal("live quote from the previous transport generation survived the epoch change")
	}
	if got := h.Stats().TransportEpochGapCount; got != 1 {
		t.Fatalf("transportEpochGapCount = %d, want 1", got)
	}
	sock.mu.Lock()
	defer sock.mu.Unlock()
	for _, msg := range sock.sent {
		if msg["type"] == "gap" && msg["code"] == "TRANSPORT_EPOCH_CHANGED" {
			if epoch, ok := msg["epoch"].(float64); !ok || int64(epoch) != 2 {
				t.Fatalf("gap epoch = %v, want 2", msg["epoch"])
			}
			return
		}
	}
	t.Fatalf("client was not told to resync after the epoch change: %+v", sock.sent)
}

// H04: the upstream invalidates its synthesized tails and reports the generation
// so the hub can drop caches, but the very first generation has nothing stale.
func TestUpstreamEpochChangeInvalidatesTails(t *testing.T) {
	u := NewLongbridgeUpstream(HubConfig{})
	defer func() { _ = u.Close() }()

	candles := make(chan NormalizedPushCandlestick, 4)
	epochs := make(chan int64, 2)
	u.SetListeners(UpstreamListeners{
		OnCandlestick: func(event NormalizedPushCandlestick) { candles <- event },
		OnEpochChange: func(epoch int64) { epochs <- epoch },
	})

	u.candleAgg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	u.candleAgg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: time.Now().Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday,
	}})

	// Nothing has been observed yet through generation 1, so it must stay silent.
	u.notifyEpochChange(1)
	select {
	case epoch := <-epochs:
		t.Fatalf("first generation announced an epoch gap (%d); nothing was stale yet", epoch)
	case <-time.After(20 * time.Millisecond):
	}

	u.epoch.Store(1)
	u.beginReconnectEpoch()
	if got := u.UpstreamEpoch(); got != 2 {
		t.Fatalf("epoch = %d, want 2", got)
	}
	select {
	case epoch := <-epochs:
		if epoch != 2 {
			t.Fatalf("announced epoch = %d, want 2", epoch)
		}
	case <-time.After(time.Second):
		t.Fatal("reconnect did not announce a new transport generation")
	}
	select {
	case event := <-candles:
		if !event.Candlestick.Ambiguous {
			t.Fatalf("stale tail event = %+v, want an ambiguous row", event)
		}
	case <-time.After(time.Second):
		t.Fatal("synthesized tails from the previous generation were not invalidated")
	}
}

// leasedQuoteUpstream blocks one scheduled refresh at a time: the subscribe seed
// must never be held open, so the gate is armed explicitly per test phase.
type leasedQuoteUpstream struct {
	stubSubUpstream
	mu    sync.Mutex
	quote NormalizedQuote
	begun chan struct{}
	gate  chan struct{}
}

func (s *leasedQuoteUpstream) arm() (begun, gate chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.begun = make(chan struct{}, 1)
	s.gate = make(chan struct{})
	return s.begun, s.gate
}

func (s *leasedQuoteUpstream) Quote(ctx context.Context, _ []string) ([]NormalizedQuote, error) {
	s.mu.Lock()
	q, begun, gate := s.quote, s.begun, s.gate
	s.mu.Unlock()
	if gate != nil {
		select {
		case begun <- struct{}{}:
		default:
		}
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return []NormalizedQuote{q}, nil
}

// An epoch change must also invalidate a refresh that is already in flight: its
// snapshot belongs to the previous generation and must not repopulate the cache
// that was just cleared.
func TestEpochChangeRejectsInFlightRefreshSnapshot(t *testing.T) {
	up := &leasedQuoteUpstream{quote: NormalizedQuote{
		Symbol: "SOXL.US", Market: MarketUS, LastDone: new(40.0), PrevClose: new(39.0), Time: 100,
	}}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, QuoteRefreshInterval: time.Hour})
	defer h.Close()

	c := h.RegisterClient(newFakeSocket())
	h.HandleClientMessage(t.Context(), c, []byte(`{"action":"subscribe","symbols":["SOXL.US"],"channels":["quote"]}`))
	up.getListeners().OnQuote(NormalizedPushQuote{Symbol: "SOXL.US", Market: MarketUS, LastDone: new(41.0), Time: 101, TradeSession: TradeSessionIntraday})
	if _, ok := h.GetLiveQuote("SOXL.US"); !ok {
		t.Fatal("setup: live quote was not captured")
	}

	// The subscribe path may already have scheduled its own refresh; wait for it
	// and clear the per-subscription in-flight flag so this test owns the next one.
	waitForQuietBatch(t, h)
	begun, gate := up.arm()
	h.mu.Lock()
	sub := h.marketSubs["SOXL.US:quote"]
	sub.quoteRefreshing = false
	sub.lastQuoteAttempt = time.Time{}
	h.lastQuoteBatch = time.Time{}
	h.scheduleQuoteRefreshLocked(sub)
	h.mu.Unlock()
	select {
	case <-begun:
	case <-time.After(2 * time.Second):
		close(gate)
		t.Fatal("refresh did not start")
	}

	up.getListeners().OnEpochChange(2)
	close(gate)
	waitForQuietBatch(t, h)
	if q, ok := h.GetLiveQuote("SOXL.US"); ok {
		t.Fatalf("stale generation snapshot repopulated the live cache: %+v", q)
	}
}

func waitForQuietBatch(t *testing.T, h *SubscriptionHub) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		h.mu.Lock()
		running := h.quoteBatchRunning
		h.mu.Unlock()
		if !running {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("refresh did not finish")
		}
		time.Sleep(time.Millisecond)
	}
}

// Buffered candle frames from the previous generation are dropped, not replayed.
func TestEpochChangeDropsBufferedCandleFrames(t *testing.T) {
	up := &stubSubUpstream{}
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up})
	defer h.Close()

	sock := newFakeSocket()
	c := h.RegisterClient(sock)
	key := "SOXL.US:1m"
	h.mu.Lock()
	c.candleKeys[key] = SessionIntraday
	c.candlePending[key] = &clientCandlePending{events: []NormalizedPushCandlestick{
		{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{Time: 1795617000, Session: TradeSessionIntraday}},
	}}
	h.mu.Unlock()

	up.getListeners().OnEpochChange(2)

	h.mu.Lock()
	pending := c.candlePending[key]
	h.mu.Unlock()
	if pending == nil {
		t.Fatal("pending buffer disappeared instead of being marked")
	}
	if len(pending.events) != 0 {
		t.Fatalf("stale generation frames are still queued: %+v", pending.events)
	}
	if !pending.ambiguous {
		t.Fatal("dropped frames must be announced as an ambiguity")
	}
}

// An epoch change invalidates the tails and clears the caches. Without a rebuild the
// series stays dirty and serves nothing until a client happens to resubscribe, which
// on a flapping network means synthesis stays dead for as long as the client waits.
func TestEpochChangeRebuildsCandleSeries(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	sock := newFakeSocket()
	h.HandleClientMessage(t.Context(), h.RegisterClient(sock), []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"all"}`))
	up.mu.Lock()
	before := up.subCandleCalls
	up.mu.Unlock()

	up.getListeners().OnEpochChange(2)

	// Wait for the asynchronous rebuild to re-subscribe and repopulate the cache.
	deadline := time.Now().Add(3 * time.Second)
	var bars []NormalizedCandlestick
	for time.Now().Before(deadline) {
		up.mu.Lock()
		calls := up.subCandleCalls
		up.mu.Unlock()
		if calls > before {
			if got, ok := h.GetLiveCandlesticks("SOXL.US", Period1m, 1, AdjustNone, SessionAll); ok {
				bars = got
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	up.mu.Lock()
	after := up.subCandleCalls
	up.mu.Unlock()
	if after <= before {
		t.Fatalf("epoch change did not re-subscribe the series (calls %d -> %d)", before, after)
	}
	if len(bars) == 0 {
		t.Fatal("live candle cache was not rebuilt after the epoch change")
	}

	// The snapshot is sent after the cache is published, so wait for it instead of
	// counting once.
	countSnapshots := func() int {
		sock.mu.Lock()
		defer sock.mu.Unlock()
		n := 0
		for _, msg := range sock.sent {
			if msg["type"] == "candlesticks_snapshot" {
				n++
			}
		}
		return n
	}
	snapDeadline := time.Now().Add(3 * time.Second)
	for countSnapshots() < 2 && time.Now().Before(snapDeadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := countSnapshots(); got < 2 {
		t.Fatalf("snapshots = %d, want the initial one plus a rebuild snapshot", got)
	}
}

// A reliable client is closed by the same epoch change, so it must not be handed a
// rebuilt snapshot on a socket that is about to go away.
func TestEpochRecoverySkipsReliableClients(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	inner := newFakeSocket()
	reliable := newReliableOutboundSocket(inner, "cid", "epoch")
	h.HandleClientMessage(t.Context(), h.RegisterClient(reliable), []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"all"}`))
	inner.mu.Lock()
	beforeFrames := len(inner.sent)
	inner.mu.Unlock()

	up.getListeners().OnEpochChange(3)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		up.mu.Lock()
		calls := up.subCandleCalls
		up.mu.Unlock()
		if calls >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	inner.mu.Lock()
	defer inner.mu.Unlock()
	for _, msg := range inner.sent[beforeFrames:] {
		if msg["type"] == "candlesticks_snapshot" {
			t.Fatalf("reliable client received a rebuild snapshot on a closing socket: %+v", msg)
		}
	}
}
