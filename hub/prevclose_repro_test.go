package hub

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type changingQuoteUpstream struct {
	stubSubUpstream
	quoteMu  sync.Mutex
	quote    NormalizedQuote
	calls    chan struct{}
	failures int
	started  chan struct{}
	release  chan struct{}
}

func (s *changingQuoteUpstream) Quote(_ context.Context, syms []string) ([]NormalizedQuote, error) {
	s.quoteMu.Lock()
	q := s.quote
	started, release := s.started, s.release
	if s.failures > 0 {
		s.failures--
		s.quoteMu.Unlock()
		return nil, errors.New("temporary")
	}
	s.quoteMu.Unlock()
	if started != nil {
		started <- struct{}{}
		<-release
	}
	if s.calls != nil {
		s.calls <- struct{}{}
	}
	return []NormalizedQuote{q}, nil
}
func (s *changingQuoteUpstream) setQuote(q NormalizedQuote) {
	s.quoteMu.Lock()
	s.quote = q
	s.quoteMu.Unlock()
}
func waitQuote(t *testing.T, h *SubscriptionHub, prev float64) NormalizedQuote {
	t.Helper()
	deadline := time.After(2 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		q, ok := h.GetLiveQuote("SOXL.US")
		if ok && q.PrevClose != nil && *q.PrevClose == prev {
			return q
		}
		select {
		case <-deadline:
			if q.PrevClose == nil {
				t.Fatalf("prevClose = nil; want %v", prev)
			}
			t.Fatalf("prevClose = %v; want %v", *q.PrevClose, prev)
		case <-tick.C:
		}
	}
}
func TestPrevCloseRefreshOnPush(t *testing.T) {
	oldTime := time.Date(2026, 12, 3, 21, 0, 0, 0, time.UTC).Unix()
	newTime := time.Date(2026, 12, 4, 15, 0, 0, 0, time.UTC).Unix()
	up := &changingQuoteUpstream{quote: NormalizedQuote{Symbol: "SOXL.US", Market: MarketUS, LastDone: new(42.0), PrevClose: new(42.10), Time: oldTime}}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 50, Burst: 10, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	var clock atomic.Int64
	clock.Store(time.Now().UnixNano())
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, Now: func() time.Time { return time.Unix(0, clock.Load()) }})
	defer h.Close()
	c := h.RegisterClient(newFakeSocket())
	h.HandleClientMessage(t.Context(), c, []byte(`{"action":"subscribe","symbols":["SOXL.US"],"channels":["quote"]}`))
	up.setQuote(NormalizedQuote{Symbol: "SOXL.US", Market: MarketUS, LastDone: new(38.0), PrevClose: new(47.62), Time: newTime})
	clock.Add(int64(defaultQuoteRefreshInterval))
	up.getListeners().OnQuote(NormalizedPushQuote{Symbol: "SOXL.US", Market: MarketUS, LastDone: new(38.17), Time: newTime, TradeSession: TradeSessionIntraday})
	q := waitQuote(t, h, 47.62)
	if q.LastDone == nil || *q.LastDone != 38.17 {
		t.Fatalf("latest push overwritten: %v", q.LastDone)
	}
}

func TestRefreshRetriesWithoutPushAndBroadcasts(t *testing.T) {
	up := &changingQuoteUpstream{quote: NormalizedQuote{Symbol: "SOXL.US", PrevClose: new(10.0), LastDone: new(10.0)}}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, QuoteRefreshInterval: 20 * time.Millisecond})
	defer h.Close()
	ws := newFakeSocket()
	c := h.RegisterClient(ws)
	h.HandleClientMessage(t.Context(), c, []byte(`{"action":"subscribe","symbols":["SOXL.US"],"channels":["quote"]}`))
	up.quoteMu.Lock()
	up.failures = 1
	up.quote = NormalizedQuote{Symbol: "SOXL.US", PrevClose: new(11.0), LastDone: new(2.0), PreMarketQuote: &NormalizedPrePostQuote{PrevClose: new(12.0)}}
	up.quoteMu.Unlock()
	q := waitQuote(t, h, 11)
	if q.LastDone == nil || *q.LastDone != 10 || q.PreMarketQuote == nil || *q.PreMarketQuote.PrevClose != 12 {
		t.Fatalf("snapshot merge lost price or session close: %+v", q)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		ws.mu.Lock()
		found := false
		for _, msg := range ws.sent {
			data, ok := msg["data"].(map[string]any)
			if ok && msg["type"] == "quote_snapshot" && data["prevClose"] == float64(11) && data["lastDone"] == float64(10) {
				found = true
			}
		}
		ws.mu.Unlock()
		if found {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("updated quote snapshot was not broadcast")
}

func TestSessionPrevCloseDoesNotFallbackAndSnapshotIsCopyOnWrite(t *testing.T) {
	current := &NormalizedPrePostQuote{LastDone: new(20.0), PrevClose: new(19.0)}
	old := NormalizedQuote{Symbol: "SOXL.US", LastDone: new(30.0), PrevClose: new(29.0), PreMarketQuote: current}
	h := &SubscriptionHub{liveQuotes: map[string]*liveQuoteEntry{"SOXL.US": {quote: old}}}
	h.mergeQuoteSnapshotLocked(NormalizedQuote{Symbol: "SOXL.US", LastDone: new(1.0), PrevClose: new(31.0), PreMarketQuote: &NormalizedPrePostQuote{PrevClose: new(21.0)}}, time.Now(), true)
	q := h.liveQuotes["SOXL.US"].quote
	if *q.LastDone != 30 || *q.PreMarketQuote.LastDone != 20 || *q.PreMarketQuote.PrevClose != 21 || *old.PreMarketQuote.PrevClose != 19 {
		t.Fatal("snapshot changed old quote or overwrote push fields")
	}
	created := mergePrePost(nil, NormalizedPushQuote{LastDone: new(22.0)})
	if created.PrevClose != nil {
		t.Fatal("session prevClose was invented")
	}
}

func TestRefreshDiscardedAfterSubscriptionReplacement(t *testing.T) {
	up := &changingQuoteUpstream{quote: NormalizedQuote{Symbol: "SOXL.US", PrevClose: new(10.0)}}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, UnsubGrace: time.Millisecond, QuoteRefreshInterval: time.Hour})
	defer h.Close()
	c := h.RegisterClient(newFakeSocket())
	subscribe := []byte(`{"action":"subscribe","symbols":["SOXL.US"],"channels":["quote"]}`)
	h.HandleClientMessage(t.Context(), c, subscribe)
	started, release := make(chan struct{}, 1), make(chan struct{})
	up.quoteMu.Lock()
	up.quote.PrevClose = new(11.0)
	up.started = started
	up.release = release
	up.quoteMu.Unlock()
	h.mu.Lock()
	generation := h.marketSubs["SOXL.US:quote"]
	generation.lastQuoteAttempt = time.Time{}
	h.scheduleQuoteRefreshLocked(generation)
	h.mu.Unlock()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("refresh did not start")
	}
	h.HandleClientMessage(t.Context(), c, []byte(`{"action":"unsubscribe","symbols":["SOXL.US"],"channels":["quote"]}`))
	deadline := time.Now().Add(time.Second)
	for {
		h.mu.Lock()
		gone := h.marketSubs["SOXL.US:quote"] == nil
		h.mu.Unlock()
		if gone {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("subscription not released")
		}
		time.Sleep(time.Millisecond)
	}
	up.quoteMu.Lock()
	up.started = nil
	up.release = nil
	up.quote.PrevClose = new(12.0)
	up.quoteMu.Unlock()
	h.HandleClientMessage(t.Context(), c, subscribe)
	close(release)
	time.Sleep(20 * time.Millisecond)
	q, ok := h.GetLiveQuote("SOXL.US")
	if !ok || q.PrevClose == nil || *q.PrevClose != 12 {
		t.Fatalf("old generation replaced new snapshot: %+v", q)
	}
}

type batchQuoteUpstream struct {
	stubSubUpstream
	batches chan []string
}

func (s *batchQuoteUpstream) Quote(_ context.Context, symbols []string) ([]NormalizedQuote, error) {
	s.batches <- append([]string(nil), symbols...)
	return nil, nil
}
func TestRefreshBatchBudget480Symbols(t *testing.T) {
	up := &batchQuoteUpstream{batches: make(chan []string, 20)}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	var clock atomic.Int64
	clock.Store(time.Now().UnixNano())
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, Now: func() time.Time { return time.Unix(0, clock.Load()) }})
	defer h.Close()
	h.mu.Lock()
	for i := 0; i < 480; i++ {
		symbol := fmt.Sprintf("S%03d.US", i)
		h.marketSubs[symbol+":quote"] = &marketSubEntry{symbol: symbol, channel: ChannelQuote, refCount: 1}
	}
	h.mu.Unlock()
	for i := 0; i < 10; i++ {
		h.mu.Lock()
		h.scheduleQuoteRefreshLocked(nil)
		h.mu.Unlock()
		select {
		case symbols := <-up.batches:
			if len(symbols) > 50 {
				t.Fatalf("batch too large: %d", len(symbols))
			}
		case <-time.After(time.Second):
			t.Fatal("missing batch")
		}
		deadline := time.Now().Add(time.Second)
		for {
			h.mu.Lock()
			running := h.quoteBatchRunning
			h.mu.Unlock()
			if !running {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("batch stuck")
			}
			time.Sleep(time.Millisecond)
		}
		h.mu.Lock()
		h.scheduleQuoteRefreshLocked(nil)
		h.mu.Unlock()
		select {
		case <-up.batches:
			t.Fatal("batch started before five second budget")
		default:
		}
		clock.Add(int64(5 * time.Second))
	}
}

func TestExtendedPushBeforeSeedMergesRegularFields(t *testing.T) {
	up := &changingQuoteUpstream{quote: NormalizedQuote{Symbol: "SOXL.US", Market: MarketUS, LastDone: new(40.0), Open: new(39.0), Time: 100, PrevClose: new(38.0)}, started: make(chan struct{}, 1), release: make(chan struct{})}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, QuoteRefreshInterval: time.Hour})
	defer h.Close()
	c := h.RegisterClient(newFakeSocket())
	done := make(chan struct{})
	go func() {
		h.HandleClientMessage(context.Background(), c, []byte(`{"action":"subscribe","symbols":["SOXL.US"],"channels":["quote"]}`))
		close(done)
	}()
	<-up.started
	up.getListeners().OnQuote(NormalizedPushQuote{Symbol: "SOXL.US", Market: MarketUS, LastDone: new(41.0), Time: 200, TradeSession: TradeSessionPre})
	close(up.release)
	<-done
	q, ok := h.GetLiveQuote("SOXL.US")
	if !ok || q.LastDone == nil || *q.LastDone != 40 || q.Open == nil || *q.Open != 39 || q.PreMarketQuote == nil || *q.PreMarketQuote.LastDone != 41 {
		t.Fatalf("seed lost regular or pushed extended fields: %+v", q)
	}
}

func TestDelayedRefreshCannotRestoreRolloverReferences(t *testing.T) {
	up := &changingQuoteUpstream{quote: NormalizedQuote{Symbol: "SOXL.US", Market: MarketUS, LastDone: new(40.0), PrevClose: new(39.0), Time: 100}}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, QuoteRefreshInterval: time.Hour})
	defer h.Close()
	c := h.RegisterClient(newFakeSocket())
	h.HandleClientMessage(t.Context(), c, []byte(`{"action":"subscribe","symbols":["SOXL.US"],"channels":["quote"]}`))
	up.getListeners().OnQuote(NormalizedPushQuote{Symbol: "SOXL.US", Market: MarketUS, LastDone: new(40.0), Time: 101, TradeSession: TradeSessionIntraday})
	deadline := time.After(time.Second)
	for {
		h.mu.Lock()
		running := h.quoteBatchRunning
		h.mu.Unlock()
		if !running {
			break
		}
		select {
		case <-deadline:
			t.Fatal("initial refresh did not complete")
		case <-time.After(time.Millisecond):
		}
	}
	up.quoteMu.Lock()
	up.started = make(chan struct{}, 1)
	up.release = make(chan struct{})
	started, release := up.started, up.release
	up.quoteMu.Unlock()
	releaseRefresh := sync.OnceFunc(func() { close(release) })
	defer releaseRefresh()
	h.mu.Lock()
	sub := h.marketSubs["SOXL.US:quote"]
	sub.lastQuoteAttempt = time.Time{}
	h.lastQuoteBatch = time.Time{}
	h.scheduleQuoteRefreshLocked(sub)
	h.mu.Unlock()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("delayed refresh did not start")
	}
	up.getListeners().OnQuote(NormalizedPushQuote{Symbol: "SOXL.US", Market: MarketUS, LastDone: new(41.0), Time: 200, TradeSession: TradeSessionPost})
	releaseRefresh()
	deadline = time.After(time.Second)
	for {
		h.mu.Lock()
		running := h.quoteBatchRunning
		h.mu.Unlock()
		if !running {
			break
		}
		select {
		case <-deadline:
			t.Fatal("refresh did not complete")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	q, _ := h.GetLiveQuote("SOXL.US")
	if q.PrevClose != nil || q.PostMarketQuote == nil || q.PostMarketQuote.PrevClose != nil {
		t.Fatalf("obsolete reference restored: %+v", q)
	}
}

func TestRolloverInvalidatesReferencesBeforeFailedRefreshes(t *testing.T) {
	up := &changingQuoteUpstream{quote: NormalizedQuote{Symbol: "SOXL.US", Market: MarketUS, LastDone: new(40.0), PrevClose: new(39.0), Time: 100, PostMarketQuote: &NormalizedPrePostQuote{PrevClose: new(40.0)}}}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, QuoteRefreshInterval: time.Hour})
	defer h.Close()
	ws := newFakeSocket()
	c := h.RegisterClient(ws)
	h.HandleClientMessage(t.Context(), c, []byte(`{"action":"subscribe","symbols":["SOXL.US"],"channels":["quote"]}`))
	up.getListeners().OnQuote(NormalizedPushQuote{Symbol: "SOXL.US", Market: MarketUS, Time: 101, TradeSession: TradeSessionIntraday})
	h.mu.Lock()
	h.mergeQuoteSnapshotLocked(up.quote, time.Now(), true)
	h.mu.Unlock()
	up.quoteMu.Lock()
	up.failures = 2
	up.quoteMu.Unlock()
	up.getListeners().OnQuote(NormalizedPushQuote{Symbol: "SOXL.US", Market: MarketUS, Time: 200, TradeSession: TradeSessionPost})
	for i := 0; i < 2; i++ {
		h.mu.Lock()
		sub := h.marketSubs["SOXL.US:quote"]
		sub.lastQuoteAttempt = time.Time{}
		h.lastQuoteBatch = time.Time{}
		h.scheduleQuoteRefreshLocked(sub)
		h.mu.Unlock()
		deadline := time.After(time.Second)
		for {
			h.mu.Lock()
			running := h.quoteBatchRunning
			h.mu.Unlock()
			if !running {
				break
			}
			select {
			case <-deadline:
				t.Fatal("refresh did not complete")
			default:
				time.Sleep(time.Millisecond)
			}
		}
		q, _ := h.GetLiveQuote("SOXL.US")
		if q.PrevClose != nil || q.PostMarketQuote == nil || q.PostMarketQuote.PrevClose != nil {
			t.Fatalf("stale references after failed refresh: %+v", q)
		}
	}
	ws.mu.Lock()
	defer ws.mu.Unlock()
	found := false
	for _, msg := range ws.sent {
		if data, ok := msg["data"].(map[string]any); ok && msg["type"] == "quote_snapshot" && data["prevClose"] == nil {
			found = true
		}
	}
	if !found {
		t.Fatal("invalidation was not broadcast")
	}
}

func TestSnapshotSessionFieldsUseNewestTime(t *testing.T) {
	h := &SubscriptionHub{liveQuotes: map[string]*liveQuoteEntry{"SOXL.US": {quote: NormalizedQuote{Symbol: "SOXL.US", PreMarketQuote: &NormalizedPrePostQuote{LastDone: new(10.0), Time: new(int64(100))}}}}}
	h.mergeQuoteSnapshotLocked(NormalizedQuote{Symbol: "SOXL.US", PreMarketQuote: &NormalizedPrePostQuote{LastDone: new(11.0), Time: new(int64(200)), PrevClose: new(9.0)}}, time.Now(), true)
	q := h.liveQuotes["SOXL.US"].quote
	if *q.PreMarketQuote.LastDone != 11 || *q.PreMarketQuote.Time != 200 {
		t.Fatalf("newer session snapshot was ignored: %+v", q.PreMarketQuote)
	}
	h.mergeQuoteSnapshotLocked(NormalizedQuote{Symbol: "SOXL.US", PreMarketQuote: &NormalizedPrePostQuote{LastDone: new(8.0), Time: new(int64(50)), PrevClose: new(9.0)}}, time.Now(), true)
	if q = h.liveQuotes["SOXL.US"].quote; *q.PreMarketQuote.LastDone != 11 {
		t.Fatalf("older session snapshot replaced latest: %+v", q.PreMarketQuote)
	}
}

func TestFirstPushRefreshesAfterSeed(t *testing.T) {
	for _, beforeSeed := range []bool{false, true} {
		t.Run(fmt.Sprintf("before_seed=%v", beforeSeed), func(t *testing.T) {
			up := &changingQuoteUpstream{quote: NormalizedQuote{Symbol: "SOXL.US", Market: MarketUS, LastDone: new(40.0), PrevClose: new(39.0), Time: 100}}
			if beforeSeed {
				up.started = make(chan struct{}, 1)
				up.release = make(chan struct{})
			}
			limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
			defer limiter.Close()
			h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, QuoteRefreshInterval: time.Second})
			defer h.Close()
			c := h.RegisterClient(newFakeSocket())
			done := make(chan struct{})
			go func() {
				h.HandleClientMessage(context.Background(), c, []byte(`{"action":"subscribe","symbols":["SOXL.US"],"channels":["quote"]}`))
				close(done)
			}()
			var release chan struct{}
			if beforeSeed {
				release = up.release
				<-up.started
			} else {
				<-done
			}
			up.setQuote(NormalizedQuote{Symbol: "SOXL.US", Market: MarketUS, LastDone: new(40.0), PrevClose: new(42.0), Time: 101})
			up.getListeners().OnQuote(NormalizedPushQuote{Symbol: "SOXL.US", Market: MarketUS, LastDone: new(41.0), Time: 102, TradeSession: TradeSessionIntraday})
			if beforeSeed {
				up.quoteMu.Lock()
				up.started = nil
				up.release = nil
				up.quoteMu.Unlock()
				close(release)
				<-done
			}
			deadline := time.After(500 * time.Millisecond)
			for {
				q, ok := h.GetLiveQuote("SOXL.US")
				if ok && q.PrevClose != nil && *q.PrevClose == 42 {
					break
				}
				select {
				case <-deadline:
					t.Fatalf("prompt refresh missing: %+v", q)
				case <-time.After(time.Millisecond):
				}
			}
		})
	}
}
