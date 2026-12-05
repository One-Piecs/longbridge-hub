package hub

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"
)

// flakyBufferedSocket records frames and reports a controllable BufferedAmount,
// so a client can subscribe normally and then stop draining.
type flakyBufferedSocket struct {
	mu       sync.Mutex
	sent     []map[string]any
	closed   bool
	buffered int
}

func newFlakyBufferedSocket() *flakyBufferedSocket { return &flakyBufferedSocket{} }

func (s *flakyBufferedSocket) setBuffered(n int) {
	s.mu.Lock()
	s.buffered = n
	s.mu.Unlock()
}

func (s *flakyBufferedSocket) IsOpen() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed
}

func (s *flakyBufferedSocket) BufferedAmount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buffered
}

func (s *flakyBufferedSocket) Send(data []byte) error {
	var msg map[string]any
	if err := json.Unmarshal(data, &msg); err != nil {
		return err
	}
	s.mu.Lock()
	s.sent = append(s.sent, msg)
	s.mu.Unlock()
	return nil
}

func (s *flakyBufferedSocket) Close(int, string) error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

// T03/H03: one client that stops draining must not affect a healthy subscriber,
// and its own reliable frames may not be dropped silently: the provisional tick
// is counted and discarded, the confirmed frame gets a gap plus a disconnect.
func TestStalledClientIsolationKeepsHealthyClientWhole(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	healthy := newFakeSocket()
	h.HandleClientMessage(t.Context(), h.RegisterClient(healthy), []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))
	stalled := newFlakyBufferedSocket()
	h.HandleClientMessage(t.Context(), h.RegisterClient(stalled), []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))

	// The client stops reading: from now on every write would exceed its buffer.
	stalled.setBuffered(maxBufferedBytes + 1)

	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{
		Time: 1795617060, Session: TradeSessionIntraday, Close: 11,
	}})
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, IsConfirmed: true, Candlestick: NormalizedCandlestick{
		Time: 1795617060, Session: TradeSessionIntraday, Close: 11, Quality: CandleQualityConfirmed,
	}})

	stalled.mu.Lock()
	closed := stalled.closed
	gapSeen := false
	for _, msg := range stalled.sent {
		if msg["type"] == "gap" && msg["code"] == "DOWNSTREAM_OVERFLOW" {
			gapSeen = true
		}
	}
	stalled.mu.Unlock()
	if !gapSeen {
		t.Fatal("stalled client was not told about the reliable frame it lost")
	}
	if !closed {
		t.Fatal("stalled client was not disconnected after losing a reliable frame")
	}

	stalled.mu.Lock()
	healthy.mu.Lock()
	healthyProvisional, healthyConfirmed := false, false
	for _, msg := range healthy.sent {
		if msg["type"] != "candlestick" {
			continue
		}
		if confirmed, _ := msg["isConfirmed"].(bool); confirmed {
			healthyConfirmed = true
		} else {
			healthyProvisional = true
		}
	}
	healthy.mu.Unlock()
	stalled.mu.Unlock()
	if !healthyProvisional || !healthyConfirmed {
		t.Fatalf("healthy subscriber lost frames (provisional=%v confirmed=%v)", healthyProvisional, healthyConfirmed)
	}
	if !healthy.IsOpen() {
		t.Fatal("healthy subscriber was disconnected")
	}

	drops := h.DownstreamDropStats()
	if drops.Provisional != 1 || drops.Reliable != 1 {
		t.Fatalf("downstream drops = %+v, want provisional=1 reliable=1", drops)
	}
	if got := h.DownstreamOverflowCount(); got != 1 {
		t.Fatalf("downstreamOverflowCount = %d, want 1", got)
	}
}

// The control reserve and the history concurrency cap must not interact into a
// deadlock: control commands are still admitted while the history slot is taken
// and the queue is at its nominal limit.
func TestControlAdmissionWithHistorySlotSaturated(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:    1000,
		Burst:         20,
		MaxConcurrent: 1,
		MaxQueueSize:  4,
	})
	defer limiter.Close()

	release := make(chan struct{})
	historyStarted := make(chan struct{})
	go func() {
		_, _ = limiter.Do(t.Context(), PriorityLow, "history_candlesticks", func(context.Context) (any, error) {
			close(historyStarted)
			<-release
			return "ok", nil
		})
	}()
	<-historyStarted

	// Fill the nominal queue with history work that cannot start: the class cap
	// is one and the concurrency is already used by the blocked task.
	for range 4 {
		go func() {
			_, _ = limiter.Do(t.Context(), PriorityLow, "history_candlesticks", func(context.Context) (any, error) {
				return "ok", nil
			})
		}()
	}
	waitForQueueLen(t, limiter, func(stats RateLimiterStats) int { return stats.QueuedLow })
	for limiter.Stats().QueuedLow < 4 {
		time.Sleep(time.Millisecond)
	}

	// A control command is still admitted inside the reserve. With the only
	// concurrency slot held by the blocked history task it stays queued, so it
	// consumes the reserve instead of running immediately.
	controlDone := make(chan error, 1)
	go func() {
		_, err := limiter.Do(t.Context(), PriorityHigh, "ws.subscribe_candlesticks", func(context.Context) (any, error) {
			return "ok", nil
		})
		controlDone <- err
	}()
	waitForQueueLen(t, limiter, func(stats RateLimiterStats) int { return stats.QueuedHigh })

	// Beyond the reserve the queue still refuses new work instead of growing.
	_, err := limiter.Do(t.Context(), PriorityHigh, "ws.subscribe_candlesticks", func(context.Context) (any, error) {
		return "ok", nil
	})
	if err == nil {
		t.Fatal("control reserve was unbounded")
	}

	close(release)
	select {
	case err := <-controlDone:
		if err != nil {
			t.Fatalf("reserved control command failed after the slot freed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("reserved control command never ran")
	}
	deadline := time.Now().Add(3 * time.Second)
	for limiter.Stats().InFlight > 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
}
