package hub

import (
	"context"
	"testing"
	"time"
)

type upgradeBootstrapUpstream struct{ stubSubUpstream }

func (u *upgradeBootstrapUpstream) SubscribeCandlesticks(_ context.Context, _ string, _ PeriodKey, session SessionMode) ([]NormalizedCandlestick, error) {
	volume := int64(1)
	if session == SessionAll {
		volume = 2
	}
	return []NormalizedCandlestick{{Time: 100, Session: TradeSessionIntraday, Close: 10, Volume: volume}}, nil
}

func TestCandleBootstrapRejectsUncertainSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name   string
		count  int
		timeAt func(int) int64
	}{
		{"seed overlap", 1, func(int) int64 { return 100 }},
		{"repeated delta identity", 2, func(int) int64 { return 200 }},
		{"staging overflow", maxCandleRing + 1, func(i int) int64 { return int64(200 + i) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := &r0BarrierUpstream{
				seedStarted: make(chan struct{}), releaseSeed: make(chan struct{}),
				seedBars: []NormalizedCandlestick{{Time: 100, Session: TradeSessionIntraday, Close: 10, Volume: 1}},
			}
			limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
			defer limiter.Close()
			h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
			defer h.Close()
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
			for i := range tc.count {
				up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{Time: tc.timeAt(i), Session: TradeSessionIntraday, Close: 11, Volume: 2}})
			}
			close(up.releaseSeed)
			<-done
			if bars, ok := h.GetLiveCandlesticks("SOXL.US", Period1m, 1, AdjustNone, SessionIntraday); ok {
				t.Fatalf("uncertain snapshot reused as live cache: %+v", bars)
			}
			sock.mu.Lock()
			defer sock.mu.Unlock()
			foundError := false
			for _, msg := range sock.sent {
				if msg["type"] == "error" && msg["code"] == "CANDLE_BOOTSTRAP_UNCERTAIN" {
					foundError = true
				}
				if msg["type"] == "candlesticks_snapshot" {
					t.Fatalf("uncertain snapshot was sent: %+v", msg)
				}
			}
			if !foundError {
				t.Fatal("uncertain bootstrap was not reported")
			}
			if got := h.Stats().BootstrapUncertainCount; got != 1 {
				t.Fatalf("uncertain bootstrap count=%d, want 1", got)
			}
			if tc.name == "staging overflow" {
				if !sock.closed {
					t.Fatal("overflowed subscriber was not disconnected")
				}
				return
			}
			second := newFakeSocket()
			secondClient := h.RegisterClient(second)
			h.HandleClientMessage(t.Context(), secondClient, []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))
			second.mu.Lock()
			defer second.mu.Unlock()
			foundError = false
			for _, msg := range second.sent {
				if msg["type"] == "error" && msg["code"] == "CANDLE_BOOTSTRAP_UNCERTAIN" {
					foundError = true
				}
			}
			if !foundError {
				t.Fatal("later subscriber was not informed of uncertain cache")
			}
		})
	}
}

func TestUncertainUpgradeNotifiesExistingAndNewSubscribers(t *testing.T) {
	up := &upgradeBootstrapUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()
	first, second := newFakeSocket(), newFakeSocket()
	h.HandleClientMessage(t.Context(), h.RegisterClient(first), []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))
	h.HandleClientMessage(t.Context(), h.RegisterClient(second), []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"all"}`))
	for _, socket := range []*fakeSocket{first, second} {
		socket.mu.Lock()
		notified := false
		for _, msg := range socket.sent {
			if msg["type"] == "error" && msg["code"] == "CANDLE_BOOTSTRAP_UNCERTAIN" {
				notified = true
			}
		}
		socket.mu.Unlock()
		if !notified {
			t.Fatal("subscriber not notified of uncertain upgrade")
		}
	}
	if _, ok := h.GetLiveCandlesticks("SOXL.US", Period1m, 1, AdjustNone, SessionAll); ok {
		t.Fatal("uncertain upgrade reused as live cache")
	}
}
