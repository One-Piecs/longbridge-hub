package hub

import (
	"testing"
	"time"
)

func TestZeroGraceUnsubscribe(t *testing.T) {
	cases := []struct {
		name, subscribe, unsubscribe string
		candle, disconnect           bool
	}{
		{"quote-message", `{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`, `{"action":"unsubscribe","symbols":["AAPL.US"],"channels":["quote"]}`, false, false},
		{"quote-disconnect", `{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`, "", false, true},
		{"candle-message", `{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"all"}`, `{"action":"unsubscribe_candlesticks","symbol":"AAPL.US","period":"1m"}`, true, false},
		{"candle-disconnect", `{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"all"}`, "", true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			up := &stubSubUpstream{}
			limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
			h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, UnsubGrace: 0})
			s := h.RegisterClient(newFakeSocket())
			h.HandleClientMessage(t.Context(), s, []byte(tc.subscribe))
			done := make(chan struct{})
			go func() {
				if tc.disconnect {
					h.RemoveClient(s)
				} else {
					h.HandleClientMessage(t.Context(), s, []byte(tc.unsubscribe))
				}
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("unsubscribe deadlocked with zero grace")
			}
			deadline := time.Now().Add(time.Second)
			for {
				up.mu.Lock()
				count := up.unsubscribeCalls
				if tc.candle {
					count = up.unsubCandleCalls
				}
				up.mu.Unlock()
				if count == 1 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("upstream unsubscribe calls = %d, want 1", count)
				}
				time.Sleep(time.Millisecond)
			}
			h.Close()
			limiter.Close()
		})
	}
}
