package hub

import (
	"encoding/json"
	"testing"
	"time"
)

type blockingSnapshotSocket struct {
	*fakeSocket
	snapshotStarted chan struct{}
	releaseSnapshot chan struct{}
}

func (s *blockingSnapshotSocket) Send(data []byte) error {
	var msg struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(data, &msg); err != nil {
		return err
	}
	if msg.Type == "candlesticks_snapshot" {
		close(s.snapshotStarted)
		<-s.releaseSnapshot
	}
	return s.fakeSocket.Send(data)
}

func TestCandleBootstrapPublishesAckSnapshotThenDelta(t *testing.T) {
	up := &r0BarrierUpstream{seedStarted: make(chan struct{}), releaseSeed: make(chan struct{}), seedBars: []NormalizedCandlestick{{Time: 100, Session: TradeSessionIntraday, Close: 10}}}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()
	sock := &blockingSnapshotSocket{fakeSocket: newFakeSocket(), snapshotStarted: make(chan struct{}), releaseSnapshot: make(chan struct{})}
	client := h.RegisterClient(sock)
	done := make(chan struct{})
	go func() {
		h.HandleClientMessage(t.Context(), client, []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))
		close(done)
	}()
	<-up.seedStarted
	push := func(ts int64) {
		up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{Time: ts, Session: TradeSessionIntraday, Close: 11}})
	}
	push(200)
	close(up.releaseSeed)
	select {
	case <-sock.snapshotStarted:
	case <-time.After(time.Second):
		t.Fatal("snapshot did not start")
	}
	push(300)
	close(sock.releaseSnapshot)
	<-done
	sock.mu.Lock()
	defer sock.mu.Unlock()
	var types []any
	var snapshot map[string]any
	for _, msg := range sock.sent {
		if msg["type"] == "ack" || msg["type"] == "candlesticks_snapshot" || msg["type"] == "candlestick" {
			types = append(types, msg["type"])
			if msg["type"] == "candlesticks_snapshot" {
				snapshot = msg
			}
		}
	}
	if len(types) != 3 || types[0] != "ack" || types[1] != "candlesticks_snapshot" || types[2] != "candlestick" {
		t.Fatalf("unexpected publication order: %+v", types)
	}
	rows, ok := snapshot["candlesticks"].([]any)
	if !ok || len(rows) != 2 {
		t.Fatalf("snapshot did not include seed and first delta: %+v", snapshot)
	}
	last := sock.sent[len(sock.sent)-1]["candlestick"].(map[string]any)
	if last["time"] != float64(300) {
		t.Fatalf("unexpected replayed delta: %+v", last)
	}
}

func TestCandlePublicationOverflowIsolatesSlowSubscriber(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()
	healthy := newFakeSocket()
	h.HandleClientMessage(t.Context(), h.RegisterClient(healthy), []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))
	slow := &blockingSnapshotSocket{fakeSocket: newFakeSocket(), snapshotStarted: make(chan struct{}), releaseSnapshot: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		h.HandleClientMessage(t.Context(), h.RegisterClient(slow), []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))
		close(done)
	}()
	select {
	case <-slow.snapshotStarted:
	case <-time.After(time.Second):
		t.Fatal("slow snapshot did not start")
	}
	for i := range maxCandleRing + 1 {
		up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{Time: int64(1795617060 + i), Session: TradeSessionIntraday, Close: 11}})
	}
	healthy.mu.Lock()
	gotCandle := false
	for _, msg := range healthy.sent {
		if msg["type"] == "candlestick" {
			gotCandle = true
			break
		}
	}
	healthy.mu.Unlock()
	if !gotCandle {
		t.Fatal("healthy subscriber did not receive updates during slow snapshot")
	}
	close(slow.releaseSnapshot)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("slow subscriber did not finish")
	}
	slow.mu.Lock()
	closed := slow.closed
	notified := false
	for _, msg := range slow.sent {
		if msg["type"] == "error" && msg["code"] == "CANDLE_PUBLICATION_OVERFLOW" {
			notified = true
		}
	}
	slow.mu.Unlock()
	if !closed || !notified || !healthy.IsOpen() {
		t.Fatalf("slow closed=%v notified=%v healthyOpen=%v", closed, notified, healthy.IsOpen())
	}
}

func TestSnapshotDoesNotDiscardUnrepresentedOrConfirmedDelta(t *testing.T) {
	for _, tc := range []struct {
		name  string
		seed  []NormalizedCandlestick
		delta NormalizedPushCandlestick
	}{
		{"confirmed delta", []NormalizedCandlestick{{Time: 100, Session: TradeSessionIntraday}}, NormalizedPushCandlestick{IsConfirmed: true, Candlestick: NormalizedCandlestick{Time: 200, Session: TradeSessionIntraday}}},
		{"trimmed delta", func() []NormalizedCandlestick {
			rows := make([]NormalizedCandlestick, maxCandleRing)
			for i := range rows {
				rows[i] = NormalizedCandlestick{Time: int64(1000 + i), Session: TradeSessionIntraday}
			}
			return rows
		}(), NormalizedPushCandlestick{Candlestick: NormalizedCandlestick{Time: 1, Session: TradeSessionIntraday}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := &r0BarrierUpstream{seedStarted: make(chan struct{}), releaseSeed: make(chan struct{}), seedBars: tc.seed}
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
			<-up.seedStarted
			tc.delta.Symbol, tc.delta.Period = "SOXL.US", Period1m
			up.getListeners().OnCandlestick(tc.delta)
			close(up.releaseSeed)
			<-done
			sock.mu.Lock()
			defer sock.mu.Unlock()
			foundSnapshot, foundDelta := false, false
			for _, msg := range sock.sent {
				if msg["type"] == "candlesticks_snapshot" {
					foundSnapshot = true
				}
				if msg["type"] == "candlestick" {
					if !foundSnapshot {
						t.Fatal("delta arrived before snapshot")
					}
					bar := msg["candlestick"].(map[string]any)
					if bar["time"] == float64(tc.delta.Candlestick.Time) && msg["isConfirmed"] == tc.delta.IsConfirmed {
						foundDelta = true
					}
				}
			}
			if !foundDelta {
				t.Fatal("delta was lost at snapshot barrier")
			}
		})
	}
}
