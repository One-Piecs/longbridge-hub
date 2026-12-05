package hub

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
)

func TestCandleRequestedSessionFiltersSnapshotAndPush(t *testing.T) {
	for _, first := range []SessionMode{SessionIntraday, SessionAll} {
		t.Run(string(first), func(t *testing.T) {
			up := &stubSubUpstream{}
			limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
			defer limiter.Close()
			h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
			defer h.Close()
			sockets := map[SessionMode]*fakeSocket{SessionIntraday: newFakeSocket(), SessionAll: newFakeSocket()}
			clients := map[SessionMode]*ClientSession{SessionIntraday: h.RegisterClient(sockets[SessionIntraday]), SessionAll: h.RegisterClient(sockets[SessionAll])}
			subscribe := func(mode SessionMode) {
				h.HandleClientMessage(t.Context(), clients[mode], []byte(fmt.Sprintf(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":%q}`, mode)))
			}
			subscribe(first)
			second := SessionAll
			if first == SessionAll {
				second = SessionIntraday
			}
			if first == SessionAll {
				up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{Time: 1795617060, Session: TradeSessionPre}})
			}
			subscribe(second)
			up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{Time: 1795617120, Session: TradeSessionPre}})
			up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{Time: 1795617180, Session: TradeSessionIntraday}})
			for mode, sock := range sockets {
				sock.mu.Lock()
				var pre, intraday int
				for _, msg := range sock.sent {
					var rows []any
					if msg["type"] == "candlesticks_snapshot" {
						rows, _ = msg["candlesticks"].([]any)
					}
					if msg["type"] == "candlestick" {
						rows = []any{msg["candlestick"]}
					}
					for _, row := range rows {
						bar := row.(map[string]any)
						switch bar["session"] {
						case string(TradeSessionPre):
							pre++
						case string(TradeSessionIntraday):
							intraday++
						}
					}
				}
				sock.mu.Unlock()
				if intraday == 0 || (mode == SessionIntraday && pre != 0) || (mode == SessionAll && pre == 0) {
					t.Fatalf("mode=%s: pre=%d intraday=%d", mode, pre, intraday)
				}
			}
		})
	}
}

// A reconnect must not silently widen a client's requested session: the epoch
// change drops live caches and demands a resync, but the per-client filter stays.
func TestEpochChangePreservesRequestedSessionFilter(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	intradaySock, allSock := newFakeSocket(), newFakeSocket()
	intradayClient := h.RegisterClient(intradaySock)
	allClient := h.RegisterClient(allSock)
	h.HandleClientMessage(t.Context(), intradayClient, []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))
	h.HandleClientMessage(t.Context(), allClient, []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"all"}`))

	up.getListeners().OnEpochChange(2)
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{
		Symbol: "SOXL.US", Period: Period1m,
		Candlestick: NormalizedCandlestick{Time: 1795617120, Session: TradeSessionPre, Close: 42},
	})

	countSession := func(sock *fakeSocket) (pre, gaps int) {
		sock.mu.Lock()
		defer sock.mu.Unlock()
		for _, msg := range sock.sent {
			switch msg["type"] {
			case "gap":
				if msg["code"] == "TRANSPORT_EPOCH_CHANGED" {
					gaps++
				}
			case "candlestick":
				if bar, ok := msg["candlestick"].(map[string]any); ok && bar["session"] == string(TradeSessionPre) {
					pre++
				}
			case "candlesticks_snapshot":
				rows, _ := msg["candlesticks"].([]any)
				for _, row := range rows {
					if bar, ok := row.(map[string]any); ok && bar["session"] == string(TradeSessionPre) {
						pre++
					}
				}
			}
		}
		return pre, gaps
	}

	if pre, gaps := countSession(allSock); pre == 0 || gaps != 1 {
		t.Fatalf("all-session client: pre=%d gaps=%d, want pre>0 and exactly one gap", pre, gaps)
	}
	if pre, gaps := countSession(intradaySock); pre != 0 || gaps != 1 {
		t.Fatalf("intraday client: pre=%d gaps=%d, want no pre-session rows and one gap", pre, gaps)
	}
}

// H06/T07: dropping and re-adding a candle subscription must not widen the
// client's requested session. The shared series stays "all" because another
// client wants it, so the filter has to live on the client, not on the entry.
func TestUnsubscribeResubscribeKeepsRequestedSessionFilter(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	intradaySock, allSock := newFakeSocket(), newFakeSocket()
	intradayClient := h.RegisterClient(intradaySock)
	allClient := h.RegisterClient(allSock)
	subscribe := func(client *ClientSession, mode SessionMode) {
		h.HandleClientMessage(t.Context(), client, []byte(fmt.Sprintf(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":%q}`, mode)))
	}
	subscribe(intradayClient, SessionIntraday)
	subscribe(allClient, SessionAll)
	h.HandleClientMessage(t.Context(), intradayClient, []byte(`{"action":"unsubscribe_candlesticks","symbol":"SOXL.US","period":"1m"}`))
	subscribe(intradayClient, SessionIntraday)

	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{Time: 1795617060, Session: TradeSessionPre}})
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{Time: 1795617120, Session: TradeSessionIntraday}})

	count := func(sock *fakeSocket) (pre, intraday int) {
		sock.mu.Lock()
		defer sock.mu.Unlock()
		for _, msg := range sock.sent {
			var rows []any
			switch msg["type"] {
			case "candlesticks_snapshot":
				rows, _ = msg["candlesticks"].([]any)
			case "candlestick":
				rows = []any{msg["candlestick"]}
			}
			for _, row := range rows {
				bar, ok := row.(map[string]any)
				if !ok {
					continue
				}
				switch bar["session"] {
				case string(TradeSessionPre):
					pre++
				case string(TradeSessionIntraday):
					intraday++
				}
			}
		}
		return pre, intraday
	}

	if pre, intraday := count(intradaySock); pre != 0 || intraday == 0 {
		t.Fatalf("intraday client after resubscribe: pre=%d intraday=%d, want pre=0 intraday>0", pre, intraday)
	}
	if pre, _ := count(allSock); pre == 0 {
		t.Fatal("all-session client lost pre-session rows, want shared series unaffected")
	}

	h.mu.Lock()
	requested := intradayClient.candleKeys["SOXL.US:1m"]
	h.mu.Unlock()
	if requested != SessionIntraday {
		t.Fatalf("requested session after resubscribe = %q, want %q", requested, SessionIntraday)
	}
}

// H06/T07: cancelling a session upgrade mid-wire must roll the client's
// requested session back. Otherwise a failed upgrade silently widens what the
// client is allowed to receive.
func TestCanceledSessionUpgradeKeepsIntradayFilter(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	up := &orderingTestUpstream{
		onSubscribeCandle: func(context.Context, string, PeriodKey, SessionMode) ([]NormalizedCandlestick, error) {
			if calls.Add(1) == 2 {
				close(started)
				<-release
			}
			return nil, nil
		},
	}
	limiter := newTestLimiter()
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	sock := newFakeSocket()
	client := h.RegisterClient(sock)
	h.HandleClientMessage(t.Context(), client, []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		h.HandleClientMessage(ctx, client, []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"all"}`))
		close(done)
	}()
	<-started
	cancel()
	close(release)
	<-done

	h.mu.Lock()
	requested := client.candleKeys["SOXL.US:1m"]
	h.mu.Unlock()
	if requested != SessionIntraday {
		t.Fatalf("requested session after cancelled upgrade = %q, want %q", requested, SessionIntraday)
	}

	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{Time: 1795617140, Session: TradeSessionPre}})
	sock.mu.Lock()
	defer sock.mu.Unlock()
	for _, msg := range sock.sent {
		bar, ok := msg["candlestick"].(map[string]any)
		if ok && bar["session"] == string(TradeSessionPre) {
			t.Fatalf("cancelled upgrade delivered a pre-session row: %+v", msg)
		}
	}
}
