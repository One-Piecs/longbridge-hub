package hub

import (
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	protocol "github.com/longbridge/openapi-protocol/go"
)

// H02: the overflow latch must be consumed on a control path that does not
// depend on the (possibly full) push queue. A queue-blocked push worker cannot
// be the only thing that invalidates the tails the overflow just invalidated.
func TestOverflowLatchConsumedWithoutPushQueueCapacity(t *testing.T) {
	u := NewLongbridgeUpstream(HubConfig{})
	u.pushCh = make(chan incomingPush, 1)
	defer func() { _ = u.Close() }()

	u.candleAgg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	u.candleAgg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Time: time.Now().Unix(), Price: 100, Volume: 1, TradeSession: TradeSessionIntraday,
	}})

	events := make(chan NormalizedPushCandlestick, 4)
	u.SetListeners(UpstreamListeners{OnCandlestick: func(event NormalizedPushCandlestick) {
		events <- event
	}})

	// Fill the push queue so the overflow branch, not the queue, is taken.
	u.pushCh <- incomingPush{cmd: uint32(quotev1.Command_PushQuoteData), packet: &protocol.Packet{}}
	u.enqueuePush(uint32(quotev1.Command_PushTradeData), &protocol.Packet{})
	if u.PushDroppedCount() != 1 {
		t.Fatalf("pushDroppedCount = %d, want 1", u.PushDroppedCount())
	}

	// Only the dedicated controller runs: the push worker is deliberately absent.
	go u.runOverflowController()

	select {
	case event := <-events:
		if !event.Candlestick.Ambiguous {
			t.Fatalf("overflow invalidation event = %+v, want an ambiguous row", event)
		}
	case <-time.After(time.Second):
		t.Fatal("overflow latch was never consumed; invalidation depended on the full push queue")
	}
}

// The controller stops with the upstream so a closed upstream leaks no worker.
func TestOverflowControllerStopsOnClose(t *testing.T) {
	u := NewLongbridgeUpstream(HubConfig{})
	done := make(chan struct{})
	go func() {
		u.runOverflowController()
		close(done)
	}()
	if err := u.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("overflow controller outlived Close")
	}
}
