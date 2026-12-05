package hub

import (
	"fmt"
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	protocol "github.com/longbridge/openapi-protocol/go"
)

// overflowFixture fills the single-slot ingress queue so every later enqueue
// takes the drop branch, and returns an upstream with two subscribed series.
func overflowFixture(t *testing.T) (*LongbridgeUpstream, *[]NormalizedPushCandlestick) {
	t.Helper()
	u := NewLongbridgeUpstream(HubConfig{})
	t.Cleanup(func() { _ = u.Close() })
	u.pushCh = make(chan incomingPush, 1)
	u.pushCh <- incomingPush{cmd: uint32(quotev1.Command_PushQuoteData), packet: &protocol.Packet{}}
	for _, symbol := range []string{"SOXL.US", "AAPL.US", "MSFT.US"} {
		u.candleAgg.subscribeSeries(symbol, MarketUS, Period1m, SessionIntraday, "USMain", nil)
	}
	events := make([]NormalizedPushCandlestick, 0, 8)
	u.SetListeners(UpstreamListeners{OnCandlestick: func(event NormalizedPushCandlestick) {
		events = append(events, event)
	}})
	return u, &events
}

func dropTrade(t *testing.T, u *LongbridgeUpstream, symbol string) {
	t.Helper()
	u.enqueuePush(uint32(quotev1.Command_PushTradeData), mustPacketResponse(t, uint32(quotev1.Command_PushTradeData), &quotev1.PushTrade{Symbol: symbol}))
}

// H02: a dropped trade packet only holes the series it belonged to. Poisoning
// every series in the hub turns one symbol's backlog into a hub-wide outage.
func TestOverflowInvalidatesOnlyDroppedSymbols(t *testing.T) {
	u, events := overflowFixture(t)

	dropTrade(t, u, "SOXL.US")
	u.drainOverflowLatch(time.Now().Unix())

	if len(*events) != 1 {
		t.Fatalf("invalidation events = %+v, want exactly the dropped symbol", *events)
	}
	if event := (*events)[0]; event.Symbol != "SOXL.US" || event.Gap == nil || event.Gap.Reason != "overflow" {
		t.Fatalf("invalidation event = %+v, want SOXL.US with an overflow gap", event)
	}

	// The untouched series must still be usable; only the dropped symbol is dirty.
	if got := u.DirtyCandleSeriesCount(); got != 1 {
		t.Fatalf("dirty series = %d, want only the dropped symbol", got)
	}
}

// The latch is consumed once. A later drain must not re-invalidate the hub just
// because the monotonic drop counter is still non-zero.
func TestDrainedOverflowLatchIsNotReplayed(t *testing.T) {
	u, events := overflowFixture(t)

	dropTrade(t, u, "SOXL.US")
	u.drainOverflowLatch(time.Now().Unix())
	first := len(*events)
	if first != 1 {
		t.Fatalf("first drain emitted %d events, want 1", first)
	}
	u.drainOverflowLatch(time.Now().Unix())
	if len(*events) != first {
		t.Fatalf("second drain replayed the incident: %+v", *events)
	}
}

// Without a decodable symbol the dropped interval cannot be bounded, so the
// whole hub is conservatively invalidated.
func TestOverflowWithUndecodableSampleFallsBackToGlobal(t *testing.T) {
	u, events := overflowFixture(t)

	u.enqueuePush(uint32(quotev1.Command_PushTradeData), &protocol.Packet{})
	u.drainOverflowLatch(time.Now().Unix())

	if len(*events) != 3 {
		t.Fatalf("invalidation events = %+v, want all three series", *events)
	}
}

// Past the retention bound the per-symbol set is incomplete, which is the same
// as unknown: fall back to global invalidation rather than under-report.
func TestOverflowSamplesBoundedFallsBackToGlobal(t *testing.T) {
	u, events := overflowFixture(t)

	for i := 0; i <= maxOverflowSamples; i++ {
		dropTrade(t, u, fmt.Sprintf("SYM%d.US", i))
	}
	u.drainOverflowLatch(time.Now().Unix())

	invalidated := make(map[string]struct{}, len(*events))
	for _, event := range *events {
		invalidated[event.Symbol] = struct{}{}
	}
	for _, symbol := range []string{"SOXL.US", "AAPL.US", "MSFT.US"} {
		if _, ok := invalidated[symbol]; !ok {
			t.Fatalf("series %s was not invalidated after a wrapped drop ring; events=%+v", symbol, *events)
		}
	}
}
