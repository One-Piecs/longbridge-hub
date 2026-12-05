package hub

import (
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

// H02/H04: SDK push callbacks carry no transport generation. While the recovery
// state machine is between epochs, a late frame from the old connection must be
// discarded instead of repopulating the caches that epoch change just cleared.
func TestStaleEpochPacketsQuarantinedUntilReady(t *testing.T) {
	u := NewLongbridgeUpstream(HubConfig{})
	u.pushWorkerStarted = true
	u.pushWG.Go(u.runPushWorker)
	defer func() { _ = u.Close() }()

	u.candleAgg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	events := make(chan NormalizedPushCandlestick, 8)
	u.SetListeners(UpstreamListeners{
		OnCandlestick: func(event NormalizedPushCandlestick) { events <- event },
	})

	cmd := uint32(quotev1.Command_PushTradeData)
	pkt := mustPacketResponse(t, cmd, &quotev1.PushTrade{Symbol: "SOXL.US", Trade: []*quotev1.Trade{
		{Price: "100", Volume: 1, Timestamp: time.Now().Unix()},
	}})

	for _, state := range []string{RecoveryStateReconnecting, RecoveryStateResubscribing, RecoveryStateRecovering} {
		u.setRecoveryState(state)
		u.enqueuePush(cmd, pkt)
		select {
		case event := <-events:
			t.Fatalf("state %s delivered a stale-generation event: %+v", state, event)
		case <-time.After(40 * time.Millisecond):
		}
	}
	if got := u.StaleEpochDroppedCount(); got != 3 {
		t.Fatalf("staleEpochDropped = %d, want 3", got)
	}
	if got := u.PushDroppedCount(); got != 0 {
		t.Fatalf("pushDropped = %d, quarantine drops are not capacity drops", got)
	}

	// Once recovery reaches READY the same packet belongs to the live generation.
	u.setRecoveryState(RecoveryStateReady)
	u.enqueuePush(cmd, pkt)
	select {
	case <-events:
	case <-time.After(time.Second):
		t.Fatal("live-generation packet was not delivered after READY")
	}
	if got := u.StaleEpochDroppedCount(); got != 3 {
		t.Fatalf("staleEpochDropped = %d after READY, want unchanged 3", got)
	}
}

func TestHealthExposesStaleEpochDrops(t *testing.T) {
	u := NewLongbridgeUpstream(HubConfig{})
	defer func() { _ = u.Close() }()
	u.setRecoveryState(RecoveryStateReconnecting)
	u.enqueuePush(uint32(quotev1.Command_PushTradeData), nil) // nil is ignored before quarantine
	u.enqueuePush(uint32(quotev1.Command_PushTradeData), mustPacketResponse(t,
		uint32(quotev1.Command_PushTradeData), &quotev1.PushTrade{Symbol: "SOXL.US"}))

	gw := NewMarketGateway(MarketGatewayOptions{Upstream: u, Config: makeTestConfig("token")})
	defer gw.Close()
	health, err := gw.GetHealth(t.Context())
	if err != nil {
		t.Fatalf("GetHealth: %v", err)
	}
	if health.StaleEpochDroppedCount != 1 {
		t.Fatalf("staleEpochDroppedCount = %d, want 1", health.StaleEpochDroppedCount)
	}
}
