package hub

import (
	"testing"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	protocol "github.com/longbridge/openapi-protocol/go"
)

// H02: capacity drops are tallied per push packet type. The total must stay the
// value PushDroppedCount reports so existing overflow gates keep working, while
// the breakdown says which lane was truncated: a lost trade packet destroys
// synthetic volume, a lost quote packet may only refresh a reference.
func TestIngressDropsClassifiedByPushType(t *testing.T) {
	u := NewLongbridgeUpstream(HubConfig{})
	defer func() { _ = u.Close() }()

	// Replace the queue with a single-slot channel and fill it, so every later
	// enqueue takes the drop branch. No worker reads it in this test.
	u.pushCh = make(chan incomingPush, 1)
	u.pushCh <- incomingPush{cmd: uint32(quotev1.Command_PushQuoteData), packet: &protocol.Packet{}}

	dropped := []uint32{
		uint32(quotev1.Command_PushTradeData),
		uint32(quotev1.Command_PushTradeData),
		uint32(quotev1.Command_PushQuoteData),
		uint32(quotev1.Command_PushDepthData),
		uint32(quotev1.Command_PushBrokersData),
		uint32(quotev1.Command_Subscribe),
	}
	for _, cmd := range dropped {
		u.enqueuePush(cmd, &protocol.Packet{})
	}

	want := IngressDropStats{Total: 6, Quotes: 1, Trades: 2, Depth: 1, Brokers: 1, Other: 1}
	if got := u.IngressDropStats(); got != want {
		t.Fatalf("ingress drops = %+v, want %+v", got, want)
	}
	if got, total := u.PushDroppedCount(), int64(len(dropped)); got != total {
		t.Fatalf("pushDroppedCount = %d, want %d", got, total)
	}
}

func TestHealthExposesIngressDropBreakdown(t *testing.T) {
	u := NewLongbridgeUpstream(HubConfig{})
	defer func() { _ = u.Close() }()
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: u, Config: makeTestConfig("token")})
	defer gw.Close()

	health, err := gw.GetHealth(t.Context())
	if err != nil {
		t.Fatalf("GetHealth: %v", err)
	}
	if health.IngressDrops != nil {
		t.Fatalf("ingressDrops = %+v, want omitted while nothing was dropped", health.IngressDrops)
	}

	u.pushCh = make(chan incomingPush, 1)
	u.pushCh <- incomingPush{cmd: uint32(quotev1.Command_PushQuoteData), packet: &protocol.Packet{}}
	u.enqueuePush(uint32(quotev1.Command_PushTradeData), &protocol.Packet{})

	health, err = gw.GetHealth(t.Context())
	if err != nil {
		t.Fatalf("GetHealth: %v", err)
	}
	if health.IngressDrops == nil {
		t.Fatal("ingressDrops missing after a capacity drop")
	}
	if health.IngressDrops.Trades != 1 || health.IngressDrops.Quotes != 0 {
		t.Fatalf("ingressDrops = %+v, want only the trade lane", health.IngressDrops)
	}
	if health.IngressDrops.Total != health.PushDroppedCount {
		t.Fatalf("ingressDrops.total = %d, pushDroppedCount = %d; totals must agree",
			health.IngressDrops.Total, health.PushDroppedCount)
	}
}
