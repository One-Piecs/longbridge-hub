package hub

import (
	"context"
	"sync"
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	protocol "github.com/longbridge/openapi-protocol/go"

	lbclient "github.com/longbridge/openapi-protocol/go/client"
)

// H04: a recovery round works from a snapshot of the desired subscriptions. If a
// client cancels while that round is on the wire, the re-subscribe would leave
// the socket subscribed to something the hub no longer wants — and no later
// round can fix it, because the desired map is already empty.
func TestCancelledSubscriptionIsNotResurrectedByRecoveryRound(t *testing.T) {
	var once sync.Once
	subscribeOnWire := make(chan struct{})
	releaseWire := make(chan struct{})
	u := newRecoveryTestUpstream(t, func(_ context.Context, req *lbclient.Request) (*protocol.Packet, error) {
		if req.Cmd == uint32(quotev1.Command_Subscribe) {
			once.Do(func() {
				close(subscribeOnWire)
				<-releaseWire
			})
		}
		return &protocol.Packet{}, nil
	})
	defer closeRecoveryTestUpstream(u)

	roundDone := make(chan error, 1)
	go func() { roundDone <- u.resubscribeAll() }()

	select {
	case <-subscribeOnWire:
	case <-time.After(2 * time.Second):
		t.Fatal("recovery round never issued a subscribe")
	}

	// Cancel the subscription while the re-subscribe is already in flight.
	u.subMu.Lock()
	delete(u.directSubs, "SOXL.US")
	u.subMu.Unlock()

	close(releaseWire)
	select {
	case err := <-roundDone:
		if err != nil {
			t.Fatalf("resubscribeAll: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("recovery round did not finish")
	}

	mock, ok := u.client.(*mockLBClient)
	if !ok {
		t.Fatal("test client was replaced")
	}
	unsubs := mock.unsubRequests()
	if len(unsubs) != 1 {
		t.Fatalf("compensating unsubscribes = %d, want 1: %+v", len(unsubs), unsubs)
	}
	req := unsubs[0]
	if len(req.GetSymbol()) != 1 || req.GetSymbol()[0] != "SOXL.US" {
		t.Fatalf("unsubscribe symbols = %v, want [SOXL.US]", req.GetSymbol())
	}
	if len(req.GetSubType()) != 1 || req.GetSubType()[0] != quotev1.SubType_QUOTE {
		t.Fatalf("unsubscribe subtypes = %v, want [QUOTE]", req.GetSubType())
	}
	if got := u.ResubscribeRevertedCount(); got != 1 {
		t.Fatalf("resubscribeReverted = %d, want 1", got)
	}

	u.subMu.Lock()
	stillDesired := u.isChannelActiveLocked("SOXL.US", ChannelQuote)
	u.subMu.Unlock()
	if stillDesired {
		t.Fatal("cancelled subscription is still desired")
	}

	meta, err := u.Meta(t.Context())
	if err != nil {
		t.Fatalf("Meta: %v", err)
	}
	if meta.ResubscribeReverted != 1 {
		t.Fatalf("meta.resubscribeReverted = %d, want 1", meta.ResubscribeReverted)
	}
}

// A recovery round that races nothing must not spend a compensating command.
func TestRecoveryRoundWithoutCancelDoesNotRevert(t *testing.T) {
	u := newRecoveryTestUpstream(t, func(context.Context, *lbclient.Request) (*protocol.Packet, error) {
		return &protocol.Packet{}, nil
	})
	defer closeRecoveryTestUpstream(u)

	if err := u.resubscribeAll(); err != nil {
		t.Fatalf("resubscribeAll: %v", err)
	}
	mock, ok := u.client.(*mockLBClient)
	if !ok {
		t.Fatal("test client was replaced")
	}
	if got := len(mock.unsubRequests()); got != 0 {
		t.Fatalf("unexpected compensating unsubscribes: %d", got)
	}
	if got := u.ResubscribeRevertedCount(); got != 0 {
		t.Fatalf("resubscribeReverted = %d, want 0", got)
	}
}
