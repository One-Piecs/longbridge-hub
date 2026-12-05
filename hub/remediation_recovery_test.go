package hub

import (
	"context"
	"errors"
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	protocol "github.com/longbridge/openapi-protocol/go"
	lbclient "github.com/longbridge/openapi-protocol/go/client"
)

func newRecoveryTestUpstream(t *testing.T, onDo func(context.Context, *lbclient.Request) (*protocol.Packet, error)) *LongbridgeUpstream {
	t.Helper()
	u := NewLongbridgeUpstream(HubConfig{})
	u.client = &mockLBClient{onDo: onDo}
	u.authStatus = "connected"
	u.subMu.Lock()
	u.directSubs["SOXL.US"] = map[SubscribeChannel]bool{ChannelQuote: true}
	u.subMu.Unlock()
	return u
}

// closeRecoveryTestUpstream drops the stubbed SDK client first: mockLBClient
// embeds a nil lbclient.Client and must not be closed through.
func closeRecoveryTestUpstream(u *LongbridgeUpstream) {
	u.mu.Lock()
	u.client = nil
	u.mu.Unlock()
	_ = u.Close()
}

func waitForRecoveryState(t *testing.T, u *LongbridgeUpstream, want string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for u.RecoveryState() != want {
		if time.Now().After(deadline) {
			t.Fatalf("recovery state = %q, want %q", u.RecoveryState(), want)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestReconnectRecoveryReachesReadyAndAdvancesEpoch(t *testing.T) {
	u := newRecoveryTestUpstream(t, func(context.Context, *lbclient.Request) (*protocol.Packet, error) {
		return &protocol.Packet{}, nil
	})
	defer closeRecoveryTestUpstream(u)

	before := u.UpstreamEpoch()
	u.beginReconnectEpoch()
	if got := u.UpstreamEpoch(); got != before+1 {
		t.Fatalf("epoch = %d, want %d (a reconnect must start a new transport generation)", got, before+1)
	}
	waitForRecoveryState(t, u, RecoveryStateReady)
	if u.RecoveryFailures() != 0 {
		t.Fatalf("recovery failures = %d, want 0 on a clean resubscribe", u.RecoveryFailures())
	}
	if !u.RecoveryBarrierVerified() {
		t.Fatal("barrier must be verified when no ingress frame was dropped during recovery")
	}
	if u.RecoveryAttempts() != 1 {
		t.Fatalf("recovery attempts = %d, want 1", u.RecoveryAttempts())
	}
}

func TestResubscribeFailureStaysDegraded(t *testing.T) {
	u := newRecoveryTestUpstream(t, func(context.Context, *lbclient.Request) (*protocol.Packet, error) {
		return nil, context.Canceled
	})
	defer closeRecoveryTestUpstream(u)

	err := u.resubscribeAll()
	if err == nil {
		t.Fatal("resubscribeAll must surface wire failures instead of discarding them")
	}
	if state := u.RecoveryState(); state != RecoveryStateDegraded {
		t.Fatalf("state = %q, want %q", state, RecoveryStateDegraded)
	}
	if u.RecoveryFailures() == 0 {
		t.Fatal("failed resubscribe must be counted")
	}
	if u.RecoveryBarrierVerified() {
		t.Fatal("barrier must not be verified after a failed resubscribe")
	}
	var hubErr *HubError
	if !errors.As(err, &hubErr) && !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want a mapped transport failure", err)
	}
}

func TestRecoveryBarrierRejectsIngressOverflow(t *testing.T) {
	u := newRecoveryTestUpstream(t, func(context.Context, *lbclient.Request) (*protocol.Packet, error) {
		return &protocol.Packet{}, nil
	})
	defer closeRecoveryTestUpstream(u)

	// A dropped push during recovery means live tails were invalidated, so the
	// transport cannot be advertised as cleanly recovered.
	u.pushDropped.Add(1)
	if err := u.resubscribeAll(); err != nil {
		t.Fatalf("resubscribeAll: %v", err)
	}
	if u.RecoveryBarrierVerified() {
		t.Fatal("barrier must stay unverified when ingress overflowed during recovery")
	}
	if state := u.RecoveryState(); state != RecoveryStateDegraded {
		t.Fatalf("state = %q, want %q", state, RecoveryStateDegraded)
	}
}

func TestMetaExposesRecoveryAndWireState(t *testing.T) {
	u := newRecoveryTestUpstream(t, func(_ context.Context, req *lbclient.Request) (*protocol.Packet, error) {
		return mustPacketResponse(t, req.Cmd, &quotev1.UserQuoteProfileResponse{}), nil
	})
	defer closeRecoveryTestUpstream(u)
	_ = u.resubscribeAll()

	meta, err := u.Meta(t.Context())
	if err != nil {
		t.Fatalf("Meta: %v", err)
	}
	// The test stubs the SDK client without dialling, so the epoch only has to
	// agree with the live observer; a real dial assigns gen 1 in connectWithConfig.
	if meta.Epoch != u.UpstreamEpoch() {
		t.Fatalf("meta epoch = %d, want %d", meta.Epoch, u.UpstreamEpoch())
	}
	if meta.RecoveryState == "" {
		t.Fatal("meta must carry the recovery state")
	}
	if meta.WireRequestCount == 0 {
		t.Fatal("meta must carry the wire request count")
	}
}

// H12: one logical subscribe expands into several wire commands; metering must
// count the wire commands, not the logical task.
func TestWireRequestCountTracksEveryWireCommand(t *testing.T) {
	cl := &mockLBClient{
		onDo: func(_ context.Context, req *lbclient.Request) (*protocol.Packet, error) {
			switch quotev1.Command(req.Cmd) {
			case quotev1.Command_QuerySecurityStaticInfo:
				return mustPacketResponse(t, req.Cmd, &quotev1.SecurityStaticInfoResponse{
					SecuStaticInfo: []*quotev1.StaticInfo{{Symbol: "AAPL.US", Board: "USMain"}},
				}), nil
			case quotev1.Command_QueryMarketTradeDay:
				return mustPacketResponse(t, req.Cmd, &quotev1.MarketTradeDayResponse{}), nil
			case quotev1.Command_QueryCandlestick:
				return mustPacketResponse(t, req.Cmd, &quotev1.SecurityCandlestickResponse{}), nil
			default:
				return &protocol.Packet{}, nil
			}
		},
	}
	u := NewLongbridgeUpstream(HubConfig{})
	u.client = cl
	u.authStatus = "connected"
	defer closeRecoveryTestUpstream(u)

	if _, err := u.SubscribeCandlesticks(t.Context(), "AAPL.US", Period1m, SessionIntraday); err != nil {
		t.Fatalf("SubscribeCandlesticks: %v", err)
	}
	cl.mu.Lock()
	wireCalls := len(cl.reqs)
	cl.mu.Unlock()
	if wireCalls <= 1 {
		t.Fatalf("expected several wire calls per logical subscribe, got %d", wireCalls)
	}
	if got := u.WireRequestCount(); got != int64(wireCalls) {
		t.Fatalf("WireRequestCount = %d, want %d wire commands", got, wireCalls)
	}
}
