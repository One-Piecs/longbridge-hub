package hub

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	protocol "github.com/longbridge/openapi-protocol/go"
	lbclient "github.com/longbridge/openapi-protocol/go/client"
	"google.golang.org/protobuf/proto"
)

type panickingLBClient struct {
	lbclient.Client
}

func (panickingLBClient) Do(context.Context, *lbclient.Request, ...lbclient.RequestOption) (*protocol.Packet, error) {
	var nilConn *context.Context
	_ = *nilConn
	return nil, nil
}

func TestLongbridgeUpstreamRecoversWSDoAndMetaPanic(t *testing.T) {
	t.Run("wsDo recovers nil-pointer panic", func(t *testing.T) {
		u := NewLongbridgeUpstream(HubConfig{})
		u.client = panickingLBClient{}
		u.authStatus = "connected"

		var resp quotev1.SecurityCandlestickResponse
		err := u.wsDo(
			t.Context(),
			quotev1.Command_QueryCandlestick,
			&quotev1.SecurityCandlestickRequest{Symbol: "603019.SH"},
			&resp,
		)
		hubErr, ok := errors.AsType[*HubError](err)
		if !ok || hubErr.Status != 503 || hubErr.Code != "UPSTREAM_UNAVAILABLE" {
			t.Fatalf("expected 503 UPSTREAM_UNAVAILABLE HubError, got %v", err)
		}
	})

	t.Run("Meta recovers nil-pointer panic", func(t *testing.T) {
		u := NewLongbridgeUpstream(HubConfig{})
		u.client = panickingLBClient{}
		u.authMode = "oauth"
		u.authStatus = "connected"

		meta, err := u.Meta(t.Context())
		if err != nil {
			t.Fatalf("Meta returned unexpected err: %v", err)
		}
		if meta.Ready || meta.Status != "error" {
			t.Fatalf("Meta = %+v, want Ready=false Status=error", meta)
		}
	})
}

func TestRetryStartupInit(t *testing.T) {
	t.Run("recovers after transient errors", func(t *testing.T) {
		var attempts int
		var delays []time.Duration
		meta := RetryStartupInit(
			t.Context(),
			5*time.Millisecond,
			20*time.Millisecond,
			func(context.Context) UpstreamMeta {
				attempts++
				if attempts < 3 {
					return UpstreamMeta{Ready: false, Status: "error", Reason: "transient timeout"}
				}
				return UpstreamMeta{Ready: true, Status: "connected", AuthMode: "oauth"}
			},
			func(_ int, _ UpstreamMeta, nextDelay time.Duration) {
				delays = append(delays, nextDelay)
			},
		)

		if attempts != 3 {
			t.Fatalf("attempts = %d, want 3", attempts)
		}
		if !meta.Ready {
			t.Fatalf("meta.Ready = false, want true (%+v)", meta)
		}
		wantDelays := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 0}
		if !slices.Equal(delays, wantDelays) {
			t.Fatalf("delays = %v, want %v", delays, wantDelays)
		}
	})

	t.Run("stops on auth_required", func(t *testing.T) {
		var attempts int
		var delays []time.Duration
		meta := RetryStartupInit(
			t.Context(),
			5*time.Millisecond,
			20*time.Millisecond,
			func(context.Context) UpstreamMeta {
				attempts++
				return UpstreamMeta{Ready: false, Status: "auth_required", Reason: "run auth"}
			},
			func(_ int, _ UpstreamMeta, nextDelay time.Duration) {
				delays = append(delays, nextDelay)
			},
		)

		if attempts != 1 {
			t.Fatalf("attempts = %d, want 1", attempts)
		}
		if meta.Ready || meta.Status != "auth_required" {
			t.Fatalf("meta = %+v, want auth_required", meta)
		}
		wantDelays := []time.Duration{0}
		if !slices.Equal(delays, wantDelays) {
			t.Fatalf("delays = %v, want %v", delays, wantDelays)
		}
	})

	t.Run("stops on context cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		var attempts int
		done := make(chan UpstreamMeta, 1)
		go func() {
			done <- RetryStartupInit(
				ctx,
				50*time.Millisecond,
				100*time.Millisecond,
				func(context.Context) UpstreamMeta {
					attempts++
					return UpstreamMeta{Ready: true, Status: "connected"}
				},
				nil,
			)
		}()

		select {
		case meta := <-done:
			if attempts != 0 {
				t.Fatalf("attempts = %d, want 0", attempts)
			}
			if meta.Ready {
				t.Fatalf("meta.Ready = true, want false")
			}
		case <-time.After(200 * time.Millisecond):
			t.Fatal("RetryStartupInit did not return promptly after cancellation")
		}
	})
}

type recordedLBRequest struct {
	cmd  uint32
	body proto.Message
}

type mockLBClient struct {
	lbclient.Client
	mu     sync.Mutex
	reqs   []recordedLBRequest
	closed atomic.Bool
	onDo   func(ctx context.Context, req *lbclient.Request) (*protocol.Packet, error)
}

func (m *mockLBClient) Close(error) error {
	m.closed.Store(true)
	return nil
}

func (m *mockLBClient) Do(ctx context.Context, req *lbclient.Request, _ ...lbclient.RequestOption) (*protocol.Packet, error) {
	m.mu.Lock()
	m.reqs = append(m.reqs, recordedLBRequest{cmd: req.Cmd, body: req.Body})
	m.mu.Unlock()
	if m.onDo != nil {
		return m.onDo(ctx, req)
	}
	return nil, nil
}

func (m *mockLBClient) unsubRequests() []*quotev1.UnsubscribeRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*quotev1.UnsubscribeRequest
	for _, r := range m.reqs {
		if r.cmd == uint32(quotev1.Command_Unsubscribe) {
			if unsub, ok := r.body.(*quotev1.UnsubscribeRequest); ok {
				out = append(out, unsub)
			}
		}
	}
	return out
}

func mustPacketResponse(t *testing.T, cmd uint32, body proto.Message) *protocol.Packet {
	t.Helper()
	raw, err := proto.Marshal(body)
	if err != nil {
		t.Fatalf("marshal %T: %v", body, err)
	}
	return &protocol.Packet{
		Metadata: &protocol.Metadata{
			Codec:   protocol.CodecProtobuf,
			CmdCode: cmd,
		},
		Body: raw,
	}
}

func TestLongbridgeUpstreamUnsubscribeAfterCanceledSubscribe(t *testing.T) {
	t.Run("Unsubscribe sends wire unsubscribe after failed Subscribe cleared directSubs", func(t *testing.T) {
		cl := &mockLBClient{
			onDo: func(_ context.Context, req *lbclient.Request) (*protocol.Packet, error) {
				if req.Cmd == uint32(quotev1.Command_Subscribe) {
					return nil, context.Canceled
				}
				return &protocol.Packet{}, nil
			},
		}
		u := NewLongbridgeUpstream(HubConfig{})
		u.client = cl
		u.authStatus = "connected"

		if err := u.Subscribe(t.Context(), []string{"AAPL.US"}, []SubscribeChannel{ChannelQuote}); err == nil {
			t.Fatal("expected Subscribe error")
		}
		if err := u.Unsubscribe(t.Context(), []string{"AAPL.US"}, []SubscribeChannel{ChannelQuote}); err != nil {
			t.Fatalf("Unsubscribe returned error: %v", err)
		}
		unsubs := cl.unsubRequests()
		if len(unsubs) != 1 || !slices.Equal(unsubs[0].GetSymbol(), []string{"AAPL.US"}) || !slices.Equal(unsubs[0].GetSubType(), []quotev1.SubType{quotev1.SubType_QUOTE}) {
			t.Fatalf("unexpected unsubscribe requests: %+v", unsubs)
		}
	})

	t.Run("Unsubscribe respects candleBacking and UnsubscribeCandlesticks respects directSubs", func(t *testing.T) {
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

		if _, err := u.SubscribeCandlesticks(t.Context(), "AAPL.US", Period1m, SessionIntraday); err != nil {
			t.Fatalf("SubscribeCandlesticks failed: %v", err)
		}
		// Unsubscribing quote directly while candleBacking holds QUOTE must not send wire unsubscribe.
		if err := u.Unsubscribe(t.Context(), []string{"AAPL.US"}, []SubscribeChannel{ChannelQuote}); err != nil {
			t.Fatalf("Unsubscribe failed: %v", err)
		}
		if len(cl.unsubRequests()) != 0 {
			t.Fatalf("expected 0 unsubscribes while candleBacking active, got %+v", cl.unsubRequests())
		}

		// Direct quote sub active: UnsubscribeCandlesticks must only unsubscribe TRADE, keeping QUOTE.
		if err := u.Subscribe(t.Context(), []string{"AAPL.US"}, []SubscribeChannel{ChannelQuote}); err != nil {
			t.Fatalf("Subscribe quote failed: %v", err)
		}
		if err := u.UnsubscribeCandlesticks(t.Context(), "AAPL.US", Period1m); err != nil {
			t.Fatalf("UnsubscribeCandlesticks failed: %v", err)
		}
		unsubs := cl.unsubRequests()
		if len(unsubs) != 1 || !slices.Equal(unsubs[0].GetSymbol(), []string{"AAPL.US"}) || !slices.Equal(unsubs[0].GetSubType(), []quotev1.SubType{quotev1.SubType_TRADE}) {
			t.Fatalf("expected TRADE-only unsubscribe, got %+v", unsubs)
		}
	})

	t.Run("UnsubscribeCandlesticks sends wire unsubscribe after failed SubscribeCandlesticks cleared candleBacking", func(t *testing.T) {
		var sawSubscribe bool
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
				case quotev1.Command_Subscribe:
					sawSubscribe = true
					return nil, context.Canceled
				default:
					return &protocol.Packet{}, nil
				}
			},
		}
		u := NewLongbridgeUpstream(HubConfig{})
		u.client = cl
		u.authStatus = "connected"

		if _, err := u.SubscribeCandlesticks(t.Context(), "AAPL.US", Period1m, SessionIntraday); err == nil {
			t.Fatal("expected SubscribeCandlesticks error")
		}
		if !sawSubscribe {
			t.Fatal("expected Command_Subscribe to execute before failing")
		}
		if err := u.UnsubscribeCandlesticks(t.Context(), "AAPL.US", Period1m); err != nil {
			t.Fatalf("UnsubscribeCandlesticks failed: %v", err)
		}
		unsubs := cl.unsubRequests()
		if len(unsubs) != 1 || !slices.Equal(unsubs[0].GetSymbol(), []string{"AAPL.US"}) || !slices.Equal(unsubs[0].GetSubType(), []quotev1.SubType{quotev1.SubType_QUOTE, quotev1.SubType_TRADE}) {
			t.Fatalf("expected QUOTE+TRADE unsubscribe after failed SubscribeCandlesticks, got %+v", unsubs)
		}
	})
}

func newTestCandleMockClient(t *testing.T, onSub func(ctx context.Context, req *lbclient.Request) (*protocol.Packet, error)) *mockLBClient {
	t.Helper()
	return &mockLBClient{
		onDo: func(ctx context.Context, req *lbclient.Request) (*protocol.Packet, error) {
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
				if onSub != nil {
					return onSub(ctx, req)
				}
				return &protocol.Packet{}, nil
			}
		},
	}
}

func TestLongbridgeUpstreamSubscribePartialFailureAndRetryIdempotency(t *testing.T) {
	t.Run("multi-symbol Subscribe failure does not leak directSubs for candleBacking symbol", func(t *testing.T) {
		cl := newTestCandleMockClient(t, func(_ context.Context, req *lbclient.Request) (*protocol.Packet, error) {
			if req.Cmd == uint32(quotev1.Command_Subscribe) {
				subReq := req.Body.(*quotev1.SubscribeRequest)
				if slices.Contains(subReq.GetSymbol(), "MSFT.US") {
					return nil, errors.New("301600 symbol not found")
				}
			}
			return &protocol.Packet{}, nil
		})
		u := NewLongbridgeUpstream(HubConfig{})
		u.client = cl
		u.authStatus = "connected"

		if _, err := u.SubscribeCandlesticks(t.Context(), "AAPL.US", Period1m, SessionIntraday); err != nil {
			t.Fatalf("SubscribeCandlesticks failed: %v", err)
		}
		if err := u.Subscribe(t.Context(), []string{"AAPL.US", "MSFT.US"}, []SubscribeChannel{ChannelQuote}); err == nil {
			t.Fatal("expected Subscribe error for MSFT.US")
		}

		u.subMu.Lock()
		leaked := len(u.directSubs)
		u.subMu.Unlock()
		if leaked != 0 {
			t.Fatalf("directSubs leaked after failed multi-symbol Subscribe: %d", leaked)
		}

		if err := u.UnsubscribeCandlesticks(t.Context(), "AAPL.US", Period1m); err != nil {
			t.Fatalf("UnsubscribeCandlesticks failed: %v", err)
		}
		unsubs := cl.unsubRequests()
		if len(unsubs) != 1 || !slices.Equal(unsubs[0].GetSymbol(), []string{"AAPL.US"}) || !slices.Equal(unsubs[0].GetSubType(), []quotev1.SubType{quotev1.SubType_QUOTE, quotev1.SubType_TRADE}) {
			t.Fatalf("expected QUOTE+TRADE unsubscribe, got %+v", unsubs)
		}
	})

	t.Run("multi-channel Subscribe failure clears directSubs and unsubscribes earlier channel", func(t *testing.T) {
		cl := &mockLBClient{
			onDo: func(_ context.Context, req *lbclient.Request) (*protocol.Packet, error) {
				if req.Cmd == uint32(quotev1.Command_Subscribe) {
					subReq := req.Body.(*quotev1.SubscribeRequest)
					if slices.Contains(subReq.GetSubType(), quotev1.SubType_DEPTH) {
						return nil, errors.New("depth denied")
					}
				}
				return &protocol.Packet{}, nil
			},
		}
		u := NewLongbridgeUpstream(HubConfig{})
		u.client = cl
		u.authStatus = "connected"

		if err := u.Subscribe(t.Context(), []string{"AAPL.US"}, []SubscribeChannel{ChannelQuote, ChannelDepth}); err == nil {
			t.Fatal("expected Subscribe error on depth")
		}
		u.subMu.Lock()
		directLen := len(u.directSubs)
		u.subMu.Unlock()
		if directLen != 0 {
			t.Fatalf("directSubs not cleared on multi-channel failure: %d", directLen)
		}
		unsubs := cl.unsubRequests()
		if len(unsubs) != 1 || !slices.Equal(unsubs[0].GetSymbol(), []string{"AAPL.US"}) || !slices.Equal(unsubs[0].GetSubType(), []quotev1.SubType{quotev1.SubType_QUOTE}) {
			t.Fatalf("expected compensating QUOTE unsubscribe, got %+v", unsubs)
		}
	})

	t.Run("Unsubscribe and UnsubscribeCandlesticks retries remain idempotent after wire error", func(t *testing.T) {
		var failNextUnsub atomic.Bool
		cl := newTestCandleMockClient(t, func(_ context.Context, req *lbclient.Request) (*protocol.Packet, error) {
			if req.Cmd == uint32(quotev1.Command_Unsubscribe) && failNextUnsub.Swap(false) {
				return nil, NewHubError(429, "HUB_QUEUE_FULL", "busy")
			}
			return &protocol.Packet{}, nil
		})
		u := NewLongbridgeUpstream(HubConfig{})
		u.client = cl
		u.authStatus = "connected"

		if err := u.Subscribe(t.Context(), []string{"AAPL.US"}, []SubscribeChannel{ChannelQuote}); err != nil {
			t.Fatalf("Subscribe failed: %v", err)
		}
		failNextUnsub.Store(true)
		if err := u.Unsubscribe(t.Context(), []string{"AAPL.US"}, []SubscribeChannel{ChannelQuote}); err == nil {
			t.Fatal("expected first Unsubscribe to fail")
		}
		if err := u.Unsubscribe(t.Context(), []string{"AAPL.US"}, []SubscribeChannel{ChannelQuote}); err != nil {
			t.Fatalf("retry Unsubscribe failed: %v", err)
		}

		if _, err := u.SubscribeCandlesticks(t.Context(), "AAPL.US", Period1m, SessionIntraday); err != nil {
			t.Fatalf("SubscribeCandlesticks failed: %v", err)
		}
		failNextUnsub.Store(true)
		if err := u.UnsubscribeCandlesticks(t.Context(), "AAPL.US", Period1m); err == nil {
			t.Fatal("expected first UnsubscribeCandlesticks to fail")
		}
		if err := u.UnsubscribeCandlesticks(t.Context(), "AAPL.US", Period1m); err != nil {
			t.Fatalf("retry UnsubscribeCandlesticks failed: %v", err)
		}

		unsubs := cl.unsubRequests()
		if len(unsubs) != 4 {
			t.Fatalf("unsub wire calls = %d, want 4 (2 direct + 2 candle retries)", len(unsubs))
		}
	})
}

func TestSubscriptionHubWithLongbridgeUpstreamIntegration(t *testing.T) {
	t.Run("candleBacking plus failed multi-symbol quote subscribe leaves clean candlestick unsubscribe", func(t *testing.T) {
		cl := newTestCandleMockClient(t, func(_ context.Context, req *lbclient.Request) (*protocol.Packet, error) {
			if req.Cmd == uint32(quotev1.Command_Subscribe) {
				subReq := req.Body.(*quotev1.SubscribeRequest)
				if slices.Contains(subReq.GetSymbol(), "MSFT.US") {
					return nil, errors.New("301600 symbol not found")
				}
			}
			return &protocol.Packet{}, nil
		})
		u := NewLongbridgeUpstream(HubConfig{})
		u.client = cl
		u.authStatus = "connected"

		limiter := newTestLimiter()
		defer limiter.Close()
		h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: u, Limiter: limiter, UnsubGrace: 0})
		defer h.Close()

		c1 := h.RegisterClient(newFakeSocket())
		h.HandleClientMessage(t.Context(), c1, []byte(`{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"intraday"}`))

		c2 := h.RegisterClient(newFakeSocket())
		h.HandleClientMessage(t.Context(), c2, []byte(`{"action":"subscribe","symbols":["AAPL.US","MSFT.US"],"channels":["quote"]}`))
		if h.Stats().MarketSubscriptions != 0 {
			t.Fatalf("MarketSubscriptions = %d, want 0", h.Stats().MarketSubscriptions)
		}

		h.RemoveClient(c1)
		deadline := time.Now().Add(time.Second)
		for {
			unsubs := cl.unsubRequests()
			if len(unsubs) == 1 {
				if !slices.Equal(unsubs[0].GetSymbol(), []string{"AAPL.US"}) || !slices.Equal(unsubs[0].GetSubType(), []quotev1.SubType{quotev1.SubType_QUOTE, quotev1.SubType_TRADE}) {
					t.Fatalf("unexpected candlestick unsubscribe: %+v", unsubs[0])
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("expected candlestick wire unsubscribe, got %+v", unsubs)
			}
			time.Sleep(time.Millisecond)
		}
	})

	t.Run("wsDo deadline exceeded triggers wire rollback even under background caller ctx", func(t *testing.T) {
		cl := &mockLBClient{
			onDo: func(_ context.Context, req *lbclient.Request) (*protocol.Packet, error) {
				if req.Cmd == uint32(quotev1.Command_Subscribe) {
					return nil, context.DeadlineExceeded
				}
				return &protocol.Packet{}, nil
			},
		}
		u := NewLongbridgeUpstream(HubConfig{})
		u.client = cl
		u.authStatus = "connected"

		limiter := newTestLimiter()
		defer limiter.Close()
		h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: u, Limiter: limiter})
		defer h.Close()

		c1 := h.RegisterClient(newFakeSocket())
		h.HandleClientMessage(context.Background(), c1, []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`))

		if h.Stats().MarketSubscriptions != 0 {
			t.Fatalf("MarketSubscriptions = %d, want 0", h.Stats().MarketSubscriptions)
		}
		unsubs := cl.unsubRequests()
		if len(unsubs) != 1 || !slices.Equal(unsubs[0].GetSymbol(), []string{"AAPL.US"}) || !slices.Equal(unsubs[0].GetSubType(), []quotev1.SubType{quotev1.SubType_QUOTE}) {
			t.Fatalf("expected compensating unsubscribe on wsDo timeout, got %+v", unsubs)
		}
	})
}

func TestLongbridgeUpstreamSDKWaitTimeoutIsAmbiguous(t *testing.T) {
	cl := &mockLBClient{
		onDo: func(ctx context.Context, _ *lbclient.Request) (*protocol.Packet, error) {
			<-ctx.Done()
			return nil, errors.New("wait for 7 response timeout")
		},
	}
	u := NewLongbridgeUpstream(HubConfig{})
	u.client = cl
	u.authStatus = "connected"

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	err := u.Subscribe(ctx, []string{"AAPL.US"}, []SubscribeChannel{ChannelQuote})
	if err == nil {
		t.Fatal("expected Subscribe error")
	}
	if !isAmbiguousWireError(context.Background(), err) {
		t.Fatalf("SDK wait timeout must be ambiguous even when the caller context is alive, got %v", err)
	}
}

func TestLongbridgeUpstreamStateTransitionsNoDeadlock(t *testing.T) {
	t.Run("Init degraded transition does not deadlock", func(t *testing.T) {
		u := NewLongbridgeUpstream(HubConfig{AuthMode: "apikey"})
		var mu sync.Mutex
		var states []string
		u.SetListeners(UpstreamListeners{
			OnRecoveryState: func(state string) {
				_ = u.RecoveryState()
				_, _ = u.Meta(context.Background())
				mu.Lock()
				states = append(states, state)
				mu.Unlock()
			},
		})

		done := make(chan UpstreamMeta, 1)
		go func() {
			done <- u.Init(context.Background())
		}()

		var meta UpstreamMeta
		select {
		case meta = <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("Init deadlocked on degraded transition")
		}

		if meta.Ready || meta.Status != "auth_required" {
			t.Fatalf("Meta = %+v, want Ready=false Status=auth_required", meta)
		}
		if got := u.RecoveryState(); got != RecoveryStateDegraded {
			t.Fatalf("RecoveryState = %q, want %q", got, RecoveryStateDegraded)
		}
		mu.Lock()
		gotStates := slices.Clone(states)
		mu.Unlock()
		wantStates := []string{RecoveryStateDegraded}
		if !slices.Equal(gotStates, wantStates) {
			t.Fatalf("states = %v, want %v", gotStates, wantStates)
		}
	})

	t.Run("installClient recovery and epoch bump do not deadlock", func(t *testing.T) {
		u := NewLongbridgeUpstream(HubConfig{})
		defer func() { _ = u.Close() }()

		var mu sync.Mutex
		var states []string
		var epochs []int64
		u.SetListeners(UpstreamListeners{
			OnRecoveryState: func(state string) {
				_ = u.RecoveryState()
				mu.Lock()
				states = append(states, state)
				mu.Unlock()
			},
			OnEpochChange: func(epoch int64) {
				_ = u.UpstreamEpoch()
				mu.Lock()
				epochs = append(epochs, epoch)
				mu.Unlock()
			},
		})

		u.setDegraded("oauth", "error", "context deadline exceeded")

		cl1 := &mockLBClient{}
		cl2 := &mockLBClient{}
		if !u.installClient(cl1, nil, "oauth") {
			t.Fatal("first installClient = false, want true")
		}
		if !u.installClient(cl2, nil, "oauth") {
			t.Fatal("second installClient = false, want true")
		}

		if !cl1.closed.Load() {
			t.Fatal("expected first client to be closed on replacement")
		}
		if got := u.RecoveryState(); got != RecoveryStateConnected {
			t.Fatalf("RecoveryState = %q, want %q", got, RecoveryStateConnected)
		}
		if got := u.UpstreamEpoch(); got != 2 {
			t.Fatalf("UpstreamEpoch = %d, want 2", got)
		}
		mu.Lock()
		gotStates := slices.Clone(states)
		gotEpochs := slices.Clone(epochs)
		mu.Unlock()
		wantStates := []string{RecoveryStateDegraded, RecoveryStateConnected}
		if !slices.Equal(gotStates, wantStates) {
			t.Fatalf("states = %v, want %v", gotStates, wantStates)
		}
		wantEpochs := []int64{2}
		if !slices.Equal(gotEpochs, wantEpochs) {
			t.Fatalf("epochs = %v, want %v", gotEpochs, wantEpochs)
		}
	})
}
