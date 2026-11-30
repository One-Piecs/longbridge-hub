package hub

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	protocol "github.com/longbridge/openapi-protocol/go"
	lbclient "github.com/longbridge/openapi-protocol/go/client"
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
