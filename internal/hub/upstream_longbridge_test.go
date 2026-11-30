package hub

import (
	"context"
	"errors"
	"testing"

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
