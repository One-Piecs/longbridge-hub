package hub

import (
	"context"
	"fmt"
	"testing"
)

func TestRecoveryFreshSnapshotsBypassCaches(t *testing.T) {
	mock := &mockServerUpstream{}
	cfg := makeTestConfig("test")
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: mock, Config: cfg})
	srv := NewHubServer(gw, cfg)
	addrs, err := srv.Start()
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Stop(context.Background())
	base := fmt.Sprintf("http://127.0.0.1:%d", addrs[0].Port)
	for _, tc := range []struct {
		path string
		calls func() int32
	}{
		{"/v1/quote?symbols=AAPL.US", mock.quoteCalls.Load},
		{"/v1/kline?symbol=AAPL.US&period=1m&count=1&adjust=forward&session=all", mock.candlestickCalls.Load},
	} {
		for i, suffix := range []string{"", "", "&fresh=1"} {
			resp := doAuthGET(t, base+tc.path+suffix, "test")
			if resp.StatusCode != 200 {
				resp.Body.Close()
				t.Fatalf("%s: status %d", tc.path, resp.StatusCode)
			}
			var payload map[string]any
			readJSONBody(t, resp, &payload)
			want := int32(1)
			if i == 2 {
				want = 2
			}
			if got := tc.calls(); got != want {
				t.Fatalf("%s request %d: upstream calls=%d want=%d", tc.path, i, got, want)
			}
			if i == 2 {
				if payload["fresh"] != true {
					t.Fatalf("fresh response missing explicit confirmation: %v", payload)
				}
				if source, exists := payload["source"]; exists && source != "upstream" {
					t.Fatalf("fresh kline source=%v", source)
				}
			}
		}
	}
}
