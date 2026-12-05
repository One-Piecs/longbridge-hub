package hub

import (
	"fmt"
	"net/http"
	"testing"
)

// The history response must expose the cursor contract without changing the
// legacy fields, and a second-precision cursor must be reported as truncated
// instead of being silently rounded into another minute.
func TestHistoryRouteReportsCursorContract(t *testing.T) {
	mock := &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected", AuthMode: "oauth"}}
	cfg := makeTestConfig("secret-hub-token")
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: mock, Config: cfg})
	srv := NewHubServer(gw, cfg)
	addrs, err := srv.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Stop(t.Context()) }()

	baseURL := fmt.Sprintf("http://127.0.0.1:%d", addrs[0].Port)
	resp := doAuthGET(t, baseURL+"/v1/kline/history?symbol=AAPL.US&period=1m&mode=offset&datetime=2026-11-25T14:30:45&count=5", "secret-hub-token")
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var body map[string]any
	readJSONBody(t, resp, &body)

	for _, key := range []string{"symbol", "market", "period", "adjust", "session", "mode", "candles", "coalesced"} {
		if _, ok := body[key]; !ok {
			t.Fatalf("legacy response field %q missing: %v", key, body)
		}
	}
	cursor, ok := body["cursor"].(map[string]any)
	if !ok {
		t.Fatalf("cursor metadata missing: %v", body["cursor"])
	}
	if cursor["timezone"] != HistoryCursorTimezoneUnknown {
		t.Fatalf("timezone = %v, want %v", cursor["timezone"], HistoryCursorTimezoneUnknown)
	}
	if cursor["boundary"] != HistoryCursorBoundaryUnknown {
		t.Fatalf("boundary = %v, want %v", cursor["boundary"], HistoryCursorBoundaryUnknown)
	}
	if cursor["version"] != HistoryContractVersion {
		t.Fatalf("version = %v, want %v", cursor["version"], HistoryContractVersion)
	}
	if cursor["input"] != "2026-11-25T14:30:45" {
		t.Fatalf("cursor input = %v, want the caller value", cursor["input"])
	}
	if cursor["secondsDropped"] != true {
		t.Fatalf("secondsDropped = %v, want true for a second-precision cursor", cursor["secondsDropped"])
	}
}

// An out-of-range clock cannot address a vendor minute, so it must fail instead
// of being rewritten into some other minute.
func TestHistoryRouteRejectsOutOfRangeCursor(t *testing.T) {
	mock := &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected", AuthMode: "oauth"}}
	cfg := makeTestConfig("secret-hub-token")
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: mock, Config: cfg})
	srv := NewHubServer(gw, cfg)
	addrs, err := srv.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Stop(t.Context()) }()

	baseURL := fmt.Sprintf("http://127.0.0.1:%d", addrs[0].Port)
	resp := doAuthGET(t, baseURL+"/v1/kline/history?symbol=AAPL.US&period=1m&mode=offset&datetime=2026-11-25T14:99:00", "secret-hub-token")
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 for an unaddressable cursor", resp.StatusCode)
	}
}
