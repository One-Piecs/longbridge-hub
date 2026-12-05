package hub

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
)

// H09/H10: a history page must describe itself. A collector cannot tell a short
// page from a full one without per-page metadata, and must never be led to
// believe the unverified cursor contract has been proven.
func TestHistoryRouteReportsPageMetadata(t *testing.T) {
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

	meta, ok := body["metadata"].(map[string]any)
	if !ok {
		t.Fatalf("metadata missing: %v", body["metadata"])
	}
	if meta["requestedCount"] != float64(5) {
		t.Fatalf("requestedCount = %v, want 5", meta["requestedCount"])
	}
	candles, _ := body["candles"].([]any)
	if meta["returnedCount"] != float64(len(candles)) {
		t.Fatalf("returnedCount = %v, want %d", meta["returnedCount"], len(candles))
	}
	if meta["truncated"] != (len(candles) < 5) {
		t.Fatalf("truncated = %v, want %v", meta["truncated"], len(candles) < 5)
	}
	if meta["verified"] != false {
		t.Fatalf("verified = %v, want false (contract not probed)", meta["verified"])
	}
	cursor, ok := meta["cursor"].(map[string]any)
	if !ok || cursor["timezone"] != HistoryCursorTimezoneUnknown || cursor["boundary"] != HistoryCursorBoundaryUnknown {
		t.Fatalf("nested cursor contract = %v, want unverified UNKNOWN dimensions", meta["cursor"])
	}
}

func TestStrictContractRejectionNamesUnverifiedDimensions(t *testing.T) {
	mock := &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected", AuthMode: "oauth"}}
	cfg := makeTestConfig("secret-hub-token")
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: mock, Config: cfg})
	srv := NewHubServer(gw, cfg)
	addrs, err := srv.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Stop(t.Context()) }()

	resp := doAuthGET(t, fmt.Sprintf("http://127.0.0.1:%d/v1/kline/history?contract=strict-v1&symbol=AAPL.US", addrs[0].Port), "secret-hub-token")
	if resp.StatusCode != http.StatusServiceUnavailable {
		resp.Body.Close()
		t.Fatalf("status = %d, want 503", resp.StatusCode)
	}
	var body map[string]any
	readJSONBody(t, resp, &body)
	errObj, _ := body["error"].(map[string]any)
	message, _ := errObj["message"].(string)
	// The rejection must name the concrete unverified dimensions and the
	// declaration that would unlock strict mode, not just say "not verified".
	for _, needle := range []string{"timezone=UNKNOWN", "boundary=UNKNOWN", HistoryContractVersion, HistoryContractDeclaredProbed} {
		if !strings.Contains(message, needle) {
			t.Fatalf("rejection message %q does not name %q", message, needle)
		}
	}
}

func TestValidateHistoryModeRejectsAmbiguousRequests(t *testing.T) {
	cases := []struct {
		name, mode, start, end, datetime, want string
		wantErr                                bool
	}{
		{"auto offset", "", "", "", "2026-11-25T14:30", "offset", false},
		{"explicit offset", "offset", "", "", "", "offset", false},
		{"explicit date", "date", "2026-11-25", "2026-11-26", "", "date", false},
		{"unknown mode", "garbage", "", "", "", "", true},
		{"date without end", "date", "2026-11-25", "", "", "", true},
		{"date with datetime", "date", "2026-11-25", "2026-11-26", "2026-11-25T14:30", "", true},
		{"offset with range", "offset", "2026-11-25", "2026-11-26", "", "", true},
		{"auto range with datetime", "", "2026-11-25", "2026-11-26", "2026-11-25T14:30", "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ValidateHistoryMode(tc.mode, tc.start, tc.end, tc.datetime)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ValidateHistoryMode = %q, want an error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("ValidateHistoryMode: %v", err)
			}
			if got != tc.want {
				t.Fatalf("mode = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestHistoryRouteRejectsUnknownMode(t *testing.T) {
	mock := &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected", AuthMode: "oauth"}}
	cfg := makeTestConfig("secret-hub-token")
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: mock, Config: cfg})
	srv := NewHubServer(gw, cfg)
	addrs, err := srv.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Stop(t.Context()) }()

	resp := doAuthGET(t, fmt.Sprintf("http://127.0.0.1:%d/v1/kline/history?symbol=AAPL.US&mode=garbage", addrs[0].Port), "secret-hub-token")
	if resp.StatusCode != http.StatusBadRequest {
		resp.Body.Close()
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
	var body map[string]any
	readJSONBody(t, resp, &body)
	errObj, _ := body["error"].(map[string]any)
	if errObj["code"] != "INVALID_HISTORY_MODE" {
		t.Fatalf("error = %v, want INVALID_HISTORY_MODE", errObj)
	}
}

func TestHistoryMetadataDeclaresEnforcedConstraints(t *testing.T) {
	mock := &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected", AuthMode: "oauth"}}
	cfg := makeTestConfig("secret-hub-token")
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: mock, Config: cfg})
	srv := NewHubServer(gw, cfg)
	addrs, err := srv.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Stop(t.Context()) }()

	resp := doAuthGET(t, fmt.Sprintf("http://127.0.0.1:%d/v1/kline/history?symbol=AAPL.US&count=5", addrs[0].Port), "secret-hub-token")
	defer resp.Body.Close()
	var body map[string]any
	readJSONBody(t, resp, &body)
	meta, _ := body["metadata"].(map[string]any)
	constraints, ok := meta["constraints"].(map[string]any)
	if !ok {
		t.Fatalf("constraints missing: %v", meta)
	}
	if constraints["maxCount"] != float64(1000) {
		t.Fatalf("maxCount = %v, want 1000", constraints["maxCount"])
	}
	if constraints["cursorTimezone"] != HistoryCursorTimezoneUnknown {
		t.Fatalf("cursorTimezone = %v, want UNKNOWN", constraints["cursorTimezone"])
	}
	modes, _ := constraints["modes"].([]any)
	if len(modes) != 2 || modes[0] != "offset" || modes[1] != "date" {
		t.Fatalf("modes = %v, want [offset date]", modes)
	}
}
