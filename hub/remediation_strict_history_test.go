package hub

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	protocol "github.com/longbridge/openapi-protocol/go"
)

// probedHistoryConfig returns a test config that declares the cursor semantics
// established by the 2026-12-05 real probe.
func probedHistoryConfig(apiToken string) HubConfig {
	cfg := makeTestConfig(apiToken)
	cfg.HistoryCursorContract = HistoryContractDeclaredProbed
	return cfg
}

func startHistoryServer(t *testing.T, cfg HubConfig) string {
	t.Helper()
	mock := &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected", AuthMode: "oauth"}}
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: mock, Config: cfg})
	srv := NewHubServer(gw, cfg)
	addrs, err := srv.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop(t.Context()) })
	return fmt.Sprintf("http://127.0.0.1:%d", addrs[0].Port)
}

func strictHistoryStatus(t *testing.T, base, token, query string) (int, map[string]any) {
	t.Helper()
	resp := doAuthGET(t, base+"/v1/kline/history?contract=strict-v1&"+query, token)
	var body map[string]any
	readJSONBody(t, resp, &body)
	return resp.StatusCode, body
}

// The default deployment must not advertise probed semantics, and strict mode
// must stay closed.
func TestStrictHistoryModeStaysClosedWithoutProbedDeclaration(t *testing.T) {
	cfg := makeTestConfig("secret-hub-token")
	base := startHistoryServer(t, cfg)

	status, body := strictHistoryStatus(t, base, "secret-hub-token", "symbol=SOXL.US&period=1m&mode=offset&datetime=2026-12-04T15:58:00")
	if status != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body=%+v", status, body)
	}
	errObj, _ := body["error"].(map[string]any)
	message, _ := errObj["message"].(string)
	for _, needle := range []string{"timezone=UNKNOWN", "boundary=UNKNOWN", HistoryContractVersion} {
		if !strings.Contains(message, needle) {
			t.Fatalf("rejection message %q does not name %q", message, needle)
		}
	}

	mock := &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected", AuthMode: "oauth"}}
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: mock, Config: cfg})
	defer gw.Close()
	health, err := gw.GetHealth(t.Context())
	if err != nil {
		t.Fatalf("GetHealth: %v", err)
	}
	if health.HistoryContract.Declared != HistoryContractDeclaredUnverified ||
		health.HistoryContract.StrictReady ||
		health.HistoryContract.Timezone != HistoryCursorTimezoneUnknown ||
		health.HistoryContract.Boundary != HistoryCursorBoundaryUnknown {
		t.Fatalf("historyContract = %+v, want unverified/not ready", health.HistoryContract)
	}
}

// With the probed declaration, strict mode serves the verified contract and
// reports the evidence it rests on.
func TestStrictHistoryModeServedWithProbedDeclaration(t *testing.T) {
	cfg := probedHistoryConfig("secret-hub-token")
	base := startHistoryServer(t, cfg)

	status, body := strictHistoryStatus(t, base, "secret-hub-token", "symbol=SOXL.US&period=1m&mode=offset&datetime=2026-12-04T15:58:00&count=2")
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%+v", status, body)
	}
	if body["contract"] != "strict-v1" {
		t.Fatalf("contract echo = %v, want strict-v1", body["contract"])
	}
	cursor, _ := body["cursor"].(map[string]any)
	if cursor["timezone"] != HistoryCursorTimezoneMarketLocal ||
		cursor["boundary"] != HistoryCursorBoundaryInclusive ||
		cursor["version"] != HistoryContractDeclaredProbed ||
		cursor["evidence"] != "probe-"+HistoryCursorProbeDate {
		t.Fatalf("cursor = %+v, want the probed contract", cursor)
	}
	metadata, _ := body["metadata"].(map[string]any)
	constraints, _ := metadata["constraints"].(map[string]any)
	if constraints["cursorTimezone"] != HistoryCursorTimezoneMarketLocal {
		t.Fatalf("constraints.cursorTimezone = %v, want %s", constraints["cursorTimezone"], HistoryCursorTimezoneMarketLocal)
	}

	mock := &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected", AuthMode: "oauth"}}
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: mock, Config: cfg})
	defer gw.Close()
	health, err := gw.GetHealth(t.Context())
	if err != nil {
		t.Fatalf("GetHealth: %v", err)
	}
	if health.HistoryContract.Declared != HistoryContractDeclaredProbed || !health.HistoryContract.StrictReady {
		t.Fatalf("historyContract = %+v, want probed and strict-ready", health.HistoryContract)
	}
}

// Strict mode rejects the ambiguous parameter shapes that legacy mode still
// tolerates.
func TestStrictHistoryModeRejectsAmbiguousParameters(t *testing.T) {
	cfg := probedHistoryConfig("secret-hub-token")
	base := startHistoryServer(t, cfg)

	cases := []struct {
		name  string
		query string
		want  string
	}{
		{"implicit mode", "symbol=SOXL.US&period=1m", "explicit mode"},
		{"auto mode", "symbol=SOXL.US&period=1m&mode=auto", "explicit mode"},
		{"offset without datetime", "symbol=SOXL.US&period=1m&mode=offset", "requires datetime"},
		{"date start after end", "symbol=SOXL.US&period=1m&mode=date&start=2026-12-04&end=2026-12-01", "start <= end"},
		{"offset with date range", "symbol=SOXL.US&period=1m&mode=offset&start=2026-12-01&end=2026-12-04&datetime=2026-12-04T15:58:00", "cannot carry start or end"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, body := strictHistoryStatus(t, base, "secret-hub-token", tc.query)
			if status != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body=%+v", status, body)
			}
			errObj, _ := body["error"].(map[string]any)
			message, _ := errObj["message"].(string)
			if !strings.Contains(message, tc.want) {
				t.Fatalf("message %q does not contain %q", message, tc.want)
			}
		})
	}
}

// The declaration is configuration, so an unknown value must fail loudly instead
// of silently degrading to a different contract.
func TestLoadConfigHistoryCursorContract(t *testing.T) {
	cfg, err := LoadConfig(func(string) string { return "" })
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.HistoryCursorContract != HistoryContractDeclaredUnverified {
		t.Fatalf("default contract = %q, want %q", cfg.HistoryCursorContract, HistoryContractDeclaredUnverified)
	}

	cfg, err = LoadConfig(func(k string) string {
		if k == "LB_HUB_HISTORY_CURSOR_CONTRACT" {
			return HistoryContractDeclaredProbed
		}
		return ""
	})
	if err != nil {
		t.Fatalf("LoadConfig with probe declaration: %v", err)
	}
	if cfg.HistoryCursorContract != HistoryContractDeclaredProbed {
		t.Fatalf("contract = %q, want %q", cfg.HistoryCursorContract, HistoryContractDeclaredProbed)
	}

	if _, err := LoadConfig(func(k string) string {
		if k == "LB_HUB_HISTORY_CURSOR_CONTRACT" {
			return "probed-latest"
		}
		return ""
	}); err == nil {
		t.Fatal("unknown cursor contract declaration was accepted")
	}
}

// The wire shape stays additive: legacy fields and the unverified values are
// unchanged when the probe is not declared.
func TestUnverifiedContractShapeUnchanged(t *testing.T) {
	cursor := UnverifiedHistoryCursorContract("2026-12-04T15:58:00")
	raw, err := json.Marshal(cursor)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded["timezone"] != HistoryCursorTimezoneUnknown || decoded["boundary"] != HistoryCursorBoundaryUnknown {
		t.Fatalf("unverified cursor = %v", decoded)
	}
	if _, ok := decoded["evidence"]; ok {
		t.Fatalf("unverified cursor must not carry probe evidence: %v", decoded)
	}
}

// A real probe hit upstream 301600 ("too many query days") and the hub reported
// it as 404 SYMBOL_NOT_FOUND. That sends a caller hunting a symbol bug instead of
// shrinking the range, so the mapping is pinned here.
func TestUpstreamTooManyQueryDaysIsNotASymbolError(t *testing.T) {
	hubErr := MapLongbridgeError(&protocol.LBError{Status: 7, Code: 301600, Message: "too many query days"})
	if hubErr.Status != 400 || hubErr.Code != "UPSTREAM_INVALID_REQUEST" {
		t.Fatalf("301600 mapped to %d %s, want 400 UPSTREAM_INVALID_REQUEST", hubErr.Status, hubErr.Code)
	}
	if !hubErr.HasUpstreamCode(301600) {
		t.Fatal("upstream code was not preserved")
	}

	// 301603 keeps meaning "unknown symbol".
	other := MapLongbridgeError(&protocol.LBError{Status: 7, Code: 301603, Message: "unknown symbol"})
	if other.Status != 404 || other.Code != "SYMBOL_NOT_FOUND" {
		t.Fatalf("301603 mapped to %+v, want 404 SYMBOL_NOT_FOUND", other)
	}
}
