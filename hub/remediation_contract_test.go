package hub

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestUnsupportedContractsFailClosed(t *testing.T) {
	cfg := makeTestConfig("test-token")
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: &mockServerUpstream{}, Config: cfg})
	defer gw.Close()
	handler := NewHubServer(gw, cfg).routesHandler()
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/v1/kline/history?contract=strict-v1&symbol=AAPL.US", http.StatusServiceUnavailable},
		{"/v1/kline/history?contract=unknown&symbol=AAPL.US", http.StatusBadRequest},
		{"/v1/stream?protocol=reliable-v1", http.StatusBadRequest},
		{"/v1/stream?protocol=unknown", http.StatusBadRequest},
	} {
		t.Run(tc.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			req.Header.Set("Authorization", "Bearer test-token")
			res := httptest.NewRecorder()
			handler.ServeHTTP(res, req)
			if res.Code != tc.want {
				t.Fatalf("status = %d, want %d: %s", res.Code, tc.want, res.Body.String())
			}
		})
	}
}
