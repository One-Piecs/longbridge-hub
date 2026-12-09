package historyapi

import (
	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"
	"net/http"
)

// This describes configured routes, not observed storage health, provider
// entitlements, factor availability, freshness or coverage. No I/O occurs.
type Capabilities = marketcontract.HistoryCapabilities

func capabilityHandler(c Config, syncEnabled, factorsEnabled, quotaEnabled bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			fail(w, 400, "invalid_request")
			return
		}
		send(w, 200, marketcontract.DescribeHistory(marketcontract.Identity{Source: c.Source, Scope: c.Scope, Basis: c.Basis}, syncEnabled, factorsEnabled, quotaEnabled))
	}
}
