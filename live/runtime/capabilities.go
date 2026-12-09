package runtime

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
)

// Live-only capability advertisement. These flags describe transport support,
// not permissions, provider health, historical coverage or confirmed bars.
func withCapabilities(next http.Handler, token string, persistent, factors bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v3/deployment-capabilities" {
			next.ServeHTTP(w,r)
			return
		}
		w.Header().Set("Cache-Control","no-store")
		w.Header().Set("Content-Type","application/json")
		if token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")),[]byte("Bearer "+token)) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("{\"error\":\"unauthorized\"}\n"))
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow","GET")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.URL.RawQuery != "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		routes := []string{"quote","quote_sse","quote_budget"}
		basis, revisionProtocol := "", ""
		schema := 0
		if persistent {
			routes = append(routes,"cache_history","explicit_sync","pinned_snapshot","revision_poll","revision_sse","revision_ws","cache_v3_date")
			basis, revisionProtocol, schema = historyBasis, "lbh.revisions.v1", doctorSchemaVersion
			if factors { routes = append(routes, "registered_factors") }
		} else {
			routes = append(routes,"provider_kline")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"contract":"lbh.capabilities.v1", "api_major":3, "channel":"alpha",
			"mode":"live", "persistence":persistent, "schema_version":schema,
			"history_basis":basis, "revision_protocol":revisionProtocol, "routes":routes,
			"minute_max_days":map[bool]int{true:31}[persistent], "native_max_days":map[bool]int{true:730}[persistent],
			"v2_drop_in":false, "provider_permissions_verified":false,
			"coverage_certified":false, "confirmed_bars_certified":false,
			"production_ready":false, "automatic_fallback":false,
		})
	})
}
