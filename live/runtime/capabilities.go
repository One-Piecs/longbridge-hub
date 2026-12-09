package runtime

import (
	"crypto/subtle"
	"encoding/json"
	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"
	"net/http"
)

// Live-only capability advertisement. These flags describe transport support,
// not permissions, provider health, historical coverage or confirmed bars.
func withCapabilities(next http.Handler, token string, persistent, factors bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v3/deployment-capabilities" {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		if token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("{\"error\":\"unauthorized\"}\n"))
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.URL.RawQuery != "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(marketcontract.DescribeDeployment("http", true, persistent, factors, historyBasis))
	})
}
