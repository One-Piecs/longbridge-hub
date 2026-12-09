package runtime

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	hubconfig "github.com/One-Piecs/longbridge-hub/v3/internal/config"
)

var minuteRefreshKeys = hubconfig.MinuteRefreshKeys()

func readMinuteRefresh(env func(string) string, pc persistenceConfig) (historysync.MinuteRunnerConfig, error) {
	return hubconfig.ReadMinuteRefresh(env, hubconfig.HistoryPolicy{Enabled: pc.enabled, Guard: pc.guard, Source: pc.api.Source, Scope: pc.api.Scope, Basis: pc.api.Basis})
}

func withMinuteRefreshStatus(next http.Handler, token string, r *historysync.MinuteRunner) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		if q.URL.Path != "/v3/minute-refresh-status" {
			next.ServeHTTP(w, q)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		if token == "" || subtle.ConstantTimeCompare([]byte(q.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			w.WriteHeader(401)
			return
		}
		if q.Method != "GET" {
			w.Header().Set("Allow", "GET")
			w.WriteHeader(405)
			return
		}
		if q.URL.RawQuery != "" {
			w.WriteHeader(400)
			return
		}
		if r == nil {
			_ = json.NewEncoder(w).Encode(map[string]any{"enabled": false, "coverage_certified": false})
			return
		}
		_ = json.NewEncoder(w).Encode(struct {
			Enabled           bool `json:"enabled"`
			CoverageCertified bool `json:"coverage_certified"`
			historysync.MinuteRunnerStatus
		}{true, false, r.Status()})
	})
}
