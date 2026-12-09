package runtime

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func withCandleQuality(next http.Handler, token string, s *storage.Store) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v3/candle-quality" {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		if token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			w.WriteHeader(401)
			return
		}
		if r.Method != "GET" {
			w.Header().Set("Allow", "GET")
			w.WriteHeader(405)
			return
		}
		if r.URL.RawQuery != "" {
			w.WriteHeader(400)
			return
		}
		if s == nil {
			w.WriteHeader(503)
			return
		}
		_ = json.NewEncoder(w).Encode(struct {
			Mode              string `json:"mode"`
			CoverageCertified bool   `json:"coverage_certified"`
			storage.CandleQuality
		}{"process_local_repository_diagnostic", false, s.CandleQuality()})
	})
}
