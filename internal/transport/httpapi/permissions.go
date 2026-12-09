package httpapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
	"net/http"
	"time"
)

// Bare /health retains the exact liveness wire contract. Detailed health
// is an explicit authenticated local read; no SDK, provider or DB calls.
func WithPermissionHealth(next http.Handler, token, status string, p entitlement.Snapshot) http.Handler {
	return WithPermissionService(next, token, status, entitlement.New(p, nil))
}

// PermissionService is implemented by both the detached entitlement service
// and the Engine lifetime-bound facade.
type PermissionService interface {
	Read() entitlement.Snapshot
	Refresh(context.Context, time.Time) (entitlement.Snapshot, error)
}

func WithPermissionService(next http.Handler, token, status string, s PermissionService) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		refresh := r.URL.Path == "/v3/permissions/refresh"
		if !refresh && (r.URL.Path != "/health" || r.URL.RawQuery == "") {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		write := func(code int, v any) { w.WriteHeader(code); _ = json.NewEncoder(w).Encode(v) }
		method := "GET"
		if refresh {
			method = "POST"
		}
		if r.Method != method {
			w.Header().Set("Allow", method)
			write(405, map[string]string{"error": "method_not_allowed"})
			return
		}
		auth := r.Header.Values("Authorization")
		if len(token) < 16 || len(auth) != 1 || subtle.ConstantTimeCompare([]byte(auth[0]), []byte("Bearer "+token)) != 1 {
			write(401, map[string]string{"error": "unauthorized"})
			return
		}
		if r.URL.RawPath != "" || (!refresh && r.URL.RawQuery != "permissions=1") || (refresh && (r.URL.RawQuery != "" || r.ContentLength != 0 || len(r.TransferEncoding) != 0)) {
			write(400, map[string]string{"error": "invalid_request"})
			return
		}
		p := s.Read()
		if refresh {
			var e error
			p, e = s.Refresh(r.Context(), time.Now())
			if e != nil {
				code, msg := 502, "profile_refresh_failed"
				switch {
				case errors.Is(e, entitlement.ErrUnavailable):
					code, msg = 501, "refresh_unavailable"
				case errors.Is(e, entitlement.ErrRateLimited):
					code, msg = 429, "refresh_rate_limited"
				}
				write(code, map[string]string{"error": msg})
				return
			}
		}
		write(200, struct {
			Status      string               `json:"status"`
			Permissions entitlement.Snapshot `json:"permissions"`
		}{status, p})
	})
}
